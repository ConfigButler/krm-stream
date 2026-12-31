package kube

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	authzv1 "k8s.io/api/authorization/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"

	"github.com/ConfigButler/krm-stream/gateway"
)

var cacheScope = gateway.Scope{Version: "v1", Resource: "configmaps", Namespace: "app"}

func subjectIsPrincipal(p gateway.Principal) (Subject, error) {
	s, ok := p.(Subject)
	if !ok {
		return Subject{}, errors.New("signed out")
	}
	return s, nil
}

// countingReviewer answers every review with what allow says now, and counts the reviews.
func countingReviewer(allow *atomic.Bool) (*fake.Clientset, *atomic.Int32) {
	cs, reviews := fake.NewSimpleClientset(), new(atomic.Int32)
	cs.PrependReactor("create", "subjectaccessreviews", func(a k8stesting.Action) (bool, runtime.Object, error) {
		reviews.Add(1)
		sar := a.(k8stesting.CreateAction).GetObject().(*authzv1.SubjectAccessReview)
		sar.Status = authzv1.SubjectAccessReviewStatus{Allowed: allow.Load(), Reason: "about " + sar.Spec.User}
		return true, sar, nil
	})
	return cs, reviews
}

func wantCode(t *testing.T, err error, code gateway.ErrorCode) {
	t.Helper()
	var se *gateway.StreamError
	if !errors.As(err, &se) || se.Code != code {
		t.Fatalf("err = %v, want %s", err, code)
	}
}

func TestCachedDecisionsAreReusedUntilTheTTL(t *testing.T) {
	for name, allowed := range map[string]bool{"allowed": true, "denied": false} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var allow atomic.Bool
				allow.Store(allowed)
				cs, reviews := countingReviewer(&allow)
				c := NewCachedAuthorizer(cs, subjectIsPrincipal, CachedAuthorizerOptions{TTL: time.Minute})
				perDecision := int32(1) // a refused list is not followed by a watch
				if allowed {
					perDecision = 2
				}
				check := func(want int32) {
					t.Helper()
					err := c.Authorize(t.Context(), Subject{User: "alice"}, cacheScope)
					if allowed && err != nil {
						t.Fatal(err)
					}
					if !allowed {
						wantCode(t, err, gateway.CodeForbidden)
					}
					if n := reviews.Load(); n != want {
						t.Fatalf("%d reviews, want %d", n, want)
					}
				}
				check(perDecision)
				time.Sleep(time.Minute - 1)
				check(perDecision)
				time.Sleep(time.Nanosecond)
				check(2 * perDecision)
			})
		})
	}
}

func TestCachedDecisionsAreKeyedOnTheWholeQuestion(t *testing.T) {
	base := Subject{User: "alice", UID: "1", Groups: []string{"a", "b"}, Extra: map[string]authzv1.ExtraValue{"k": {"a", "b"}}}
	subject := func(change func(*Subject)) Subject { s := cloneSubject(base); change(&s); return s }
	scope := func(change func(*gateway.Scope)) gateway.Scope { s := cacheScope; change(&s); return s }
	questions := []struct {
		subject Subject
		scope   gateway.Scope
	}{
		{base, cacheScope},
		{subject(func(s *Subject) { s.User = "bob" }), cacheScope},
		{subject(func(s *Subject) { s.UID = "2" }), cacheScope},
		{subject(func(s *Subject) { s.Groups = []string{"a"} }), cacheScope},
		{subject(func(s *Subject) { s.Groups = []string{"a b"} }), cacheScope},
		{subject(func(s *Subject) { s.Extra = nil }), cacheScope},
		{subject(func(s *Subject) { s.Extra["k"] = authzv1.ExtraValue{"a b"} }), cacheScope},
		{base, scope(func(s *gateway.Scope) { s.Group = "apps" })},
		{base, scope(func(s *gateway.Scope) { s.Version = "v2" })},
		{base, scope(func(s *gateway.Scope) { s.Resource = "secrets" })},
		{base, scope(func(s *gateway.Scope) { s.Namespace = "other" })},
		{base, scope(func(s *gateway.Scope) { s.Name = "one" })},
	}
	var allow atomic.Bool
	allow.Store(true)
	cs, reviews := countingReviewer(&allow)
	c := NewCachedAuthorizer(cs, subjectIsPrincipal, CachedAuthorizerOptions{TTL: time.Hour})
	for range 2 { // the second round is answered from the cache
		for _, q := range questions {
			if err := c.Authorize(t.Context(), q.subject, q.scope); err != nil {
				t.Fatal(err)
			}
		}
		if n, want := int(reviews.Load()), 2*len(questions); n != want {
			t.Fatalf("%d reviews, want %d", n, want)
		}
	}
	// What the reviews do not ask does not split a decision.
	selected := scope(func(s *gateway.Scope) { s.LabelSelector = "a=b" })
	if err := c.Authorize(t.Context(), base, selected); err != nil || int(reviews.Load()) != 2*len(questions) {
		t.Fatalf("a selector asked again: %v", err)
	}
}

func TestSubjectForRunsOnEveryCachedCheck(t *testing.T) {
	var allow, signedOut atomic.Bool
	allow.Store(true)
	cs, reviews := countingReviewer(&allow)
	c := NewCachedAuthorizer(cs, func(p gateway.Principal) (Subject, error) {
		if signedOut.Load() {
			return Subject{}, errors.New("session ended")
		}
		return p.(Subject), nil
	}, CachedAuthorizerOptions{TTL: time.Hour})
	alice := Subject{User: "alice"}
	if err := c.Authorize(t.Context(), alice, cacheScope); err != nil {
		t.Fatal(err)
	}
	signedOut.Store(true)
	wantCode(t, c.Authorize(t.Context(), alice, cacheScope), gateway.CodeUnauthenticated)
	signedOut.Store(false)
	if err := c.Authorize(t.Context(), alice, cacheScope); err != nil || reviews.Load() != 2 {
		t.Fatalf("a signed-out check disturbed the decision: %v, %d reviews", err, reviews.Load())
	}
	wantCode(t, c.Authorize(t.Context(), Subject{}, cacheScope), gateway.CodeForbidden)
}

// blockingCache replaces the API server with one whose nth answer the test gives by hand.
type pendingAsk struct {
	ctx    context.Context
	answer chan error // a denial when it is a *gateway.StreamError
}

func blockingCache(ttl time.Duration) (*CachedAuthorizer, chan pendingAsk) {
	asks := make(chan pendingAsk, 16)
	c := NewCachedAuthorizer(nil, subjectIsPrincipal, CachedAuthorizerOptions{TTL: ttl})
	c.ask = func(ctx context.Context, _ Subject, _ gateway.Scope) (*gateway.StreamError, error) {
		p := pendingAsk{ctx: ctx, answer: make(chan error, 1)}
		asks <- p
		select {
		case err := <-p.answer:
			if se, ok := err.(*gateway.StreamError); ok {
				return se, nil
			}
			return nil, err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return c, asks
}

func (c *CachedAuthorizer) start(ctx context.Context) chan error {
	done := make(chan error, 1)
	go func() { done <- c.Authorize(ctx, Subject{User: "alice"}, cacheScope) }()
	return done
}

func TestSimultaneousChecksShareAReviewAndMayLeave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, asks := blockingCache(time.Minute)
		leaving, leave := context.WithCancel(t.Context())
		first := c.start(leaving) // the one whose call started the review
		synctest.Wait()
		second, third := c.start(t.Context()), c.start(t.Context())
		synctest.Wait()
		if len(asks) != 1 {
			t.Fatalf("%d reviews in flight, want one shared", len(asks))
		}
		leave()
		if err := <-first; !errors.Is(err, context.Canceled) {
			t.Fatalf("the leaving caller got %v", err)
		}
		(<-asks).answer <- nil
		if err := errors.Join(<-second, <-third); err != nil {
			t.Fatalf("a caller leaving failed the others: %v", err)
		}
	})
}

func TestAFailedReviewIsSharedButNeverReused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, asks := blockingCache(time.Minute)
		a, b := c.start(t.Context()), c.start(t.Context())
		synctest.Wait()
		broken := errors.New("no answer")
		(<-asks).answer <- broken
		if errA, errB := <-a, <-b; !errors.Is(errA, broken) || !errors.Is(errB, broken) {
			t.Fatalf("got %v and %v", errA, errB)
		}
		again := c.start(t.Context())
		(<-asks).answer <- nil
		if err := <-again; err != nil {
			t.Fatal(err)
		}
	})
}

// Every answer a review can hold, and what the caller gets. A failed evaluation is retryable and never
// reused, whatever Denied says; its text can name internal addresses, so it stays off the wire.
func TestWhatAReviewStatusMeans(t *testing.T) {
	const detail = "webhook https://10.43.0.9 timed out"
	for name, tc := range map[string]struct {
		status  authzv1.SubjectAccessReviewStatus
		code    gateway.ErrorCode // empty: allowed
		message string
		reused  bool
	}{
		"allowed":                      {authzv1.SubjectAccessReviewStatus{Allowed: true}, "", "", true},
		"allowed despite an error":     {authzv1.SubjectAccessReviewStatus{Allowed: true, EvaluationError: detail}, "", "", true},
		"no opinion":                   {authzv1.SubjectAccessReviewStatus{Reason: "no rule"}, gateway.CodeForbidden, "no rule", true},
		"denied":                       {authzv1.SubjectAccessReviewStatus{Denied: true, Reason: "policy"}, gateway.CodeForbidden, "policy", true},
		"denied over allowed":          {authzv1.SubjectAccessReviewStatus{Allowed: true, Denied: true, Reason: "policy"}, gateway.CodeForbidden, "policy", true},
		"no opinion after an error":    {authzv1.SubjectAccessReviewStatus{EvaluationError: detail}, gateway.CodeUpstreamUnavailable, "", false},
		"denied because of an error":   {authzv1.SubjectAccessReviewStatus{Denied: true, EvaluationError: detail}, gateway.CodeUpstreamUnavailable, "", false},
		"denied over allowed on error": {authzv1.SubjectAccessReviewStatus{Allowed: true, Denied: true, EvaluationError: detail}, gateway.CodeUpstreamUnavailable, "", false},
	} {
		t.Run(name, func(t *testing.T) {
			cs, reviews := fake.NewSimpleClientset(), 0
			cs.PrependReactor("create", "subjectaccessreviews", func(a k8stesting.Action) (bool, runtime.Object, error) {
				reviews++
				sar := a.(k8stesting.CreateAction).GetObject().(*authzv1.SubjectAccessReview)
				sar.Status = tc.status
				return true, sar, nil
			})
			check := func(a gateway.Authorizer) {
				t.Helper()
				err := a.Authorize(t.Context(), Subject{User: "alice"}, cacheScope)
				if tc.code == "" {
					if err != nil {
						t.Fatalf("err = %v, want allowed", err)
					}
					return
				}
				wantCode(t, err, tc.code)
				var se *gateway.StreamError
				errors.As(err, &se)
				if ev := se.Event(); ev.Terminal != (tc.code == gateway.CodeForbidden) || !strings.Contains(ev.Message, tc.message) || strings.Contains(ev.Message, detail) {
					t.Errorf("the browser would receive %+v", ev)
				}
				if tc.code == gateway.CodeUpstreamUnavailable && !strings.Contains(err.Error(), detail) {
					t.Errorf("err = %v, want the evaluation error for Diagnostics", err)
				}
			}
			check(SubjectAccessReviewAuthorizer(cs, subjectIsPrincipal))

			cached := NewCachedAuthorizer(cs, subjectIsPrincipal, CachedAuthorizerOptions{TTL: time.Hour})
			check(cached)
			reviews = 0
			check(cached)
			if reused := reviews == 0; reused != tc.reused {
				t.Errorf("reused = %v, want %v", reused, tc.reused)
			}
		})
	}
}

// client-go's rate limiter refuses at once when a request's turn would come after its deadline. That is
// a busy gateway, not a broken one, and not the caller's fault.
func TestAReviewHeldUpByTheRateLimiterIsRetryable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"apiVersion":"authorization.k8s.io/v1","kind":"SubjectAccessReview","status":{"allowed":true}}`))
	}))
	defer srv.Close()
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL, QPS: 0.001, Burst: 1}) // list passes, watch waits
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	err = SubjectAccessReviewAuthorizer(cs, subjectIsPrincipal).Authorize(ctx, Subject{User: "alice"}, cacheScope)
	wantCode(t, err, gateway.CodeUpstreamUnavailable)
}

func TestASharedReviewIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := blockingCache(time.Minute)
		began := time.Now()
		if err := <-c.start(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
		if took := time.Since(began); took != sharedReviewTimeout {
			t.Fatalf("took %v", took)
		}
	})
}

func TestInvalidateForgetsAFinishedDecision(t *testing.T) {
	var allow atomic.Bool
	allow.Store(true)
	cs, _ := countingReviewer(&allow)
	c := NewCachedAuthorizer(cs, subjectIsPrincipal, CachedAuthorizerOptions{TTL: time.Hour})
	if err := c.Authorize(t.Context(), Subject{User: "alice"}, cacheScope); err != nil {
		t.Fatal(err)
	}
	allow.Store(false)
	c.Invalidate()
	wantCode(t, c.Authorize(t.Context(), Subject{User: "alice"}, cacheScope), gateway.CodeForbidden)
}

// The review that was already running when access changed may have read the old answer. Neither a check
// made while it runs nor one made after it finishes may use it.
func TestInvalidateDisownsAReviewInFlight(t *testing.T) {
	for name, oldAnswer := range map[string]error{"old allow": nil, "old failure": errors.New("no answer")} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, asks := blockingCache(time.Minute)
				before := c.start(t.Context())
				old := <-asks
				c.Invalidate()

				during := c.start(t.Context())
				synctest.Wait()
				if len(asks) != 1 {
					t.Fatal("a check after Invalidate joined the review that began before it")
				}
				old.answer <- oldAnswer
				if err := <-before; !errors.Is(err, oldAnswer) {
					t.Fatalf("the earlier caller got %v", err)
				}
				(<-asks).answer <- gateway.Forbidden("revoked")
				wantCode(t, <-during, gateway.CodeForbidden)
				// The new decision survived the old review's ending, and is the one reused.
				wantCode(t, c.Authorize(t.Context(), Subject{User: "alice"}, cacheScope), gateway.CodeForbidden)
			})
		})
	}
}

func TestExpiredDecisionsAreDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var allow atomic.Bool
		allow.Store(true)
		cs, _ := countingReviewer(&allow)
		c := NewCachedAuthorizer(cs, subjectIsPrincipal, CachedAuthorizerOptions{TTL: time.Minute})
		for _, user := range []string{"a", "b", "c"} {
			_ = c.Authorize(t.Context(), Subject{User: user}, cacheScope)
		}
		time.Sleep(time.Minute)
		_ = c.Authorize(t.Context(), Subject{User: "d"}, cacheScope)
		if n := len(c.decisions); n != 1 {
			t.Fatalf("%d decisions kept, want only the new one", n)
		}
	})
}

func TestCachedAuthorizerRefusesANegativeTTL(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("a negative TTL was accepted")
		}
	}()
	NewCachedAuthorizer(nil, subjectIsPrincipal, CachedAuthorizerOptions{TTL: -1})
}

// One report per check that got an answer, and one per time Kubernetes was asked, so the two can be told
// apart whatever the checks that asked go on to do.
func TestDecisionsAreReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, asks := blockingCache(time.Minute)
		var mu sync.Mutex
		var got []Decision
		c.onDecision = func(d Decision) { mu.Lock(); defer mu.Unlock(); got = append(got, d) }
		want := func(decisions ...Decision) {
			t.Helper()
			synctest.Wait()
			mu.Lock()
			defer mu.Unlock()
			if !slices.Equal(got, decisions) {
				t.Fatalf("reported %+v, want %+v", got, decisions)
			}
			got = nil
		}
		refused := func(check chan error) {
			t.Helper()
			if err := <-check; err == nil {
				t.Fatal("the check passed")
			}
		}
		answer := func(err error) { p := <-asks; time.Sleep(2 * time.Second); p.answer <- err }

		// Failed, and shared by a check that joined while it ran.
		a := c.start(t.Context())
		synctest.Wait()
		b := c.start(t.Context())
		answer(errors.New("no answer"))
		refused(a)
		refused(b)
		want(Decision{Outcome: DecisionFailed, Took: 2 * time.Second}, Decision{Outcome: DecisionFailed, Reused: true})

		// Allowed, asked by a check that left before the answer came.
		ctx, leave := context.WithCancel(t.Context())
		a = c.start(ctx)
		synctest.Wait()
		leave()
		refused(a)
		want()
		answer(nil)
		want(Decision{Outcome: DecisionAllowed, Took: 2 * time.Second})
		if err := <-c.start(t.Context()); err != nil {
			t.Fatal(err)
		}
		want(Decision{Outcome: DecisionAllowed, Reused: true})

		c.Invalidate()
		a = c.start(t.Context())
		answer(gateway.Forbidden("revoked"))
		refused(a)
		want(Decision{Outcome: DecisionDenied, Took: 2 * time.Second})

		// Refused before there was anything to decide.
		_ = c.Authorize(t.Context(), "nobody", cacheScope)
		want()
	})
}
