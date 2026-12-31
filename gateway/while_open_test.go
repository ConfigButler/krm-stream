package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// askLog is two authorizers that record who was asked, in order. A deny entry makes that one refuse.
type askLog struct {
	mu    sync.Mutex
	asked []string
	deny  map[string]error
}

func (l *askLog) authorizer(name string) Authorizer {
	return AuthorizerFunc(func(context.Context, Principal, Scope) error {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.asked = append(l.asked, name)
		return l.deny[name]
	})
}

func (l *askLog) refuse(name string, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.deny = map[string]error{name: err}
}

// since returns what was asked since the last call.
func (l *askLog) since() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	asked := l.asked
	l.asked = nil
	return asked
}

func whileOpenGateway(log *askLog, upstream Backend) *Gateway {
	return &Gateway{StreamConfig: StreamConfig{
		Authorizer:              log.authorizer("authorizer"),
		WhileOpen:               log.authorizer("while open"),
		Clients:                 func(context.Context, string, Principal) (Backend, error) { return upstream, nil },
		ReauthorizationInterval: time.Minute,
		Rechecks:                new(Rechecks),
	}}
}

func TestWhileOpenIsAskedByTimedAndRequestedChecksOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log, upstream := new(askLog), newFakeUpstream()
		g := whileOpenGateway(log, upstream)
		events := make(reauthEvents, 32)
		done := make(chan error, 1)
		go func() { done <- g.Stream(t.Context(), "alice", sharedScopeUnderTest, "", events) }()

		want := func(when string, asked ...string) {
			t.Helper()
			synctest.Wait()
			if got := log.since(); !slices.Equal(got, asked) {
				t.Fatalf("%s asked %q, want %q", when, got, asked)
			}
		}
		want("opening", "authorizer")
		upstream.send(WatchEvent{Type: WatchError, Err: ResyncRequired("expired")})
		want("a new snapshot", "authorizer")
		time.Sleep(time.Minute)
		want("a tick", "authorizer", "while open")
		g.Rechecks.Request(nil)
		want("a request", "authorizer", "while open")

		// It adds a check and never replaces one: a refusal by either ends the stream.
		log.refuse("while open", Forbidden("revoked"))
		g.Rechecks.Request(nil)
		<-done
		var last Event
		for len(events) > 0 {
			last = <-events
		}
		if last.Type != EventError || last.Code != CodeForbidden || !last.Terminal {
			t.Fatalf("the stream ended with %+v, want a terminal denial", last)
		}
	})
}

func TestWhileOpenDoesNotOverruleTheAuthorizer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := new(askLog)
		g := whileOpenGateway(log, newFakeUpstream())
		done := make(chan error, 1)
		go func() { done <- g.Stream(t.Context(), "alice", sharedScopeUnderTest, "", make(reauthEvents, 32)) }()
		synctest.Wait()
		log.since()
		log.refuse("authorizer", Forbidden("signed out"))
		time.Sleep(time.Minute)
		if err := <-done; err == nil || !strings.Contains(err.Error(), "signed out") {
			t.Fatalf("err = %v, want the authorizer's refusal", err)
		}
		if got := log.since(); !slices.Equal(got, []string{"authorizer"}) {
			t.Fatalf("asked %q after the authorizer refused", got)
		}
	})
}

func TestWhileOpenSharesTheCheckTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := whileOpenGateway(new(askLog), newFakeUpstream())
		g.WhileOpen = AuthorizerFunc(func(ctx context.Context, _ Principal, _ Scope) error {
			<-ctx.Done()
			return ctx.Err()
		})
		err := g.Stream(t.Context(), "alice", sharedScopeUnderTest, "", make(reauthEvents, 32))
		if se := asStreamError(err); se.Code != CodeUpstreamUnavailable || se.Terminal {
			t.Fatalf("err = %v, want a retryable end", err)
		}
	})
}

// A request that arrives between two snapshots is not answered by the check that begins the next one,
// because that check does not ask WhileOpen.
func TestARecheckRequestedBetweenSnapshotsStillAsksWhileOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log, upstream := new(askLog), newFakeUpstream()
		g := whileOpenGateway(log, upstream)
		g.Observer = ObserverFunc(func(o Observation) {
			if o.Kind == ObservationConsumerResync {
				g.Rechecks.Request(nil)
			}
		})
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- g.Stream(ctx, "alice", sharedScopeUnderTest, "", make(reauthEvents, 32)) }()
		synctest.Wait()
		log.since()
		upstream.send(WatchEvent{Type: WatchError, Err: ResyncRequired("expired")})
		synctest.Wait()
		if got := log.since(); !slices.Equal(got, []string{"authorizer", "authorizer", "while open"}) {
			t.Fatalf("asked %q, want the requested check after the snapshot's own", got)
		}
		cancel()
		<-done
	})
}

// A check that the end of a watch interrupts has not answered its request, so the next cycle asks again.
func TestARecheckInterruptedByAResyncIsAskedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log, upstream := new(askLog), newFakeUpstream()
		g := whileOpenGateway(log, upstream)
		g.ReauthorizationInterval = 0 // only the request can lead to a check
		answer, interrupted := g.WhileOpen, false
		g.WhileOpen = AuthorizerFunc(func(ctx context.Context, p Principal, s Scope) error {
			if !interrupted {
				interrupted = true
				<-ctx.Done()
				return ctx.Err()
			}
			return answer.Authorize(ctx, p, s)
		})
		log.refuse("while open", Forbidden("revoked"))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		events := make(reauthEvents, 32)
		done := make(chan error, 1)
		go func() { done <- g.Stream(ctx, "alice", sharedScopeUnderTest, "", events) }()
		synctest.Wait()
		g.Rechecks.Request(nil)
		synctest.Wait()
		upstream.send(WatchEvent{Type: WatchError, Err: ResyncRequired("expired")})
		synctest.Wait()
		select {
		case err := <-done:
			if se := asStreamError(err); se.Code != CodeForbidden || !se.Terminal {
				t.Fatalf("err = %v, want the refusal", err)
			}
		default:
			t.Fatal("the interrupted request was lost: the stream is still open")
		}
	})
}

func TestWhileOpenThatWouldNeverRunIsRefused(t *testing.T) {
	const want = "WhileOpen requires a positive ReauthorizationInterval or Rechecks"
	o := validOptions()
	o.WriteTimeout = time.Second
	o.WhileOpen = AllowAll{}
	if msg := configPanic(t, func() { Handler(o) }); !strings.Contains(msg, want) {
		t.Errorf("Handler panic = %q", msg)
	}
	g, w := &Gateway{StreamConfig: o.StreamConfig}, &spyWriter{header: http.Header{}}
	msg := configPanic(t, func() {
		g.ServeStream(w, httptest.NewRequest(http.MethodGet, "/", nil), "alice", sharedScopeUnderTest, "")
	})
	if !strings.Contains(msg, want) || len(w.ops) != 0 {
		t.Errorf("ServeStream panic = %q after %v", msg, w.ops)
	}

	timed, requested := o, o
	timed.ReauthorizationInterval = time.Minute
	requested.Rechecks = new(Rechecks)
	Handler(timed)
	Handler(requested)
}
