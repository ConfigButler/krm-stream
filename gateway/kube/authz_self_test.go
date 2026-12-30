package kube_test

import (
	"context"
	"errors"
	"net/url"
	"reflect"
	"strings"
	"syscall"
	"testing"

	authzv1 "k8s.io/api/authorization/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	authzclient "k8s.io/client-go/kubernetes/typed/authorization/v1"
	k8stesting "k8s.io/client-go/testing"

	"github.com/ConfigButler/krm-stream/gateway"
	"github.com/ConfigButler/krm-stream/gateway/kube"
)

// selfReviewer is an API server that gives every self review one answer, and records the questions.
func selfReviewer(status authzv1.SubjectAccessReviewStatus, fail error) (kube.SelfReviewsFor, *[]authzv1.SelfSubjectAccessReviewSpec) {
	cs, asked := fake.NewClientset(), new([]authzv1.SelfSubjectAccessReviewSpec)
	cs.PrependReactor("create", "selfsubjectaccessreviews", func(a k8stesting.Action) (bool, runtime.Object, error) {
		review := a.(k8stesting.CreateAction).GetObject().(*authzv1.SelfSubjectAccessReview).DeepCopy()
		*asked = append(*asked, review.Spec)
		review.Status = status
		return true, review, fail
	})
	return func(context.Context, string, gateway.Principal) (authzclient.SelfSubjectAccessReviewsGetter, error) {
		return cs.AuthorizationV1(), nil
	}, asked
}

// The question must match the watch it is about, selectors included, or an authorizer that uses them
// could refuse what it allowed.
func TestSelfReviewAsksAboutTheWatchThatIsOpen(t *testing.T) {
	for name, tc := range map[string]struct {
		scope gateway.Scope
		want  authzv1.ResourceAttributes
	}{
		"every namespace": {
			gateway.Scope{Version: "v1", Resource: "configmaps"},
			authzv1.ResourceAttributes{Verb: "watch", Version: "v1", Resource: "configmaps"},
		},
		"a named object": {
			gateway.Scope{Target: "production", Group: "apps", Version: "v1", Resource: "deployments", Namespace: "app", Name: "web"},
			authzv1.ResourceAttributes{Verb: "watch", Group: "apps", Version: "v1", Resource: "deployments", Namespace: "app", Name: "web",
				FieldSelector: &authzv1.FieldSelectorAttributes{RawSelector: "metadata.name=web"}},
		},
		"a label selector": {
			gateway.Scope{Version: "v1", Resource: "configmaps", Namespace: "app", LabelSelector: "tier in (web,api)"},
			authzv1.ResourceAttributes{Verb: "watch", Version: "v1", Resource: "configmaps", Namespace: "app",
				LabelSelector: &authzv1.LabelSelectorAttributes{RawSelector: "tier in (web,api)"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			reviewsFor, asked := selfReviewer(authzv1.SubjectAccessReviewStatus{Allowed: true}, nil)
			if err := kube.SelfSubjectAccessReviewAuthorizer(reviewsFor).Authorize(t.Context(), alice, tc.scope); err != nil {
				t.Fatal(err)
			}
			if want := []authzv1.SelfSubjectAccessReviewSpec{{ResourceAttributes: &tc.want}}; !reflect.DeepEqual(*asked, want) {
				t.Errorf("asked %+v\nwant %+v", *asked, want)
			}
		})
	}
}

func TestWhatASelfReviewMeans(t *testing.T) {
	const detail = "https://10.43.0.9"
	reviews := schema.GroupResource{Group: "authorization.k8s.io", Resource: "selfsubjectaccessreviews"}
	for name, tc := range map[string]struct {
		status authzv1.SubjectAccessReviewStatus
		fail   error
		code   gateway.ErrorCode // empty: allowed
		cause  string
	}{
		"allowed":                  {status: authzv1.SubjectAccessReviewStatus{Allowed: true}},
		"allowed despite an error": {status: authzv1.SubjectAccessReviewStatus{Allowed: true, EvaluationError: detail}},
		"no opinion":               {status: authzv1.SubjectAccessReviewStatus{Reason: "no rule"}, code: gateway.CodeForbidden, cause: "no rule"},
		"denied over allowed":      {status: authzv1.SubjectAccessReviewStatus{Allowed: true, Denied: true}, code: gateway.CodeForbidden},
		"no opinion, on an error":  {status: authzv1.SubjectAccessReviewStatus{EvaluationError: detail}, code: gateway.CodeUpstreamUnavailable, cause: detail},
		"denied, on an error":      {status: authzv1.SubjectAccessReviewStatus{Denied: true, EvaluationError: detail}, code: gateway.CodeUpstreamUnavailable, cause: detail},

		"the credential ended": {fail: apierrors.NewUnauthorized("expired"), code: gateway.CodeUnauthenticated},
		"may not ask":          {fail: apierrors.NewForbidden(reviews, "", errors.New(detail)), code: gateway.CodeInternal, cause: "system:basic-user"},
		"overloaded":           {fail: apierrors.NewTooManyRequests("busy", 7), code: gateway.CodeUpstreamUnavailable},
		"unreachable":          {fail: &url.Error{Op: "Post", URL: detail, Err: syscall.ECONNREFUSED}, code: gateway.CodeUpstreamUnavailable, cause: detail},
		// About the review, not the scope: SCOPE_INVALID would send the reader after the wrong thing.
		"does not serve reviews": {fail: apierrors.NewNotFound(reviews, ""), code: gateway.CodeInternal},
	} {
		t.Run(name, func(t *testing.T) {
			reviewsFor, _ := selfReviewer(tc.status, tc.fail)
			var diagnosed error
			ev, ended := checkedStream(t, kube.SelfSubjectAccessReviewAuthorizer(reviewsFor), func(d gateway.Diagnostic) { diagnosed = d.Err })
			if !ended {
				if tc.code != "" {
					t.Fatalf("the stream stayed open, want %s", tc.code)
				}
				return
			}
			if ev.Code != tc.code || ev.Terminal != (tc.code != gateway.CodeUpstreamUnavailable) {
				t.Errorf("the browser received %+v, want %s", ev, tc.code)
			}
			if strings.Contains(ev.Message, detail) {
				t.Errorf("internal detail on the wire: %q", ev.Message)
			}
			if diagnosed == nil || !strings.Contains(diagnosed.Error(), tc.cause) {
				t.Errorf("diagnosed %v, want %q", diagnosed, tc.cause)
			}
		})
	}
}

// checkedStream opens a stream, lets WhileOpen be asked once, and returns the error event if it ended.
func checkedStream(t *testing.T, whileOpen gateway.Authorizer, diagnostics gateway.Diagnostics) (gateway.Event, bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	asked := make(chan error, 1)
	rechecks := new(gateway.Rechecks)
	g := &gateway.Gateway{StreamConfig: gateway.StreamConfig{
		Authorizer: gateway.AllowAll{},
		WhileOpen: gateway.AuthorizerFunc(func(ctx context.Context, p gateway.Principal, s gateway.Scope) error {
			err := whileOpen.Authorize(ctx, p, s)
			asked <- err
			return err
		}),
		Clients:     func(context.Context, string, gateway.Principal) (gateway.Backend, error) { return quietBackend{}, nil },
		Rechecks:    rechecks,
		Diagnostics: diagnostics,
	}}
	sink := chanSelfSink(make(chan gateway.Event, 8))
	done := make(chan error, 1)
	go func() { done <- g.Stream(ctx, alice, configmapScope, "", sink) }()
	if ev := <-sink; ev.Type != gateway.EventReset {
		t.Fatalf("opened with %+v", ev)
	}
	rechecks.Request(nil)
	if err := <-asked; err == nil {
		cancel()
		<-done
		return gateway.Event{}, false
	}
	<-done
	return <-sink, true
}

type chanSelfSink chan gateway.Event

func (s chanSelfSink) Emit(_ context.Context, ev gateway.Event) error { s <- ev; return nil }

// quietBackend is a watch that opens and never says anything.
type quietBackend struct{}

func (quietBackend) Watch(context.Context, gateway.Scope) (gateway.Watcher, error) {
	return quietBackend{}, nil
}
func (quietBackend) Next(ctx context.Context) (gateway.WatchEvent, error) {
	<-ctx.Done()
	return gateway.WatchEvent{}, ctx.Err()
}
func (quietBackend) Stop() {}

// The client is chosen by target as well as caller: another API server's answer is about nothing.
func TestSelfReviewClientIsChosenByTargetAndCaller(t *testing.T) {
	scope := configmapScope
	scope.Target = "production"
	gone := gateway.Unauthenticated("signed out")
	err := kube.SelfSubjectAccessReviewAuthorizer(func(_ context.Context, target string, p gateway.Principal) (authzclient.SelfSubjectAccessReviewsGetter, error) {
		if target != "production" || p != alice {
			t.Errorf("asked for a client for %v at %q", p, target)
		}
		return nil, gone
	}).Authorize(t.Context(), alice, scope)
	if !errors.Is(err, gone) {
		t.Errorf("err = %v, want the host's own", err)
	}
	err = kube.SelfSubjectAccessReviewAuthorizer(func(context.Context, string, gateway.Principal) (authzclient.SelfSubjectAccessReviewsGetter, error) {
		return nil, nil
	}).Authorize(t.Context(), alice, scope)
	if err == nil {
		t.Error("no client was taken for an allow")
	}
}
