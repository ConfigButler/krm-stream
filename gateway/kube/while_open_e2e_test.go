//go:build e2e

// Per-user streams, checked while open, against a real API server and real RBAC.
//
//	task test-cluster
package kube_test

import (
	"context"
	"testing"
	"time"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	authzclient "k8s.io/client-go/kubernetes/typed/authorization/v1"
	"k8s.io/client-go/rest"

	"github.com/ConfigButler/krm-stream/gateway"
	"github.com/ConfigButler/krm-stream/gateway/kube"
)

// Kubernetes checks a watch when it starts and never again. The caller's own credential is enough to
// notice that a grant is gone, and losing `watch` ends the stream even when `list` remains.
func TestWhileOpenEndsAPerUserStreamWhenWatchIsRevoked(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	admin, _ := clients(t)
	ns := scratchNamespace(t, admin)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	opts := metav1.CreateOptions{}
	_, err := admin.CoreV1().ConfigMaps(ns).Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "coffee", Labels: map[string]string{"tier": "web"}}}, opts)
	must(err)
	_, err = admin.CoreV1().ServiceAccounts(ns).Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "viewer"}}, opts)
	must(err)
	token, err := admin.CoreV1().ServiceAccounts(ns).CreateToken(ctx, "viewer", &authenticationv1.TokenRequest{}, opts)
	must(err)
	// Granted on the one name, so a review that left the name out would be refused.
	role, err := admin.RbacV1().Roles(ns).Create(ctx, &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "viewer"}, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{"coffee"}, Verbs: []string{"list", "watch"}},
	}}, opts)
	must(err)
	_, err = admin.RbacV1().RoleBindings(ns).Create(ctx, &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "viewer"},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "viewer"},
		Subjects: []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: "viewer", Namespace: ns}}}, opts)
	must(err)

	cfg := rest.AnonymousClientConfig(restConfig(t))
	cfg.BearerToken = token.Status.Token
	viewer, err := kubernetes.NewForConfig(cfg)
	must(err)
	backend, err := kube.NewBackendForConfig(cfg)
	must(err)

	review := kube.SelfSubjectAccessReviewAuthorizer(func(context.Context, string, gateway.Principal) (authzclient.SelfSubjectAccessReviewsGetter, error) {
		return viewer.AuthorizationV1(), nil
	})
	answers := make(chan error, 64)
	rechecks := new(gateway.Rechecks)
	g := &gateway.Gateway{StreamConfig: gateway.StreamConfig{
		Authorizer: gateway.AllowAll{},
		WhileOpen: gateway.AuthorizerFunc(func(ctx context.Context, p gateway.Principal, s gateway.Scope) error {
			err := review.Authorize(ctx, p, s)
			answers <- err
			return err
		}),
		Clients:  func(context.Context, string, gateway.Principal) (gateway.Backend, error) { return backend, nil },
		Rechecks: rechecks,
	}}
	// RBAC propagates to the authorizer's cache a moment after the write.
	scope := gateway.Scope{Version: "v1", Resource: "configmaps", Namespace: ns, Name: "coffee", LabelSelector: "tier=web"}
	for deadline := time.Now().Add(20 * time.Second); review.Authorize(ctx, nil, scope) != nil; time.Sleep(100 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the grant never took effect: %v", review.Authorize(ctx, nil, scope))
		}
	}

	sink := chanSink{ch: make(chan gateway.Event, 128)}
	done := make(chan error, 1)
	go func() { done <- g.Stream(ctx, "viewer", scope, "", sink) }()
	await(t, sink.ch, "synced", func(ev gateway.Event) bool { return ev.Type == gateway.EventSynced })
	if len(answers) != 0 {
		t.Fatal("opening asked for a review; the watch itself is the check there")
	}
	rechecks.Request(nil)
	select {
	case err := <-answers:
		if err != nil {
			t.Fatalf("a caller who may still watch was refused: %v", err)
		}
	case err := <-done:
		t.Fatalf("the stream ended before its check: %v", err)
	case <-ctx.Done():
		t.Fatal("the requested check never ran")
	}

	role.Rules[0].Verbs = []string{"list"}
	_, err = admin.RbacV1().Roles(ns).Update(ctx, role, metav1.UpdateOptions{})
	must(err)
	for err = nil; err == nil; time.Sleep(100 * time.Millisecond) {
		rechecks.Request(nil)
		select {
		case err = <-answers:
		case <-ctx.Done():
			t.Fatal("the revocation never reached the stream")
		}
	}
	ev := await(t, sink.ch, "the refusal", func(ev gateway.Event) bool { return ev.Type == gateway.EventError })
	if ev.Code != gateway.CodeForbidden || !ev.Terminal {
		t.Errorf("got %+v, want a terminal FORBIDDEN", ev)
	}
	<-done
}
