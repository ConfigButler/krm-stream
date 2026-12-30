package kube

import (
	"context"
	"errors"
	"fmt"

	authzv1 "k8s.io/api/authorization/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	authzclient "k8s.io/client-go/kubernetes/typed/authorization/v1"

	"github.com/ConfigButler/krm-stream/gateway"
)

// SelfReviewsFor returns a client that asks one target's API server as the caller, with the caller's own
// credential. It is given what gateway.ClientFor is given, and must choose the same API server and the same
// identity: an answer from another one says nothing about the watch that is open.
//
// Build the client on HTTPClientFor, so that a redirect cannot take the credential elsewhere. An error is
// handled as one from ClientFor is: return a *gateway.StreamError to choose what the browser receives.
type SelfReviewsFor func(ctx context.Context, target string, principal gateway.Principal) (authzclient.SelfSubjectAccessReviewsGetter, error)

// SelfSubjectAccessReviewAuthorizer asks the API server, as the caller, whether the caller may still
// watch the scope. Use it as gateway.StreamConfig.WhileOpen, for a backend that acts as the caller:
//
//	gateway.StreamConfig{
//		Authorizer: gateway.AllowAll{}, // or your own rules; each watch opens as the caller
//		WhileOpen:  kube.SelfSubjectAccessReviewAuthorizer(reviewsFor),
//		Clients:    clientsForUser,
//		ReauthorizationInterval: 30 * time.Second,
//		WriteTimeout:            10 * time.Second,
//	}
//
// It needs no service account: Kubernetes lets every signed-in user ask about themselves, through
// system:basic-user. Do not use it with a gateway.SharedBackend, which needs an answer before it serves
// its cache; see SubjectAccessReviewAuthorizer.
//
// # What a review asks
//
// One question per check, and always the verb `watch`: a caller without it could not open the watch
// again. `list` is not asked about, so a caller who may only watch keeps their stream. The scope's group,
// version, resource, namespace and name are sent, and so are the selectors the watch was opened with (the label
// selector, and `metadata.name` for a named scope), because Kubernetes gives those to authorizers and one
// that uses them could otherwise refuse what it allowed.
//
// # What the answer does
//
//   - Not allowed: a terminal FORBIDDEN, with the authorizer's reason.
//   - Not allowed, with an evaluation error, or no answer from the API server: UPSTREAM_UNAVAILABLE, not
//     terminal.
//   - 401: a terminal UNAUTHENTICATED. The credential ended, and signing in again is the remedy.
//   - 403 for the review itself: a terminal INTERNAL. The cluster took system:basic-user away, which says
//     nothing about the caller's access; the cause names it, for Diagnostics.
//
// Nothing is cached. A host that reuses answers must key them on the credential, not the username: a new
// token for the same person can carry other groups.
func SelfSubjectAccessReviewAuthorizer(reviewsFor SelfReviewsFor) gateway.Authorizer {
	return gateway.AuthorizerFunc(func(ctx context.Context, p gateway.Principal, scope gateway.Scope) error {
		client, err := reviewsFor(ctx, scope.Target, p)
		if err != nil {
			return err
		}
		if client == nil {
			return errors.New("krm-stream/kube: SelfReviewsFor returned neither a client nor an error")
		}
		review, err := client.SelfSubjectAccessReviews().Create(ctx, selfReview(scope), metav1.CreateOptions{})
		if err != nil {
			return selfReviewFailed(err)
		}
		switch status := review.Status; {
		case status.Allowed && !status.Denied:
			return nil
		case status.EvaluationError != "":
			return notEvaluated("self subject access review (watch)", status)
		default:
			return gateway.Forbidden(fmt.Sprintf("Kubernetes no longer allows \"watch\" on %s: %s", groupResource(scope), status.Reason))
		}
	})
}

func selfReview(scope gateway.Scope) *authzv1.SelfSubjectAccessReview {
	attributes := &authzv1.ResourceAttributes{
		Verb:      "watch",
		Group:     scope.Group,
		Version:   scope.Version,
		Resource:  scope.Resource,
		Namespace: scope.Namespace,
		Name:      scope.Name, // the API server takes it from the watch's field selector too
	}
	sent := selectors(scope) // exactly what the watch was opened with
	if sent.LabelSelector != "" {
		attributes.LabelSelector = &authzv1.LabelSelectorAttributes{RawSelector: sent.LabelSelector}
	}
	if sent.FieldSelector != "" {
		attributes.FieldSelector = &authzv1.FieldSelectorAttributes{RawSelector: sent.FieldSelector}
	}
	return &authzv1.SelfSubjectAccessReview{Spec: authzv1.SelfSubjectAccessReviewSpec{ResourceAttributes: attributes}}
}

// selfReviewFailed maps a review the API server did not answer. The status is about the review, not the
// scope, so only the codes that mean the same for both are passed on.
func selfReviewFailed(err error) error {
	err = fmt.Errorf("krm-stream/kube: self subject access review (watch): %w", err)
	if apierrors.IsForbidden(err) {
		return withCause(&gateway.StreamError{Code: gateway.CodeInternal, Terminal: true,
			Message: "the server could not check access to this resource"},
			fmt.Errorf("the caller may not create selfsubjectaccessreviews, which Kubernetes normally grants every signed-in user through system:basic-user: %w", err))
	}
	var se *gateway.StreamError
	if errors.As(classify(err), &se) && (se.Code == gateway.CodeUnauthenticated || se.Code == gateway.CodeUpstreamUnavailable) {
		return se
	}
	return err
}
