package kube

import (
	"context"
	"fmt"

	authzv1 "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/ConfigButler/krm-stream/gateway"
)

// Keeping Kubernetes as the authorization boundary, even when the watch is shared.
//
// The library's whole stance is that it does not authorize — ClientFor opens the upstream watch AS
// the caller, so the API server's own RBAC decides, and no bug in this library can talk it round
// (docs/auth.md).
//
// SharedBackend is the one place that breaks. A shared watch is opened ONCE, so it is opened as ONE
// identity — your service account — and every subscriber then reads from its cache. At that moment
// the Authorizer stops being defence in depth and becomes the only thing between a caller and the
// objects. The honest thing to do about that is not to write a warning label. It is to keep asking
// Kubernetes.
//
// So: before a subscriber is served from a shared cache, ASK THE API SERVER — "may this user watch
// this resource, in this namespace?" — with a SubjectAccessReview, and let it answer. The boundary is
// Kubernetes' again. That is the point:
//
//	shared := gateway.NewSharedBackend(serviceAccountBackend, gateway.SharedOptions{}) // one watch, one identity
//	opts.Authorizer = kube.SubjectAccessReviewAuthorizer(clientset, subjectOf)         // …but RBAC still decides
//	opts.Clients = func(context.Context, string, gateway.Principal) (gateway.Backend, error) { return shared, nil }
//
// Because the gateway re-authorizes on every snapshot cycle (stream.go), this is also how a
// revocation reaches a stream that is already open.

// Subject is a caller as KUBERNETES understands one. The library's Principal is deliberately opaque —
// it is whatever your session says a user is — so translating it into a Kubernetes subject is a thing
// only the host can do, and this is where it does it.
type Subject struct {
	// User is the API-server-resolved username, including any configured mapping.
	User string
	// Groups are the API-server-resolved groups, not guessed OIDC claim values.
	Groups []string
	// UID and Extra are optional, and are carried through verbatim for audit and for authorizers
	// (webhook, OPA) that key on them.
	UID   string
	Extra map[string]authzv1.ExtraValue
}

// SubjectFor maps a Principal onto a Kubernetes subject. Return an error to refuse the caller.
type SubjectFor func(gateway.Principal) (Subject, error)

// SubjectAccessReviewAuthorizer authorizes a scope by asking the API server, with a SubjectAccessReview, whether the
// caller may `list` and `watch` that resource.
//
// BOTH verbs, and that is not belt-and-braces: a snapshot cycle is a list followed by a watch — quite
// literally so on the list-then-watch path, where the gateway issues a real LIST — so a caller who may watch but
// not list can still be served objects by the list. Checking only `watch` would authorize half of
// what we are about to do.
//
// A review that is not allowed and carries an evaluation error is a failure, not a denial: it returns a
// retryable UPSTREAM_UNAVAILABLE, with the error's text in the Cause only.
//
// It needs the SERVER's own client (a service account) to hold `create` on `subjectaccessreviews`,
// which is the standard `system:auth-delegator` role. It does NOT need impersonate rights: this asks
// a question about a user, it does not act as one.
//
// # What a review asks
//
// CachedAuthorizer reuses these decisions. A host that caches them itself must key them on exactly what
// is asked, so this is a contract:
//
//   - Subject: User, Groups, UID and Extra, exactly as subjectFor returns them.
//   - Verbs: `list`, then `watch`, one review each. The first refusal or failure ends the check;
//     `watch` is not asked about after `list` is refused.
//   - Resource attributes: the verb, and the scope's Group, Version and Resource. Namespace and
//     name are copied from the scope.
//   - Not sent: selectors are omitted from the authorization request (the scope's LabelSelector,
//     and any field selector), as is a subresource. The scope's Target and the stream's projection
//     are not resource attributes either; the client cs decides which API server answers.
//
// A future change to these inputs is a compatibility change for caching hosts, and will be called
// out in the release notes. This describes the adapter's request, not how a particular authorization
// policy evaluates it.
func SubjectAccessReviewAuthorizer(cs kubernetes.Interface, subjectFor SubjectFor) gateway.Authorizer {
	return gateway.AuthorizerFunc(func(ctx context.Context, p gateway.Principal, scope gateway.Scope) error {
		subject, err := resolveSubject(subjectFor, p)
		if err != nil {
			return err
		}
		denial, err := reviewAccess(ctx, cs, subject, scope)
		if err != nil {
			return err
		}
		if denial != nil {
			return denial
		}
		return nil
	})
}

// resolveSubject maps the caller, and refuses one that Kubernetes could not be asked about.
func resolveSubject(subjectFor SubjectFor, p gateway.Principal) (Subject, error) {
	subject, err := subjectFor(p)
	if err != nil {
		return Subject{}, gateway.Unauthenticated("not authenticated")
	}
	if subject.User == "" && len(subject.Groups) == 0 {
		// An empty subject is not "anonymous, and therefore probably fine" — it is a request that
		// RBAC would evaluate against nobody, and whose result would be meaningless. Refuse.
		return Subject{}, gateway.Forbidden("no Kubernetes subject for this caller")
	}
	return subject, nil
}

// reviewAccess asks both verbs. A denial is the API server's answer; an error means it gave none.
func reviewAccess(ctx context.Context, cs kubernetes.Interface, subject Subject, scope gateway.Scope) (denial *gateway.StreamError, err error) {
	for _, verb := range []string{"list", "watch"} {
		status, err := review(ctx, cs, subject, scope, verb)
		if err != nil {
			// A SubjectAccessReview we could not complete is NOT an allow. If the API server
			// cannot tell us whether this caller may look, the answer is no.
			//
			// An unreachable API server is UPSTREAM_UNAVAILABLE: the stream ends, and the client
			// may come back. Anything else (a gateway identity that may not create reviews, say)
			// is the host's misconfiguration, and stays a generic INTERNAL.
			err = fmt.Errorf("krm-stream/kube: subject access review (%s): %w", verb, err)
			if se, ok := classify(err).(*gateway.StreamError); ok && se.Code == gateway.CodeUpstreamUnavailable {
				return nil, se // with its Retry-After hint and cause intact
			}
			return nil, err
		}
		if status.Allowed && !status.Denied {
			continue
		}
		if status.EvaluationError != "" {
			return nil, notEvaluated(fmt.Sprintf("subject access review (%s)", verb), status)
		}
		// The API server's own words, so an operator can find this decision in the audit log
		// rather than guessing at ours.
		return gateway.Forbidden(fmt.Sprintf("Kubernetes refused %q on %s for %s: %s",
			verb, groupResource(scope), subject.User, status.Reason)), nil
	}
	return nil, nil
}

// notEvaluated is a review that is not allowed and has an evaluation error. An authorizer failed, so this
// is no answer, even when Denied is set: a webhook with `failurePolicy: Deny` that times out reports
// both, and the API server answers a real request like that with a 500, not a 403. The error can name
// internal addresses, so it goes in the cause only.
func notEvaluated(review string, status authzv1.SubjectAccessReviewStatus) *gateway.StreamError {
	return withCause(gateway.UpstreamUnavailable("Kubernetes could not check access to this resource; retry later", 0),
		fmt.Errorf("krm-stream/kube: %s: evaluation error: %s", review, status.EvaluationError))
}

func review(ctx context.Context, cs kubernetes.Interface, s Subject, scope gateway.Scope, verb string) (authzv1.SubjectAccessReviewStatus, error) {
	sar := &authzv1.SubjectAccessReview{
		Spec: authzv1.SubjectAccessReviewSpec{
			User:   s.User,
			Groups: s.Groups,
			UID:    s.UID,
			Extra:  s.Extra,
			ResourceAttributes: &authzv1.ResourceAttributes{
				Verb:      verb,
				Group:     scope.Group,
				Version:   scope.Version,
				Resource:  scope.Resource,
				Namespace: scope.Namespace,
				// Name is set for a single-object scope: RBAC can grant `get`/`watch` on ONE named
				// object, and a scope that names one is exactly that case. Leaving it empty would ask
				// a broader question than the one we are about to act on, and would refuse a caller
				// who is legitimately allowed the narrow thing.
				Name: scope.Name,
			},
		},
	}

	got, err := cs.AuthorizationV1().SubjectAccessReviews().Create(ctx, sar, metav1.CreateOptions{})
	if err != nil {
		return authzv1.SubjectAccessReviewStatus{}, err
	}
	return got.Status, nil
}

func groupResource(s gateway.Scope) string {
	if s.Group == "" {
		return s.Resource
	}
	return s.Group + "/" + s.Resource
}
