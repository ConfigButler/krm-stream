// Package kube is the Kubernetes adapter: the only code in this repo that knows what an API server
// is, and the only module that imports client-go.
//
// The gateway core is a protocol — reset … added* … synced, then live deltas — and it reaches its
// upstream through one interface (gateway.Backend). This package is the implementation of that
// interface for a real Kubernetes API server, and it is a SEPARATE MODULE so that
// `go get .../krm-stream/gateway` stays dependency-free. Adopting the protocol should not mean
// adopting client-go and its transitive world.
//
// # Two paths, and both are required
//
// The backend supports streaming lists and list-then-watch. An aggregated API has its own feature
// gates and can reject sendInitialEvents even when the cluster API server accepts it. The backend
// detects that rejection and selects the fallback. See docs/facts/observed-v1.36.2+k3s1.md, F6.
//
// Both paths deliver WatchAdded snapshot objects, a WatchBookmark with InitialEventsEnd set, then
// live updates. Streaming lists receive the boundary from the API server; list-then-watch
// synthesizes it from the completed list. See spec/v1.md, Snapshot cycles.
//
// A server that accepts sendInitialEvents but silently ignores it can leave a stream waiting for
// its snapshot boundary. The backend does not guess a fallback timeout: a slow snapshot must not
// be mistaken for an unsupported feature. See README.md, Requirements and maturity, for the
// supported Kubernetes environment.
package kube

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"

	"github.com/ConfigButler/krm-stream/gateway"
)

// initialEventsEndAnnotation marks the bookmark that closes a streaming list's snapshot. It is
// metav1.InitialEventsAnnotationKey in apimachinery (KEP-3157), and it appears NOWHERE in the API
// reference documentation — which is why we did not take it on faith. A real v1.36.2 API server
// really does send it (F1), and this gateway's entire `synced` boundary rests on that one fact.
const initialEventsEndAnnotation = metav1.InitialEventsAnnotationKey

// Backend is a real Kubernetes API server, behind the gateway's Backend seam.
//
// One Backend is one upstream target, reached as one principal — the host builds it in its
// ClientFor and is therefore the only thing that ever sees a kubeconfig, a token or an
// impersonation header. The gateway never does.
type Backend struct {
	client dynamic.Interface

	// host is what this backend dialed, for error messages ONLY — it is never sent to a browser and
	// never parsed. Errors carry it as a StreamError's Cause, which reaches only the host's
	// Diagnostics hook. An upstream error that names neither the server nor the resource path reads like
	// "that resource does not exist", when what actually happened may be "you built the wrong URL".
	// A kcp workspace, whose kubeconfig carries a path prefix, is exactly where the two are
	// indistinguishable without this.
	host string

	// mu guards listThenWatch, which is a per-GroupVersion memory of "this API refused the
	// streaming list". It is a cache of a fact about the SERVER, not about a request, so it is
	// shared across every stream this Backend serves.
	mu            sync.Mutex
	listThenWatch map[schema.GroupVersion]bool
}

// NewBackend wraps a dynamic client as a gateway upstream.
//
// The client alone cannot say what server it points at, so errors from this constructor name the
// resource path but not the host. Prefer NewBackendForConfig, which knows both.
func NewBackend(client dynamic.Interface) *Backend {
	return &Backend{
		client:        client,
		listThenWatch: map[schema.GroupVersion]bool{},
	}
}

// NewBackendForConfig builds the dynamic client AND remembers the address it will dial, so that an
// upstream failure can say where it happened.
//
// Path-prefixed hosts work, and this is the constructor that makes them debuggable: a kcp workspace
// URL (https://kcp.example/clusters/root:org:ws) is an ordinary rest.Config.Host as far as client-go
// is concerned, and the dynamic client appends /apis/... to it correctly. If you build that URL
// wrongly — two /clusters/ segments, say — the API server answers "the server could not find the
// requested resource", which is indistinguishable from "that CRD is not installed" until the error
// tells you which URL it dialed. Now it does.
//
// Its client refuses redirects: see HTTPClientFor.
func NewBackendForConfig(cfg *rest.Config) (*Backend, error) {
	httpClient, err := HTTPClientFor(cfg)
	if err != nil {
		return nil, fmt.Errorf("krm-stream/kube: HTTP client for %s: %w", cfg.Host, err)
	}
	client, err := dynamic.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, fmt.Errorf("krm-stream/kube: dynamic client for %s: %w", cfg.Host, err)
	}
	b := NewBackend(client)
	b.host = cfg.Host
	return b, nil
}

// ErrRedirectRefused is the cause of a request that the API server answered with a redirect.
var ErrRedirectRefused = errors.New("krm-stream/kube: the API server answered with a redirect, which is refused")

// HTTPClientFor is rest.HTTPClientFor with redirects refused.
//
// client-go follows redirects, and its transport puts the configured credential (a bearer token, a
// client certificate's TLS session) on the redirected request too. A client holding the caller's
// token would hand it to wherever a redirect points: another host, or plain http. Pinning the host
// and leaving Proxy unset does not prevent it. An aggregated API's answer passes back through the
// API server, so this is not only a hostile-server case.
//
// NewBackendForConfig uses it. A host that builds its own dynamic client for NewBackend should build
// it on this client: dynamic.NewForConfigAndClient(cfg, httpClient). A refused redirect reaches the
// browser as a terminal INTERNAL, since it will not go away on retry; ErrRedirectRefused is its cause.
func HTTPClientFor(cfg *rest.Config) (*http.Client, error) {
	shared, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, err
	}
	// A copy: for a configuration needing no special transport, client-go returns http.DefaultClient
	// itself, and setting a policy on that would change every HTTP caller in the process.
	client := *shared
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return ErrRedirectRefused }
	return &client, nil
}

// upstream describes what a failing call was actually reaching for: the server, and the resource path
// built from the scope. Both halves are what a "could not find the requested resource" needs before
// it can be diagnosed rather than guessed at.
func (b *Backend) upstream(scope gateway.Scope) string {
	path := "/api/" + scope.Version
	if scope.Group != "" {
		path = "/apis/" + scope.Group + "/" + scope.Version
	}
	if scope.Namespace != "" {
		path += "/namespaces/" + scope.Namespace
	}
	path += "/" + scope.Resource

	if b.host == "" {
		return path
	}
	return strings.TrimSuffix(b.host, "/") + path
}

var _ gateway.Backend = (*Backend)(nil)

// Watch opens a snapshot-then-live stream for one scope.
//
// It tries the streaming list first, and falls back — permanently, for that API's GroupVersion — to
// list-then-watch when the server refuses `sendInitialEvents`. The fallback is remembered because
// the refusal is a property of the API server binary, not of this request: re-asking on every
// snapshot cycle would spend a doomed round-trip per cycle, forever, on exactly the aggregated APIs
// that are already the slowest to reach.
func (b *Backend) Watch(ctx context.Context, scope gateway.Scope) (gateway.Watcher, error) {
	gv := schema.GroupVersion{Group: scope.Group, Version: scope.Version}
	ri := b.resourceFor(scope)

	if b.prefersListThenWatch(gv) {
		return b.listThenWatchStream(ctx, ri, scope)
	}

	w, err := ri.Watch(ctx, streamingListOptions(scope))
	if err == nil {
		return &channelWatcher{w: w}, nil
	}
	if !isSendInitialEventsRefused(err) {
		// Anything else is a real error — a 403, a nonexistent resource, a dead API server — and it
		// is NOT ours to paper over. Falling back on every failure would turn "you may not watch
		// Secrets" into a second, differently-worded permission denial, which is how a gateway ends
		// up lying about why it could not open a stream.
		return nil, classify(fmt.Errorf("krm-stream/kube: streaming list for %s: %w", b.upstream(scope), err))
	}

	// F6, in production. This API is aggregated (or otherwise has WatchList off); list-then-watch is not a
	// fallback here, it is the only way in.
	b.rememberListThenWatch(gv)
	return b.listThenWatchStream(ctx, ri, scope)
}

// streamingListOptions builds the request verified against the real API server. ResourceVersion: "" means "the freshest state" — a consistent read — and is what makes
// the snapshot a snapshot rather than a replay from a stale point.
func streamingListOptions(scope gateway.Scope) metav1.ListOptions {
	o := selectors(scope)
	o.AllowWatchBookmarks = true
	o.SendInitialEvents = ptr.To(true)
	o.ResourceVersionMatch = metav1.ResourceVersionMatchNotOlderThan
	o.ResourceVersion = ""
	return o
}

// selectors turns a scope into the server-side filters that make it that scope. A named scope is a
// field selector, not a Get: it must arrive on the SAME watch as everything else, so that a single
// stream can carry it and the gateway needs no second code path for "one object".
func selectors(scope gateway.Scope) metav1.ListOptions {
	o := metav1.ListOptions{LabelSelector: scope.LabelSelector}
	if scope.Name != "" {
		o.FieldSelector = "metadata.name=" + scope.Name
	}
	return o
}

func (b *Backend) resourceFor(scope gateway.Scope) dynamic.ResourceInterface {
	gvr := schema.GroupVersionResource{
		Group:    scope.Group,
		Version:  scope.Version,
		Resource: scope.Resource,
	}
	if scope.Namespace == "" {
		// Cluster-scoped, or "across all namespaces" — the host's Authorizer has already decided the
		// caller may see that, and it is not this code's business to second-guess it.
		return b.client.Resource(gvr)
	}
	return b.client.Resource(gvr).Namespace(scope.Namespace)
}

func (b *Backend) prefersListThenWatch(gv schema.GroupVersion) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.listThenWatch[gv]
}

func (b *Backend) rememberListThenWatch(gv schema.GroupVersion) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.listThenWatch[gv] = true
}

// listThenWatchStream lists at a resourceVersion, then watches from exactly there.
//
// The gap that everyone worries about does not exist, and the reason is worth stating: the watch is
// opened at the LIST's resourceVersion, so the API server replays anything that happened in
// between. Nothing is lost by the seam between the two calls — which is why the watch may be opened
// after the list is read, and why holding the list in memory is the only real cost.
func (b *Backend) listThenWatchStream(ctx context.Context, ri dynamic.ResourceInterface, scope gateway.Scope) (gateway.Watcher, error) {
	list, err := ri.List(ctx, selectors(scope))
	if err != nil {
		return nil, classify(fmt.Errorf("krm-stream/kube: list %s: %w", b.upstream(scope), err))
	}

	o := selectors(scope)
	o.AllowWatchBookmarks = true
	o.ResourceVersion = list.GetResourceVersion() // resume EXACTLY where the list ended: no gap.
	w, err := ri.Watch(ctx, o)
	if err != nil {
		return nil, classify(fmt.Errorf("krm-stream/kube: watch %s from resourceVersion %q: %w",
			b.upstream(scope), list.GetResourceVersion(), err))
	}

	// The snapshot, in the shape a streaming list would deliver — including the boundary bookmark,
	// which here is OURS to synthesize because the API server would not. The gateway cannot tell the
	// difference, and that is the entire point of the seam.
	snapshot := make([]gateway.WatchEvent, 0, len(list.Items)+1)
	for i := range list.Items {
		snapshot = append(snapshot, gateway.WatchEvent{
			Type:   gateway.WatchAdded,
			Object: gateway.KRMObject(list.Items[i].Object),
		})
	}
	snapshot = append(snapshot, gateway.WatchEvent{
		Type:             gateway.WatchBookmark,
		InitialEventsEnd: true,
	})

	return &prologueWatcher{queue: snapshot, live: &channelWatcher{w: w}}, nil
}

// isSendInitialEventsRefused recognises the one refusal that means "this server cannot serve a streaming list".
//
// Observed on a real aggregated API (F6) as a 422 Invalid naming the `sendInitialEvents` field. We
// are liberal about the status code — a different server may say 400 or 403, and the docs promise
// nothing here — and STRICT about the field, because that string is the whole discriminator between
// "your cluster cannot stream lists" and "you may not watch this at all".
func isSendInitialEventsRefused(err error) bool {
	if err == nil {
		return false
	}
	if !apierrors.IsInvalid(err) && !apierrors.IsBadRequest(err) && !apierrors.IsForbidden(err) {
		return false
	}

	// The structured form first: a *StatusError whose causes name the field.
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		if details := status.Status().Details; details != nil {
			for _, cause := range details.Causes {
				if strings.Contains(cause.Field, "sendInitialEvents") ||
					strings.Contains(cause.Message, "sendInitialEvents") {
					return true
				}
			}
		}
	}
	// …and the message, for a server that reports it less carefully.
	return strings.Contains(err.Error(), "sendInitialEvents")
}

// channelWatcher adapts client-go's PUSH watch (a channel) to the gateway's PULL Watcher.
//
// This is the ten lines seams.go promised, and the direction matters: Next() returning is the
// gateway's proof that it finished with the previous event, which is what makes coalescing and the
// conformance replay deterministic instead of racy. Recovering that synchronisation point from a
// channel afterwards is not possible at all — so the adapter goes this way, and only this way.
type channelWatcher struct {
	w watch.Interface
}

func (c *channelWatcher) Next(ctx context.Context) (gateway.WatchEvent, error) {
	select {
	case <-ctx.Done():
		return gateway.WatchEvent{}, ctx.Err()
	case ev, ok := <-c.w.ResultChan():
		if !ok {
			// A clean close. An API server times a watch out routinely, so this is not an error —
			// it means "reopen", and the gateway reopens with a FRESH snapshot cycle because it can
			// no longer promise it saw everything in between.
			return gateway.WatchEvent{}, gateway.ErrWatchClosed
		}
		return translate(ev)
	}
}

func (c *channelWatcher) Stop() { c.w.Stop() }

// prologueWatcher plays a queue of events (the synthesized snapshot) and then delegates to the live
// watch. The stream loop sees the same event sequence as it would from a streaming list.
type prologueWatcher struct {
	queue []gateway.WatchEvent
	live  gateway.Watcher
}

func (p *prologueWatcher) Next(ctx context.Context) (gateway.WatchEvent, error) {
	if err := ctx.Err(); err != nil {
		return gateway.WatchEvent{}, err
	}
	if len(p.queue) > 0 {
		ev := p.queue[0]
		p.queue = p.queue[1:]
		return ev, nil
	}
	return p.live.Next(ctx)
}

func (p *prologueWatcher) Stop() { p.live.Stop() }

// translate maps Kubernetes's watch vocabulary onto the gateway's. The translation is lossy on
// purpose: BOOKMARK and ERROR never reach a browser (spec §2), and the gateway is where they stop.
func translate(ev watch.Event) (gateway.WatchEvent, error) {
	if ev.Type == watch.Error {
		// How a 410 Gone actually arrives on an OPEN watch (F3): not as a status code — there is no
		// response left to put one on — but as an event carrying a *metav1.Status. The gateway turns
		// any upstream error into a new snapshot cycle, so it recovers either way; naming it is what
		// makes the log say something true.
		return gateway.WatchEvent{Type: gateway.WatchError, Err: watchError(ev.Object)}, nil
	}

	obj, ok := ev.Object.(*unstructured.Unstructured)
	if !ok {
		// The dynamic client deals in unstructured. Anything else is a bug in our wiring, not a
		// condition to recover from — and a gateway that silently dropped it would be inventing a
		// gap in a stream it promised was gap-free.
		return gateway.WatchEvent{}, fmt.Errorf("krm-stream/kube: %s event carried %T, not an object", ev.Type, ev.Object)
	}

	switch ev.Type {
	case watch.Added:
		return gateway.WatchEvent{Type: gateway.WatchAdded, Object: gateway.KRMObject(obj.Object)}, nil
	case watch.Modified:
		return gateway.WatchEvent{Type: gateway.WatchModified, Object: gateway.KRMObject(obj.Object)}, nil
	case watch.Deleted:
		return gateway.WatchEvent{Type: gateway.WatchDeleted, Object: gateway.KRMObject(obj.Object)}, nil
	case watch.Bookmark:
		// THE snapshot boundary — or a routine bookmark, which the gateway absorbs for its
		// resourceVersion and never forwards. The annotation is the only thing that distinguishes
		// them, and a real bookmark carries no uid (F1), which is what the gateway's partial-object
		// guard keys on: a bookmark that leaked through would BLANK an object in someone's browser.
		return gateway.WatchEvent{
			Type:             gateway.WatchBookmark,
			Object:           gateway.KRMObject(obj.Object),
			InitialEventsEnd: obj.GetAnnotations()[initialEventsEndAnnotation] == "true",
		}, nil
	case watch.Error:
		// Handled above; here to keep the switch exhaustive.
		return gateway.WatchEvent{Type: gateway.WatchError, Err: watchError(ev.Object)}, nil
	default:
		return gateway.WatchEvent{}, fmt.Errorf("krm-stream/kube: unknown watch event type %q", ev.Type)
	}
}

// watchError renders the *metav1.Status on a watch.Error as an error the gateway can act on, by the
// same rules as a failure to open the watch: a revoked grant on an open watch is as terminal as one
// at opening. A 410 Gone / "Expired" is the continuity-losing one, and it is not fatal: it means
// "start a new snapshot cycle", which is exactly what a non-terminal RESYNC_REQUIRED tells the
// consumer. So is anything this adapter cannot classify.
func watchError(obj runtime.Object) error {
	status, ok := obj.(*metav1.Status)
	if !ok {
		return gateway.ResyncRequired(fmt.Sprintf("upstream watch error carrying %T", obj))
	}
	cause := fmt.Errorf("krm-stream/kube: watch error event: %w", apierrors.FromObject(status))
	if se := classifyStatus(cause); se != nil {
		return se
	}
	resync := gateway.ResyncRequired("upstream watch error; a new snapshot cycle follows")
	resync.Cause = cause
	return resync
}

// classify maps an API-server failure onto the spec's error codes (§4.3). What it cannot classify it
// returns unchanged, which the gateway sends as a generic INTERNAL; the full error, with the URL that
// failed, always survives as the Cause, for the host's Diagnostics and never for the wire.
func classify(err error) error {
	// First: a refused redirect arrives as a *url.Error, which would otherwise read as a transport
	// failure and be retried, and it will be refused again every time.
	if errors.Is(err, ErrRedirectRefused) {
		return withCause(&gateway.StreamError{Code: gateway.CodeInternal, Terminal: true,
			Message: "the API server answered with a redirect, which this gateway refuses to follow"}, err)
	}
	if se := classifyStatus(err); se != nil {
		return se
	}
	if unavailable(err) {
		return withCause(gateway.UpstreamUnavailable("the API server is unavailable", 0), err)
	}
	return err
}

// classifyStatus maps an API-server Status, or nil when err carries none it recognises.
func classifyStatus(err error) *gateway.StreamError {
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		return nil
	}
	switch {
	case apierrors.IsResourceExpired(err) || apierrors.IsGone(err):
		return withCause(gateway.ResyncRequired("the upstream resourceVersion expired (410 Gone)"), err)
	case apierrors.IsUnauthorized(err):
		return withCause(gateway.Unauthenticated("the API server rejected the caller's credential"), err)
	case apierrors.IsForbidden(err):
		// Kubernetes' own answer, verbatim: it tells the caller about their own access, which is what
		// a `kubectl` user or a `/k8s` proxy would see too. It names the resource and the subject, not
		// the server.
		msg := status.Status().Message
		if msg == "" {
			msg = "the API server refused this watch"
		}
		return withCause(gateway.Forbidden(msg), err)
	case apierrors.IsNotFound(err):
		return withCause(gateway.ScopeInvalid("the API server does not serve this resource at this version"), err)
	case apierrors.IsTooManyRequests(err):
		var retryAfter time.Duration
		if seconds, ok := apierrors.SuggestsClientDelay(err); ok {
			retryAfter = time.Duration(seconds) * time.Second
		}
		return withCause(gateway.UpstreamUnavailable("the API server is overloaded", retryAfter), err)
	case status.Status().Code >= 500 || apierrors.IsServerTimeout(err) || apierrors.IsTimeout(err):
		return withCause(gateway.UpstreamUnavailable("the API server is unavailable", 0), err)
	}
	return nil
}

// unavailable reports a failure to get an answer: the API server could not be reached, went away
// mid-request, or could not be asked in time. A certificate the client will not trust is not one of
// those. It is a configuration error that no retry will fix, so it stays an INTERNAL.
func unavailable(err error) bool {
	var certInvalid x509.CertificateInvalidError
	var unknownAuthority x509.UnknownAuthorityError
	var hostname x509.HostnameError
	var verification *tls.CertificateVerificationError
	if errors.As(err, &certInvalid) || errors.As(err, &unknownAuthority) || errors.As(err, &hostname) || errors.As(err, &verification) {
		return false
	}
	// client-go's rate limiter gives up at once when a request's turn would come after its deadline, with
	// an error that has no type to match.
	if strings.Contains(err.Error(), "would exceed context deadline") {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) || utilnet.IsConnectionRefused(err) || utilnet.IsConnectionReset(err) || utilnet.IsProbableEOF(err)
}

func withCause(se *gateway.StreamError, cause error) *gateway.StreamError {
	se.Cause = cause
	return se
}
