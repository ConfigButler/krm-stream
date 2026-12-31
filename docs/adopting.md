# Adopting krm-stream

Start with a live resource view, then add editing only where the page needs it. This guide wires the
currently supported gateway stream into an existing Go application. The library owns stream recovery
and browser reconciliation; your application owns identity, authorization policy, credentials and writes.

Choose scope, projection and sharing separately using [watching resources](why-a-gateway.md).
Choose the source for the guarantees the page needs: native access retains original resources through
an existing host proxy; the gateway adds projected views, redaction, suppression and optional sharing,
delivered over SSE. Both connectors share one fetch-based frontend lifecycle.

For native access, a host that already proxies Kubernetes needs no gateway: point
`connectNativeWatch` at a collection behind that proxy, as in the [README](../README.md#watch-native-resources-through-a-host-proxy)
and the [native viewer example](../examples/native-viewer/README.md). A reconnect resumes the watch,
and only an expired history lists again; to edit through the same proxy, see [native editing](saving.md#native-editing-through-a-host-proxy).
The steps below wire the gateway source.

## 1. Mount the stream endpoint

Each browser stream acts as its caller: the backend is built from that user's credential, so
Kubernetes RBAC stays the boundary. The session cookie identifies the caller, and the request ends
when the session does.

```go
import (
    "context"
    "log/slog"
    "net/http"
    "time"

    "k8s.io/client-go/rest"

    "github.com/ConfigButler/krm-stream/gateway"
    "github.com/ConfigButler/krm-stream/gateway/kube"
)

func mount(mux *http.ServeMux, restConfigFor func(*User) *rest.Config) {
    stream := gateway.Handler(gateway.Options{
        // Your session cookie -> your application user. krm-stream never sees a token.
        Principal: func(r *http.Request) (gateway.Principal, error) {
            return userFromSession(r)
        },
        Scopes: gateway.ScopePolicy{
            Targets: []string{"production"},
            Resources: []gateway.GroupResource{
                {Group: "", Resource: "configmaps", Scope: gateway.ResourceScopeNamespaced},
                {Group: "apps", Resource: "deployments", Scope: gateway.ResourceScopeNamespaced},
            },
        },
        // Settings a stream needs however it is served; a Gateway embeds the same StreamConfig.
        StreamConfig: gateway.StreamConfig{
            // Deny before opening a watch; rechecked on every snapshot cycle.
            Authorizer: gateway.AuthorizerFunc(func(ctx context.Context, p gateway.Principal, s gateway.Scope) error {
                user := p.(*User)
                if s.Target != user.Target || s.Namespace != user.Namespace {
                    return gateway.Forbidden("scope is not available to this user")
                }
                return nil
            }),
            // A backend acting as this user.
            Clients: func(_ context.Context, _ string, p gateway.Principal) (gateway.Backend, error) {
                return kube.NewBackendForConfig(restConfigFor(p.(*User)))
            },
            // One view for everyone. Nil means the same; a ProjectionPolicy can choose per caller.
            Projections:  gateway.StaticProjection(gateway.ProjectionFull),
            WriteTimeout: 10 * time.Second, // bound each write to a browser that stops reading
            Diagnostics: func(d gateway.Diagnostic) {
                slog.Warn("stream error", "code", d.Code, "resource", d.Scope.Resource, "err", redact(d.Err))
            },
        },
    })
    mux.Handle("/resource-stream/v1", endWithSession(stream))
}

// endWithSession ends a stream when the caller's session expires.
func endWithSession(next http.Handler) http.Handler {
    return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        if expiry, ok := sessionExpiry(r); ok {
            ctx, cancel := context.WithDeadline(r.Context(), expiry)
            defer cancel()
            r = r.WithContext(ctx)
        }
        next.ServeHTTP(w, r)
    })
}
```

`WriteTimeout` needs a response writer that supports flushing and write deadlines. Check your mounted
middleware with the
[capability test](../gateway/kube/examples/sharedstream/README.md#middleware-capability-test);
an unsupported writer aborts the request before streaming. The
[shared-host example](../gateway/kube/examples/sharedstream/handler.go) shows a complete session
resolver that uses the earlier of session and token expiry.

## 2. Declare scopes precisely

An empty namespace has two Kubernetes meanings: a cluster-scoped resource, or every namespace of a
namespaced resource. `ScopePolicy` makes the host choose explicitly.

| Resource kind | `GroupResource` | Caller namespace | Result |
|---|---|---|---|
| one namespace of ConfigMaps | `Scope: ResourceScopeNamespaced` | `app` | watches only `app` |
| all namespaces of ConfigMaps | `Scope: ResourceScopeNamespaced, AllowAllNamespaces: true` | empty | watches all namespaces |
| Namespaces | `Scope: ResourceScopeCluster` | empty | watches cluster-scoped objects |
| Namespaces with `namespace=app` | `Scope: ResourceScopeCluster` | `app` | refused |

Keep all-namespaces access rare: it changes the size, disclosure risk and operating cost of a stream.
Use the `Authorizer` to pin a user to a namespace or target before any watch opens.

## 3. Connect the browser

```ts
import {
  LiveResourceStore,
  readOnlyPolicy,
  applyStreamEvent,
  connectResourceStream,
  resourceStreamURL,
} from "@configbutler/krm-stream";

const store = new LiveResourceStore(readOnlyPolicy); // list or viewer
const url = resourceStreamURL("/resource-stream/v1", {
  target: "production",
  version: "v1",
  resource: "configmaps",
  namespace: "app",
  projection: "krm-full/v1",
});

const stopRendering = store.subscribe(() => render(store));
const connection = connectResourceStream(url, event => applyStreamEvent(store, event));
renderConnection(connection.state.status);
const stopConnection = connection.subscribe(state => renderConnection(state.status));
connection.closed.catch(reportApplicationError); // host callback failures stop the stream

// On view disposal:
stopRendering();
stopConnection();
connection.close();
```

Fetch sends the same-origin session cookie, and the connection recovers on its own after network
failures and sequence gaps.

For an editor, choose `new LiveResourceStore()` with the default policy or a form-specific policy.
Render the draft, edit through the store methods and resolve conflicts explicitly; see the
[editor state model](client-state-model.md). Saving is the host's: see [saving](saving.md).
A quiet stream can still hold an older write version;
see [why a quiet stream can reject a save](saving.md#why-a-quiet-stream-can-still-reject-a-save).

## Which optional parts do you need?

Steps 1 to 3 are a complete setup: every stream reads as its own user, and Kubernetes decides what that
user may see. Add a part below only when its situation is yours.

| Your situation | Add |
|---|---|
| Access can be withdrawn while a page stays open | [A timer](#4-optional-end-streams-when-access-is-withdrawn) that checks open streams again |
| Your application knows the moment access changes | [A recheck on request](#check-at-once-when-you-know-access-changed), beside a slower timer |
| Many people watch the same resources, and the number of watches is a problem | [Shared watches](#5-optional-share-watches-with-kubernetes-backed-authorization) |
| You share watches, and people open the same view in several tabs | [Reused access decisions](#reuse-access-decisions) |
| You share watches, and serve more than one cluster, virtual cluster or workspace | [One set per API server](#several-api-servers) |

## 4. Optional: end streams when access is withdrawn

Every snapshot cycle checks authorization again, but a quiet stream can go a long time without one. A
timer bounds how long someone keeps a stream they may no longer read:

```go
options.ReauthorizationInterval = 30 * time.Second
options.ReauthorizationTimeout = 5 * time.Second
options.WriteTimeout = 10 * time.Second // required with these checks; Handler panics without it
```

Each check calls your `Authorizer` with the principal captured when the stream opened, so check there
that the session is still valid. Someone who is refused gets a terminal error, and the page does not
reconnect.

To also notice that *Kubernetes* no longer allows the watch, ask it with the user's own credential. It decides
by itself when a watch opens, so this runs only while a stream is open:

```go
options.WhileOpen = kube.SelfSubjectAccessReviewAuthorizer(
    func(_ context.Context, _ string, p gateway.Principal) (authorizationv1.SelfSubjectAccessReviewsGetter, error) {
        cfg := restConfigFor(p.(*User)) // as in Clients
        httpClient, err := kube.HTTPClientFor(cfg) // refuses redirects, which could take the token elsewhere
        if err != nil {
            return nil, err
        }
        return authorizationv1.NewForConfigAndClient(cfg, httpClient)
    })
```

`authorizationv1` is `k8s.io/client-go/kubernetes/typed/authorization/v1`. This is for streams that read as
their own user; [shared watches](#5-optional-share-watches-with-kubernetes-backed-authorization) need their
review before opening. [Authorization](auth.md#checking-a-per-user-stream-while-it-is-open) lists what each answer does.

### Check at once when you know access changed

If your application removes the member or suspends the account itself, it need not wait for the timer:

```go
rechecks := new(gateway.Rechecks)
options.Rechecks = rechecks

// After the change is saved, and your Authorizer can see it:
rechecks.Request(func(p gateway.Principal) bool { return p.(*User).ID == changedID })
```

Keep a timer as the backstop; it can now be slower. A request reaches only the streams of the process
it is made in, and only the changes your application notices. See
[checking at once](auth.md#checking-at-once-when-access-changes) for the details and the
[revocation budget](auth.md#revocation-budget) for how long each part takes.

## 5. Optional: share watches, with Kubernetes-backed authorization

By default a hundred people on one view cost a hundred watches at the API server. `SharedBackend` opens
one per scope and serves everyone from it.

The price is that this one watch runs as a service identity of yours, so Kubernetes no longer checks
each reader by itself. `kube.SubjectAccessReviewAuthorizer` restores that: it asks Kubernetes whether
each person may list and watch the scope. Always use the two together, and keep your own rules from
step 1 in front: Kubernetes may allow a person more than your application does.

```go
// For one API server. Create both once, not per request.
shared := gateway.NewSharedBackend(serviceAccountBackend, gateway.SharedOptions{})

reviews := kube.SubjectAccessReviewAuthorizer(clientset, subjectFromUser)
options.Authorizer = gateway.AuthorizerFunc(func(ctx context.Context, p gateway.Principal, s gateway.Scope) error {
    if err := mayOpen(p.(*User), s); err != nil { // your own rules: target, namespace, valid session
        return err
    }
    return reviews.Authorize(ctx, p, s)
})
options.Clients = func(context.Context, string, gateway.Principal) (gateway.Backend, error) { return shared, nil }
```

The [shared ConfigMap host](../gateway/kube/examples/sharedstream/README.md) is a tested composition with
session expiry, timed checks and a write timeout. Read
[shared-watch authorization](auth.md#shared-watch-authorization) before going to production.

### Reuse access decisions

Each check sends two reviews to the API server. When one person has the same view open in several tabs,
those ask the same question again. `kube.NewCachedAuthorizer` takes the place of
`SubjectAccessReviewAuthorizer` and reuses each answer for a short time:

```go
reviews := kube.NewCachedAuthorizer(clientset, subjectFromUser, kube.CachedAuthorizerOptions{TTL: 10 * time.Second})
```

The rest of the example above stays the same, and your own rules still run on every check.

It does not help when everyone has one tab: different people and different resources are different
questions. To send fewer reviews there, use a slower timer with `Rechecks`. `OnDecision` in the same options
[shows how often an answer is reused](operations.md#counting-what-streams-cost-the-api-server).

With both, a change takes three steps, in this order:

```go
saveMembership(change)   // 1. Kubernetes can see the change
reviews.Invalidate()     // 2. forget the old answers
rechecks.Request(nil)    // 3. ask every open stream again; pass a function to select some
```

With [several API servers](#several-api-servers), invalidate the cache of each one affected. Requesting
before invalidating can check a stream against the old answer and leave it open.

### Several API servers

**Keep one `SharedBackend` and one review authorizer per API server.** A `SharedBackend` tells viewers apart
by scope alone: target, resource, namespace, name and selector. If two clusters both have a namespace
`app` and your target does not name the cluster, for example because it is always `""`, one
`SharedBackend` for both would show one cluster's objects to the other's users.

Resolve the caller's API server once, when the stream opens, and keep it on the principal, so that the
access review and the watch always use the same one:

```go
// Built once per upstream and kept: a new SharedBackend per request would share nothing.
type upstream struct {
    shared  *gateway.SharedBackend // over that API server's service identity
    reviews gateway.Authorizer     // a review authorizer with that API server's clientset
}

type caller struct {
    user     *User
    upstream *upstream
}

options.Principal = func(r *http.Request) (gateway.Principal, error) {
    user, err := userFromSession(r)
    if err != nil {
        return nil, err
    }
    // Your lookup. It returns gateway.Forbidden for a target this user may not use.
    up, err := upstreamFor(user, r.URL.Query().Get("target"))
    if err != nil {
        return nil, err
    }
    return &caller{user: user, upstream: up}, nil
}
options.Authorizer = gateway.AuthorizerFunc(func(ctx context.Context, p gateway.Principal, s gateway.Scope) error {
    c := p.(*caller)
    if err := mayOpen(c.user, s); err != nil { // your own rules, as above
        return err
    }
    current, err := upstreamFor(c.user, s.Target)
    if err != nil {
        return err
    }
    if current != c.upstream {
        return gateway.Forbidden("this view has moved; open it again")
    }
    return c.upstream.reviews.Authorize(ctx, p, s) // asks the server this stream reads from
})
options.Clients = func(_ context.Context, _ string, p gateway.Principal) (gateway.Backend, error) {
    return p.(*caller).upstream.shared, nil
}
```

The principal is now a `*caller`, so everything that receives it must expect one: `subjectFromUser`, and
a `Rechecks.Request` filter, which becomes `p.(*caller).user.ID == changedID`.

Do not look the upstream up separately in `Authorizer` and `Clients`. If a caller moves between two API
servers, a review on the new one could then approve a watch still reading from the old one. If callers
can move while streams are open, set `ReauthorizationInterval` so that quiet streams notice too. Test
with two upstreams that use the same namespace name.

Next: [saving](saving.md) for the host-owned write path and [operations](operations.md) for
monitoring and limits.

## Reference

### Errors and diagnostics

A `StreamError` you return keeps its `Message`; its `Cause` never reaches the wire. Any other error
reaches the browser as `INTERNAL` with the message `internal error`. `StreamConfig.Diagnostics` receives
the raw error with its principal and scope; log what your policy allows.

`Principal` may return `gateway.Unauthenticated` when signing in again will help, or
`gateway.UpstreamUnavailable` when your session store is down. Any other `Principal` error is sent as
`UNAUTHENTICATED` "not authenticated".

`ScopeFromQuery` and `ScopePolicy.Validate` return `error` whose concrete value is a `*StreamError`;
reach its code with `errors.As`.

### Delegating resource admission to Kubernetes

An endpoint that should expose whatever Kubernetes lets each user read, as a `/k8s` proxy does, can
replace the resource list with `AnyResource`:

```go
Scopes: gateway.ScopePolicy{
	Targets:     []string{""},
	AnyResource: true, // admission is left to the upstream's own authorization
},
```

Any resource the scope syntax accepts then passes, with or without a namespace, and the API server
decides. The target allowlist, `AllowLabelSelector`, the refusal of API-server addresses and the
`Authorizer` still apply.

`AnyResource` is safe only when `Clients` returns a backend built from the caller's own credential.
The library cannot check that: with a service account's client or a hidden `SharedBackend`, every
resource that identity can read is open to everyone your `Authorizer` admits. Prove the binding in
your own tests.

### Targets with a path prefix

A `rest.Config.Host` may include a path prefix, such as a kcp workspace URL
(`https://kcp.example/clusters/root:org:ws`); the dynamic client preserves it.
`kube.NewBackendForConfig(cfg)` includes the endpoint in upstream errors, which reach
`StreamConfig.Diagnostics` and never the browser. To use `kube.NewBackend(dynamicClient)` instead, build
the client on `kube.HTTPClientFor(cfg)` (`dynamic.NewForConfigAndClient(cfg, httpClient)`), which
refuses redirects so a user's token is not carried along.

### Bearer-token clients

`connectResourceStream(url, consume, { headers: { Authorization: ... } })` suits a non-browser
client or an intentionally token-bearing browser application; the same-origin cookie route is the
safer browser default. The connector delegates transport to fetch and enforces no credential policy,
so the host must require HTTPS for the resolved destination, including redirects, before supplying
credentials.

### Keyed lists for Deployment and CRD editing

A host may opt into OpenAPI-declared associative-list merging without exposing schemas to the browser:

```ts
const store = new LiveResourceStore(withOpenAPIKeyedLists(defaultPolicy, deploymentSchema));
```

`deploymentSchema` is the structural schema for that exact GroupVersionKind. Only lists marked
`x-kubernetes-list-type: map` with `x-kubernetes-list-map-keys` are merged by key; every other list
stays atomic.
