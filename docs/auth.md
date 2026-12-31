# Authentication and authorization

The host owns sessions, Kubernetes credentials and authorization policy. The gateway enforces the
host's scope and projection decisions. How Kubernetes checks a caller depends on the backend:

| Backend | Kubernetes identity | Host responsibility |
|---|---|---|
| Per-user | The caller's token or an impersonated user | Resolve the caller, authorize the scope and supply their client. To notice lost access on an open stream, add `kube.SelfSubjectAccessReviewAuthorizer` as [`WhileOpen`](#checking-a-per-user-stream-while-it-is-open). |
| Shared | One service identity | Authorize every subscriber before serving cached objects; use `kube.SubjectAccessReviewAuthorizer` for Kubernetes RBAC decisions. |

Prefer a per-user backend: Kubernetes RBAC is then the boundary by construction. This page explains what
each part guarantees; to choose the parts you need and wire them, start with
[adopting](adopting.md#which-optional-parts-do-you-need). Watch sharing is an efficiency choice; it never grants a subscriber
the service identity's access. Full/spec Secret redaction also does not replace scope authorization.

These settings describe the current gateway. The native connector reads through a host proxy behind
the same session boundary; the proxy, not the browser, holds Kubernetes credentials and authorizes
each collection. Native retains original authorized resources; gateway SSE delivers
projected views. Neither source may bypass refusal or extend session lifetime. The native connector
must stop on terminal authentication failure, with a new connection after access is restored. Native
writes go through the same proxy as the signed-in person; the proxy validates each PATCH with
`ValidateNativeMergePatch` and keeps its own write authorization, and Kubernetes RBAC still applies.
See [native editing](saving.md#native-editing-through-a-host-proxy).

## Browser sessions

Use a same-origin session cookie. The host handles OIDC with its identity provider, keeps the tokens
server-side and issues a secure session cookie. `connectResourceStream` sends that cookie over fetch;
native `EventSource` can use the same route.

```mermaid
sequenceDiagram
    participant B as Browser
    participant S as Your Go application
    participant D as OIDC provider
    participant K as Kubernetes API
    B->>S: Sign in
    S-->>B: Redirect to identity provider
    B->>D: Authenticate
    D-->>B: Redirect to host callback with code
    B->>S: Callback with code
    S->>D: Exchange code
    D-->>S: Tokens
    S-->>B: Secure, HttpOnly, SameSite session cookie
    B->>S: Open stream with session cookie
    S->>S: Resolve principal and authorize scope
    S->>K: Open watch using caller's client
    K-->>S: Watch events or access refusal
    S-->>B: Projected SSE stream or terminal error
```

A token-bearing client uses `connectResourceStream` with explicit headers, because native
`EventSource` cannot send an `Authorization` header. The host must then enforce trusted HTTPS
endpoints and redirect handling; see [adoption](adopting.md#3-connect-the-browser).

## Host seams

- `Principal` resolves the request to an opaque application identity. Return a `*StreamError` to
  choose the refusal (`UNAUTHENTICATED`, `UPSTREAM_UNAVAILABLE`); any other error is sent as
  `UNAUTHENTICATED` without its text.
- `Authorizer` denies unauthorized scopes before a watch opens and on every later check.
- `WhileOpen`, optional, is a second `Authorizer` that only [timed and requested checks](#checking-a-per-user-stream-while-it-is-open) ask.
- `Clients` supplies the backend for that identity and target. Build it with
  `kube.NewBackendForConfig`, which refuses redirects: client-go would otherwise carry the caller's
  token to wherever a redirect points. A dynamic client for `kube.NewBackend` must be built on
  `kube.HTTPClientFor(cfg)` for the same reason.
- `Scopes` allowlists targets and resources, or with `AnyResource` leaves resource admission to the
  API server's RBAC for a backend that acts as the caller. A browser cannot supply an API-server URL.

A per-user backend can use the user's bearer token or Kubernetes impersonation; impersonation needs
host credentials with impersonation rights. A projection does not grant permission to read or write a
resource: redaction restricts disclosure to a caller who is already authorized.

## Session validity and timed checks

The gateway rechecks authorization and projection policy on every snapshot cycle, and calls `Clients`
again so the host can supply refreshed credentials. Checks use the principal captured when the stream
opened, so resolve current session and account validity inside the `Authorizer`. End the request when
the session or token expires: the [shared-host example](../gateway/kube/examples/sharedstream/handler.go)
puts the earlier of the two on the request context as a deadline.

A quiet stream may go a long time without a new cycle. To bound how long a revoked caller keeps it,
recheck on a timer:

```go
options.ReauthorizationInterval = 30 * time.Second // how often each subscriber is rechecked
options.ReauthorizationTimeout = 5 * time.Second   // budget for each periodic check's callbacks
options.WriteTimeout = 10 * time.Second            // required over HTTP with timed checks
```

Each subscriber is checked on its own timer. Denial, timeout, policy failure or a changed projection
ends only that stream. A check that runs out of time ends it with a non-terminal `UPSTREAM_UNAVAILABLE`, so
the client reconnects later. So does a review from `gateway/kube` that cannot reach the API server. An
`Authorizer` of your own must return `gateway.UpstreamUnavailable` when it cannot reach what it asks; an
error that is not a `*gateway.StreamError` becomes a terminal `INTERNAL`. Zero interval keeps cycle-only
checks; zero timeout uses 10 seconds. Timed checks do not call `Clients`.

A timed check shares the subscriber's delivery gate: while it runs, that subscriber receives no
objects, and it waits for the delivery in progress. A write to a browser that has stopped reading
blocks once the buffers fill, so HTTP serving requires a positive `WriteTimeout` with timed checks.
`Handler` panics at construction without one, and `ServeStream` panics before writing. Test that your
mounted middleware supports flushing and write deadlines with the
[capability-check recipe](../gateway/kube/examples/sharedstream/README.md#middleware-capability-test).
`Stream` allows timed checks with any sink; the host bounds that sink's I/O and honors cancellation.

### Checking a per-user stream while it is open

Kubernetes authorizes a watch when it starts, and not again while it stays open. For a backend that acts as the
caller, that makes a review before opening redundant, and a review afterwards necessary. `WhileOpen` is
asked by timed and requested checks only, after `Authorizer`:

```go
options.Authorizer = gateway.AllowAll{} // or your own rules: these run at every check
options.WhileOpen = kube.SelfSubjectAccessReviewAuthorizer(
    func(ctx context.Context, target string, p gateway.Principal) (authorizationv1.SelfSubjectAccessReviewsGetter, error) {
        return reviewClientFor(ctx, target, p) // the same API server and credential as Clients
    })
```

It asks with the caller's own credential, so it needs no service account. Each check is one
SelfSubjectAccessReview for `watch`, with the scope's name and label selector as the watch sent them:

| Kubernetes answers | The stream ends with |
|---|---|
| Allowed | It stays open |
| Not allowed | Terminal `FORBIDDEN` |
| Not allowed, with an evaluation error; or no answer | `UPSTREAM_UNAVAILABLE`; the client reconnects later |
| 401 | Terminal `UNAUTHENTICATED`: the credential ended |
| 403 for the review itself | Terminal `INTERNAL`; `Diagnostics` names `system:basic-user`, the role that normally allows it |

A caller who loses `watch` but keeps `list` loses the stream at the next check, because Kubernetes would not let
them open it again. Nothing is cached; a host that reuses answers must key them on the credential, not
the username, because a new token can carry other groups.

`WhileOpen` only adds a check. Do not move the review of a [shared watch](#shared-watch-authorization) there:
a new subscriber reads the cache, so it must be authorized before opening. `Handler` and
`ServeStream` panic when `WhileOpen` is set without an interval or `Rechecks`, because it would never run.

### Checking at once when access changes

A host that learns of a change itself, from a watch on its own membership objects for example, need not
wait for the timer. Give the configuration a `Rechecks` and ask it:

```go
rechecks := new(gateway.Rechecks) // may be shared by several handlers
options.Rechecks = rechecks

// When a person's access may have changed, once your Authorizer can see it:
rechecks.Request(func(p gateway.Principal) bool { return p.(*User).ID == changedID })
```

`Request` returns at once with the number of streams it matched. Each of them then runs the timed check
described above, so your `Authorizer` still decides: a denied browser receives a terminal `FORBIDDEN`
and does not reconnect, where cancelling its request would look like a dropped connection. A request
made while a stream is opening or being checked leads to another check. It works with or without an
interval, and over HTTP needs a positive `WriteTimeout` in either case.

Update or [invalidate](#reusing-decisions) any decision cache before calling `Request`; a check that reads
the old answer keeps the stream. A request reaches only this process's streams, and only if your host noticed the
change, so keep an interval as the backstop. It can be longer than one that is the only bound.

### What checks cost

Each check costs the host's authorizer a call. A per-user stream with `WhileOpen` costs one review per timed
or requested check, and none for opening. With `SubjectAccessReviewAuthorizer`, 200 subscribers
on a 30-second interval add about 13 reviews per second (list and watch each), plus opening and
cycle checks. Choose the interval for both your revocation budget and API-server capacity.

A [requested check](#checking-at-once-when-access-changes) costs the same per stream, but all matching
streams check at about the same moment: `Request(nil)` with those 200 subscribers is a burst of up to 400
reviews. Select the principals a change can affect when each check calls the API server.
[Reusing decisions](#reusing-decisions) helps only where streams ask the identical question. When your
`Authorizer` answers from memory, `Request(nil)` is the simpler choice, and misses nobody.

### Revocation budget

The time from withdrawing access until a stream stops delivering is made of these parts:

| Part | Bounded by | What it covers |
|---|---|---|
| Decision freshness | the host | Until the authorizer can see the change: session stores, group sync, any decision cache. |
| Timer | `ReauthorizationInterval` | Up to one interval until that subscriber's next check; skipped when the host calls `Rechecks.Request`. |
| Gate wait | not bounded as a whole | Waits for current delivery; `WriteTimeout` bounds individual HTTP writes, not total gate waiting. |
| Check | `ReauthorizationTimeout` | Starts once the check holds the gate; covers the `Authorizer`, `WhileOpen` and projection policy together. |
| Termination | `WriteTimeout`, then the host | The refusal is written as the terminal frame; the request then returns and releases its subscription. |

Measure the total revocation latency for your deployment under its intended load.

Revocation ends three things at different times. New object delivery stops when a denying check holds
the gate. The request returns once the terminal frame is written or fails. The browser sees the
refusal only if the transport delivers it; a reader that stopped reading may never see it. Bytes
already written to the socket or buffered by a proxy cannot be recalled.

`ReauthorizationTimeout` covers timed and requested checks only. Opening and snapshot-cycle checks run
under the request's context, so give host callbacks their own deadlines, but not a short deadline on the
whole healthy stream.

## Shared-watch authorization

[`SharedBackend`](../gateway/shared.go) opens one upstream watch per scope as one service identity.
The host's `Authorizer` is then the only check between a subscriber and the cached objects, which is
why sharing is opt-in. Authorize every subscriber with `kube.SubjectAccessReviewAuthorizer`, so
Kubernetes still decides whether that caller may list and watch the scope. Run your own scope and
session rules first, on every check: a review answers for Kubernetes, not for your application.

Use one `SharedBackend` and one review client per upstream API server, resolved together once per
stream, so that a review never approves a watch on another server. Subscribers are matched by scope
alone, so one `SharedBackend` over several API servers can serve one caller another's objects. See
[several API servers](adopting.md#several-api-servers).

An explicit `Denied` wins over `Allowed`. A review that is not allowed and reports an evaluation error is
a failed check, not a denial, even when it also says `Denied`: a webhook that timed out can answer both. The
stream ends with a non-terminal `UPSTREAM_UNAVAILABLE`, the error's text goes to `Diagnostics` only, and
`CachedAuthorizer` does not reuse the answer.

The service account needs `create` on `subjectaccessreviews` (`system:auth-delegator`), not impersonation rights.
These are SubjectAccessReview requests, not SelfSubjectAccessReview requests. Opening, cycle and timed
checks use the same authorizer.

When Kubernetes refuses the service account itself, subscribers receive a terminal `INTERNAL` that does
not name it: the refusal is not about their access. `Diagnostics` receives the original.

### What the SubjectAccessReview asks

For each check the adapter sends one review per verb, `list` then `watch`, and stops at the first
refusal or failure:

| Field | Value |
|---|---|
| `user`, `groups`, `uid`, `extra` | The `kube.Subject` returned by the host's `SubjectFor`, unchanged. |
| `resourceAttributes.verb` | `list`, then `watch`. |
| `resourceAttributes.group`, `.version`, `.resource` | Copied from the scope. |
| `resourceAttributes.namespace`, `.name` | Copied from the scope. |

Selectors are omitted from the authorization request: the label selector, any field selector, and
the subresource are not sent, so a selector does not narrow the question. The scope's target and the
stream's projection are not review attributes; the clientset given to the adapter decides which API
server receives the review. This describes the adapter's request, not how every Kubernetes authorizer
evaluates it.

Changing these inputs is a compatibility change for hosts that cache decisions, and is announced in the
release notes.

### Reusing decisions

`kube.NewCachedAuthorizer` asks the same reviews and reuses each decision, allowed or denied, for a TTL
(10 seconds by default). [Adopting](adopting.md#reuse-access-decisions) shows when it helps and how to
wire it. What it guarantees:

- A decision is reused only for the identical subject and request, by one instance, which serves one
  API server. An error is never reused.
- `SubjectFor` still runs on every check, so resolve session validity there.
- The TTL is decision freshness in the [revocation budget](#revocation-budget): it can delay a
  revocation by up to that long. A review still running is shared whatever its age, for up to its 10
  second limit, so a shorter TTL does not bound the delay below that.
- After `Invalidate` returns, no later check uses an answer whose review began before it. Make the
  change visible to Kubernetes, call `Invalidate`, then `Rechecks.Request`, in that order.
- A TTL no longer than `ReauthorizationInterval` does not save a single stream's own timed checks.
- `OnDecision` reports each decision without its subject or scope, to
  [measure what a TTL saves](operations.md#counting-what-streams-cost-the-api-server).

A host with a cache of its own must key on the complete subject (user, groups, UID and extra) and the
complete request, including the verb; keep API servers and targets apart; and never let a reused review
skip its own checks of session validity or projection policy.

The [shared ConfigMap host](../gateway/kube/examples/sharedstream/README.md) is a tested composition
of participant identity resolution, service-account reviews, session expiry and bounded HTTP
delivery. Its identity helper is an example, not a library API.

## Save boundary

The host owns writes, CSRF protection, audit and write authorization. See [saving](saving.md).
