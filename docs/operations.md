# Operating krm-stream

Measure the watch path before enabling broader scopes or sharing: upstream watch count, downstream
bytes/events, snapshot size/time, subscriber authorization and browser notifications/renders.
Suppression reduces downstream work; sharing reduces duplicate upstream watches but retains
per-subscriber costs. See [watching resources](why-a-gateway.md) for those boundaries.

The gateway reports low-cardinality lifecycle signals through `Observer`, so hosts can count them
without inspecting resources:

```go
metrics := gateway.ObserverFunc(func(o gateway.Observation) {
    streamsTotal.WithLabelValues(string(o.Kind), string(o.Projection), string(o.EventType)).Inc()
})
```

Do not block in `Observe`; it runs on the stream or shared-watch goroutine. Never label a metric with
an object name, UID, principal, patch contents, scope value or error message.

Error text goes to `StreamConfig.Diagnostics` instead, because it can name internal addresses and URLs; the
browser receives only the protocol code and a message chosen for it. Redact before logging.

## Signals to alert on

| Signal | Meaning | First response |
|---|---|---|
| `http_transport_rejected` | bounded HTTP serving lacks required writer capabilities; no logical stream opened | test the mounted middleware and provide flush/deadline support; aborted requests may reconnect |
| `consumer_resync` rising | upstream continuity was lost or a shared subscriber fell behind | correlate with API-server errors, shared overflows, and deployments |
| `shared_overflow` | one subscriber exceeded `SharedOptions.QueueDepth` | increase only after checking browser stalls and event rate; resnapshot is intentional |
| `terminal_error` | logical-stream failure, observed before attempting its terminal frame; delivery can fail | alert by low-cardinality error code; browsers must not retry terminal errors |
| `retryable_error` rising | streams ending with a non-terminal error, usually `UPSTREAM_UNAVAILABLE` | check API-server health and priority-and-fairness rejections; browsers reconnect on their own backoff |
| `event_suppressed` ratio | the selected projection is removing unchanged-view churn | a sharp drop may mean callers selected `krm-full/v1` or a projection changed |
| stream count / snapshot duration | connection pressure or oversized scopes | narrow namespaces/selectors; avoid accidental all-namespaces watches |
| unorderable `resourceVersion` terminal errors | an unsupported or aggregated API does not meet strict ordering | use `OrderingLenient` only after accepting the reduced monotonicity guarantee |

## Troubleshooting upstream errors

`gateway/kube` maps API-server answers to protocol codes:

| API server | Browser receives |
|---|---|
| 403 | `FORBIDDEN`, with Kubernetes' message |
| 401 | `UNAUTHENTICATED` |
| 404 | `SCOPE_INVALID` |
| 429, 5xx, unreachable | `UPSTREAM_UNAVAILABLE`, with `Retry-After` as `retryAfterMs`; the connection closes and the client retries |

Two answers do not follow this table. A 401 or 403 for the identity behind a `SharedBackend` reaches
browsers as a terminal `INTERNAL`, because it is the gateway's access that was refused, not theirs. And a
SubjectAccessReview that fails to evaluate or runs out of time is `UPSTREAM_UNAVAILABLE`, not a denial.
`Diagnostics` receives the original error for both.

- **Streams stuck in `syncing` without errors.** client-go retries a 429 or 5xx that carries
  `Retry-After` up to ten times before the gateway sees it, and the browser waits with heartbeats
  meanwhile. Look at API-server load.
- **`retryable_error` from watches that end early.** A watch that ends before its snapshot completes,
  or within a second of it, is recovered once on the same connection; a second in a row closes the
  connection with `UPSTREAM_UNAVAILABLE`. Look for an upstream that ends every watch.
- **One shared scope slow to open.** It holds up only the streams waiting for that scope, and each
  ends with its request. A client-go watch has no response-header timeout of its own, so look at that
  scope's API server.
- **A shared scope refused with `retryAfterMs` while others work.** `SharedBackend` backs off a scope
  whose upstream will not open, so its subscribers' reconnects do not stampede.

## Runtime controls

| Control | Default | Use |
|---|---:|---|
| `StreamConfig.WriteTimeout` | 0 (no deadline) | set a positive per-operation write-plus-flush budget for bounded HTTP delivery; required with `ReauthorizationInterval` |
| `StreamConfig.ReauthorizationInterval` | 0 (cycle checks only) | recheck each subscriber on quiet streams; see the [revocation budget](auth.md#revocation-budget) |
| `StreamConfig.WhileOpen` | nil (none) | a second `Authorizer` for timed and requested checks only, for [per-user streams](auth.md#checking-a-per-user-stream-while-it-is-open); needs an interval or `Rechecks` |
| `StreamConfig.Rechecks` | nil (none) | let the host ask open streams to [check now](auth.md#checking-at-once-when-access-changes); also requires `WriteTimeout` |
| `StreamConfig.ReauthorizationTimeout` | 10 seconds | bound each timed or requested check's callbacks once it holds the delivery gate |
| `StreamConfig.HeartbeatInterval` | 20 seconds | set below the shortest proxy idle timeout |
| `gateway.SharedOptions.QueueDepth` | 256 live events | tune after measuring; it bounds memory per slow subscriber |
| `ScopePolicy.AllowLabelSelector` | false | enable only for an endpoint that deliberately supports caller narrowing |
| `GroupResource.AllowAllNamespaces` | false | make all-namespaces access an explicit reviewable policy decision |
| `StreamConfig.Ordering` | strict | keep strict on supported Kubernetes; use lenient only for known aggregated APIs |
| `StreamConfig.Diagnostics` | nil (discarded) | receive the raw error behind each error event; redact before logging |

The gateway sets no snapshot object or byte limit: what is safe depends on the product. Measure
snapshot size and duration per allowed scope before opening broad all-namespaces endpoints.

## Counting lifetimes

`stream_opened`/`stream_closed` count `Stream` entry/return, including authorization
failure, but exclude HTTP identity/scope refusals before entry. `shared_subscription_opened` and
`shared_subscription_closed` count active attachments, including warm-cache joins. Overflow, scope
death or leave ends an attachment once; repeated `Stop` does not count again. A resnapshot can
replace an attachment on one logical stream without another API watch.

Callbacks are synchronous and may run concurrently, including under shared locks. Return promptly;
do not panic or reenter the gateway. Update gauges synchronously rather than through a lossy exporter
queue. Opens precede matching closes, with no global order across lifetimes. Ignore unknown kinds.
See the tested [counter mapping](../gateway/kube/examples/sharedstream/metrics.go).

These gauges do not count HTTP requests still resolving identity.

## Counting what streams cost the API server

**Watches.** Wrap a backend in `gateway.ObserveBackend` to receive `upstream_watch_opened` once a watch opens
and `upstream_watch_closed` once it is stopped. An attempt that fails reports neither. Wrap the backend *inside*
a `SharedBackend`, to count real watches rather than subscribers, and use one observer per identity to tell
them apart. For streams that share the service's watches:

```go
shared := gateway.NewSharedBackend(gateway.ObserveBackend(serviceBackend, sharedWatches), gateway.SharedOptions{})
options.Clients = func(context.Context, string, gateway.Principal) (gateway.Backend, error) {
    return shared, nil
}
```

For streams that watch as the user:

```go
options.Clients = func(ctx context.Context, target string, p gateway.Principal) (gateway.Backend, error) {
    own, err := backendFor(ctx, target, p)
    if err != nil {
        return nil, err
    }
    return gateway.ObserveBackend(own, userWatches), nil
}
```

To compare with the API server's own count, read `apiserver_longrunning_requests` filtered to the resource
and `verb="WATCH"`, as the shared-host fixture does.

**Access decisions.** `kube.CachedAuthorizer` reports each decision to `OnDecision`: allowed, denied or failed,
whether it was reused, and how long Kubernetes took. It carries no subject and no scope, so the outcome and
whether it was reused are safe labels. Record the duration in a histogram, never as a label:

```go
reviews := kube.NewCachedAuthorizer(clientset, subjectFromUser, kube.CachedAuthorizerOptions{
    TTL: 10 * time.Second,
    OnDecision: func(d kube.Decision) {
        decisions.WithLabelValues(string(d.Outcome), strconv.FormatBool(d.Reused)).Inc()
        if !d.Reused {
            reviewSeconds.Observe(d.Took.Seconds())
        }
    },
})
```

Decisions that were not reused are what the API server was asked: two reviews each when allowed, one when
`list` is refused. If few are reused, a TTL is not saving much; if `failed` rises, look at API-server
health. Return promptly from it, and do not call the authorizer.

## Bounded HTTP delivery

Set `WriteTimeout` explicitly. It is required with timed reauthorization: `Handler` panics at
construction without it, and `ServeStream` panics before writing. Each header, event or heartbeat
write and its flush share one deadline, cleared after success, so a quiet stream outlives many
timeout periods. A failed write ends its stream. Flush success does not acknowledge browser receipt.

The library owns write deadlines while serving and clears them at exit; it cannot restore a host's
previous deadline. A whole-response `http.Server.WriteTimeout` is no substitute on a long-lived
stream. The bound covers I/O only, not backend opening, gate waiting, encoding or host callbacks. A
generic `Stream` sink is the host's to bound.

With a positive bound, an unsupported writer aborts before streaming and emits
`http_transport_rejected`. Test your mounted middleware with the
[capability-check recipe](../gateway/kube/examples/sharedstream/README.md#middleware-capability-test).
HTTP/1.1, TLS HTTP/2 (including two streams on one connection), and transparent and opaque wrappers
are tested; other middleware and proxy combinations need host tests.

When the host cancels a request's context, `Handler` returns and the response ends as a complete one. A
host that must mark it as cut short panics with `http.ErrAbortHandler` after `Handler` returns.

client-go's rate limiter skips watches, so `rest.Config.QPS` does not bound how fast they open. For one
budget over everything an identity sends, limit in the transport, with `rest.Config.Wrap`. The limiter does
hold back access reviews: when a review's turn would come after its deadline, the check ends as
`UPSTREAM_UNAVAILABLE`. Size `QPS` and `Burst` for your [recheck bursts](auth.md#what-checks-cost).

For authorization bursts and the limits of the 200-subscriber profile, see the
[shared-host capacity guide](../gateway/kube/examples/sharedstream/README.md#verification-and-capacity).

Upstream continuation, native browser watch recovery and save-progress evaluation are
[planned work](proposals/0006-stream-and-save-implementation-plan.md), not current runtime controls.
When measuring editing, distinguish stale-version 409s from field conflicts and include save latency
and successful saves during sustained controller churn, rather than only after it stops.
