# Proposal 0011: Answering the krm-foyer wishlist

**Status: steps 1, 3 and 4 of the [delivery plan](#delivery) are implemented; 2 and 5 are proposed.** Answers asks 14 to 22 of the
[krm-foyer wishlist](https://github.com/ConfigButler/krm-foyer/pull/60) (`26ddf3f`), checked on
2026-12-25 against krm-stream 0.11.0 (`b653c16`) by reading the source, and by running it where noted.

## Decision

Accept all nine asks. Four get a different shape from the one suggested, so that they serve any host
and leave less to get wrong. Add two fixes the wishlist does not mention. Defer one part of ask 19.

| Ask | Verdict | Change |
|---|---|---|
| 14 Failed review is not a denial | Accept, stricter | Any review that is not allowed and has an evaluation error is a failure, `denied` or not |
| 15 Drafts survive a page load | Accept, other format | Export the edits and conflicts, not two copies of the object |
| 16 Per-user authorizer | Accept | `kube.SelfSubjectAccessReviewAuthorizer`, asking about `watch` only |
| 17 Why an authorizer is asked | Accept, other shape | A second authorizer for open streams, instead of a reason or a skip flag |
| 18 Observe watches and decisions | Accept | `gateway.ObserveBackend`, and an observer option on `CachedAuthorizer` |
| 19 Targets by rule | Accept; pairing deferred | `ScopePolicy.AllowTarget` |
| 20 Who refused | Accept | `Diagnostic.Source`, set from the callback that returned the error |
| 21 Field selector in native URL | Accept | `fieldSelector` and an escaping helper |
| 22 Small things | Accept | `ValidTarget` in Go and TypeScript; two paragraphs in the operations guide |
| New A | Add | A review the caller stopped waiting for is retryable, not a terminal `INTERNAL` |
| New B | Add | A refusal of the shared identity is not reported as the subscriber's |

No wire change is needed: `spec/v1.md` and the event vocabulary stay as they are. The core stays free of
client-go, the client free of dependencies, and credentials, sessions and storage stay with the host.

## Fixes

### Ask 14: a review that failed

Reproduced: the evaluation error reaches the browser in a terminal `FORBIDDEN`, and
`CachedAuthorizer` reuses it.

The wishlist wants an explicit `denied` to stay a denial whatever else is set. That would leave part
of the bug. A webhook configured with `failurePolicy: Deny` that times out answers `denied: true`
*and* an evaluation error, and for a real request the API server checks the error before it refuses, so it
answers [500, not 403](https://github.com/kubernetes/kubernetes/blob/v1.36.0/staging/src/k8s.io/apiserver/pkg/endpoints/filters/authorization.go).
Follow the API server:

| Review status | Result |
|---|---|
| Allowed, and not denied | Allow, with or without an evaluation error |
| Otherwise, with an evaluation error | `UPSTREAM_UNAVAILABLE`, not terminal, never cached; the text goes in `Cause` only |
| Otherwise | `FORBIDDEN`, terminal, with the authorizer's reason |

It fails closed in every row. RBAC reports a dangling role reference as a reason, not an evaluation
error, so an ordinary RBAC denial does not become retryable.

### New A: a check that ran out of time

Reproduced: when `ReauthorizationTimeout` ends before a review does, `CachedAuthorizer` returns the
bare context error, and the stream ends with a terminal `INTERNAL`. An API server that is slow for a
moment therefore ends streams for good. krm-foyer's own cache corrects this, so it could not move to
`CachedAuthorizer` with asks 14 and 18 alone.

Fix it in the core, for every authorizer: a timed or requested check that reaches its deadline ends the stream with
`UPSTREAM_UNAVAILABLE`, not terminal. A cancelled request still ends quietly.

An authorizer that does answer, however late, is taken at its word. `gateway/kube` also covers client-go's
rate limiter, which refuses at once, with an untyped error, when a review's turn would come after its deadline.

This changes deliberate behavior: `TestTimedAuthorizationTimeoutFailsClosed` expected a terminal
`INTERNAL`. The stream still ends, and nothing more is delivered; only the client's permission to come back changes.

### New B: the shared identity is refused

Reproduced: when Kubernetes refuses the *shared* identity, every authorized subscriber receives
`FORBIDDEN` with `User "system:serviceaccount:…" cannot watch resource`. That blames the wrong
party and names the service account. krm-foyer wraps its backend to prevent it; other shared hosts have the problem.

`SharedBackend` turns an upstream `FORBIDDEN` or `UNAUTHENTICATED`, at opening or on an open watch, into a
terminal `INTERNAL` with a fixed message, and keeps the original as `Cause`.

## Go additions

### Asks 16 and 17: checking a per-user stream while it is open

```go
gateway.StreamConfig{
    Authorizer: gateway.AllowAll{}, // each watch opens as the caller, so Kubernetes decides
    WhileOpen:  kube.SelfSubjectAccessReviewAuthorizer(reviewsFor),
    Clients:    clientsForUser,
    ReauthorizationInterval: 30 * time.Second,
    WriteTimeout:            10 * time.Second,
}
```

**`WhileOpen`** is an optional second `Authorizer`. Timed and requested checks ask `Authorizer` and
then `WhileOpen`; openings and new snapshots ask `Authorizer` only. Compared with the two suggested shapes:

- A flag saying "the upstream decides at opening" skips a check, and with a `SharedBackend` that opens
  the cache to everyone. `WhileOpen` can only add a check.
- A reason in the context makes every authorizer responsible for reading it correctly.
- Not checking at opening still has to be written as `AllowAll{}`, which stands out in review.

`Handler` panics, and `ServeStream` refuses, when `WhileOpen` is set without an interval or `Rechecks`, since it would never run.

A recheck requested between two snapshots stays pending when `WhileOpen` is set, because the check that
begins the next snapshot does not ask it.

**`SelfSubjectAccessReviewAuthorizer`** takes a function that returns a
`SelfSubjectAccessReviewsGetter`: narrower than a clientset, and cheaper to build per user. The function
receives the context, target and principal, as `ClientFor` does: with several targets, the principal alone does
not say which API server the open watch is on.

- It asks about `watch` only: opening a watch always needs that verb. Asking about `list` too would
  end streams of users who may watch but not list, and costs a second request.
- It sends the label selector, and `metadata.name` as a field selector for a named scope.
- 401 is `UNAUTHENTICATED`. A 403 for the review itself is a terminal `INTERNAL` whose cause names
  `system:basic-user`. Evaluation errors follow the table above.
- It caches nothing. Its documentation says that a host that reuses answers must key them on the
  credential, not the username.

krm-foyer keeps a stream while its user may `list` *or* `watch`. With this change, losing `watch` alone
ends it at the next check, where today it ends at the next new snapshot.

### Ask 18: observing the cost

- `gateway.ObserveBackend(backend, observer)` reports `upstream_watch_opened` once a watch opens and
  `upstream_watch_closed` once when it is stopped. It works for any backend. Wrap the one inside a
  `SharedBackend` to count real upstream watches; use one observer per identity to tell them apart.
- `NewCachedAuthorizer` takes `CachedAuthorizerOptions{TTL, OnDecision}` in place of its `ttl`
  argument. `OnDecision` receives the outcome (allowed, denied or failed), whether it was reused,
  and how long the review took. It receives no subject and no scope. A review is reported even when the
  check that asked has left. This is a breaking signature change.

This reverses the deferral of metric APIs in [proposal 0007](0007-shared-stream-host-integration.md):
a host has now shown that wrapping cannot see how often the cache asks.

### Asks 19, 20 and 22: smaller host seams

- **`ScopePolicy.AllowTarget func(string) bool`**, an alternative to `Targets`. Setting both panics in
  `Handler` and admits nothing in `Validate`; setting neither still denies everything.
- **`gateway.ValidTarget(string) bool`** and `validTarget` in the client, tested against one shared
  fixture. Not `ValidName`: Kubernetes object names such as `system:node` do not follow this rule.
- **`Diagnostic.Source`** says which part produced the error: `principal`, `authorizer`, `projection`,
  `clients`, `upstream` or `gateway`. The gateway knows this from the callback that returned the error, so
  nothing is inferred from codes.

**Deferred:** a type that pairs a `SharedBackend` with its authorizer per target. The
[recipe](../adopting.md#several-api-servers) covers it, and krm-foyer does not need it yet.
Reconsider when a host shares watches over several API servers.

## Client additions

### Ask 15: drafts that survive a page load

```ts
sessionStorage.setItem(key, JSON.stringify(store.exportDrafts())); // before leaving
// after the first `synced` on the new page:
const leftover = store.restoreDrafts(JSON.parse(sessionStorage.getItem(key) ?? "[]"));
```

**Exporting the base and the draft is not enough.** The store's base moves with every event, so for a
field already in conflict it equals the server's value. Reproduced: a restore from that base turns one
conflict into none, and the next Save overwrites the other person's change. Conflicts must be exported too.

An exported draft therefore holds the object's identity, its `changes()` (path, old value, new value), its
`conflicts()`, and the paths left out. That is also less to put in `sessionStorage` than two copies
of every editable region.

`restoreDrafts` runs the existing three-way merge, with the old value as base, the new one as the
draft and the current object as the server's side:

- Unchanged on the server: the edit is back. Changed: a conflict. Already equal: nothing is dirty.
- A conflict unresolved at export is still a conflict, unless the server now has the local value.
- It returns what it could not place, for the page to offer as copy-out: the object is gone or was made
  again under a new UID, the path is now read-only or no longer fits the object's shape, or the person
  has already edited it here.
- It throws while a snapshot is incomplete, because missing objects may still arrive, and on malformed input.

`data` and `stringData` of a core `Secret` are never exported, and are listed as left out so a page can
say so. The store cannot recognise sensitive fields of other kinds. Where drafts are kept, for how long and
whose they are remain the host's decisions: key them by user and scope, and remove them after restoring.

### Ask 21: field selectors on native URLs

`nativeCollectionURL` accepts `fieldSelector`, joined to `name` with a comma. `escapeFieldValue` escapes
`\`, `,` and `=` as Kubernetes does, and is applied to `name` too. Gateway scopes do not
gain a field selector.

## Operations guide

- When the host cancels a request, `Handler` returns and the response ends as a complete one. A host that
  must mark it as cut short panics with `http.ErrAbortHandler` afterwards.
- client-go's rate limiter skips watches, so `QPS` does not bound how fast they open. Limit in the transport for
  one budget over everything an identity sends.

## Delivery

Separate pull requests, each from `main`; 3 and 4 share one:

| Order | Contents | Release | Tests that decide it |
|---|---|---|---|
| 1 | Ask 14, new A and B, operations guide | Patch | Every row of the review table, cached and not; the error text never on the wire; a slow review is retryable; the shared refusal at opening and while open |
| 2 | Ask 15 | Minor | Restore against an unchanged, changed, converged, deleted and recreated object; an unresolved conflict; keyed lists; Secrets; a browser test across a real page load |
| 3 | Asks 16 and 17 | Minor | Review counts at opening, new snapshot, tick and request; a grant revoked against a real API server |
| 4 | Ask 18 | Minor, breaking | Opens and closes balance through failure, cancellation and sharing; reused and asked decisions are distinguished |
| 5 | Asks 19, 20, 21 and 22 | Minor | Shared target fixture; one case per diagnostic source; selector escaping against `fields.EscapeValue` |

Orders 2 to 5 do not depend on each other. Order 1 goes first because shared streams have the bug today.

**Done when** krm-foyer builds against the result and removes its shared decision cache, `watching`
flag, watch-counting wrappers, `ownRefusal`, per-request target list, refusal inference and its copies of the
name rule. Its own `internal/recheck` stays for `/k8s` answers, which krm-stream does not serve.

## Question for krm-foyer

Is ending a per-user stream when `watch` is lost but `list` remains acceptable? It is implemented that way.

**Decided:** edited Secret values are never kept across a page load. `restoreDrafts` reports them as left out.
