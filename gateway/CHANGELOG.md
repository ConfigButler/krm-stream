# Changelog

## [0.12.0](https://github.com/ConfigButler/krm-stream/compare/gateway/v0.11.0...gateway/v0.12.0) (2026-12-31)


### ⚠ BREAKING CHANGES

* **gateway:** kube.NewCachedAuthorizer takes kube.CachedAuthorizerOptions instead of a TTL. Replace NewCachedAuthorizer(cs, subjectFor, ttl) with NewCachedAuthorizer(cs, subjectFor, kube.CachedAuthorizerOptions{TTL: ttl}).

### Features

* **gateway:** check per-user streams while open, and observe watches and decisions ([#92](https://github.com/ConfigButler/krm-stream/issues/92)) ([247ae9d](https://github.com/ConfigButler/krm-stream/commit/247ae9d7a3c269c058cf2e1141a7c575a194aad6))


### Bug Fixes

* **gateway:** do not report a failed access check as a denial ([#91](https://github.com/ConfigButler/krm-stream/issues/91)) ([a5ce144](https://github.com/ConfigButler/krm-stream/commit/a5ce144ce31439b3d1ab3e161133bfa08f5d7ba4))

## [0.11.0](https://github.com/ConfigButler/krm-stream/compare/gateway/v0.10.0...gateway/v0.11.0) (2026-12-23)


### Features

* **gateway/kube:** build on client-go v0.37, with a full dependency and tooling round ([#90](https://github.com/ConfigButler/krm-stream/issues/90)) ([92edcc9](https://github.com/ConfigButler/krm-stream/commit/92edcc9964ea9a98d03164b02237931893633f3d))
* **gateway:** let the host ask open streams to recheck authorization now ([#85](https://github.com/ConfigButler/krm-stream/issues/85)) ([440eb93](https://github.com/ConfigButler/krm-stream/commit/440eb936bcb9678f77e40938f8866b6041f28e14))


### Documentation

* **gateway:** explain when to recheck, share watches and reuse decisions ([#86](https://github.com/ConfigButler/krm-stream/issues/86)) ([a14ee42](https://github.com/ConfigButler/krm-stream/commit/a14ee42ea6786f37f425939ae29ab18b90bf7936))
* **gateway:** say what a requested recheck costs ([#89](https://github.com/ConfigButler/krm-stream/issues/89)) ([a5a6c87](https://github.com/ConfigButler/krm-stream/commit/a5a6c8774909c57d64bc747771a788848d472822))

## [0.10.0](https://github.com/ConfigButler/krm-stream/compare/gateway/v0.9.0...gateway/v0.10.0) (2026-10-06)


### Miscellaneous Chores

* **gateway:** Synchronize krm-stream versions

## [0.9.0](https://github.com/ConfigButler/krm-stream/compare/gateway/v0.8.0...gateway/v0.9.0) (2026-10-05)


### Miscellaneous Chores

* **gateway:** Synchronize krm-stream versions

## [0.8.0](https://github.com/ConfigButler/krm-stream/compare/gateway/v0.7.0...gateway/v0.8.0) (2026-10-05)


### ⚠ BREAKING CHANGES

* **client:** setValue and removeKey on metadata.annotations as a whole are refused; edit each annotation key instead. isEditable on that map is now false.
* **gateway:** Options and Gateway embed StreamConfig, so composite literals set Authorizer, Clients, Projections, Ordering, Observer, Diagnostics, HeartbeatInterval, WriteTimeout and the reauthorization settings inside StreamConfig: gateway.StreamConfig{...}. Gateway.Auth is renamed Authorizer. The Projection field is removed: use Projections: gateway.StaticProjection(p), or leave it nil for ProjectionFull. ServeStream(w, r, principal, scope, requested) and Stream(ctx, principal, scope, requested, sink) replace ServeStreamProjection and StreamProjection; pass "" for the default view. NewSharedBackend(upstream, options) replaces NewSharedBackendWithOptions; pass gateway.SharedOptions{} for the defaults.

### Features

* **client:** native editing through the host proxy (slice 2) ([#61](https://github.com/ConfigButler/krm-stream/issues/61)) ([66f306b](https://github.com/ConfigButler/krm-stream/commit/66f306bbaa3f8b5c0fc4c990f8a793b287a69191))
* **client:** native Kubernetes viewer over LIST/WATCH (slice 1) ([#60](https://github.com/ConfigButler/krm-stream/issues/60)) ([79fb86e](https://github.com/ConfigButler/krm-stream/commit/79fb86e29fb9543418b5594ab03805bae2c2ea5c))
* **gateway:** share one stream configuration and move the test harness out of the gateway ([#54](https://github.com/ConfigButler/krm-stream/issues/54)) ([f39d365](https://github.com/ConfigButler/krm-stream/commit/f39d3650c89f322eae33884fe8fb614819b7c8a5))


### Documentation

* re-center on watch streams and a native watch direction ([#59](https://github.com/ConfigButler/krm-stream/issues/59)) ([523fd7a](https://github.com/ConfigButler/krm-stream/commit/523fd7a7fbd314472197d106426d6b1a418715e3))

## [0.7.0](https://github.com/ConfigButler/krm-stream/compare/gateway/v0.6.0...gateway/v0.7.0) (2026-10-04)


### ⚠ BREAKING CHANGES

* **gateway:** HTTP hosts using timed reauthorization (Options.ReauthorizationInterval or Gateway.ReauthorizationInterval with ServeStream/ServeStreamProjection) must set a positive per-operation WriteTimeout, or Handler and the direct serving calls panic. Choose a budget per write-plus-flush, count it in the revocation budget, and verify that the mounted middleware supports flushing and write deadlines (gateway.CheckHTTPStreaming in a host test).

### Features

* **gateway:** harden shared-watch opening and timed reauthorization over HTTP ([#50](https://github.com/ConfigButler/krm-stream/issues/50)) ([b18acf4](https://github.com/ConfigButler/krm-stream/commit/b18acf4be96ef753860610e165409fd7e974d0a4))

## [0.6.0](https://github.com/ConfigButler/krm-stream/compare/gateway/v0.5.0...gateway/v0.6.0) (2026-10-02)


### Features

* refuse credential-carrying redirects, stop reopening early-ending watches, and let releases own versions ([#42](https://github.com/ConfigButler/krm-stream/issues/42)) ([fb52085](https://github.com/ConfigButler/krm-stream/commit/fb52085847e15996ba69fab16f4f021342a20608))

## [0.5.0](https://github.com/ConfigButler/krm-stream/compare/gateway/v0.4.0...gateway/v0.5.0) (2026-10-02)


### ⚠ BREAKING CHANGES

* Principal errors and kube.SubjectAccessReviewAuthorizer's unmapped callers are UNAUTHENTICATED instead of FORBIDDEN; unexpected error text no longer reaches the browser; non-terminal errors other than RESYNC_REQUIRED end the connection.

### Features

* map upstream errors, keep error text off the wire, and let the client own retries ([#40](https://github.com/ConfigButler/krm-stream/issues/40)) ([891e93e](https://github.com/ConfigButler/krm-stream/commit/891e93eed566b76a20ec651b139b30f11691afdc))

### Details

- Recover only `RESYNC_REQUIRED` on the open connection. Any other non-terminal error, such as
  `UPSTREAM_UNAVAILABLE`, is sent with its code and `retryAfterMs` and then closes the connection,
  so the client owns the retry. A new `retryable_error` observation reports it.
- `SharedBackend` backs off a scope whose upstream fails with `UPSTREAM_UNAVAILABLE`, whether opening
  fails or the open watch dies of it: one attempt per period (1s doubling to 30s, or the upstream's
  hint) however many subscribers reconnect. A completed upstream snapshot resets it.
- Add `Options.Diagnostics` / `Gateway.Diagnostics`, which receive the raw error behind each error
  event, and `StreamError.Cause`, which never reaches the wire. Add `Unauthenticated` and
  `UpstreamUnavailable` constructors.
- Add `ScopePolicy.AnyResource`, which leaves resource admission to the upstream's authorization.
  Setting it with `Resources` panics in `Handler` and refuses every scope in `Validate`.
- `Principal` may return a `*StreamError` to choose its refusal.
- **Breaking:** a generated `INTERNAL` says "internal error" rather than the underlying error's
  text. Any other `Principal` error is `UNAUTHENTICATED` rather than `FORBIDDEN`. A timed
  reauthorization that fails with `UPSTREAM_UNAVAILABLE` ends the stream without making it terminal.

## [0.4.0](https://github.com/ConfigButler/krm-stream/compare/gateway/v0.3.0...gateway/v0.4.0) (2026-09-11)


### ⚠ BREAKING CHANGES

* `WriteSSEHeaders` is removed; use `Gateway.ServeStream` or `ServeStreamProjection`, which own headers, delivery and cleanup. `SSESink.Heartbeat` now returns an error and its caller must stop the stream on failure. `NewSSESink(io.Writer)` stays generic and installs no HTTP deadline. The v1 wire protocol is unchanged.
* **kube:** SSARAuthorizer has been removed; use SubjectAccessReviewAuthorizer. The local unscoped krm-stream forwarding package has been removed; use @configbutler/krm-stream.

### Features

* bound HTTP delivery and balance stream lifecycle observations ([#35](https://github.com/ConfigButler/krm-stream/issues/35)) ([6be6cbb](https://github.com/ConfigButler/krm-stream/commit/6be6cbbf63526d0182731489017cbe9c16ad078a))
* **kube:** remove compatibility shims and sharpen stream/save plans ([#31](https://github.com/ConfigButler/krm-stream/issues/31)) ([7477c2d](https://github.com/ConfigButler/krm-stream/commit/7477c2decc719ac7d7ecd55cc79aa3f1edcefd48))


### Bug Fixes

* define content and redaction convergence while suppressed writes retain older RVs ([#33](https://github.com/ConfigButler/krm-stream/issues/33)) ([8b37a92](https://github.com/ConfigButler/krm-stream/commit/8b37a920e95de3485ddc81f0e5a38f66600c3762))


### Documentation

* trim obsolete history and align current integration guidance ([#34](https://github.com/ConfigButler/krm-stream/issues/34)) ([e450334](https://github.com/ConfigButler/krm-stream/commit/e450334ac19c3b39cd546e5a0e6947865afd5e3e))

### Details

- Add opt-in `Options.WriteTimeout` / `Gateway.WriteTimeout` for each HTTP write plus flush;
  zero installs no deadline. Header, heartbeat and flush failures now terminate the HTTP stream.
- Add `CheckHTTPStreaming` for mounted-writer tests. It clears the existing write deadline and
  writes no response. Unsupported bounded transports abort and report `http_transport_rejected`;
  they do not send a terminal SSE frame and clients may reconnect.
- Add `stream_closed`, `shared_subscription_opened` and `shared_subscription_closed` observations.
  They describe logical streams and active attachments, not physical API watches.
- **Breaking:** remove `WriteSSEHeaders`; use `Gateway.ServeStream` or `ServeStreamProjection` to
  own headers, delivery and cleanup. `SSESink.Heartbeat` now returns an error; callers must handle
  failure and stop their stream. `NewSSESink(io.Writer)` remains generic and propagates available
  flush errors without installing HTTP deadlines. The v1 wire protocol is unchanged.

## [0.3.0](https://github.com/ConfigButler/krm-stream/compare/gateway/v0.2.1...gateway/v0.3.0) (2026-09-11)


### Features

* add managed recovery and safe live-editor integration ([#25](https://github.com/ConfigButler/krm-stream/issues/25)) ([df5f97f](https://github.com/ConfigButler/krm-stream/commit/df5f97f758d53e0ab328cb8b333382541a24e07a))

## [0.2.1](https://github.com/ConfigButler/krm-stream/compare/gateway/v0.2.0...gateway/v0.2.1) (2026-07-15)


### Miscellaneous Chores

* **gateway:** Synchronize krm-stream versions

## [0.2.0](https://github.com/ConfigButler/krm-stream/compare/gateway/v0.1.1...gateway/v0.2.0) (2026-07-14)


### ⚠ BREAKING CHANGES

* applyStreamEvent returns StreamChange rather than Path[], and onChange receives a StreamChange rather than Path[]. Read `.flashed` for the previous value.
* **gateway:** ScopeFromQuery and ScopePolicy.Validate return error rather than *StreamError. Callers reading .Code directly use errors.As instead.

### Features

* export gateway.Project, and return the whole StreamChange from applyStreamEvent ([#10](https://github.com/ConfigButler/krm-stream/issues/10)) ([915abff](https://github.com/ConfigButler/krm-stream/commit/915abff871d5553c69dd8792c4ab6277dbe50cce))


### Bug Fixes

* **gateway:** return error, not *StreamError, from the exported scope API ([#9](https://github.com/ConfigButler/krm-stream/issues/9)) ([53f7fbd](https://github.com/ConfigButler/krm-stream/commit/53f7fbdffa4fa85184fac5a93658cbfd30d1fc2d))

## [0.1.1](https://github.com/ConfigButler/krm-stream/compare/gateway/v0.1.0...gateway/v0.1.1) (2026-07-14)


### Miscellaneous Chores

* **gateway:** Synchronize krm-stream versions

## 0.1.0 (2026-07-14)


### ⚠ BREAKING CHANGES

* `gateway.RedactedPlaceholder` is removed, and a redacted value is no longer present on the wire in any form. A consumer that rendered the placeholder from the object must render it from `redactedPaths` instead (the TS client exposes `store.redactedPaths(uid)`). No back-compat shim: there are no users yet, and keeping the landmine around to be polite to nobody would be the whole mistake repeated.

### Features

* add KRM resource streaming library ([#1](https://github.com/ConfigButler/krm-stream/issues/1)) ([f415a97](https://github.com/ConfigButler/krm-stream/commit/f415a97023a75b20a88436c483eca564b991fe85))
* seed krm-stream — protocol, conformance corpus, both skeletons ([0f5c65b](https://github.com/ConfigButler/krm-stream/commit/0f5c65b89bd543da51a8636fb6f993c49479c400))
