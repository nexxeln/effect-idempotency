# effect-idempotency: Technical Plan

Status: implemented through the Redis backend; SQL and framework adapters remain planned

## Product Pitch

`effect-idempotency` makes retryable Effect operations safe. It coordinates concurrent attempts, rejects reuse of a key for a different request, persists replayable outcomes, and recovers work whose owner disappeared.

It is a domain layer, not another generic cache or persistence package. Its value is the protocol around an operation: atomic reservation, request fingerprinting, leases and fencing, schema-backed outcome replay, and adapters for HTTP, RPC, queues, and jobs.

The library provides the same interface for Effect v3 stable and Effect v4 beta:

```ts
// Effect v3
import { Idempotency } from "effect-idempotency"

// Effect v4 beta
import { Idempotency } from "effect-idempotency/v4"
```

## Target Users

- Effect applications accepting retried HTTP or RPC commands.
- Payment, order, provisioning, and job-creation code where duplicates are costly.
- Queue consumers that need durable deduplication across workers.
- Background jobs that need lease recovery after process failure.
- Library authors who want a backend-independent idempotency protocol.

## Non-Goals

- Exactly-once execution. A process can perform an external side effect and crash before recording its result. End-to-end safety still requires a transactional outbox, an idempotent downstream system, or a transaction shared with the store.
- A distributed transaction coordinator.
- A generic cache, queue, lock, workflow engine, or persistence replacement.
- Transparent support for streaming responses. Only fully buffered, bounded responses can be replayed.
- Deduplicating naturally idempotent reads by default.
- Persisting defects or interruption as replayable business failures.

## Domain Glossary

**Idempotency key**: Client- or application-supplied identity for one logical operation. Keys are opaque, bounded, high-entropy strings and must not contain secrets.

**Operation namespace**: Stable identity of the operation, such as `charges.create`. Storage identity is `(namespace, key)`, not the raw key alone.

**Fingerprint**: Versioned digest of the canonical request identity. It detects accidental key reuse; it is not an authentication mechanism.

**Attempt**: One invocation of the protected Effect.

**Reservation**: Exclusive, leased permission for an attempt to execute.

**Owner token**: Unpredictable token returned with a reservation and required for every state mutation.

**Fence**: Monotonically increasing reservation generation. A stale owner cannot commit after takeover even if its token leaks or is confused.

**Lease**: Time-bounded ownership of an in-flight reservation.

**Outcome**: Encoded completed success or a deliberately replayable typed failure.

**Replay**: Returning a stored outcome without executing the user Effect.

**Conflict**: The same namespace and key were previously used with a different fingerprint.

**Takeover**: Atomically replacing an expired reservation with a new owner and higher fence.

**Abandonment**: A lease expires before commit. This is an observed transition, not a durable status.

**Record expiry**: A completed record reaches its retention deadline and is treated as absent. This is not a durable status.

## Core Semantics

### Durable States

Only two statuses are persisted:

```text
in_flight  -> completed
     |            |
     +-- takeover +-- retention expiry -> absent
     +-- release  -> absent
```

`completed` contains an outcome whose kind is `success` or `failure`. A separate `failed` state adds no useful transition semantics. `expired` and `abandoned` describe events derived from timestamps; persisting them creates ambiguous cleanup races.

### Invariants

1. At most one unexpired reservation owns `(namespace, key)` at a time.
2. A non-expired or completed record never changes fingerprint.
3. `commit`, `renew`, and `release` succeed only for the current owner token and fence.
4. A completed record is immutable until retention expiry.
5. Takeover increments the fence atomically.
6. The backend's clock decides lease and retention expiry. Application clocks are used for orchestration and tests, not authoritative store transitions.
7. A replay is decoded with the codec version recorded in the envelope.

### Acquire Decision

The store's atomic `acquire` command returns exactly one decision:

- `Acquired`: no live record existed; includes owner token, fence, and lease expiry.
- `Replayed`: a completed record with the same fingerprint exists; includes encoded outcome.
- `Conflict`: a live/completed record has a different fingerprint.
- `InFlight`: the same fingerprint is owned by another unexpired attempt; includes lease expiry and an optional wait hint.
- `TakenOver`: an expired reservation was replaced; semantically equivalent to `Acquired` plus observability metadata.

Expired completed records are replaced as absent. Expired in-flight records are taken over only when takeover is enabled; otherwise `acquire` returns `InFlight` until an explicit policy deadline.

### Execution

1. Validate key, namespace, options, and request before touching the store.
2. Encode and canonically fingerprint the request.
3. Call atomic `acquire`.
4. Return conflict, replay, or in-flight behavior as directed by the decision.
5. If acquired, run the Effect in a scope with an optional heartbeat fiber.
6. Encode a success, or a typed failure selected by the failure policy.
7. Atomically `commit` with token and fence.
8. If completion loses ownership, fail with `IdempotencyLeaseLost`; never claim the operation was safely recorded.
9. On interruption, defect, non-replayable failure, or encoding failure, perform best-effort owner-guarded `release`. The original cause remains primary; release failure is logged/observed.

### In-Flight Policies

```ts
type InFlightPolicy =
  | { readonly _tag: "FailFast" }
  | { readonly _tag: "Wait"; readonly timeout: Duration.Input; readonly poll?: Duration.Input }
```

`FailFast` returns `IdempotencyInFlight`. `Wait` repeatedly observes/acquires until completion, takeover, conflict, or timeout. Store-native notification may optimize waiting, but polling is the portable semantic baseline. Waiting never holds an application fiber lock or database transaction.

### Lease Policy

- Default lease: 60 seconds.
- Default heartbeat: every one-third of the lease, with jitter.
- Heartbeat is enabled by default for effects that may exceed the lease.
- A lease duration must exceed three heartbeat intervals and backend/network jitter.
- Cancellation stops heartbeat and performs best-effort release.
- Takeover is enabled by default after authoritative lease expiry.

### Failure Policy

The default stores successes only. Callers can supply an error schema and selector:

```ts
failure: {
  schema: ChargeError,
  replay: (error) => error._tag === "CardDeclined"
}
```

Selected typed failures are encoded and committed as completed outcomes. Unselected typed failures release the reservation and return normally through the Effect error channel. Defects and interruption are never replayed. A Stripe-like `replayAllTypedFailures` preset may be offered, but caching `500`-equivalent failures is not the default.

## Recommended Public Interface

The recommended shape combines a small functional entry point with a Layer-provided store. Callers learn one operation; backend and test substitution remain Effect-native.

```ts
const createCharge = Idempotency.run({
  namespace: "charges.create",
  key: request.idempotencyKey,
  request: request.body,
  requestSchema: CreateChargeRequest,
  successSchema: Charge,
  ttl: Duration.hours(24),
  inFlight: Idempotency.wait({ timeout: Duration.seconds(10) })
})(charge(request.body))
```

The result type is the original `Effect<A, E, R>` plus library operational errors. Replayed typed failures re-enter the same `E` channel.

```ts
type IdempotencyError =
  | IdempotencyConflict
  | IdempotencyInFlight
  | IdempotencyTimeout
  | IdempotencyLeaseLost
  | IdempotencyStoreError
  | IdempotencySerializationError
```

`Idempotency.run` requires `IdempotencyStore` and `Scope` internally. Scope should be acquired by the implementation so ordinary call sites do not need to expose it. `Clock` controls polling, heartbeat scheduling, and deterministic tests.

Convenience aliases:

```ts
Idempotency.withKey(options)(effect) // alias only if users strongly prefer it
Idempotency.failFast
Idempotency.wait(options)
Idempotency.replaySuccess
Idempotency.replaySelectedFailures(options)
```

The namespace-module style follows Effect libraries such as `effect-distributed-lock`: `Idempotency.run`, `IdempotencyStore.layerMemory`, and backend-specific modules.

### Competing Design 1: Minimal Functional

```ts
Idempotency.run(options)(effect)
```

- Ergonomics: best for ordinary handlers and jobs.
- Inference: preserves `A`, `E`, and `R`; schemas constrain stored subsets.
- Backends: selected through the environment.
- Testability: provide a memory Layer and TestClock.
- Compatibility: easiest interface to mirror across v3/v4.
- Risk: options can grow; keep adapter concerns out of core options.

### Competing Design 2: Service-Oriented

```ts
const idempotency = yield* Idempotency
yield* idempotency.run(options)(effect)
```

- Ergonomics: extra ceremony and a shallow pass-through service.
- Inference: good, but generic static accessors are problematic across Effect versions.
- Backends: easy to configure per service instance.
- Testability: strong.
- Compatibility: v3 `Context.Tag` and v4 `Context.Service` implementations differ.
- Risk: leaks compatibility mechanics and duplicates the store service.

Use a store service, not an additional orchestration service.

### Competing Design 3: Adapter-First

```ts
HttpIdempotency.handle({ requestSchema, responseSchema, ... })(handler)
RpcIdempotency.handle({ ... })(handler)
```

- Ergonomics: best for one framework.
- Inference: can infer request/response from adapter definitions.
- Backends and testability: good through the same core store.
- Compatibility: poor while v4 HTTP/RPC modules are unstable.
- Risk: framework churn controls the core release cadence.

Build adapters over the functional core after core semantics stabilize.

## Store Interface

The external seam is a transition protocol, not generic CRUD:

```ts
interface IdempotencyStore {
  readonly acquire: (command: Acquire) => Effect<AcquireDecision, IdempotencyStoreError>
  readonly commit: (command: Commit) => Effect<CommitDecision, IdempotencyStoreError>
  readonly renew: (command: Renew) => Effect<RenewDecision, IdempotencyStoreError>
  readonly release: (command: Release) => Effect<ReleaseDecision, IdempotencyStoreError>
}
```

`get` is intentionally absent from the required interface. `acquire` is both observation and atomic transition, preventing orchestration from implementing unsafe read-then-write logic. An optional admin/inspection interface can expose `inspect` and `delete` separately.

Every command includes namespace, key, protocol version, and relevant ownership fields. Durations are sent as integer milliseconds; each adapter computes timestamps using backend time in the atomic operation.

`commit`, `renew`, and `release` return decisions such as `Applied`, `NotOwner`, and `AlreadyCompleted`; they do not silently succeed on stale ownership.

### Record Envelope

```text
protocolVersion
namespace
key
fingerprintAlgorithm
fingerprintVersion
fingerprint
status: in_flight | completed
ownerToken? / fence
leaseExpiresAt?
outcome?: { kind, codecVersion, payload }
createdAt / updatedAt / expiresAt
metadata? (bounded, non-sensitive observability fields)
```

The storage key should hash or safely encode namespace and key. Raw keys may be retained only when configured, because keys can contain identifiers.

## Serialization And Fingerprinting

- Require `requestSchema` and `successSchema` in the safe high-level interface.
- Encode through Effect Schema, then canonicalize JSON by recursively sorting object keys while preserving array order and JSON scalar distinctions.
- Hash `namespace + fingerprintVersion + canonical bytes` with SHA-256 by default.
- HTTP adapters include method, a normalized route template, selected query parameters, selected headers, and encoded body. They must not use a raw URL containing volatile query parameters by default.
- Allow an advanced `fingerprint(request): Effect<string, ...>` override.
- Store an envelope codec version independently from the fingerprint version.
- Decoder registration supports old codec versions during migrations. Unknown versions and corrupt payloads fail closed with `IdempotencySerializationError`; they are not treated as misses.
- Schema evolution should prefer additive compatible changes. Breaking changes require a new namespace or a retained decoder/migration.
- Enforce configurable maximum key, request, outcome, and metadata sizes before backend calls.
- Never persist defects, Causes, stack traces, authorization headers, cookies, or unredacted secrets.

## Backends

### Memory

- A single shared map guarded by an Effect synchronization primitive or serialized critical section.
- Uses injected `Clock` so leases and TTL are deterministic.
- Implements exactly the same transition decisions and fencing as distributed stores.
- Intended for tests and one-process development, not multi-process production.
- Testkit exposes inspection and fault injection without adding those methods to the production store interface.

### Redis

- One Redis hash/string record per storage key.
- Lua scripts implement each transition atomically.
- Scripts obtain server time with `TIME`, compare lease/retention timestamps, validate fingerprint, token, and fence, and update TTL in one invocation.
- `acquire` performs create, replay/conflict/in-flight detection, and takeover in one script.
- `commit` checks owner and writes immutable completed data with retention TTL.
- `renew` checks owner and extends only the lease, never completed retention.
- `release` deletes only if token/fence still match.
- Polling is the initial wait implementation. Pub/Sub or keyspace notifications are optional optimizations only because notifications are lossy.
- v4 may adapt `effect/unstable/persistence`'s `Redis` script runner internally. It must not expose that unstable type. v3 accepts a small command-runner interface adapted from the user's Redis client.

### SQL

Recommended table: one row per `(namespace, key_hash)` with a unique constraint, fingerprint, status, owner token, fence, lease expiry, outcome envelope, and retention expiry.

- Use database time (`CURRENT_TIMESTAMP`) for transitions.
- `acquire` uses `INSERT ... ON CONFLICT` plus an atomic conditional update or a short transaction with row locking.
- Takeover update condition includes `status = in_flight AND lease_expires_at <= database_now` and increments fence.
- `commit`, `renew`, and `release` include owner token and fence in the `WHERE` clause.
- Transactions end before user code runs; never hold row locks while executing the protected operation.
- PostgreSQL is the first supported dialect. MySQL, SQLite, and MSSQL need dialect-specific conformance before being advertised.
- If the business mutation and idempotency row share a database, expose an advanced transactional integration later to close the side-effect/commit crash window.

Generic v4 `Persistence` and `KeyValueStore` cannot directly back this protocol because their `get/set/remove` interface lacks atomic conditional transitions. They may supply serialization or client plumbing, but not correctness.

## HTTP, RPC, And Job Adapters

### HTTP

Initial HTTP helper operates on a small portable request/response envelope, with Effect platform integrations compiled separately for each surface.

- Read one `Idempotency-Key` structured string; reject missing/invalid/oversized keys when the endpoint requires it.
- Default fingerprint: method, normalized route template, canonical query subset, selected content headers, and schema-encoded body.
- Store status, bounded body bytes, content type, and an allowlist of replay-safe headers.
- Never replay hop-by-hop headers, `Set-Cookie`, `Date`, trace IDs, or streaming bodies by default.
- Conflict: `422 Unprocessable Content`, matching the current IETF draft's payload-mismatch guidance.
- Concurrent in-flight fail-fast: `409 Conflict`, optionally with `Retry-After`.
- Wait timeout: `409` by default; adapters may configure `425 Too Early` only when their API contract documents it.
- Replay adds a configurable diagnostic header such as `Idempotency-Replayed: true`.
- Validation happens before reservation. Once handler execution begins, configured outcomes are committed.

The IETF document is an expired Internet-Draft as of June 2026, not an RFC; status behavior must be documented as library policy rather than claimed as a standard.

### HttpApi And RPC

- Build after the portable HTTP/core release.
- Derive request and response schemas from endpoint/RPC definitions where stable.
- Keep v4 integrations under `/v4/httpapi` and `/v4/rpc` because Effect marks those modules unstable.
- Do not mention unstable Effect types in core declarations.

### Queues And Jobs

- `Idempotency.run` is already sufficient when the message supplies a stable operation key.
- A helper maps message ID plus consumer namespace into options and exposes replay/takeover metadata for acknowledgements.
- Idempotency is not a replacement for queue acknowledgement. Ack only after a replay or safely committed execution.
- Poison-message and retry policy remain the queue's concern.

## Effect v3 And v4 Compatibility

### One Published Package

```text
effect-idempotency
  .                  # Effect v3 stable
  ./memory
  ./redis
  ./sql
  ./http
  ./testing
  ./v4               # Effect v4 beta
  ./v4/memory
  ./v4/redis
  ./v4/sql
  ./v4/http
  ./v4/httpapi
  ./v4/rpc
  ./package.json
```

Root exports target v3 because it is stable. `/v4` is explicit; package conditions cannot reliably select an Effect major, and silently choosing the wrong runtime would risk duplicate service identities.

This is preferable to separate published packages because users see one project, backend names stay aligned, and migration is an import-path change rather than a dependency replacement. A single source artifact with automatic conditional exports is rejected: Node/package export conditions cannot inspect the installed peer version, and v3/v4 declarations are not type-compatible. Publishing one root that claims to run unchanged on both majors is also rejected because service construction, Schema operations, Scope helpers, and ecosystem imports differ.

The package declares one peer range accepting the supported v3 line or the exact tested v4 beta line. Because prerelease range behavior and package-manager warnings are easy to get wrong, validate the final range with npm/Bun fixtures before each release. Documentation pins the tested beta exactly rather than promising all future betas.

Tentative policy:

```json
{
  "peerDependencies": {
    "effect": "^3.21.4 || 4.0.0-beta.90"
  }
}
```

Minimum v3 is initially `3.21.4`, the current stable version during design. Broaden only after a CI matrix proves an older version and there is user demand; broad support has ongoing type and ecosystem-package costs.

### Source Layout

```text
packages/
  protocol/          # no Effect imports; wire records, decisions, invariants
  effect-v3/         # root public interface and v3 orchestration
  effect-v4/         # mirrored /v4 interface and v4 orchestration
  backend-memory/    # shared transition engine plus v3/v4 Layers
  backend-redis/     # shared scripts plus v3/v4 client adapters
  backend-sql/       # shared SQL model plus version/dialect adapters
  http/              # portable policy plus v3/v4 bindings
  testkit/           # conformance model, fixtures, fault injection
```

These are workspace modules, not separate npm packages. Build output maps them into one package's export table.

The v3 and v4 workspace modules must resolve dependencies independently during development. Use isolated workspace installs or TypeScript projects whose path mapping resolves `effect` to the intended installation; do not rely on a hoisted root copy. The packed tarball smoke tests are authoritative: each installs the same tarball in a clean fixture containing only its selected Effect version.

Public names, option fields, tags, and error tags are contract-tested for parity. Implementations differ where required:

- v3 `Context.Tag` versus v4 `Context.Service`.
- Schema v3 encode/decode functions versus v4 codec and `*Effect` functions.
- Scope combinator renames.
- v3 ecosystem packages versus consolidated v4 unstable modules.

Do not share source through type casts that pretend these interfaces are identical. Share only protocol data and algorithms that have no Effect imports.

### Beta Policy

- Pin development and CI to one v4 beta.
- A new Effect beta requires a compatibility PR and a patch release of this library.
- `/v4` is explicitly marked beta even if the package's main version is stable.
- No unstable v4 Effect type appears in root, protocol, store, or error declarations.
- When Effect v4 stabilizes, release `effect-idempotency` v2 with v4 at root. Keep `/v3` for a documented migration window if demand justifies it; do not preserve `/v4` indefinitely.

## Observability

Emit Effect spans and metrics without making an observability backend mandatory:

- Decisions: acquired, replayed, conflict, in-flight, takeover.
- Commit, release, heartbeat, lease loss, decode failure, store latency.
- Wait duration and execution duration.
- Attributes include namespace and backend, never raw key, fingerprint, request, or outcome.
- Hooks for structured logging are internal to Effects rather than callbacks that can break protocol execution.

## Testing Strategy

### Model And Conformance

Every backend runs the same black-box conformance suite against the four transition methods:

- First acquire wins under hundreds of concurrent fibers/process clients.
- Same fingerprint replays; different fingerprint conflicts in every state.
- Only current token/fence can commit, renew, or release.
- Expired owner cannot commit after takeover.
- Completed record is immutable and expires at retention deadline.
- Backend clock skew between application workers cannot create dual owners.
- All decision variants round-trip through v3 and v4 codecs.

Use property/state-machine testing to generate command histories and compare each backend with a small reference model.

### Orchestration

- Exactly one user Effect begins for concurrent same-key attempts while lease is live.
- Fail-fast, wait/replay, wait timeout, takeover, heartbeat, cancellation, and lease loss.
- Success-only and selected-failure replay policies.
- Defects, interruption, schema encode failure, store failure, and corrupt stored records.
- No heartbeat fiber leaks after success, failure, interruption, or scope close.
- Deterministic tests use `TestClock`; backend conformance uses real backend time where required.

### Crash Scenarios

Run child processes/containers and kill them at each boundary:

1. Before acquire: next attempt executes normally.
2. After acquire, before side effect: takeover after lease.
3. During side effect: takeover may repeat it; document the exactly-once limitation.
4. After side effect, before commit: may repeat it; verify fencing prevents stale commit.
5. During commit: result is either committed and replayed or safely retried according to backend atomicity.
6. After commit, before response/ack: retry replays.

### Integration Matrix

- Bun tests and type tests for Effect `3.21.4` and pinned v4 beta in isolated fixture installs.
- Redis against supported Redis versions, including script cache flush and failover-like disconnects.
- PostgreSQL against at least two maintained major versions.
- Package export smoke tests in ESM and TypeScript NodeNext/Bundler resolution.
- Verify importing root with v4 and `/v4` with v3 fails clearly in type fixtures/documentation rather than loading both versions.

## Documentation Examples

The first documentation set should include:

1. Basic service-layer setup and `Idempotency.run` for v3 and `/v4` side by side.
2. Payment-style success plus declined-card replay.
3. HTTP `Idempotency-Key` handler with conflict and in-flight responses.
4. Queue consumer acknowledgement after commit/replay.
5. Redis production setup and lease sizing.
6. SQL schema/migration and transaction caveats.
7. Crash-window explanation with outbox/downstream-idempotency patterns.
8. Schema evolution, codec versions, key security, payload limits, and redaction.

## Release Roadmap

### Phase 0: Protocol Spike

- Freeze glossary, state machine, record envelope, and transition decisions.
- Implement reference model and backend conformance suite.
- Compile a minimal identical `run` example against v3 and pinned v4.
- Validate one-package export and peer-dependency behavior in clean fixtures.

### Phase 1: MVP

- Root v3 and `/v4` functional core.
- Memory store and deterministic testkit.
- Success replay, fingerprint conflict, fail-fast/wait, lease takeover, heartbeat, fencing.
- Schema-backed request/success serialization.
- Documentation of guarantees and crash windows.

### Phase 2: Redis Production Backend

- Lua transition scripts and conformance suite.
- Metrics/spans, payload limits, selected typed-failure replay.
- Portable HTTP helper and one v3 HTTP integration.

### Phase 3: SQL And Framework Adapters

- PostgreSQL backend.
- v3 HttpApi/RPC adapters where APIs are stable enough.
- `/v4/http`, `/v4/httpapi`, and `/v4/rpc` pinned to the tested beta.
- Queue/job convenience helper.

### Phase 4: Hardening

- Fault-injection and process-kill suites.
- Migration tooling/decoder registry.
- Optional Redis wait notification optimization.
- Additional SQL dialects only after full conformance.

## Open Questions

- Should `namespace` always be explicit, or may adapters derive it from route/RPC schema identity? Recommendation: explicit in core, derivable with an override in adapters.
- Should the public name be `run` or `withKey`? Recommendation: `run`; user testing can justify an alias.
- Should keys be HMACed rather than SHA-hashed in storage? Recommendation: optional keyed hashing for threat models where offline key guessing matters.
- Which Redis client adapters should ship first? Decide from actual Effect community demand; core Redis scripts should depend on a tiny command runner.
- Is PostgreSQL part of the first public release or the next milestone? Recommendation: next milestone unless a real adopter needs it immediately.
- Which v4 beta is current at implementation time? Re-run compatibility research before coding; beta.90 is only the design baseline.

## Risks And Mitigations

**False exactly-once expectations**: State guarantees prominently that external side effects can repeat across the commit crash window; document outbox and downstream key propagation.

**Lease expiry during slow work**: Heartbeat by default, owner tokens and fences on all writes, explicit `IdempotencyLeaseLost`.

**Clock skew**: Backend-authoritative time for atomic decisions.

**v4 beta churn**: Explicit `/v4`, exact tested beta, isolated implementation, no unstable types in core, patch release per compatibility update.

**One-package peer ambiguity**: Explicit imports and isolated installation tests; never bundle Effect or install two Effect copies.

**Schema evolution corrupts replay**: Versioned envelopes, decoder registry, fail closed, new namespace for incompatible changes.

**Sensitive or oversized records**: Redaction guidance, bounded payloads, opaque/hashed storage keys, header allowlists.

**Backend semantic drift**: One model-based conformance suite defines behavior; a backend is experimental until it passes concurrency and crash tests.

**Thundering-herd waiters**: Jittered polling with lease-aware delays; optional backend notifications later.

## Concrete 1-2 Weekend MVP

Ship no network backend yet. Build the correctness kernel:

- One npm package layout with v3 root and mirrored `/v4` exports.
- `Idempotency.run` with explicit namespace/key, request and success schemas, TTL, lease, heartbeat, fail-fast, and wait policies.
- Success-only replay; selected failure replay is deferred.
- Typed conflict, in-flight, timeout, store, serialization, and lease-lost errors.
- Four-method atomic store interface and protocol record envelope.
- In-memory store with fencing, takeover, retention expiry, injected clock, and inspection through testkit.
- Shared model/conformance suite plus high-contention, interruption, stale-owner, corrupt-record, and deterministic-time tests.
- Side-by-side v3/v4 examples and clean-install/typecheck fixtures.
- A short production-guarantees document that explains why memory is non-distributed and why idempotency is not exactly-once.

Redis, SQL, HTTP middleware, RPC, and queue helpers are explicitly outside the weekend MVP. The MVP is useful for local/single-process applications and, more importantly, establishes a protocol that production backends can implement without changing the public interface.

## Research Basis

- Effect v4 migration guide: <https://github.com/Effect-TS/effect-smol/blob/main/MIGRATION.md>
- Effect v4 persistence source: <https://github.com/Effect-TS/effect-smol/tree/main/packages/effect/src/unstable/persistence>
- Effect v4 service migration: <https://github.com/Effect-TS/effect-smol/blob/main/migration/services.md>
- Effect v4 Schema migration: <https://github.com/Effect-TS/effect-smol/blob/main/migration/schema.md>
- Stripe idempotent requests: <https://docs.stripe.com/api/idempotent_requests>
- AWS Lambda Powertools idempotency: <https://docs.aws.amazon.com/powertools/typescript/latest/features/idempotency/>
- Temporal Activity guidance: <https://docs.temporal.io/activity-definition>
- IETF Idempotency-Key draft-07 (expired April 18, 2026): <https://datatracker.ietf.org/doc/html/draft-ietf-httpapi-idempotency-key-header-07>
- `effect-distributed-lock`: <https://github.com/ethanniser/effect-distributed-lock>
- `effect-delta`: <https://github.com/kitlangton/effect-delta>
