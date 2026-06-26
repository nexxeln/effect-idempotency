# effect-idempotency

Effect-native idempotency for retryable operations. It prevents concurrent duplicate execution, rejects idempotency-key reuse with a different request, replays schema-encoded successes, and recovers abandoned reservations with leases and fencing.

## Status

The current release includes an in-memory backend for tests and single-process applications, plus a Redis backend for coordination across processes and hosts. A PostgreSQL backend is planned but is not included yet.

The package supports:

- Effect v3 stable from `effect-idempotency`
- Effect v4 beta.90 from `effect-idempotency/v4`

## Install

Effect v3:

```sh
bun add effect-idempotency effect@^3.21.4
```

Effect v4 beta:

```sh
bun add effect-idempotency effect@4.0.0-beta.90
```

## Usage

```ts
import { Duration, Effect, Schema } from "effect"
import { Idempotency, IdempotencyStore } from "effect-idempotency"

const CreateCharge = Schema.Struct({
  amount: Schema.Number,
  currency: Schema.String
})

const Charge = Schema.Struct({
  id: Schema.String
})

const request = { amount: 2_500, currency: "usd" }

const createCharge = Idempotency.run({
  namespace: "charges.create",
  key: "request-7d9f",
  request,
  requestSchema: CreateCharge,
  successSchema: Charge,
  ttl: Duration.hours(24),
  inFlight: Idempotency.wait({ timeout: Duration.seconds(10) })
})(
  Effect.succeed({ id: "ch_123" })
)

const runnable = createCharge.pipe(
  Effect.provide(IdempotencyStore.layerMemory)
)
```

For Effect v4, use the same interface with different imports:

```ts
import { Duration, Effect, Schema } from "effect"
import { Idempotency, IdempotencyStore } from "effect-idempotency/v4"
```

Do not import both package surfaces in one application runtime.

## Redis

The Redis adapter performs reservation, replay, takeover, renewal, commit, and
release through atomic Lua scripts. Lease decisions use Redis server time, so
worker clock skew cannot create overlapping owners.

```ts
import { RedisClient } from "bun"
import { Effect } from "effect"
import { IdempotencyStore } from "effect-idempotency"
import * as RedisIdempotency from "effect-idempotency/redis"

const redis = new RedisClient(process.env.REDIS_URL)

const RedisStoreLive = RedisIdempotency.layer({
  send: (command, args) => redis.send(command, [...args])
})

const runnable = program.pipe(Effect.provide(RedisStoreLive))
```

Effect v4 applications use `effect-idempotency/v4/redis` with the same adapter
interface.

## Examples

Runnable examples live in [`examples`](./examples):

The examples use the memory Layer so they run without external infrastructure.
Production applications with multiple processes should provide the Redis Layer.

- [`payment-api.ts`](./examples/payment-api.ts): protects a payment endpoint when a client retries before receiving the first response.
- [`webhook-handler.ts`](./examples/webhook-handler.ts): deduplicates repeated billing-provider webhook deliveries.
- [`queue-consumer.ts`](./examples/queue-consumer.ts): prevents redelivered queue messages from creating duplicate fulfillment rows.
- [`resource-provisioning.ts`](./examples/resource-provisioning.ts): coordinates retried long-running cloud provisioning with leases and heartbeats.

Run them with:

```sh
bun run example:payment
bun run example:webhook
bun run example:queue
bun run example:provisioning
```

## Policies

The default in-flight policy is `Idempotency.failFast`, which fails with `IdempotencyInFlight`. Use `Idempotency.wait` to poll until the current owner completes, its lease can be taken over, or the wait times out.

```ts
inFlight: Idempotency.wait({
  timeout: "10 seconds",
  poll: "50 millis"
})
```

The default lease is 60 seconds. A heartbeat renews it every one-third of the lease. Configure or disable it explicitly:

```ts
lease: "2 minutes",
heartbeat: "30 seconds"

// Only safe when the operation cannot outlive its lease.
heartbeat: false
```

Only successful results are replayed. Typed failures, defects, interruption, and serialization failures release the reservation so a later retry can execute again.

## Errors

`Idempotency.run` adds these operational errors to the Effect error channel:

- `IdempotencyConfigError`: an option is invalid; validation happens before reservation.
- `IdempotencyConflict`: the key was used with a different request fingerprint.
- `IdempotencyInFlight`: another live reservation exists and fail-fast was selected.
- `IdempotencyTimeout`: waiting exceeded the configured timeout.
- `IdempotencyLeaseLost`: another owner took over or completion could not be fenced safely.
- `IdempotencyStoreError`: a backend operation failed.
- `IdempotencySerializationError`: request/result encoding or replay decoding failed.

All public library errors are Schema-backed tagged error classes. They are
yieldable, work directly with `Effect.catchTag` and `Effect.catchTags`, and can
be encoded for HTTP, RPC, worker, or persisted-error boundaries.

The v4 implementation uses the new `Crypto` service for request hashing and
owner-token generation when it is present in the environment. It falls back to
the host Web Crypto API so the default runtime remains zero-configuration.

## Guarantees

The store protocol has four atomic operations: `acquire`, `commit`, `renew`, and `release`. Reservations use an unpredictable owner token and monotonically increasing fence. A stale owner cannot commit after another attempt takes over.

This library does not provide exactly-once execution. A process can complete an external side effect and crash before committing the outcome. Use a transactional outbox, a transaction shared with the idempotency record, or propagate the same idempotency key to an idempotent downstream system when that crash window matters.

Keys are limited to 255 characters. Treat them as opaque identifiers and do not include secrets or personal data. Request fingerprints use canonical schema-encoded JSON and SHA-256.

## Custom Stores

Implement `IdempotencyStore.Service` with atomic transition semantics. The command and decision types are exported from both package surfaces. A backend must use authoritative backend time for lease decisions and must guard `commit`, `renew`, and `release` with owner token, fence, and an unexpired lease.

The same conformance suite runs against the in-memory and Redis implementations.

## Development

```sh
bun install
bun test
bun run typecheck
bun run build
```

See [`PLAN.md`](./PLAN.md) for the full architecture and backend roadmap.
