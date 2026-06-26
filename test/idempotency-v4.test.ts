import { describe, expect, test } from "bun:test"
import { Context, Crypto, Effect, Schema } from "effect-v4"
import { Idempotency, IdempotencyConflict, IdempotencyStore } from "../src/v4/index.ts"
import * as RedisIdempotency from "../src/v4/redis.ts"

describe("Idempotency.run (Effect v4 beta)", () => {
  test("executes once and replays the schema-decoded success", async () => {
    let executions = 0
    const options = {
      namespace: "charges.create",
      key: "request-1",
      request: { amount: 100 },
      requestSchema: Schema.Struct({ amount: Schema.Number }),
      successSchema: Schema.Struct({ id: Schema.String }),
      ttl: "24 hours" as const
    }
    const operation = Effect.sync(() => {
      executions++
      return { id: "ch_1" }
    })

    const result = await Effect.runPromise(Effect.gen(function*() {
      const first = yield* Idempotency.run(options)(operation)
      const second = yield* Idempotency.run(options)(operation)
      return { first, second }
    }).pipe(Effect.provide(IdempotencyStore.layerMemory)))

    expect(result).toEqual({ first: { id: "ch_1" }, second: { id: "ch_1" } })
    expect(executions).toBe(1)
  })

  test("rejects reuse of a key for a different request", async () => {
    const base = {
      namespace: "charges.create",
      key: "request-1",
      requestSchema: Schema.Struct({ amount: Schema.Number }),
      successSchema: Schema.String,
      ttl: "24 hours" as const
    }
    const result = await Effect.runPromise(Effect.gen(function*() {
      yield* Idempotency.run({ ...base, request: { amount: 100 } })(Effect.succeed("ch_1"))
      return yield* Idempotency.run({ ...base, request: { amount: 200 } })(Effect.succeed("ch_2")).pipe(
        Effect.catchTag("IdempotencyConflict", () => Effect.succeed("conflict"))
      )
    }).pipe(Effect.provide(IdempotencyStore.layerMemory)))

    expect(result).toBe("conflict")
  })

  test("fails fast for in-flight work with a yieldable tagged error", async () => {
    const store: IdempotencyStore.Service = {
      acquire: () => Effect.succeed({ _tag: "InFlight", leaseExpiresAt: Date.now() + 1_000 }),
      commit: () => Effect.succeed({ _tag: "Applied" }),
      renew: () => Effect.succeed({ _tag: "Applied" }),
      release: () => Effect.succeed({ _tag: "Applied" })
    }
    const result = await Effect.runPromise(Idempotency.run({
      namespace: "jobs.run",
      key: "busy",
      request: {},
      requestSchema: Schema.Struct({}),
      successSchema: Schema.String,
      ttl: "1 hour"
    })(Effect.succeed("done")).pipe(
      Effect.catchTag("IdempotencyInFlight", (error) => Effect.succeed(error._tag)),
      Effect.provideService(IdempotencyStore.IdempotencyStore, store)
    ))

    expect(result).toBe("IdempotencyInFlight")
  })

  test("validates configuration before acquiring", async () => {
    let acquisitions = 0
    const store: IdempotencyStore.Service = {
      acquire: () => Effect.sync(() => {
        acquisitions++
        return { _tag: "Acquired", ownerToken: "owner", fence: 1, leaseExpiresAt: 30 }
      }),
      commit: () => Effect.succeed({ _tag: "Applied" }),
      renew: () => Effect.succeed({ _tag: "Applied" }),
      release: () => Effect.succeed({ _tag: "Applied" })
    }
    const result = await Effect.runPromise(Idempotency.run({
      namespace: "jobs.run",
      key: "invalid",
      request: {},
      requestSchema: Schema.Struct({}),
      successSchema: Schema.String,
      ttl: "1 hour",
      lease: "30 millis",
      heartbeat: "20 millis"
    })(Effect.succeed("done")).pipe(
      Effect.catchTag("IdempotencyConfigError", (error) => Effect.succeed(error._tag)),
      Effect.provideService(IdempotencyStore.IdempotencyStore, store)
    ))

    expect(result).toBe("IdempotencyConfigError")
    expect(acquisitions).toBe(0)
  })

  test("uses the v4 Crypto service when it is provided", async () => {
    let randomCalls = 0
    let digestCalls = 0
    const crypto = Crypto.make({
      randomBytes: (size) => {
        randomCalls++
        return new Uint8Array(size)
      },
      digest: () => {
        digestCalls++
        return Effect.succeed(new Uint8Array(32).fill(1))
      }
    })
    const result = await Effect.runPromise(Idempotency.run({
      namespace: "crypto.test",
      key: "request-1",
      request: { value: 1 },
      requestSchema: Schema.Struct({ value: Schema.Number }),
      successSchema: Schema.String,
      ttl: "1 hour"
    })(Effect.succeed("done")).pipe(
      Effect.provideService(Crypto.Crypto, crypto),
      Effect.provide(IdempotencyStore.layerMemory)
    ))

    expect(result).toBe("done")
    expect(randomCalls).toBeGreaterThan(0)
    expect(digestCalls).toBe(1)
  })

  test("preserves contextual Schema encoding requirements", async () => {
    const Tenant = Context.Service<string>("test/Tenant")
    const ContextualRequest = Schema.String.pipe(
      Schema.middlewareEncoding((encoded) => Effect.flatMap(Tenant, () => encoded))
    )
    const result = await Effect.runPromise(Idempotency.run({
      namespace: "schema.context",
      key: "request-1",
      request: "payload",
      requestSchema: ContextualRequest,
      successSchema: Schema.String,
      ttl: "1 hour"
    })(Effect.succeed("done")).pipe(
      Effect.provideService(Tenant, "tenant-1"),
      Effect.provide(IdempotencyStore.layerMemory)
    ))

    expect(result).toBe("done")
  })

  test("public errors have a Schema wire representation", async () => {
    const encoded = await Effect.runPromise(Schema.encodeUnknownEffect(IdempotencyConflict)(
      new IdempotencyConflict({ namespace: "charges.create", key: "request-1" })
    ))

    expect(encoded).toEqual({
      _tag: "IdempotencyConflict",
      namespace: "charges.create",
      key: "request-1"
    })
  })

  test("passes the current fiber AbortSignal to capable Redis executors", async () => {
    let signal: AbortSignal | undefined
    const store = RedisIdempotency.make({
      send: async (_command, _args, currentSignal) => {
        signal = currentSignal
        return ["Acquired", "owner-1", "1", String(Date.now() + 1_000)]
      }
    })
    const result = await Effect.runPromise(store.acquire({
      namespace: "redis.abort",
      key: "request-1",
      fingerprint: "fingerprint",
      ownerToken: "owner-1",
      leaseDurationMillis: 1_000
    }))

    expect(result._tag).toBe("Acquired")
    expect(signal).toBeInstanceOf(AbortSignal)
    expect(signal?.aborted).toBe(true)
  })
})
