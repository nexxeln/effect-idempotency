import { describe, expect, test } from "bun:test"
import { Cause, Effect, Fiber, Option, Schema } from "effect"
import { Idempotency, IdempotencyConflict, IdempotencyStore } from "../src/v3/index.ts"
import { IdempotencyStoreError } from "../src/v3/Errors.ts"

describe("Idempotency.run (Effect v3)", () => {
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
    const exit = await Effect.runPromiseExit(Effect.gen(function*() {
      yield* Idempotency.run({ ...base, request: { amount: 100 } })(Effect.succeed("ch_1"))
      return yield* Idempotency.run({ ...base, request: { amount: 200 } })(Effect.succeed("ch_2"))
    }).pipe(Effect.provide(IdempotencyStore.layerMemory)))

    expect(exit._tag).toBe("Failure")
    if (exit._tag === "Failure") {
      const failure = Cause.failureOption(exit.cause)
      expect(Option.isSome(failure) && failure.value._tag).toBe("IdempotencyConflict")
    }
  })

  test("does not replay typed failures", async () => {
    let executions = 0
    const options = {
      namespace: "charges.create",
      key: "request-1",
      request: { amount: 100 },
      requestSchema: Schema.Struct({ amount: Schema.Number }),
      successSchema: Schema.String,
      ttl: "24 hours" as const
    }
    const operation = Effect.suspend(() => {
      executions++
      return executions === 1 ? Effect.fail("declined" as const) : Effect.succeed("ch_1")
    })

    const result = await Effect.runPromise(Effect.gen(function*() {
      yield* Idempotency.run(options)(operation).pipe(Effect.flip)
      return yield* Idempotency.run(options)(operation)
    }).pipe(Effect.provide(IdempotencyStore.layerMemory)))

    expect(result).toBe("ch_1")
    expect(executions).toBe(2)
  })

  test("interrupts work when a heartbeat loses ownership", async () => {
    const store: IdempotencyStore.Service = {
      acquire: () => Effect.succeed({
        _tag: "Acquired",
        ownerToken: "owner-1",
        fence: 1,
        leaseExpiresAt: Date.now() + 10
      }),
      commit: () => Effect.succeed({ _tag: "Applied" }),
      renew: () => Effect.succeed({ _tag: "NotOwner" }),
      release: () => Effect.succeed({ _tag: "NotOwner" })
    }
    const exit = await Effect.runPromiseExit(Idempotency.run({
      namespace: "jobs.run",
      key: "job-1",
      request: { id: 1 },
      requestSchema: Schema.Struct({ id: Schema.Number }),
      successSchema: Schema.String,
      ttl: "1 hour",
      lease: "30 millis",
      heartbeat: "1 millis"
    })(Effect.sleep("1 second").pipe(Effect.as("done"))).pipe(
      Effect.provideService(IdempotencyStore.IdempotencyStore, store)
    ))

    expect(exit._tag).toBe("Failure")
    if (exit._tag === "Failure") {
      const failure = Cause.failureOption(exit.cause)
      expect(Option.isSome(failure) && failure.value._tag).toBe("IdempotencyLeaseLost")
    }
  })

  test("heartbeats keep a long-running operation's lease alive", async () => {
    const result = await Effect.runPromise(Idempotency.run({
      namespace: "jobs.run",
      key: "long-running",
      request: {},
      requestSchema: Schema.Struct({}),
      successSchema: Schema.String,
      ttl: "1 hour",
      lease: "30 millis",
      heartbeat: "5 millis"
    })(Effect.sleep("75 millis").pipe(Effect.as("done"))).pipe(
      Effect.provide(IdempotencyStore.layerMemory)
    ))

    expect(result).toBe("done")
  })

  test("waits for an in-flight operation and replays its completion", async () => {
    let acquisitions = 0
    let executions = 0
    const store: IdempotencyStore.Service = {
      acquire: () => Effect.sync(() => ++acquisitions === 1
        ? { _tag: "InFlight" as const, leaseExpiresAt: Date.now() + 1_000 }
        : {
          _tag: "Replayed" as const,
          outcome: { codecVersion: 1, payload: "existing-result" }
        }),
      commit: () => Effect.succeed({ _tag: "Applied" }),
      renew: () => Effect.succeed({ _tag: "Applied" }),
      release: () => Effect.succeed({ _tag: "Applied" })
    }
    const result = await Effect.runPromise(Idempotency.run({
      namespace: "jobs.run",
      key: "job-1",
      request: { id: 1 },
      requestSchema: Schema.Struct({ id: Schema.Number }),
      successSchema: Schema.String,
      ttl: "1 hour",
      inFlight: Idempotency.wait({ timeout: "1 second", poll: "1 millis" })
    })(Effect.sync(() => {
      executions++
      return "new-result"
    })).pipe(Effect.provideService(IdempotencyStore.IdempotencyStore, store)))

    expect(result).toBe("existing-result")
    expect(acquisitions).toBe(2)
    expect(executions).toBe(0)
  })

  test("executes once under concurrent waiters", async () => {
    let executions = 0
    const options = {
      namespace: "orders.create",
      key: "request-1",
      request: { sku: "book" },
      requestSchema: Schema.Struct({ sku: Schema.String }),
      successSchema: Schema.String,
      ttl: "1 hour" as const,
      inFlight: Idempotency.wait({ timeout: "1 second", poll: "1 millis" })
    }
    const operation = Effect.sync(() => executions++).pipe(
      Effect.andThen(Effect.sleep("10 millis")),
      Effect.as("order-1")
    )
    const results = await Effect.runPromise(
      Effect.all(Array.from({ length: 25 }, () => Idempotency.run(options)(operation)), {
        concurrency: "unbounded"
      }).pipe(Effect.provide(IdempotencyStore.layerMemory))
    )

    expect(results).toEqual(Array.from({ length: 25 }, () => "order-1"))
    expect(executions).toBe(1)
  })

  test("releases its reservation when externally interrupted", async () => {
    let releases = 0
    const store: IdempotencyStore.Service = {
      acquire: () => Effect.succeed({
        _tag: "Acquired",
        ownerToken: "owner-1",
        fence: 1,
        leaseExpiresAt: Date.now() + 60_000
      }),
      commit: () => Effect.succeed({ _tag: "Applied" }),
      renew: () => Effect.succeed({ _tag: "Applied" }),
      release: () => Effect.sync(() => {
        releases++
        return { _tag: "Applied" as const }
      })
    }
    await Effect.runPromise(Effect.gen(function*() {
      const fiber = yield* Effect.fork(Idempotency.run({
        namespace: "jobs.run",
        key: "job-1",
        request: { id: 1 },
        requestSchema: Schema.Struct({ id: Schema.Number }),
        successSchema: Schema.String,
        ttl: "1 hour"
      })(Effect.never))
      yield* Effect.sleep("10 millis")
      yield* Fiber.interrupt(fiber)
    }).pipe(Effect.provideService(IdempotencyStore.IdempotencyStore, store)))

    expect(releases).toBe(1)
  })

  test("validates heartbeat configuration before acquiring", async () => {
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
    await Effect.runPromiseExit(Idempotency.run({
      namespace: "jobs.run",
      key: "job-invalid",
      request: {},
      requestSchema: Schema.Struct({}),
      successSchema: Schema.String,
      ttl: "1 hour",
      lease: "30 millis",
      heartbeat: "20 millis"
    })(Effect.succeed("done")).pipe(
      Effect.provideService(IdempotencyStore.IdempotencyStore, store)
    ))

    expect(acquisitions).toBe(0)
  })

  test("rejects non-JSON request encodings before acquiring", async () => {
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
    const exit = await Effect.runPromiseExit(Idempotency.run({
      namespace: "numbers.create",
      key: "nan",
      request: Number.NaN,
      requestSchema: Schema.Number,
      successSchema: Schema.String,
      ttl: "1 hour"
    })(Effect.succeed("done")).pipe(
      Effect.provideService(IdempotencyStore.IdempotencyStore, store)
    ))

    expect(exit._tag).toBe("Failure")
    if (exit._tag === "Failure") {
      const failure = Cause.failureOption(exit.cause)
      expect(Option.isSome(failure) && failure.value._tag).toBe("IdempotencySerializationError")
    }
    expect(acquisitions).toBe(0)
  })

  test("fails fast when the operation is already in flight", async () => {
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

  test("times out while waiting for an in-flight operation", async () => {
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
      ttl: "1 hour",
      inFlight: Idempotency.wait({ timeout: "5 millis", poll: "1 millis" })
    })(Effect.succeed("done")).pipe(
      Effect.catchTag("IdempotencyTimeout", (error) => Effect.succeed(error._tag)),
      Effect.provideService(IdempotencyStore.IdempotencyStore, store)
    ))

    expect(result).toBe("IdempotencyTimeout")
  })

  test("rejects non-JSON success encodings and releases the reservation", async () => {
    const store = IdempotencyStore.makeMemory()
    const exit = await Effect.runPromiseExit(Idempotency.run({
      namespace: "numbers.create",
      key: "nan-result",
      request: {},
      requestSchema: Schema.Struct({}),
      successSchema: Schema.Number,
      ttl: "1 hour"
    })(Effect.succeed(Number.NaN)).pipe(
      Effect.provideService(IdempotencyStore.IdempotencyStore, store)
    ))

    expect(exit._tag).toBe("Failure")
    expect(await Effect.runPromise(store.inspect("numbers.create", "nan-result"))).toBeUndefined()
  })

  test("fails closed when a replayed payload is corrupt", async () => {
    const store: IdempotencyStore.Service = {
      acquire: () => Effect.succeed({
        _tag: "Replayed",
        outcome: { codecVersion: 1, payload: { not: "a string" } }
      }),
      commit: () => Effect.succeed({ _tag: "Applied" }),
      renew: () => Effect.succeed({ _tag: "Applied" }),
      release: () => Effect.succeed({ _tag: "Applied" })
    }
    const result = await Effect.runPromise(Idempotency.run({
      namespace: "jobs.run",
      key: "corrupt",
      request: {},
      requestSchema: Schema.Struct({}),
      successSchema: Schema.String,
      ttl: "1 hour"
    })(Effect.succeed("done")).pipe(
      Effect.catchTag("IdempotencySerializationError", (error) => Effect.succeed(error._tag)),
      Effect.provideService(IdempotencyStore.IdempotencyStore, store)
    ))

    expect(result).toBe("IdempotencySerializationError")
  })

  test("preserves typed store failures", async () => {
    const store: IdempotencyStore.Service = {
      acquire: () => new IdempotencyStoreError({ message: "offline", backend: "test", operation: "acquire" }),
      commit: () => Effect.succeed({ _tag: "Applied" }),
      renew: () => Effect.succeed({ _tag: "Applied" }),
      release: () => Effect.succeed({ _tag: "Applied" })
    }
    const result = await Effect.runPromise(Idempotency.run({
      namespace: "jobs.run",
      key: "offline",
      request: {},
      requestSchema: Schema.Struct({}),
      successSchema: Schema.String,
      ttl: "1 hour"
    })(Effect.succeed("done")).pipe(
      Effect.catchTag("IdempotencyStoreError", (error) => Effect.succeed(error.message)),
      Effect.provideService(IdempotencyStore.IdempotencyStore, store)
    ))

    expect(result).toBe("offline")
  })

  test("public errors have a Schema wire representation", async () => {
    const encoded = await Effect.runPromise(Schema.encodeUnknown(IdempotencyConflict)(
      new IdempotencyConflict({ namespace: "charges.create", key: "request-1" })
    ))

    expect(encoded).toEqual({
      _tag: "IdempotencyConflict",
      namespace: "charges.create",
      key: "request-1"
    })
  })
})
