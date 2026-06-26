import { Context, Effect, Layer } from "effect"
import { makeMemoryStoreCore, type MemoryRecord } from "../memory-core.ts"
import type { Acquire, AcquireDecision, Commit, MutationDecision, Release, Renew } from "../protocol.ts"
import type { IdempotencyStoreError } from "./Errors.ts"

export interface Service {
  readonly acquire: (command: Acquire) => Effect.Effect<AcquireDecision, IdempotencyStoreError>
  readonly commit: (command: Commit) => Effect.Effect<MutationDecision, IdempotencyStoreError>
  readonly renew: (command: Renew) => Effect.Effect<MutationDecision, IdempotencyStoreError>
  readonly release: (command: Release) => Effect.Effect<MutationDecision, IdempotencyStoreError>
}

export interface MemoryService extends Service {
  readonly inspect: (namespace: string, key: string) => Effect.Effect<MemoryRecord | undefined>
}

export const IdempotencyStore = Context.GenericTag<Service>("effect-idempotency/IdempotencyStore")

export const makeMemory = (now: () => number = Date.now): MemoryService => {
  const core = makeMemoryStoreCore(now)
  return {
    acquire: (command) => Effect.sync(() => core.acquire(command)),
    commit: (command) => Effect.sync(() => core.commit(command)),
    renew: (command) => Effect.sync(() => core.renew(command)),
    release: (command) => Effect.sync(() => core.release(command)),
    inspect: (namespace, key) => Effect.sync(() => core.inspect(namespace, key))
  }
}

export const layerMemory: Layer.Layer<Service> = Layer.sync(IdempotencyStore, () => makeMemory())

export const layerMemoryWith = (now: () => number): Layer.Layer<Service> =>
  Layer.succeed(IdempotencyStore, makeMemory(now))
