import { Effect, Layer } from "effect"
import { makeRedisStoreCore, type RedisExecutor } from "../redis-core.ts"
import { IdempotencyStoreError } from "./Errors.ts"
import type { Service } from "./IdempotencyStore.ts"
import { IdempotencyStore } from "./IdempotencyStore.ts"

const wrap = <A>(method: string, evaluate: () => Promise<A>) => Effect.tryPromise({
  try: evaluate,
  catch: (cause) => new IdempotencyStoreError({
    message: `Redis ${method} failed: ${String(cause)}`,
    backend: "redis",
    operation: method
  })
})

export const make = (redis: RedisExecutor, options?: { readonly prefix?: string }): Service => {
  const core = makeRedisStoreCore(redis, options)
  return {
    acquire: (command) => wrap("acquire", () => core.acquire(command)),
    commit: (command) => wrap("commit", () => core.commit(command)),
    renew: (command) => wrap("renew", () => core.renew(command)),
    release: (command) => wrap("release", () => core.release(command))
  }
}

export const layer = (redis: RedisExecutor, options?: { readonly prefix?: string }): Layer.Layer<Service> =>
  Layer.succeed(IdempotencyStore, make(redis, options))
