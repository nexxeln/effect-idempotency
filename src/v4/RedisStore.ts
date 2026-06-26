import { Effect, Layer } from "#effect"
import { makeRedisStoreCore, type RedisExecutor } from "../redis-core.ts"
import { IdempotencyStoreError } from "./Errors.ts"
import type { Service } from "./IdempotencyStore.ts"
import { IdempotencyStore } from "./IdempotencyStore.ts"

const wrap = <A>(method: string, evaluate: (signal: AbortSignal) => Promise<A>) => Effect.scoped(
  Effect.flatMap(Effect.abortSignal, (signal) => Effect.tryPromise({
    try: () => evaluate(signal),
    catch: (cause) => new IdempotencyStoreError({
      message: `Redis ${method} failed: ${String(cause)}`,
      backend: "redis",
      operation: method
    })
  }))
)

export const make = (redis: RedisExecutor, options?: { readonly prefix?: string }): Service => {
  const core = (signal: AbortSignal) => makeRedisStoreCore({
    send: (command, args) => redis.send(command, args, signal)
  }, options)
  return {
    acquire: (command) => wrap("acquire", (signal) => core(signal).acquire(command)),
    commit: (command) => wrap("commit", (signal) => core(signal).commit(command)),
    renew: (command) => wrap("renew", (signal) => core(signal).renew(command)),
    release: (command) => wrap("release", (signal) => core(signal).release(command))
  }
}

export const layer = (redis: RedisExecutor, options?: { readonly prefix?: string }): Layer.Layer<Service> =>
  Layer.succeed(IdempotencyStore, make(redis, options))
