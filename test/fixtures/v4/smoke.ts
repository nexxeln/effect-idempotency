import { Effect, Schema } from "effect"
import { Idempotency, IdempotencyStore } from "effect-idempotency/v4"

const result = await Effect.runPromise(Idempotency.run({
  namespace: "smoke",
  key: "v4",
  request: { value: 1 },
  requestSchema: Schema.Struct({ value: Schema.Number }),
  successSchema: Schema.String,
  ttl: "1 hour"
})(Effect.succeed("ok")).pipe(Effect.provide(IdempotencyStore.layerMemory)))

if (result !== "ok") throw new Error("Effect v4 package smoke test failed")
