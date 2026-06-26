import { Effect, Schema } from "effect"
import { Idempotency, IdempotencyStore } from "effect-idempotency"

const result = await Effect.runPromise(Idempotency.run({
  namespace: "smoke",
  key: "v3",
  request: { value: 1 },
  requestSchema: Schema.Struct({ value: Schema.Number }),
  successSchema: Schema.String,
  ttl: "1 hour"
})(Effect.succeed("ok")).pipe(Effect.provide(IdempotencyStore.layerMemory)))

if (result !== "ok") throw new Error("Effect v3 package smoke test failed")
