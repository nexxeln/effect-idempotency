import { Console, Effect, Schema } from "effect"
import { Idempotency, IdempotencyStore } from "effect-idempotency"

const PaymentRequest = Schema.Struct({
  customerId: Schema.String,
  amountInCents: Schema.Number,
  currency: Schema.String
})

const Payment = Schema.Struct({
  id: Schema.String,
  customerId: Schema.String,
  amountInCents: Schema.Number,
  currency: Schema.String,
  status: Schema.Literal("succeeded")
})

type PaymentRequest = typeof PaymentRequest.Type

let gatewayCalls = 0

const paymentGateway = {
  charge: (request: PaymentRequest) => Effect.gen(function*() {
    gatewayCalls++
    yield* Effect.sleep("75 millis")
    return {
      id: "pay_7f3a",
      ...request,
      status: "succeeded" as const
    }
  })
}

const postPayment = (headers: { readonly idempotencyKey: string }, body: PaymentRequest) =>
  Idempotency.run({
    namespace: "api.payments.create",
    key: headers.idempotencyKey,
    request: body,
    requestSchema: PaymentRequest,
    successSchema: Payment,
    ttl: "24 hours",
    inFlight: Idempotency.wait({ timeout: "5 seconds" })
  })(paymentGateway.charge(body))

const body = {
  customerId: "cus_42",
  amountInCents: 12_500,
  currency: "usd"
}

const program = Effect.gen(function*() {
  // The client retries before the first HTTP response arrives.
  const responses = yield* Effect.all([
    postPayment({ idempotencyKey: "req_018f" }, body),
    postPayment({ idempotencyKey: "req_018f" }, body)
  ], { concurrency: "unbounded" })

  yield* Console.log("Payment responses:", responses)
  yield* Console.log("Gateway calls:", gatewayCalls)
}).pipe(Effect.provide(IdempotencyStore.layerMemory))

await Effect.runPromise(program)
