import { Console, Effect, Schema } from "effect"
import { Idempotency, IdempotencyStore } from "effect-idempotency"

const FulfillOrder = Schema.Struct({
  messageId: Schema.String,
  orderId: Schema.String,
  warehouseId: Schema.String
})

const Fulfillment = Schema.Struct({
  fulfillmentId: Schema.String,
  orderId: Schema.String,
  status: Schema.Literal("queued")
})

type FulfillOrder = typeof FulfillOrder.Type

let fulfillmentRows = 0
let acknowledgements = 0

const insertFulfillment = (message: FulfillOrder) => Effect.gen(function*() {
  fulfillmentRows++
  yield* Effect.sleep("60 millis")
  return {
    fulfillmentId: `ful_${message.orderId}`,
    orderId: message.orderId,
    status: "queued" as const
  }
})

const consume = (message: FulfillOrder) => Effect.gen(function*() {
  const fulfillment = yield* Idempotency.run({
    namespace: "queue.fulfillment.create",
    key: message.messageId,
    request: message,
    requestSchema: FulfillOrder,
    successSchema: Fulfillment,
    ttl: "14 days",
    inFlight: Idempotency.wait({ timeout: "5 seconds" })
  })(insertFulfillment(message))

  // A delivery is acknowledged after either execution or a safe replay.
  acknowledgements++
  return fulfillment
})

const message = {
  messageId: "msg_order_981",
  orderId: "order_981",
  warehouseId: "warehouse_east"
}

const program = Effect.gen(function*() {
  // Simulate redelivery to multiple consumers after an acknowledgement timeout.
  const results = yield* Effect.all([
    consume(message),
    consume(message),
    consume(message)
  ], { concurrency: "unbounded" })

  yield* Console.log("Consumer results:", results)
  yield* Console.log("Fulfillment rows inserted:", fulfillmentRows)
  yield* Console.log("Deliveries acknowledged:", acknowledgements)
}).pipe(Effect.provide(IdempotencyStore.layerMemory))

await Effect.runPromise(program)
