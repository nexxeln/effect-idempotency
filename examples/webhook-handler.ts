import { Console, Effect, Schema } from "effect"
import { Idempotency, IdempotencyStore } from "effect-idempotency"

const InvoicePaid = Schema.Struct({
  eventId: Schema.String,
  eventType: Schema.Literal("invoice.paid"),
  invoiceId: Schema.String,
  accountId: Schema.String
})

const WebhookReceipt = Schema.Struct({
  eventId: Schema.String,
  processed: Schema.Boolean
})

type InvoicePaid = typeof InvoicePaid.Type

const creditedInvoices = new Set<string>()
let emailsSent = 0

const applyInvoicePaid = (event: InvoicePaid) => Effect.gen(function*() {
  yield* Effect.sleep("40 millis")
  creditedInvoices.add(event.invoiceId)
  emailsSent++
  return { eventId: event.eventId, processed: true }
})

const handleWebhook = (event: InvoicePaid) =>
  Idempotency.run({
    namespace: "webhooks.billing.invoice-paid",
    key: event.eventId,
    request: event,
    requestSchema: InvoicePaid,
    successSchema: WebhookReceipt,
    ttl: "7 days",
    inFlight: Idempotency.wait({ timeout: "2 seconds", poll: "10 millis" })
  })(applyInvoicePaid(event))

const delivery = {
  eventId: "evt_01JABY5K",
  eventType: "invoice.paid" as const,
  invoiceId: "inv_9001",
  accountId: "acct_123"
}

const program = Effect.gen(function*() {
  // Providers commonly deliver the same event more than once.
  const receipts = yield* Effect.all([
    handleWebhook(delivery),
    handleWebhook(delivery),
    handleWebhook(delivery)
  ], { concurrency: "unbounded" })

  yield* Console.log("Webhook receipts:", receipts)
  yield* Console.log("Credited invoices:", [...creditedInvoices])
  yield* Console.log("Emails sent:", emailsSent)
}).pipe(Effect.provide(IdempotencyStore.layerMemory))

await Effect.runPromise(program)
