import { Console, Effect, Schema } from "effect"
import { Idempotency, IdempotencyStore } from "effect-idempotency"

const ProvisionDatabase = Schema.Struct({
  projectId: Schema.String,
  region: Schema.String,
  plan: Schema.Literal("starter", "production")
})

const Database = Schema.Struct({
  id: Schema.String,
  hostname: Schema.String,
  status: Schema.Literal("ready")
})

type ProvisionDatabase = typeof ProvisionDatabase.Type

let cloudApiCalls = 0

const provisionDatabase = (request: ProvisionDatabase) => Effect.gen(function*() {
  cloudApiCalls++
  yield* Effect.sleep("250 millis")
  return {
    id: `db_${request.projectId}`,
    hostname: `${request.projectId}.${request.region}.db.example.com`,
    status: "ready" as const
  }
})

const startProvisioning = (operationId: string, request: ProvisionDatabase) =>
  Idempotency.run({
    namespace: "cloud.databases.provision",
    key: operationId,
    request,
    requestSchema: ProvisionDatabase,
    successSchema: Database,
    ttl: "30 days",
    lease: "300 millis",
    heartbeat: "75 millis",
    inFlight: Idempotency.wait({ timeout: "2 seconds", poll: "20 millis" })
  })(provisionDatabase(request))

const request = {
  projectId: "project_77",
  region: "iad1",
  plan: "production" as const
}

const program = Effect.gen(function*() {
  // A control plane may retry a long-running provisioning command while the
  // original worker is still active. Heartbeats retain ownership during work.
  const databases = yield* Effect.all([
    startProvisioning("op_01JAC0V7", request),
    startProvisioning("op_01JAC0V7", request)
  ], { concurrency: "unbounded" })

  yield* Console.log("Provisioning results:", databases)
  yield* Console.log("Cloud API calls:", cloudApiCalls)
}).pipe(Effect.provide(IdempotencyStore.layerMemory))

await Effect.runPromise(program)
