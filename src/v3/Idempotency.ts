import { Clock, Duration, Effect, Schema } from "effect"
import { acquireCommand, commitCommand, fingerprintInput, releaseCommand, renewCommand } from "../commands.ts"
import { normalizeConfig } from "../config.ts"
import { asJsonValue, canonicalizeJson, sha256 } from "../internal.ts"
import type { AcquireDecision } from "../protocol.ts"
import {
  IdempotencyConflict,
  IdempotencyConfigError,
  type IdempotencyError,
  IdempotencyInFlight,
  IdempotencyLeaseLost,
  IdempotencySerializationError,
  IdempotencyTimeout
} from "./Errors.ts"
import { IdempotencyStore, type Service as IdempotencyStoreService } from "./IdempotencyStore.ts"

export type InFlightPolicy =
  | { readonly _tag: "FailFast" }
  | { readonly _tag: "Wait"; readonly timeout: Duration.DurationInput; readonly poll?: Duration.DurationInput }

export const failFast: InFlightPolicy = { _tag: "FailFast" }

export const wait = (options: {
  readonly timeout: Duration.DurationInput
  readonly poll?: Duration.DurationInput
}): InFlightPolicy => ({ _tag: "Wait", ...options })

export interface RunOptions<Request, A, RequestEncoded, AEncoded, RequestContext, AContext> {
  readonly namespace: string
  readonly key: string
  readonly request: Request
  readonly requestSchema: Schema.Schema<Request, RequestEncoded, RequestContext>
  readonly successSchema: Schema.Schema<A, AEncoded, AContext>
  readonly ttl: Duration.DurationInput
  readonly lease?: Duration.DurationInput
  readonly heartbeat?: Duration.DurationInput | false
  readonly inFlight?: InFlightPolicy
  readonly takeover?: boolean
  readonly codecVersion?: number
}

const serializationError = (operation: IdempotencySerializationError["operation"]) =>
  (cause: unknown) => new IdempotencySerializationError({ operation, details: String(cause) })

export const run = <Request, A, RequestEncoded, AEncoded, RequestContext, AContext>(
  options: RunOptions<Request, A, RequestEncoded, AEncoded, RequestContext, AContext>
) => <E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<
  A,
  E | IdempotencyError,
  R | RequestContext | AContext | IdempotencyStoreService
> => Effect.gen(function*() {
  const inFlight = options.inFlight ?? failFast
  const normalized = normalizeConfig({
    namespace: options.namespace,
    key: options.key,
    ttlMillis: Duration.toMillis(options.ttl),
    leaseMillis: Duration.toMillis(options.lease ?? "60 seconds"),
    heartbeatMillis: options.heartbeat === false
      ? undefined
      : Duration.toMillis(options.heartbeat ?? Duration.millis(Duration.toMillis(options.lease ?? "60 seconds") / 3)),
    inFlight: inFlight._tag === "Wait"
      ? {
        _tag: "Wait",
        timeoutMillis: Duration.toMillis(inFlight.timeout),
        pollMillis: Duration.toMillis(inFlight.poll ?? "50 millis")
      }
      : { _tag: "FailFast" },
    codecVersion: options.codecVersion ?? 1
  })
  if (normalized._tag === "Invalid") {
    return yield* new IdempotencyConfigError({ field: normalized.field, message: normalized.message })
  }
  const config = normalized.config

  const store = yield* IdempotencyStore
  const encodedRequest = yield* Schema.encodeUnknown(options.requestSchema)(options.request).pipe(
    Effect.mapError(serializationError("encode-request"))
  )
  const canonicalRequest = yield* Effect.try({
    try: () => canonicalizeJson(encodedRequest),
    catch: serializationError("encode-request")
  })
  const fingerprint = yield* Effect.promise(() => sha256(fingerprintInput(options.namespace, canonicalRequest)))
  const ownerToken = crypto.randomUUID()
  const waitStartedAt = yield* Clock.currentTimeMillis

  const identity = { namespace: options.namespace, key: options.key }
  const acquire = (): Effect.Effect<AcquireDecision, IdempotencyError> => store.acquire(acquireCommand(identity, {
    fingerprint,
    ownerToken,
    leaseDurationMillis: config.leaseMillis,
    takeover: options.takeover
  }))

  let decision = yield* acquire()
  while (decision._tag === "InFlight" && config.inFlight._tag === "Wait") {
    const now = yield* Clock.currentTimeMillis
    if (now - waitStartedAt >= config.inFlight.timeoutMillis) {
      return yield* new IdempotencyTimeout({ namespace: options.namespace, key: options.key })
    }
    yield* Effect.sleep(config.inFlight.pollMillis)
    decision = yield* acquire()
  }

  if (decision._tag === "Conflict") {
    return yield* new IdempotencyConflict({ namespace: options.namespace, key: options.key })
  }
  if (decision._tag === "InFlight") {
    return yield* new IdempotencyInFlight({
      namespace: options.namespace,
      key: options.key,
      leaseExpiresAt: decision.leaseExpiresAt
    })
  }
  if (decision._tag === "Replayed") {
    if (decision.outcome.codecVersion !== config.codecVersion) {
      return yield* new IdempotencySerializationError({
        operation: "decode-success",
        details: "Unsupported persisted outcome"
      })
    }
    return yield* Schema.decodeUnknown(options.successSchema)(decision.outcome.payload).pipe(
      Effect.mapError(serializationError("decode-success"))
    )
  }

  const reservation = decision
  const ownership = {
    ...identity,
    ownerToken: reservation.ownerToken,
    fence: reservation.fence
  }
  const release = store.release(releaseCommand(ownership)).pipe(
    Effect.tapError((error) => Effect.logWarning("Failed to release idempotency reservation", error)),
    Effect.ignore
  )

  const guardedEffect = config.heartbeatMillis === undefined
    ? effect
    : Effect.raceFirst(
      effect,
      Effect.forever(
        Effect.sleep(config.heartbeatMillis).pipe(
          Effect.andThen(store.renew(renewCommand(ownership, config.leaseMillis))),
          Effect.flatMap((renewed) => renewed._tag === "Applied"
            ? Effect.void
            : new IdempotencyLeaseLost({ namespace: options.namespace, key: options.key }))
        )
      )
    )

  return yield* Effect.gen(function*() {
    const value = yield* guardedEffect
    const encodedSuccess = yield* Schema.encodeUnknown(options.successSchema)(value).pipe(
      Effect.mapError(serializationError("encode-success"))
    )
    const payload = yield* Effect.try({
      try: () => asJsonValue(encodedSuccess),
      catch: serializationError("encode-success")
    })
    const committed = yield* store.commit(commitCommand(
      ownership,
      { codecVersion: config.codecVersion, payload },
      config.ttlMillis
    ))
    if (committed._tag !== "Applied") {
      return yield* new IdempotencyLeaseLost({ namespace: options.namespace, key: options.key })
    }
    return value
  }).pipe(Effect.ensuring(release))
}).pipe(Effect.withSpan("effect-idempotency.run", {
  attributes: { "idempotency.namespace": options.namespace }
}))
