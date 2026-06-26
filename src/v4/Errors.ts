import { Schema } from "#effect"

export class IdempotencyConflict extends Schema.TaggedErrorClass<IdempotencyConflict>()(
  "IdempotencyConflict",
  { namespace: Schema.String, key: Schema.String }
) {
  override get message() {
    return `Idempotency key ${this.key} was already used for a different ${this.namespace} request`
  }
}

export class IdempotencyInFlight extends Schema.TaggedErrorClass<IdempotencyInFlight>()(
  "IdempotencyInFlight",
  { namespace: Schema.String, key: Schema.String, leaseExpiresAt: Schema.Number }
) {
  override get message() {
    return `Idempotency key ${this.key} is already in flight for ${this.namespace}`
  }
}

export class IdempotencyTimeout extends Schema.TaggedErrorClass<IdempotencyTimeout>()(
  "IdempotencyTimeout",
  { namespace: Schema.String, key: Schema.String }
) {
  override get message() {
    return `Timed out waiting for idempotency key ${this.key} in ${this.namespace}`
  }
}

export class IdempotencyLeaseLost extends Schema.TaggedErrorClass<IdempotencyLeaseLost>()(
  "IdempotencyLeaseLost",
  { namespace: Schema.String, key: Schema.String }
) {
  override get message() {
    return `Lost the lease for idempotency key ${this.key} in ${this.namespace}`
  }
}

export class IdempotencyStoreError extends Schema.TaggedErrorClass<IdempotencyStoreError>()(
  "IdempotencyStoreError",
  { message: Schema.String, backend: Schema.String, operation: Schema.String }
) {}

export class IdempotencySerializationError extends Schema.TaggedErrorClass<IdempotencySerializationError>()(
  "IdempotencySerializationError",
  {
    operation: Schema.Literals(["encode-request", "encode-success", "decode-success", "crypto"]),
    details: Schema.String
  }
) {
  override get message() {
    return `Could not ${this.operation.replaceAll("-", " ")} for idempotency: ${this.details}`
  }
}

export class IdempotencyConfigError extends Schema.TaggedErrorClass<IdempotencyConfigError>()(
  "IdempotencyConfigError",
  { field: Schema.String, message: Schema.String }
) {}

export type IdempotencyError =
  | IdempotencyConflict
  | IdempotencyInFlight
  | IdempotencyTimeout
  | IdempotencyLeaseLost
  | IdempotencyStoreError
  | IdempotencySerializationError
  | IdempotencyConfigError
