export interface ConfigInput {
  readonly namespace: string
  readonly key: string
  readonly ttlMillis: number
  readonly leaseMillis: number
  readonly heartbeatMillis: number | undefined
  readonly inFlight:
    | { readonly _tag: "FailFast" }
    | { readonly _tag: "Wait"; readonly timeoutMillis: number; readonly pollMillis: number }
  readonly codecVersion: number
}

export type NormalizedConfig = ConfigInput

type InvalidConfig = { readonly _tag: "Invalid"; readonly field: string; readonly message: string }

export type ConfigResult =
  | { readonly _tag: "Valid"; readonly config: NormalizedConfig }
  | InvalidConfig

const positiveFinite = (field: string, value: number): InvalidConfig | undefined =>
  Number.isFinite(value) && value > 0
    ? undefined
    : { _tag: "Invalid", field, message: `${field} must be a positive finite duration` }

export const normalizeConfig = (input: ConfigInput): ConfigResult => {
  if (input.namespace.length === 0) {
    return { _tag: "Invalid", field: "namespace", message: "namespace must not be empty" }
  }
  if (input.key.length === 0 || input.key.length > 255) {
    return { _tag: "Invalid", field: "key", message: "key must contain between 1 and 255 characters" }
  }
  if (!Number.isSafeInteger(input.codecVersion) || input.codecVersion < 1) {
    return { _tag: "Invalid", field: "codecVersion", message: "codecVersion must be a positive safe integer" }
  }
  for (const [field, value] of [
    ["ttl", input.ttlMillis],
    ["lease", input.leaseMillis],
    ["heartbeat", input.heartbeatMillis],
    ["inFlight.timeout", input.inFlight._tag === "Wait" ? input.inFlight.timeoutMillis : undefined],
    ["inFlight.poll", input.inFlight._tag === "Wait" ? input.inFlight.pollMillis : undefined]
  ] as const) {
    if (value !== undefined) {
      const invalid = positiveFinite(field, value)
      if (invalid) return invalid
    }
  }
  if (input.heartbeatMillis !== undefined && input.heartbeatMillis * 3 > input.leaseMillis) {
    return {
      _tag: "Invalid",
      field: "heartbeat",
      message: "heartbeat must not exceed one third of the lease"
    }
  }
  return { _tag: "Valid", config: input }
}
