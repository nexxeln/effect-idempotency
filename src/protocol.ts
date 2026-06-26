import type { JsonValue } from "./internal.ts"

export interface Outcome {
  readonly codecVersion: number
  readonly payload: JsonValue
}

export interface Acquire {
  readonly namespace: string
  readonly key: string
  readonly fingerprint: string
  readonly ownerToken: string
  readonly leaseDurationMillis: number
  readonly takeover?: boolean
}

export type AcquireDecision =
  | { readonly _tag: "Acquired"; readonly ownerToken: string; readonly fence: number; readonly leaseExpiresAt: number }
  | { readonly _tag: "TakenOver"; readonly ownerToken: string; readonly fence: number; readonly leaseExpiresAt: number }
  | { readonly _tag: "Replayed"; readonly outcome: Outcome }
  | { readonly _tag: "Conflict" }
  | { readonly _tag: "InFlight"; readonly leaseExpiresAt: number }

export interface Commit {
  readonly namespace: string
  readonly key: string
  readonly ownerToken: string
  readonly fence: number
  readonly outcome: Outcome
  readonly retentionDurationMillis: number
}

export interface Renew {
  readonly namespace: string
  readonly key: string
  readonly ownerToken: string
  readonly fence: number
  readonly leaseDurationMillis: number
}

export interface Release {
  readonly namespace: string
  readonly key: string
  readonly ownerToken: string
  readonly fence: number
}

export type MutationDecision =
  | { readonly _tag: "Applied" }
  | { readonly _tag: "NotOwner" }
  | { readonly _tag: "AlreadyCompleted" }
