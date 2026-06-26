import type { Acquire, Commit, Outcome, Release, Renew } from "./protocol.ts"

export interface OperationIdentity {
  readonly namespace: string
  readonly key: string
}

export interface Reservation extends OperationIdentity {
  readonly ownerToken: string
  readonly fence: number
}

export const acquireCommand = (
  identity: OperationIdentity,
  options: {
    readonly fingerprint: string
    readonly ownerToken: string
    readonly leaseDurationMillis: number
    readonly takeover?: boolean
  }
): Acquire => ({ ...identity, ...options })

export const renewCommand = (reservation: Reservation, leaseDurationMillis: number): Renew => ({
  ...reservation,
  leaseDurationMillis
})

export const releaseCommand = (reservation: Reservation): Release => reservation

export const commitCommand = (
  reservation: Reservation,
  outcome: Outcome,
  retentionDurationMillis: number
): Commit => ({ ...reservation, outcome, retentionDurationMillis })

export const fingerprintInput = (namespace: string, canonicalRequest: string): string =>
  `${namespace}\n1\n${canonicalRequest}`
