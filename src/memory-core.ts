import type {
  Acquire,
  AcquireDecision,
  Commit,
  MutationDecision,
  Outcome,
  Release,
  Renew
} from "./protocol.ts"

interface InFlightRecord {
  readonly status: "in_flight"
  readonly fingerprint: string
  readonly ownerToken: string
  readonly fence: number
  readonly leaseExpiresAt: number
}

interface CompletedRecord {
  readonly status: "completed"
  readonly fingerprint: string
  readonly fence: number
  readonly outcome: Outcome
  readonly expiresAt: number
}

export type MemoryRecord = InFlightRecord | CompletedRecord

export interface MemoryStoreCore {
  readonly acquire: (command: Acquire) => AcquireDecision
  readonly commit: (command: Commit) => MutationDecision
  readonly renew: (command: Renew) => MutationDecision
  readonly release: (command: Release) => MutationDecision
  readonly inspect: (namespace: string, key: string) => MemoryRecord | undefined
}

const storageKey = (namespace: string, key: string) => `${namespace.length}:${namespace}${key}`

export const makeMemoryStoreCore = (now: () => number): MemoryStoreCore => {
  const records = new Map<string, MemoryRecord>()

  const removeExpiredCompleted = (currentTime: number) => {
    for (const [key, record] of records) {
      if (record.status === "completed" && record.expiresAt <= currentTime) records.delete(key)
    }
  }

  const owns = (record: InFlightRecord, ownerToken: string, fence: number, currentTime: number) =>
    record.leaseExpiresAt > currentTime && record.ownerToken === ownerToken && record.fence === fence

  return {
    acquire(command) {
      const id = storageKey(command.namespace, command.key)
      const currentTime = now()
      removeExpiredCompleted(currentTime)
      const record = records.get(id)

      if (record === undefined) {
        const leaseExpiresAt = currentTime + command.leaseDurationMillis
        records.set(id, {
          status: "in_flight",
          fingerprint: command.fingerprint,
          ownerToken: command.ownerToken,
          fence: 1,
          leaseExpiresAt
        })
        return { _tag: "Acquired", ownerToken: command.ownerToken, fence: 1, leaseExpiresAt }
      }

      if (record.fingerprint !== command.fingerprint) return { _tag: "Conflict" }
      if (record.status === "completed") return { _tag: "Replayed", outcome: record.outcome }
      if (record.leaseExpiresAt > currentTime || command.takeover === false) {
        return { _tag: "InFlight", leaseExpiresAt: record.leaseExpiresAt }
      }

      const fence = record.fence + 1
      const leaseExpiresAt = currentTime + command.leaseDurationMillis
      records.set(id, {
        status: "in_flight",
        fingerprint: command.fingerprint,
        ownerToken: command.ownerToken,
        fence,
        leaseExpiresAt
      })
      return { _tag: "TakenOver", ownerToken: command.ownerToken, fence, leaseExpiresAt }
    },
    commit(command) {
      const id = storageKey(command.namespace, command.key)
      const record = records.get(id)
      if (record === undefined) return { _tag: "NotOwner" }
      if (record.status === "completed") return { _tag: "AlreadyCompleted" }
      if (!owns(record, command.ownerToken, command.fence, now())) {
        return { _tag: "NotOwner" }
      }
      records.set(id, {
        status: "completed",
        fingerprint: record.fingerprint,
        fence: record.fence,
        outcome: command.outcome,
        expiresAt: now() + command.retentionDurationMillis
      })
      return { _tag: "Applied" }
    },
    renew(command) {
      const id = storageKey(command.namespace, command.key)
      const record = records.get(id)
      if (record === undefined) return { _tag: "NotOwner" }
      if (record.status === "completed") return { _tag: "AlreadyCompleted" }
      if (!owns(record, command.ownerToken, command.fence, now())) {
        return { _tag: "NotOwner" }
      }
      records.set(id, { ...record, leaseExpiresAt: now() + command.leaseDurationMillis })
      return { _tag: "Applied" }
    },
    release(command) {
      const id = storageKey(command.namespace, command.key)
      const record = records.get(id)
      if (record === undefined) return { _tag: "NotOwner" }
      if (record.status === "completed") return { _tag: "AlreadyCompleted" }
      if (!owns(record, command.ownerToken, command.fence, now())) {
        return { _tag: "NotOwner" }
      }
      records.delete(id)
      return { _tag: "Applied" }
    },
    inspect(namespace, key) {
      const id = storageKey(namespace, key)
      const record = records.get(id)
      if (record?.status === "completed" && record.expiresAt <= now()) {
        records.delete(id)
        return undefined
      }
      return record
    }
  }
}
