import { describe, expect, test } from "bun:test"
import type { Acquire, AcquireDecision, Commit, MutationDecision, Release, Renew } from "../src/protocol.ts"

export interface ConformanceStore {
  readonly acquire: (command: Acquire) => AcquireDecision | Promise<AcquireDecision>
  readonly commit: (command: Commit) => MutationDecision | Promise<MutationDecision>
  readonly renew: (command: Renew) => MutationDecision | Promise<MutationDecision>
  readonly release: (command: Release) => MutationDecision | Promise<MutationDecision>
}

export interface StoreHarness {
  readonly store: ConformanceStore
  readonly expireLease: () => void | Promise<void>
  readonly expireOutcome: () => void | Promise<void>
}

const acquire = {
  namespace: "conformance.operation",
  key: "request-1",
  fingerprint: "fingerprint-1",
  ownerToken: "owner-1",
  leaseDurationMillis: 50
} satisfies Acquire

export const storeConformance = (name: string, make: () => StoreHarness | Promise<StoreHarness>) => {
  describe(`${name} store conformance`, () => {
    test("reserves one owner and distinguishes retries from conflicts", async () => {
      const { store } = await make()
      expect(await store.acquire(acquire)).toMatchObject({ _tag: "Acquired", fence: 1 })
      expect(await store.acquire({ ...acquire, ownerToken: "owner-2" })).toMatchObject({ _tag: "InFlight" })
      expect(await store.acquire({
        ...acquire,
        ownerToken: "owner-3",
        fingerprint: "different"
      })).toEqual({ _tag: "Conflict" })
    })

    test("commits an immutable replayable outcome", async () => {
      const { store } = await make()
      const reservation = await store.acquire(acquire)
      if (reservation._tag !== "Acquired") throw new Error("expected acquisition")
      const ownership = {
        namespace: acquire.namespace,
        key: acquire.key,
        ownerToken: reservation.ownerToken,
        fence: reservation.fence
      }
      expect(await store.commit({
        ...ownership,
        outcome: { codecVersion: 1, payload: { id: "result-1" } },
        retentionDurationMillis: 50
      })).toEqual({ _tag: "Applied" })
      expect(await store.acquire({ ...acquire, ownerToken: "owner-2" })).toEqual({
        _tag: "Replayed",
        outcome: { codecVersion: 1, payload: { id: "result-1" } }
      })
      expect(await store.commit({
        ...ownership,
        outcome: { codecVersion: 1, payload: { id: "result-2" } },
        retentionDurationMillis: 50
      })).toEqual({ _tag: "AlreadyCompleted" })
    })

    test("expires ownership before takeover and fences the old owner", async () => {
      const { store, expireLease } = await make()
      const first = await store.acquire(acquire)
      if (first._tag !== "Acquired") throw new Error("expected acquisition")
      await expireLease()
      const ownership = {
        namespace: acquire.namespace,
        key: acquire.key,
        ownerToken: first.ownerToken,
        fence: first.fence
      }
      expect(await store.renew({ ...ownership, leaseDurationMillis: 50 })).toEqual({ _tag: "NotOwner" })
      expect(await store.release(ownership)).toEqual({ _tag: "NotOwner" })
      const second = await store.acquire({ ...acquire, ownerToken: "owner-2" })
      expect(second).toMatchObject({ _tag: "TakenOver", fence: 2 })
      expect(await store.commit({
        ...ownership,
        outcome: { codecVersion: 1, payload: "stale" },
        retentionDurationMillis: 50
      })).toEqual({ _tag: "NotOwner" })
    })

    test("can leave an expired reservation in flight when takeover is disabled", async () => {
      const { store, expireLease } = await make()
      await store.acquire(acquire)
      await expireLease()
      expect(await store.acquire({
        ...acquire,
        ownerToken: "owner-2",
        takeover: false
      })).toMatchObject({ _tag: "InFlight" })
    })

    test("treats an expired completed outcome as absent", async () => {
      const { store, expireOutcome } = await make()
      const first = await store.acquire(acquire)
      if (first._tag !== "Acquired") throw new Error("expected acquisition")
      await store.commit({
        namespace: acquire.namespace,
        key: acquire.key,
        ownerToken: first.ownerToken,
        fence: first.fence,
        outcome: { codecVersion: 1, payload: "done" },
        retentionDurationMillis: 50
      })
      await expireOutcome()
      expect(await store.acquire({ ...acquire, ownerToken: "owner-2" })).toMatchObject({
        _tag: "Acquired",
        fence: 1
      })
    })
  })
}
