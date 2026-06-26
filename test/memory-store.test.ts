import { describe, expect, test } from "bun:test"
import { makeMemoryStoreCore } from "../src/memory-core.ts"
import { storeConformance } from "./store-conformance.ts"

storeConformance("memory", () => {
  let now = 1_000
  return {
    store: makeMemoryStoreCore(() => now),
    expireLease: () => { now += 51 },
    expireOutcome: () => { now += 51 }
  }
})

describe("memory store protocol", () => {
  test("reserves one owner and distinguishes in-flight retries from conflicts", () => {
    const store = makeMemoryStoreCore(() => 1_000)
    const acquire = {
      namespace: "charges.create",
      key: "request-1",
      fingerprint: "same-request",
      ownerToken: "owner-1",
      leaseDurationMillis: 5_000
    }

    expect(store.acquire(acquire)).toEqual({
      _tag: "Acquired",
      ownerToken: "owner-1",
      fence: 1,
      leaseExpiresAt: 6_000
    })
    expect(store.acquire({ ...acquire, ownerToken: "owner-2" })).toEqual({
      _tag: "InFlight",
      leaseExpiresAt: 6_000
    })
    expect(store.acquire({ ...acquire, fingerprint: "different-request", ownerToken: "owner-3" })).toEqual({
      _tag: "Conflict"
    })
  })

  test("commits an immutable outcome that exact retries replay", () => {
    const store = makeMemoryStoreCore(() => 1_000)
    const acquired = store.acquire({
      namespace: "charges.create",
      key: "request-1",
      fingerprint: "same-request",
      ownerToken: "owner-1",
      leaseDurationMillis: 5_000
    })
    if (acquired._tag !== "Acquired") throw new Error("expected acquisition")

    expect(store.commit({
      namespace: "charges.create",
      key: "request-1",
      ownerToken: acquired.ownerToken,
      fence: acquired.fence,
      outcome: { codecVersion: 1, payload: { chargeId: "ch_1" } },
      retentionDurationMillis: 60_000
    })).toEqual({ _tag: "Applied" })

    expect(store.acquire({
      namespace: "charges.create",
      key: "request-1",
      fingerprint: "same-request",
      ownerToken: "owner-2",
      leaseDurationMillis: 5_000
    })).toEqual({
      _tag: "Replayed",
      outcome: { codecVersion: 1, payload: { chargeId: "ch_1" } }
    })

    expect(store.commit({
      namespace: "charges.create",
      key: "request-1",
      ownerToken: acquired.ownerToken,
      fence: acquired.fence,
      outcome: { codecVersion: 1, payload: { chargeId: "ch_2" } },
      retentionDurationMillis: 60_000
    })).toEqual({ _tag: "AlreadyCompleted" })
  })

  test("fences an expired owner after takeover", () => {
    let now = 1_000
    const store = makeMemoryStoreCore(() => now)
    const base = {
      namespace: "jobs.run",
      key: "job-1",
      fingerprint: "job-payload",
      leaseDurationMillis: 1_000
    }
    const first = store.acquire({ ...base, ownerToken: "owner-1" })
    if (first._tag !== "Acquired") throw new Error("expected acquisition")

    now = 2_001
    expect(store.acquire({ ...base, ownerToken: "owner-2" })).toEqual({
      _tag: "TakenOver",
      ownerToken: "owner-2",
      fence: 2,
      leaseExpiresAt: 3_001
    })
    expect(store.commit({
      namespace: base.namespace,
      key: base.key,
      ownerToken: first.ownerToken,
      fence: first.fence,
      outcome: { codecVersion: 1, payload: "stale" },
      retentionDurationMillis: 60_000
    })).toEqual({ _tag: "NotOwner" })
  })

  test("rejects mutations from an owner whose lease has expired", () => {
    let now = 1_000
    const store = makeMemoryStoreCore(() => now)
    const acquired = store.acquire({
      namespace: "jobs.run",
      key: "job-expired",
      fingerprint: "job-payload",
      ownerToken: "owner-1",
      leaseDurationMillis: 1_000
    })
    if (acquired._tag !== "Acquired") throw new Error("expected acquisition")

    now = 2_001
    expect(store.commit({
      namespace: "jobs.run",
      key: "job-expired",
      ownerToken: acquired.ownerToken,
      fence: acquired.fence,
      outcome: { codecVersion: 1, payload: "stale" },
      retentionDurationMillis: 60_000
    })).toEqual({ _tag: "NotOwner" })
    expect(store.renew({
      namespace: "jobs.run",
      key: "job-expired",
      ownerToken: acquired.ownerToken,
      fence: acquired.fence,
      leaseDurationMillis: 1_000
    })).toEqual({ _tag: "NotOwner" })
    expect(store.release({
      namespace: "jobs.run",
      key: "job-expired",
      ownerToken: acquired.ownerToken,
      fence: acquired.fence
    })).toEqual({ _tag: "NotOwner" })
  })

  test("renews and releases only the current reservation", () => {
    let now = 1_000
    const store = makeMemoryStoreCore(() => now)
    const acquired = store.acquire({
      namespace: "jobs.run",
      key: "job-1",
      fingerprint: "job-payload",
      ownerToken: "owner-1",
      leaseDurationMillis: 1_000
    })
    if (acquired._tag !== "Acquired") throw new Error("expected acquisition")

    now = 1_500
    expect(store.renew({
      namespace: "jobs.run",
      key: "job-1",
      ownerToken: acquired.ownerToken,
      fence: acquired.fence,
      leaseDurationMillis: 2_000
    })).toEqual({ _tag: "Applied" })
    expect(store.inspect("jobs.run", "job-1")).toMatchObject({ leaseExpiresAt: 3_500 })
    expect(store.release({
      namespace: "jobs.run",
      key: "job-1",
      ownerToken: "not-owner",
      fence: acquired.fence
    })).toEqual({ _tag: "NotOwner" })
    expect(store.release({
      namespace: "jobs.run",
      key: "job-1",
      ownerToken: acquired.ownerToken,
      fence: acquired.fence
    })).toEqual({ _tag: "Applied" })
    expect(store.inspect("jobs.run", "job-1")).toBeUndefined()
  })

  test("treats a completed record as absent after retention expiry", () => {
    let now = 1_000
    const store = makeMemoryStoreCore(() => now)
    const command = {
      namespace: "orders.create",
      key: "request-1",
      fingerprint: "request",
      ownerToken: "owner-1",
      leaseDurationMillis: 1_000
    }
    const acquired = store.acquire(command)
    if (acquired._tag !== "Acquired") throw new Error("expected acquisition")
    store.commit({
      namespace: command.namespace,
      key: command.key,
      ownerToken: acquired.ownerToken,
      fence: acquired.fence,
      outcome: { codecVersion: 1, payload: "order-1" },
      retentionDurationMillis: 2_000
    })

    now = 3_001
    const acquire = store.acquire
    expect(acquire({ ...command, ownerToken: "owner-2" })).toEqual({
      _tag: "Acquired",
      ownerToken: "owner-2",
      fence: 1,
      leaseExpiresAt: 4_001
    })
  })

  test("sweeps unrelated completed records after retention expiry", () => {
    let now = 1_000
    const store = makeMemoryStoreCore(() => now)
    const first = store.acquire({
      namespace: "orders.create",
      key: "old",
      fingerprint: "old",
      ownerToken: "owner-1",
      leaseDurationMillis: 1_000
    })
    if (first._tag !== "Acquired") throw new Error("expected acquisition")
    store.commit({
      namespace: "orders.create",
      key: "old",
      ownerToken: first.ownerToken,
      fence: first.fence,
      outcome: { codecVersion: 1, payload: "done" },
      retentionDurationMillis: 50
    })

    now += 51
    store.acquire({
      namespace: "orders.create",
      key: "new",
      fingerprint: "new",
      ownerToken: "owner-2",
      leaseDurationMillis: 1_000
    })
    expect(store.inspect("orders.create", "old")).toBeUndefined()
  })
})
