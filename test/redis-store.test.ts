import { afterAll, beforeAll, describe, expect, test } from "bun:test"
import { RedisClient } from "bun"
import { makeRedisStoreCore } from "../src/redis-core.ts"
import { storeConformance } from "./store-conformance.ts"

const port = 16_379
let server: ReturnType<typeof Bun.spawn>
let client: RedisClient

beforeAll(async () => {
  server = Bun.spawn([
    "redis-server",
    "--port", String(port),
    "--save", "",
    "--appendonly", "no"
  ], { stdout: "ignore", stderr: "ignore" })
  client = new RedisClient(`redis://127.0.0.1:${port}`)
  for (let attempt = 0; attempt < 50; attempt++) {
    try {
      await client.connect()
      return
    } catch {
      await Bun.sleep(20)
    }
  }
  throw new Error("Redis test server did not start")
})

afterAll(() => {
  client.close()
  server.kill()
})

storeConformance("Redis", () => ({
  store: makeRedisStoreCore({
    send: (command, args) => client.send(command, [...args])
  }, { prefix: `conformance:${crypto.randomUUID()}:` }),
  expireLease: () => Bun.sleep(60),
  expireOutcome: () => Bun.sleep(60)
}))

describe("Redis store protocol", () => {
  test("atomically reserves, completes, and replays", async () => {
    const store = makeRedisStoreCore({
      send: (command, args) => client.send(command, [...args])
    }, { prefix: `test:${crypto.randomUUID()}:` })
    const command = {
      namespace: "charges.create",
      key: "request-1",
      fingerprint: "request",
      ownerToken: "owner-1",
      leaseDurationMillis: 1_000
    }
    const acquired = await store.acquire(command)
    expect(acquired._tag).toBe("Acquired")
    if (acquired._tag !== "Acquired") return

    expect(await store.acquire({ ...command, ownerToken: "owner-2" })).toMatchObject({ _tag: "InFlight" })
    expect(await store.commit({
      namespace: command.namespace,
      key: command.key,
      ownerToken: acquired.ownerToken,
      fence: acquired.fence,
      outcome: { codecVersion: 1, payload: { id: "ch_1" } },
      retentionDurationMillis: 60_000
    })).toEqual({ _tag: "Applied" })
    expect(await store.acquire({ ...command, ownerToken: "owner-3" })).toEqual({
      _tag: "Replayed",
      outcome: { codecVersion: 1, payload: { id: "ch_1" } }
    })
  })

  test("rejects commit and renewal after lease expiry", async () => {
    const store = makeRedisStoreCore({
      send: (command, args) => client.send(command, [...args])
    }, { prefix: `test:${crypto.randomUUID()}:` })
    const acquired = await store.acquire({
      namespace: "jobs.run",
      key: "job-1",
      fingerprint: "request",
      ownerToken: "owner-1",
      leaseDurationMillis: 20
    })
    if (acquired._tag !== "Acquired") throw new Error("expected acquisition")
    await Bun.sleep(30)

    expect(await store.renew({
      namespace: "jobs.run",
      key: "job-1",
      ownerToken: acquired.ownerToken,
      fence: acquired.fence,
      leaseDurationMillis: 20
    })).toEqual({ _tag: "NotOwner" })
    expect(await store.commit({
      namespace: "jobs.run",
      key: "job-1",
      ownerToken: acquired.ownerToken,
      fence: acquired.fence,
      outcome: { codecVersion: 1, payload: "stale" },
      retentionDurationMillis: 60_000
    })).toEqual({ _tag: "NotOwner" })
  })

  test("eventually removes abandoned reservations", async () => {
    const store = makeRedisStoreCore({
      send: (command, args) => client.send(command, [...args])
    }, { prefix: `test:${crypto.randomUUID()}:` })
    const command = {
      namespace: "jobs.run",
      key: "abandoned",
      fingerprint: "request",
      ownerToken: "owner-1",
      leaseDurationMillis: 20
    }
    expect(await store.acquire(command)).toMatchObject({ _tag: "Acquired", fence: 1 })
    await Bun.sleep(60)
    expect(await store.acquire({ ...command, ownerToken: "owner-2" })).toMatchObject({
      _tag: "Acquired",
      fence: 1
    })
  })
})
