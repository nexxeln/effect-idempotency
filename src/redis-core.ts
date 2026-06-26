import type { Acquire, AcquireDecision, Commit, MutationDecision, Release, Renew } from "./protocol.ts"
import { sha256 } from "./internal.ts"

export interface RedisExecutor {
  readonly send: (command: string, args: ReadonlyArray<string>, signal?: AbortSignal) => Promise<unknown>
}

export interface RedisStoreCore {
  readonly acquire: (command: Acquire) => Promise<AcquireDecision>
  readonly commit: (command: Commit) => Promise<MutationDecision>
  readonly renew: (command: Renew) => Promise<MutationDecision>
  readonly release: (command: Release) => Promise<MutationDecision>
}

const redisKey = async (prefix: string, namespace: string, key: string) =>
  `${prefix}${await sha256(`${namespace.length}:${namespace}${key}`)}`

const nowMillis = `
local time = redis.call("TIME")
local now = (tonumber(time[1]) * 1000) + math.floor(tonumber(time[2]) / 1000)
`

const acquireLua = `${nowMillis}
local status = redis.call("HGET", KEYS[1], "status")
local fingerprint = redis.call("HGET", KEYS[1], "fingerprint")
local expires = tonumber(redis.call("HGET", KEYS[1], "expires") or "0")

if not status or (status == "completed" and expires <= now) then
  local lease_expires = now + tonumber(ARGV[4])
  redis.call("DEL", KEYS[1])
  redis.call("HSET", KEYS[1],
    "status", "in_flight", "fingerprint", ARGV[1], "owner", ARGV[2],
    "fence", "1", "lease_expires", tostring(lease_expires))
  redis.call("PEXPIREAT", KEYS[1], lease_expires + tonumber(ARGV[4]))
  return { "Acquired", ARGV[2], "1", tostring(lease_expires) }
end

if fingerprint ~= ARGV[1] then return { "Conflict" } end
if status == "completed" then return { "Replayed", redis.call("HGET", KEYS[1], "outcome") } end

local lease_expires = tonumber(redis.call("HGET", KEYS[1], "lease_expires"))
if lease_expires > now or ARGV[3] == "0" then return { "InFlight", tostring(lease_expires) } end

local fence = tonumber(redis.call("HGET", KEYS[1], "fence")) + 1
lease_expires = now + tonumber(ARGV[4])
redis.call("HSET", KEYS[1], "owner", ARGV[2], "fence", tostring(fence), "lease_expires", tostring(lease_expires))
redis.call("PEXPIREAT", KEYS[1], lease_expires + tonumber(ARGV[4]))
return { "TakenOver", ARGV[2], tostring(fence), tostring(lease_expires) }
`

const commitLua = `${nowMillis}
local status = redis.call("HGET", KEYS[1], "status")
if not status then return "NotOwner" end
if status == "completed" then return "AlreadyCompleted" end
if redis.call("HGET", KEYS[1], "owner") ~= ARGV[1]
  or redis.call("HGET", KEYS[1], "fence") ~= ARGV[2]
  or tonumber(redis.call("HGET", KEYS[1], "lease_expires")) <= now then
  return "NotOwner"
end
local expires = now + tonumber(ARGV[4])
redis.call("HSET", KEYS[1], "status", "completed", "outcome", ARGV[3], "expires", tostring(expires))
redis.call("HDEL", KEYS[1], "owner", "lease_expires")
redis.call("PEXPIREAT", KEYS[1], expires)
return "Applied"
`

const renewLua = `${nowMillis}
local status = redis.call("HGET", KEYS[1], "status")
if not status then return "NotOwner" end
if status == "completed" then return "AlreadyCompleted" end
if redis.call("HGET", KEYS[1], "owner") ~= ARGV[1]
  or redis.call("HGET", KEYS[1], "fence") ~= ARGV[2]
  or tonumber(redis.call("HGET", KEYS[1], "lease_expires")) <= now then
  return "NotOwner"
end
local lease_expires = now + tonumber(ARGV[3])
redis.call("HSET", KEYS[1], "lease_expires", tostring(lease_expires))
redis.call("PEXPIREAT", KEYS[1], lease_expires + tonumber(ARGV[3]))
return "Applied"
`

const releaseLua = `${nowMillis}
local status = redis.call("HGET", KEYS[1], "status")
if not status then return "NotOwner" end
if status == "completed" then return "AlreadyCompleted" end
if redis.call("HGET", KEYS[1], "owner") ~= ARGV[1]
  or redis.call("HGET", KEYS[1], "fence") ~= ARGV[2]
  or tonumber(redis.call("HGET", KEYS[1], "lease_expires")) <= now then
  return "NotOwner"
end
redis.call("DEL", KEYS[1])
return "Applied"
`

const evalScript = (redis: RedisExecutor, script: string, key: string, args: ReadonlyArray<string>) =>
  redis.send("EVAL", [script, "1", key, ...args])

const mutationDecision = (value: unknown): MutationDecision => {
  if (value === "Applied" || value === "NotOwner" || value === "AlreadyCompleted") return { _tag: value }
  throw new Error(`Unexpected Redis mutation response: ${String(value)}`)
}

const arrayResponse = (value: unknown): ReadonlyArray<unknown> => {
  if (!Array.isArray(value)) throw new Error(`Unexpected Redis response: ${String(value)}`)
  return value
}

export const makeRedisStoreCore = (redis: RedisExecutor, options?: { readonly prefix?: string }): RedisStoreCore => {
  const prefix = options?.prefix ?? "effect-idempotency:"
  const keyOf = (namespace: string, key: string) => redisKey(prefix, namespace, key)

  return {
    async acquire(command) {
      const response = arrayResponse(await evalScript(redis, acquireLua, await keyOf(command.namespace, command.key), [
        command.fingerprint,
        command.ownerToken,
        command.takeover === false ? "0" : "1",
        String(command.leaseDurationMillis)
      ]))
      switch (response[0]) {
        case "Acquired":
        case "TakenOver":
          return {
            _tag: response[0],
            ownerToken: String(response[1]),
            fence: Number(response[2]),
            leaseExpiresAt: Number(response[3])
          }
        case "Conflict":
          return { _tag: "Conflict" }
        case "InFlight":
          return { _tag: "InFlight", leaseExpiresAt: Number(response[1]) }
        case "Replayed":
          return { _tag: "Replayed", outcome: JSON.parse(String(response[1])) }
        default:
          throw new Error(`Unexpected Redis acquire response: ${String(response[0])}`)
      }
    },
    async commit(command) {
      const response = await evalScript(redis, commitLua, await keyOf(command.namespace, command.key), [
        command.ownerToken,
        String(command.fence),
        JSON.stringify(command.outcome),
        String(command.retentionDurationMillis)
      ])
      return mutationDecision(response)
    },
    async renew(command) {
      const response = await evalScript(redis, renewLua, await keyOf(command.namespace, command.key), [
        command.ownerToken,
        String(command.fence),
        String(command.leaseDurationMillis)
      ])
      return mutationDecision(response)
    },
    async release(command) {
      const response = await evalScript(redis, releaseLua, await keyOf(command.namespace, command.key), [
        command.ownerToken,
        String(command.fence)
      ])
      return mutationDecision(response)
    }
  }
}
