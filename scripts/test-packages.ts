import { mkdtemp, mkdir, rm } from "node:fs/promises"
import { tmpdir } from "node:os"
import { join } from "node:path"
import packageJson from "../package.json"

const root = new URL("..", import.meta.url).pathname
const temporary = await mkdtemp(join(tmpdir(), "effect-idempotency-"))
const tarball = join(temporary, `effect-idempotency-${packageJson.version}.tgz`)

const smoke = (entrypoint: string, redisEntrypoint: string) => `
import { Effect, Schema } from "effect"
import { Idempotency, IdempotencyStore } from "${entrypoint}"
import * as RedisIdempotency from "${redisEntrypoint}"

const result = await Effect.runPromise(Idempotency.run({
  namespace: "package.smoke",
  key: "request-1",
  request: { value: 1 },
  requestSchema: Schema.Struct({ value: Schema.Number }),
  successSchema: Schema.String,
  ttl: "1 hour"
})(Effect.succeed("ok")).pipe(Effect.provide(IdempotencyStore.layerMemory)))

if (result !== "ok") throw new Error("Package smoke test failed")
if (typeof RedisIdempotency.make !== "function") throw new Error("Redis package export failed")
`

const verify = async (name: string, effectVersion: string, entrypoint: string, redisEntrypoint: string) => {
  const directory = join(temporary, name)
  await mkdir(directory)
  await Bun.write(join(directory, "package.json"), JSON.stringify({
    private: true,
    type: "module",
    dependencies: {
      effect: effectVersion,
      "effect-idempotency": `file:${tarball}`
    }
  }))
  await Bun.write(join(directory, "smoke.ts"), smoke(entrypoint, redisEntrypoint))
  await Bun.write(join(directory, "smoke.mjs"), smoke(entrypoint, redisEntrypoint))
  await Bun.$`bun install`.cwd(directory).quiet()
  await Bun.$`bun run smoke.ts`.cwd(directory).quiet()
  await Bun.$`node smoke.mjs`.cwd(directory).quiet()
  await Bun.$`bunx tsc --noEmit --skipLibCheck --module nodenext --moduleResolution nodenext --target es2022 smoke.ts`
    .cwd(directory)
    .quiet()
}

try {
  await Bun.$`bun pm pack --destination ${temporary}`.cwd(root).quiet()
  await verify("v3", "3.21.4", "effect-idempotency", "effect-idempotency/redis")
  await verify("v4", "4.0.0-beta.90", "effect-idempotency/v4", "effect-idempotency/v4/redis")
} finally {
  await rm(temporary, { recursive: true, force: true })
}
