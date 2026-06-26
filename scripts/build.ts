import { readdir, readFile, rm, writeFile } from "node:fs/promises"
import { join } from "node:path"

const root = new URL("..", import.meta.url).pathname
const dist = join(root, "dist")

await rm(dist, { recursive: true, force: true })
await Bun.$`bunx tsc -p ${join(root, "tsconfig.build.json")}`

const normalizeDeclarations = async (directory: string, v4 = false): Promise<void> => {
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const path = join(directory, entry.name)
    if (entry.isDirectory()) {
      await normalizeDeclarations(path, v4 || entry.name === "v4")
      continue
    }
    if (!entry.name.endsWith(".d.ts")) continue

    const source = await readFile(path, "utf8")
    const normalized = source
      .replace(/(from\s+["'][^"']+)\.ts(["'])/g, "$1.js$2")
      .replace(/(import\(["'][^"']+)\.ts(["']\))/g, "$1.js$2")
      .replace(v4 ? /(["'])effect-v4\//g : /$^/, "$1effect/")
    await writeFile(path, normalized)

    if (normalized.includes('effect-v4/') || /(?:from\s+|import\()["'][^"']+\.ts["']/.test(normalized)) {
      throw new Error(`Invalid declaration import emitted in ${path}`)
    }
  }
}

await normalizeDeclarations(dist)
