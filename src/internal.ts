export type JsonValue = null | boolean | number | string | ReadonlyArray<JsonValue> | {
  readonly [key: string]: JsonValue
}

export class InvalidJsonValue extends Error {
  constructor(readonly path: string, readonly value: unknown) {
    super(`Schema encoded a non-JSON value at ${path}`)
  }
}

export const asJsonValue = (value: unknown): JsonValue => {
  canonicalizeAt(value, "$value")
  return value as JsonValue
}

const canonicalizeAt = (value: unknown, path: string): string => {
  if (value === null || typeof value === "boolean" || typeof value === "string") return JSON.stringify(value)
  if (typeof value === "number") {
    if (!Number.isFinite(value)) throw new InvalidJsonValue(path, value)
    return JSON.stringify(value)
  }
  if (Array.isArray(value)) {
    return `[${value.map((item, index) => canonicalizeAt(item, `${path}[${index}]`)).join(",")}]`
  }
  if (typeof value !== "object") throw new InvalidJsonValue(path, value)

  const prototype = Object.getPrototypeOf(value)
  if (prototype !== Object.prototype && prototype !== null) throw new InvalidJsonValue(path, value)
  const record = value as Record<string, unknown>
  return `{${Object.keys(record)
    .sort()
    .map((key) => `${JSON.stringify(key)}:${canonicalizeAt(record[key], `${path}.${key}`)}`)
    .join(",")}}`
}

export const canonicalizeJson = (value: unknown): string => canonicalizeAt(value, "$request")

export const sha256 = async (value: string): Promise<string> => {
  const bytes = new TextEncoder().encode(value)
  const digest = await crypto.subtle.digest("SHA-256", bytes)
  return Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, "0")).join("")
}
