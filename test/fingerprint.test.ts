import { describe, expect, test } from "bun:test"
import { canonicalizeJson, InvalidJsonValue } from "../src/internal.ts"

describe("request canonicalization", () => {
  test("is stable across object key order", () => {
    expect(canonicalizeJson({ amount: 100, customer: "cus_1" })).toBe(
      canonicalizeJson({ customer: "cus_1", amount: 100 })
    )
  })

  test("rejects values that JSON would collapse", () => {
    for (const value of [NaN, Infinity, [undefined], { value: undefined }]) {
      expect(() => canonicalizeJson(value)).toThrow(InvalidJsonValue)
    }
  })
})
