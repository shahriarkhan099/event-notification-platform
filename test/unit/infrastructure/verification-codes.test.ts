import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { HmacCodeHasher } from "../../../src/infrastructure/auth/verification-codes.js";

const hasher = new HmacCodeHasher("a-test-secret-that-is-long-enough-to-pass");

describe("HmacCodeHasher", () => {
  test("generates six digit codes", () => {
    for (let index = 0; index < 50; index += 1) assert.match(hasher.generate(), /^\d{6}$/);
  });

  test("matches a code only for the subscription and secret it was hashed with", () => {
    const hash = hasher.hash("sub-1", "123456");

    assert.equal(hasher.matches("sub-1", "123456", hash), true);
    assert.equal(hasher.matches("sub-1", "123457", hash), false);
    assert.equal(hasher.matches("sub-2", "123456", hash), false);
    assert.equal(new HmacCodeHasher("another-secret-that-is-long-enough!!").matches("sub-1", "123456", hash), false);
    assert.equal(hasher.matches("sub-1", "123456", "not-a-hash"), false);
    assert.equal(hash.includes("123456"), false);
  });
});
