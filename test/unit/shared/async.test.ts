import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { forEachConcurrently } from "../../../src/shared/async.js";
import { errorMessage } from "../../../src/shared/errors.js";

describe("forEachConcurrently", () => {
  test("visits every item once", async () => {
    const seen: number[] = [];
    await forEachConcurrently([1, 2, 3, 4, 5], 2, async (item) => {
      await new Promise((resolve) => setImmediate(resolve));
      seen.push(item);
    });
    assert.deepEqual(seen.sort(), [1, 2, 3, 4, 5]);
  });

  test("does nothing for an empty list", async () => {
    await forEachConcurrently([], 4, () => Promise.reject(new Error("should not run")));
  });
});

describe("errorMessage", () => {
  test("reads an Error message and stringifies anything else", () => {
    assert.equal(errorMessage(new Error("boom")), "boom");
    assert.equal(errorMessage("plain"), "plain");
  });
});
