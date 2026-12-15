import assert from "node:assert/strict";
import { describe, test } from "node:test";
import type { Redis } from "ioredis";
import { RedisRateLimiter } from "../../../src/infrastructure/redis/rate-limiter.js";

function redisReturning(results: [Error | null, unknown][] | null): Pick<Redis, "multi"> {
  const chain = {
    incr: () => chain,
    expire: () => chain,
    exec: () => Promise.resolve(results),
  };
  return { multi: () => chain } as unknown as Pick<Redis, "multi">;
}

describe("RedisRateLimiter failures", () => {
  test("surfaces a command error instead of allowing the send", async () => {
    const limiter = new RedisRateLimiter(redisReturning([[new Error("OOM"), null]]), 1, 60);
    await assert.rejects(limiter.tryAcquire("sub"), /OOM/);
  });

  test("surfaces an aborted transaction", async () => {
    const limiter = new RedisRateLimiter(redisReturning(null), 1, 60);
    await assert.rejects(limiter.tryAcquire("sub"), /aborted/);
  });
});
