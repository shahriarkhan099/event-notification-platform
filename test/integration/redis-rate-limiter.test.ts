import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, describe, test } from "node:test";
import { Redis } from "ioredis";
import { RedisRateLimiter } from "../../src/infrastructure/redis/rate-limiter.js";
import { requireEnv } from "../support/database.js";

const redis = new Redis(requireEnv("REDIS_URL"));
after(() => redis.quit());

describe("RedisRateLimiter", () => {
  test("allows the limit within a window, then resets in the next window", async () => {
    let now = Date.UTC(2026, 11, 14, 12, 0, 0);
    const limiter = new RedisRateLimiter(redis, 2, 60, () => now);
    const key = randomUUID();

    assert.deepEqual(
      [await limiter.tryAcquire(key), await limiter.tryAcquire(key), await limiter.tryAcquire(key)],
      [true, true, false],
    );

    now += 60_000;
    assert.equal(await limiter.tryAcquire(key), true);
  });

  test("expires each window's counter", async () => {
    const now = Date.now();
    const key = randomUUID();
    await new RedisRateLimiter(redis, 1, 30, () => now).tryAcquire(key);

    const ttl = await redis.ttl(`rate:delivery:${key}:${Math.floor(now / 1000 / 30)}`);
    assert.ok(ttl > 0 && ttl <= 30, `ttl was ${ttl}`);
  });
});
