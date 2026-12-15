import type { Redis } from "ioredis";
import type { RateLimiter } from "../../application/ports.js";

/** Fixed window counter shared by every worker. */
export class RedisRateLimiter implements RateLimiter {
  constructor(
    private readonly redis: Pick<Redis, "multi">,
    private readonly limit: number,
    private readonly windowSeconds: number,
    private readonly now: () => number = Date.now,
  ) {}

  async tryAcquire(key: string): Promise<boolean> {
    const window = Math.floor(this.now() / 1000 / this.windowSeconds);
    const redisKey = `rate:delivery:${key}:${window}`;
    const results = await this.redis.multi().incr(redisKey).expire(redisKey, this.windowSeconds, "NX").exec();
    const [error, count] = results?.[0] ?? [new Error("rate limit transaction was aborted"), null];
    if (error) throw error;
    return Number(count) <= this.limit;
  }
}
