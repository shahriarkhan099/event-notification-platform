import { SNSClient } from "@aws-sdk/client-sns";
import { Redis } from "ioredis";
import { orderDelivery, type DeliverOrder } from "../application/deliver-order.js";
import { instrumentDelivery } from "../application/instrument-delivery.js";
import type { Logger, Metrics, Notifier, RateLimiter } from "../application/ports.js";
import type { DeliveryConfig } from "../infrastructure/config.js";
import { LogNotifier } from "../infrastructure/notifiers/log-notifier.js";
import { SnsNotifier } from "../infrastructure/notifiers/sns-notifier.js";
import { createPrismaClient } from "../infrastructure/prisma/client.js";
import { PrismaDeliveryLedger } from "../infrastructure/prisma/delivery-ledger.js";
import { PrismaSubscriptionRepository } from "../infrastructure/prisma/subscription-repository.js";
import { RedisRateLimiter } from "../infrastructure/redis/rate-limiter.js";

export type Delivery = {
  deliver: DeliverOrder;
  close: () => Promise<void>;
};

/** Wires order delivery for both the Kafka consumer and the Lambda worker. */
export function createDelivery(config: DeliveryConfig, logger: Logger, metrics: Metrics): Delivery {
  const db = createPrismaClient(config.database);

  let redis: Redis | undefined;
  let rateLimiter: RateLimiter | undefined;
  if (config.rateLimit) {
    // A command that cannot finish within a second fails the send attempt rather than eating into the lease.
    redis = new Redis(config.rateLimit.redisUrl, { maxRetriesPerRequest: 2, commandTimeout: 1_000 });
    redis.on("error", (error) => logger.warn({ err: error }, "redis connection error"));
    rateLimiter = new RedisRateLimiter(redis, config.rateLimit.limit, config.rateLimit.windowSeconds);
  }

  const notifier: Notifier = config.snsTopicArn
    ? new SnsNotifier(new SNSClient({}), config.snsTopicArn)
    : new LogNotifier(logger);

  const deliver = orderDelivery({
    subscriptions: new PrismaSubscriptionRepository(db),
    ledger: new PrismaDeliveryLedger(db, config.delivery.leaseSeconds),
    notifier,
    rateLimiter,
    logger,
    maxAttempts: config.delivery.maxAttempts,
    sendTimeoutMs: config.delivery.sendTimeoutMs,
    concurrency: config.delivery.concurrency,
    pageSize: config.delivery.pageSize,
  });

  return {
    deliver: instrumentDelivery(deliver, metrics),
    async close() {
      await redis?.quit();
      await db.$disconnect();
    },
  };
}
