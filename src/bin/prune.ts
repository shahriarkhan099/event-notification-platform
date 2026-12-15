import { pruneExpired } from "../application/prune.js";
import { loadPruneConfig } from "../infrastructure/config.js";
import { createLogger } from "../infrastructure/logger.js";
import { createPrismaClient } from "../infrastructure/prisma/client.js";
import { PrismaDeliveryHistory, PrismaPublishedOutbox } from "../infrastructure/prisma/retention.js";

const config = loadPruneConfig();
const logger = createLogger({ service: "notification-prune", level: config.logLevel });
const db = createPrismaClient(config.database);
const { outboxDays, deliveryDays, batchSize } = config.retention;
const daysAgo = (days: number) => new Date(Date.now() - days * 86_400_000);

try {
  const outbox = await pruneExpired(new PrismaPublishedOutbox(db), daysAgo(outboxDays), batchSize);
  const deliveries = await pruneExpired(new PrismaDeliveryHistory(db), daysAgo(deliveryDays), batchSize);
  logger.info({ outbox, deliveries }, "pruned expired records");
} catch (error) {
  logger.error({ err: error }, "prune failed");
  process.exitCode = 1;
} finally {
  await db.$disconnect();
}
