import { relayOutbox } from "../application/relay-outbox.js";
import { loadRelayConfig } from "../infrastructure/config.js";
import { createKafka, createProducer, KafkaEventPublisher, kafkaTopics } from "../infrastructure/kafka/kafka.js";
import { createShutdownHandler, onShutdownSignal } from "../infrastructure/lifecycle.js";
import { createLogger } from "../infrastructure/logger.js";
import { createPrismaClient } from "../infrastructure/prisma/client.js";
import { PrismaOutboxRelay } from "../infrastructure/prisma/outbox-relay.js";
import { createTelemetry } from "../infrastructure/telemetry/otel.js";

const service = "notification-outbox-relay";
const config = loadRelayConfig();
const logger = createLogger({ service, level: config.logLevel });
const telemetry = createTelemetry(service, config.telemetry);
const { metrics } = telemetry;
const db = createPrismaClient(config.database);
const producer = createProducer(createKafka(config.kafka, logger));
await producer.connect();

const stop = new AbortController();
const relay = new PrismaOutboxRelay(db, new KafkaEventPublisher(producer), {
  topic: kafkaTopics.subscriptions,
  source: "/notification-platform",
});
const running = relayOutbox(relay, {
  batchSize: config.outbox.batchSize,
  idleDelayMs: config.outbox.pollIntervalMs,
  maxBackoffMs: config.outbox.maxBackoffMs,
  signal: stop.signal,
  onBacklog: ({ oldestAgeSeconds, parked }) => {
    metrics.gauge("outbox.oldest_unpublished.age", oldestAgeSeconds);
    metrics.gauge("outbox.parked", parked);
  },
  onBatch: ({ published, parked }) => {
    if (published > 0) {
      metrics.count("outbox.events.published", published);
      logger.info({ count: published }, "published outbox batch");
    }
    if (parked.length > 0) metrics.count("outbox.events.parked", parked.length);
    for (const event of parked) logger.error(event, "parked an outbox event the broker will never accept");
  },
  onError: (error) => {
    metrics.count("outbox.batches.failed", 1);
    logger.error({ err: error }, "outbox batch failed");
  },
});
logger.info("outbox relay started");

onShutdownSignal(
  createShutdownHandler(
    async () => {
      stop.abort();
      await running;
      await producer.disconnect();
      await db.$disconnect();
      await telemetry.shutdown();
    },
    { logger },
  ),
);
