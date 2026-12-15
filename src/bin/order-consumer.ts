import { createDelivery } from "../bootstrap/delivery.js";
import { loadConsumerConfig } from "../infrastructure/config.js";
import { createConsumer, createKafka, kafkaTopics } from "../infrastructure/kafka/kafka.js";
import { createShutdownHandler, onShutdownSignal } from "../infrastructure/lifecycle.js";
import { createLogger } from "../infrastructure/logger.js";
import { createTelemetry } from "../infrastructure/telemetry/otel.js";
import { startOrderConsumer } from "../interfaces/kafka/order-consumer.js";

const service = "notification-order-consumer";
const config = loadConsumerConfig();
const logger = createLogger({ service, level: config.logLevel });
const telemetry = createTelemetry(service, config.telemetry);
const delivery = createDelivery(config, logger, telemetry.metrics);
const consumer = createConsumer(createKafka(config.kafka, logger), config.kafka.groupId);

await startOrderConsumer(consumer, kafkaTopics.orders, delivery.deliver, logger);
logger.info("order consumer started");

onShutdownSignal(
  createShutdownHandler(
    async () => {
      await consumer.disconnect();
      await delivery.close();
      await telemetry.shutdown();
    },
    { logger },
  ),
);
