import { KafkaJS } from "@confluentinc/kafka-javascript";
import {
  UnpublishableMessageError,
  type EventPublisher,
  type Logger,
  type OutboundMessage,
} from "../../application/ports.js";
import type { KafkaConfig } from "../config.js";

export type Kafka = KafkaJS.Kafka;
export type Producer = KafkaJS.Producer;
export type Consumer = KafkaJS.Consumer;
export type EachMessagePayload = KafkaJS.EachMessagePayload;

export const kafkaTopics = {
  orders: "orders.events",
  subscriptions: "notification.subscriptions",
} as const;

export function createKafka(config: KafkaConfig, logger: Logger): Kafka {
  return new KafkaJS.Kafka(clientConfig(config, logger));
}

export function clientConfig(
  { brokers, clientId, credentials }: KafkaConfig,
  logger: Logger,
): KafkaJS.CommonConstructorConfig {
  return {
    kafkaJS: {
      brokers,
      clientId,
      ...(credentials && { ssl: true, sasl: { mechanism: "scram-sha-512", ...credentials } }),
      logLevel: KafkaJS.logLevel.WARN,
      logger: kafkaLogger(logger),
    },
  };
}

/**
 * Idempotent and acknowledged by every in-sync replica, so a retried send neither duplicates nor reorders events.
 * A send gives up after 15 seconds, well inside the relay's transaction, so an outage cannot keep outbox rows locked.
 */
export function createProducer(kafka: Kafka): Producer {
  return kafka.producer({
    "message.timeout.ms": 15_000,
    kafkaJS: { idempotent: true, acks: -1, allowAutoTopicCreation: false },
  });
}

/** A new consumer group starts at the newest event, so a first deployment does not notify customers about old orders. */
export function createConsumer(kafka: Kafka, groupId: string): Consumer {
  return kafka.consumer({ kafkaJS: { groupId, fromBeginning: false } });
}

// Faults of the message itself. Anything else, such as an unreachable or unauthorised cluster, may clear on its own.
const UNPUBLISHABLE = new Set<unknown>([
  KafkaJS.ErrorCodes.ERR_INVALID_MSG,
  KafkaJS.ErrorCodes.ERR_INVALID_MSG_SIZE,
  KafkaJS.ErrorCodes.ERR_MSG_SIZE_TOO_LARGE,
  KafkaJS.ErrorCodes.ERR_RECORD_LIST_TOO_LARGE,
  KafkaJS.ErrorCodes.ERR_INVALID_RECORD,
]);

export class KafkaEventPublisher implements EventPublisher {
  constructor(private readonly producer: Pick<Producer, "send">) {}

  async publish(topic: string, messages: OutboundMessage[]): Promise<void> {
    try {
      await this.producer.send({ topic, messages });
    } catch (error) {
      if (error instanceof Error && UNPUBLISHABLE.has((error as { code?: unknown }).code)) {
        throw new UnpublishableMessageError(error.message, { cause: error });
      }
      throw error;
    }
  }
}

export function kafkaLogger(logger: Logger): KafkaJS.Logger {
  const log = logger.child({ component: "kafka" });
  const write =
    (level: "error" | "warn" | "info" | "debug") =>
    (message: string, extra?: object): void => {
      log[level](extra ?? {}, message);
    };
  const adapter: KafkaJS.Logger = {
    error: write("error"),
    warn: write("warn"),
    info: write("info"),
    debug: write("debug"),
    namespace: () => adapter,
    // The service's own log level decides what is written.
    setLogLevel: () => undefined,
  };
  return adapter;
}
