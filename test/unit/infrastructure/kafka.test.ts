import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { UnpublishableMessageError } from "../../../src/application/ports.js";
import type { KafkaConfig } from "../../../src/infrastructure/config.js";
import {
  clientConfig,
  createConsumer,
  createProducer,
  kafkaLogger,
  KafkaEventPublisher,
  type Kafka,
} from "../../../src/infrastructure/kafka/kafka.js";
import { recordingLogger, silentLogger } from "../../support/logger.js";

describe("KafkaEventPublisher", () => {
  const failingWith = (error: unknown) =>
    new KafkaEventPublisher({ send: () => Promise.reject(error instanceof Error ? error : new Error(String(error))) });

  test("reports a message the broker can never accept as unpublishable, and anything else as it is", async () => {
    const tooLarge = Object.assign(new Error("Broker: Message size too large"), {
      code: KafkaJS.ErrorCodes.ERR_MSG_SIZE_TOO_LARGE,
    });
    const timedOut = Object.assign(new Error("Local: Message timed out"), {
      code: KafkaJS.ErrorCodes.ERR__MSG_TIMED_OUT,
    });

    await assert.rejects(
      failingWith(tooLarge).publish("topic", []),
      (error: unknown) => error instanceof UnpublishableMessageError && error.cause === tooLarge,
    );
    await assert.rejects(failingWith(timedOut).publish("topic", []), (error: unknown) => error === timedOut);
    await assert.rejects(failingWith("not an error").publish("topic", []), /not an error/);
  });

  test("sends the messages to the topic", async () => {
    const records: unknown[] = [];
    const publisher = new KafkaEventPublisher({
      send: (record) => {
        records.push(record);
        return Promise.resolve([]);
      },
    });

    await publisher.publish("topic", [{ key: "k", value: "v" }]);

    assert.deepEqual(records, [{ topic: "topic", messages: [{ key: "k", value: "v" }] }]);
  });
});

describe("Kafka configuration", () => {
  test("uses SASL/SCRAM over TLS only when credentials are configured", () => {
    const settings = (credentials: KafkaConfig["credentials"]) => {
      const { kafkaJS } = clientConfig({ brokers: ["b1:9096"], clientId: "test", credentials }, silentLogger);
      assert.ok(kafkaJS);
      const { logger, ...rest } = kafkaJS;
      assert.equal(typeof logger?.info, "function");
      return rest;
    };
    const common = { brokers: ["b1:9096"], clientId: "test", logLevel: KafkaJS.logLevel.WARN };

    assert.deepEqual(settings(undefined), common);
    assert.deepEqual(settings({ username: "relay", password: "secret" }), {
      ...common,
      ssl: true,
      sasl: { mechanism: "scram-sha-512", username: "relay", password: "secret" },
    });
  });

  test("joins a consumer group at the newest event", () => {
    const configs: unknown[] = [];
    const kafka = {
      consumer: (config: unknown) => {
        configs.push(config);
        return {};
      },
    } as unknown as Kafka;

    createConsumer(kafka, "notification-delivery");

    assert.deepEqual(configs, [{ kafkaJS: { groupId: "notification-delivery", fromBeginning: false } }]);
  });

  test("makes the producer idempotent and bounds how long a send may take", () => {
    const configs: unknown[] = [];
    const kafka = {
      producer: (config: unknown) => {
        configs.push(config);
        return {};
      },
    } as unknown as Kafka;

    createProducer(kafka);

    assert.deepEqual(configs, [
      { "message.timeout.ms": 15_000, kafkaJS: { idempotent: true, acks: -1, allowAutoTopicCreation: false } },
    ]);
  });

  test("writes client logs through the service logger at their own level", () => {
    const { logger, lines } = recordingLogger();
    const log = kafkaLogger(logger).namespace("Consumer");

    log.error("broker down", { fac: "FAIL" });
    log.warn("slow broker");
    log.info("Consumer connected");
    log.debug("fetching");
    log.setLogLevel(KafkaJS.logLevel.ERROR);

    assert.deepEqual(
      lines.map((line) => [line.level, line.msg, line.component]),
      [
        [50, "broker down", "kafka"],
        [40, "slow broker", "kafka"],
        [30, "Consumer connected", "kafka"],
        [20, "fetching", "kafka"],
      ],
    );
    assert.equal(lines[0]?.fac, "FAIL");
  });
});
