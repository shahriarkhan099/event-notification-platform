import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, before, describe, test } from "node:test";
import type { DeliverOrder } from "../../src/application/deliver-order.js";
import type { OrderEvent } from "../../src/domain/order-events.js";
import {
  createConsumer,
  createKafka,
  createProducer,
  KafkaEventPublisher,
  kafkaTopics,
  type Consumer,
  type EachMessagePayload,
} from "../../src/infrastructure/kafka/kafka.js";
import { PrismaOutboxRelay } from "../../src/infrastructure/prisma/outbox-relay.js";
import { startOrderConsumer } from "../../src/interfaces/kafka/order-consumer.js";
import { currentTraceContext, tracer } from "../../src/shared/tracing.js";
import { createTestDatabase, requireEnv, resetDatabase } from "../support/database.js";
import { anOrderPlaced } from "../support/fixtures.js";
import { recordingLogger, silentLogger } from "../support/logger.js";
import { finishedSpans } from "../support/tracing.js";
import { waitFor } from "../support/wait.js";

const { logger, lines } = recordingLogger();
const kafka = createKafka(
  { brokers: requireEnv("KAFKA_BROKERS").split(","), clientId: "integration-test", credentials: undefined },
  logger,
);
const producer = createProducer(kafka);
const publisher = new KafkaEventPublisher(producer);
const consumers: Consumer[] = [];
const db = createTestDatabase();

before(() => producer.connect());
after(async () => {
  await Promise.all(consumers.map((consumer) => consumer.disconnect()));
  await producer.disconnect();
  await db.$disconnect();
});

function track(consumer: Consumer): Consumer {
  consumers.push(consumer);
  return consumer;
}

/** A new group that reads the topic from its start, so a message published before it joins is still seen. */
function fromStart(): Consumer {
  return track(kafka.consumer({ kafkaJS: { groupId: `integration-${randomUUID()}`, fromBeginning: true } }));
}

const report = (event: OrderEvent) => ({ eventId: event.id, sent: 1, skipped: 0, suppressed: 0, abandoned: 0 });

describe("Kafka", () => {
  test("the order consumer delivers an order.placed event published after it joined", async () => {
    const event = anOrderPlaced();
    let received: OrderEvent | undefined;
    const deliver: DeliverOrder = (incoming) => {
      if (incoming.id === event.id) received = incoming;
      return Promise.resolve(report(incoming));
    };
    await startOrderConsumer(
      track(createConsumer(kafka, `integration-${randomUUID()}`)),
      kafkaTopics.orders,
      deliver,
      silentLogger,
    );

    // A new group starts at the newest offset once it has joined, so the event is republished until it is seen.
    // Delivery is idempotent, so the repeats are harmless.
    const publish = () =>
      publisher
        .publish(kafkaTopics.orders, [{ key: event.data.orderId, value: JSON.stringify(event) }])
        .catch(() => undefined);
    void publish();
    const republishing = setInterval(() => void publish(), 500);
    try {
      assert.deepEqual(await waitFor(() => received, "the order event"), event);
    } finally {
      clearInterval(republishing);
    }
  });

  test("an event whose delivery failed is received again and then delivered", async () => {
    const event = anOrderPlaced();
    const attempts: string[] = [];
    const deliver: DeliverOrder = (incoming) => {
      if (incoming.id !== event.id) return Promise.resolve(report(incoming));
      attempts.push(attempts.length === 0 ? "failed" : "delivered");
      return attempts.length === 1 ? Promise.reject(new Error("sns throttled")) : Promise.resolve(report(incoming));
    };
    await startOrderConsumer(fromStart(), kafkaTopics.orders, deliver, silentLogger);

    await publisher.publish(kafkaTopics.orders, [{ key: event.data.orderId, value: JSON.stringify(event) }]);

    await waitFor(() => (attempts.includes("delivered") ? true : undefined), "the redelivered event");
    assert.deepEqual(attempts, ["failed", "delivered"]);
  });

  test("the trace that wrote an outbox row continues through the relay and Kafka into the consumer", async () => {
    await resetDatabase(db);
    const event = anOrderPlaced();
    const writer = await tracer.startActiveSpan("POST /orders", async (span) => {
      await db.outbox.create({
        data: { aggregateId: event.data.orderId, type: event.type, payload: event.data, ...currentTraceContext() },
      });
      span.end();
      return span.spanContext();
    });
    finishedSpans.reset();
    await startOrderConsumer(
      fromStart(),
      kafkaTopics.orders,
      (incoming) => Promise.resolve(report(incoming)),
      silentLogger,
    );

    const relay = new PrismaOutboxRelay(db, publisher, { topic: kafkaTopics.orders, source: "/order-pipeline" });
    assert.equal((await relay.publishBatch(10)).published, 1);

    const { id: eventId } = await db.outbox.findFirstOrThrow({ select: { id: true } });
    const processed = await waitFor(
      () =>
        finishedSpans
          .getFinishedSpans()
          .find((span) => span.name === "process orders.events" && span.attributes["cloudevents.event_id"] === eventId),
      "the consumer span",
    );
    const send = finishedSpans.getFinishedSpans().find((span) => span.name === "send orders.events");
    assert.deepEqual(
      [processed.spanContext().traceId, processed.parentSpanContext?.spanId],
      [writer.traceId, writer.spanId],
    );
    assert.deepEqual(
      send?.links.map((link) => link.context.spanId),
      [writer.spanId],
    );
  });

  test("the publisher writes key, value and headers to the subscriptions topic", async () => {
    const key = randomUUID();
    const consumer = fromStart();
    await consumer.connect();
    await consumer.subscribe({ topics: [kafkaTopics.subscriptions] });
    let received: EachMessagePayload["message"] | undefined;
    void consumer.run({
      eachMessage: ({ message }) => {
        if (message.key?.toString() === key) received = message;
        return Promise.resolve();
      },
    });

    await publisher.publish(kafkaTopics.subscriptions, [
      { key, value: '{"type":"subscription.created"}', headers: { "content-type": "application/cloudevents+json" } },
    ]);

    const message = await waitFor(() => received, "the published message");
    assert.equal(message.value?.toString(), '{"type":"subscription.created"}');
    assert.equal(message.headers?.["content-type"]?.toString(), "application/cloudevents+json");
  });

  test("client logs go through the service logger", () => {
    assert.ok(lines.some((line) => line.component === "kafka" && line.msg === "Producer connected"));
  });
});
