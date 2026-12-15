import assert from "node:assert/strict";
import { after, before, beforeEach, describe, test } from "node:test";
import { UnpublishableMessageError, type EventPublisher, type OutboundMessage } from "../../src/application/ports.js";
import { createKafka, createProducer, KafkaEventPublisher, kafkaTopics } from "../../src/infrastructure/kafka/kafka.js";
import { PrismaOutboxRelay } from "../../src/infrastructure/prisma/outbox-relay.js";
import { PrismaSubscriptionRepository } from "../../src/infrastructure/prisma/subscription-repository.js";
import { createTestDatabase, requireEnv, resetDatabase } from "../support/database.js";
import { silentLogger } from "../support/logger.js";
import { finishedSpans, upstream } from "../support/tracing.js";

const db = createTestDatabase();
const subscriptions = new PrismaSubscriptionRepository(db);
const target = { topic: "notification.subscriptions", source: "/notification-platform" };
const producer = createProducer(
  createKafka(
    { brokers: requireEnv("KAFKA_BROKERS").split(","), clientId: "relay-test", credentials: undefined },
    silentLogger,
  ),
);

class CollectingPublisher implements EventPublisher {
  readonly published: { topic: string; message: OutboundMessage }[] = [];

  constructor(
    private readonly delayMs = 0,
    private readonly rejects: (message: OutboundMessage) => boolean = () => false,
  ) {}

  async publish(topic: string, messages: OutboundMessage[]): Promise<void> {
    await new Promise((resolve) => setTimeout(resolve, this.delayMs));
    if (messages.some(this.rejects)) throw new UnpublishableMessageError("Broker: Message size too large");
    for (const message of messages) this.published.push({ topic, message });
  }

  ids(): string[] {
    return this.published.map(({ message }) => (JSON.parse(message.value) as { id: string }).id);
  }
}

async function subscribeUsers(count: number) {
  const ids: string[] = [];
  for (let index = 0; index < count; index += 1) {
    const { subscription } = await subscriptions.create(
      { userId: `user-${index}`, channel: "email", address: `user${index}@example.com`, topic: "order.placed" },
      20,
    );
    ids.push(subscription.id);
  }
  return ids;
}

const outboxRow = (aggregateId: string, payload: object = {}) => ({
  aggregateId,
  type: "subscription.deleted",
  payload,
});

before(() => producer.connect());
beforeEach(() => resetDatabase(db));
after(async () => {
  await producer.disconnect();
  await db.$disconnect();
});

describe("PrismaOutboxRelay", () => {
  test("publishes a CloudEvent keyed by subscription, without the address, and marks the row published", async () => {
    const [subscriptionId] = await subscribeUsers(1);
    const [row] = await db.outbox.findMany();
    const publisher = new CollectingPublisher();

    assert.deepEqual(await new PrismaOutboxRelay(db, publisher, target).publishBatch(10), { published: 1, parked: [] });

    const [{ topic, message } = assert.fail("nothing published")] = publisher.published;
    assert.equal(topic, "notification.subscriptions");
    assert.equal(message.key, subscriptionId);
    assert.deepEqual(message.headers, { "content-type": "application/cloudevents+json" });
    assert.deepEqual(JSON.parse(message.value), {
      specversion: "1.0",
      id: row?.id,
      source: "/notification-platform",
      type: "subscription.created",
      subject: subscriptionId,
      time: row?.createdAt.toISOString(),
      datacontenttype: "application/json",
      data: { subscriptionId, userId: "user-0", channel: "email", topic: "order.placed", status: "pending" },
    });
    assert.equal(await db.outbox.count({ where: { publishedAt: null } }), 0);
  });

  test("publishes in the order the database sequenced the rows, not in id order", async () => {
    const ids = ["0193c6b0-0000-7000-8000-00000000000c", "0193c6b0-0000-7000-8000-00000000000a"];
    for (const id of ids) await db.outbox.create({ data: { id, ...outboxRow("s-1") } });
    const publisher = new CollectingPublisher();

    await new PrismaOutboxRelay(db, publisher, target).publishBatch(10);

    assert.deepEqual(publisher.ids(), ids);
  });

  test("carries the writer's trace on the event and links the send to it", async () => {
    await db.outbox.create({
      data: { ...outboxRow("subscription-1"), traceparent: upstream.traceparent, tracestate: upstream.tracestate },
    });
    const publisher = new CollectingPublisher();
    finishedSpans.reset();

    await new PrismaOutboxRelay(db, publisher, target).publishBatch(10);

    const [{ message } = assert.fail("nothing published")] = publisher.published;
    const event = JSON.parse(message.value) as Record<string, unknown>;
    assert.deepEqual([event.traceparent, event.tracestate], [upstream.traceparent, upstream.tracestate]);
    const [send = assert.fail("no span")] = finishedSpans.getFinishedSpans();
    assert.deepEqual(
      [send.name, send.links.map((link) => link.context.spanId)],
      ["send notification.subscriptions", [upstream.spanId]],
    );
  });

  test("leaves rows unpublished when the broker fails in a way that may clear", async () => {
    await subscribeUsers(2);
    const relay = new PrismaOutboxRelay(db, { publish: () => Promise.reject(new Error("broker down")) }, target);

    await assert.rejects(relay.publishBatch(10), /broker down/);
    assert.equal(await db.outbox.count({ where: { publishedAt: null, parkedAt: null } }), 2);
  });

  test("parks a row the broker can never accept, publishes the rest, and holds back that aggregate", async () => {
    for (const [aggregateId, payload] of [
      ["s-1", { n: 1 }],
      ["s-poison", { poison: true }],
      ["s-poison", { n: 2 }],
      ["s-2", { n: 3 }],
    ] as const) {
      await db.outbox.create({ data: outboxRow(aggregateId, payload) });
    }
    const publisher = new CollectingPublisher(0, (message) => message.value.includes("poison"));
    const relay = new PrismaOutboxRelay(db, publisher, target);

    const batch = await relay.publishBatch(10);

    assert.equal(batch.published, 2);
    assert.deepEqual(
      batch.parked.map(({ aggregateId, error }) => [aggregateId, error]),
      [["s-poison", "Broker: Message size too large"]],
    );
    assert.deepEqual(
      publisher.published.map(({ message }) => message.key),
      ["s-1", "s-2"],
    );
    assert.deepEqual(await relay.publishBatch(10), { published: 0, parked: [] });
    assert.equal((await relay.backlog()).parked, 1);

    // The runbook's requeue: clear the parked mark once the cause is fixed.
    await db.outbox.updateMany({ where: { parkedAt: { not: null } }, data: { parkedAt: null, lastError: null } });
    const healthy = new PrismaOutboxRelay(db, new CollectingPublisher(), target);
    assert.deepEqual(await healthy.publishBatch(10), { published: 2, parked: [] });
  });

  test("gives up on the whole batch when a retriable fault follows an unpublishable row", async () => {
    await db.outbox.create({ data: outboxRow("s-poison", { poison: true }) });
    await db.outbox.create({ data: outboxRow("s-1") });
    let calls = 0;
    const relay = new PrismaOutboxRelay(
      db,
      {
        publish: () => {
          calls += 1;
          return Promise.reject(calls < 3 ? new UnpublishableMessageError("too large") : new Error("broker down"));
        },
      },
      target,
    );

    await assert.rejects(relay.publishBatch(10), /broker down/);
    assert.equal(await db.outbox.count({ where: { publishedAt: null, parkedAt: null } }), 2);
  });

  test("parks an oversized event on a real broker and publishes the rest", async () => {
    await db.outbox.create({ data: outboxRow("s-large", { padding: "x".repeat(1_100_000) }) });
    await db.outbox.create({ data: outboxRow("s-small") });
    const relay = new PrismaOutboxRelay(db, new KafkaEventPublisher(producer), {
      topic: kafkaTopics.subscriptions,
      source: "/notification-platform",
    });

    const batch = await relay.publishBatch(10);

    assert.equal(batch.published, 1);
    assert.deepEqual(
      batch.parked.map(({ aggregateId }) => aggregateId),
      ["s-large"],
    );
    const parked = await db.outbox.findFirstOrThrow({ where: { aggregateId: "s-large" } });
    assert.ok(parked.parkedAt);
    assert.match(parked.lastError ?? "", /too large/i);
  });

  test("reports the age of the oldest waiting row and how many are parked", async () => {
    const relay = new PrismaOutboxRelay(db, new CollectingPublisher(), target);
    assert.deepEqual(await relay.backlog(), { oldestAgeSeconds: 0, parked: 0 });

    await db.outbox.create({ data: { ...outboxRow("s-1"), createdAt: new Date(Date.now() - 120_000) } });
    await db.outbox.create({
      data: { ...outboxRow("s-2"), createdAt: new Date(Date.now() - 600_000), parkedAt: new Date(), lastError: "x" },
    });
    await db.outbox.create({
      data: { ...outboxRow("s-3"), createdAt: new Date(Date.now() - 900_000), publishedAt: new Date() },
    });

    const { oldestAgeSeconds, parked } = await relay.backlog();
    assert.ok(Math.abs(oldestAgeSeconds - 120) < 10, String(oldestAgeSeconds));
    assert.equal(parked, 1);
  });

  test("concurrent relays never publish the same row twice", async () => {
    await subscribeUsers(6);
    const publisher = new CollectingPublisher(50);
    const relays = [1, 2, 3].map(() => new PrismaOutboxRelay(db, publisher, target));

    const batches = await Promise.all(relays.map((relay) => relay.publishBatch(2)));

    assert.equal(
      batches.reduce((sum, { published }) => sum + published, 0),
      6,
    );
    assert.equal(new Set(publisher.ids()).size, 6);
  });

  test("publishes nothing when the outbox is drained", async () => {
    const publisher = new CollectingPublisher();
    assert.deepEqual(await new PrismaOutboxRelay(db, publisher, target).publishBatch(10), { published: 0, parked: [] });
    assert.equal(publisher.published.length, 0);
  });
});
