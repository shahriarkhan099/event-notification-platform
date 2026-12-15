import assert from "node:assert/strict";
import { after, beforeEach, describe, test } from "node:test";
import { PrismaDeliveryHistory, PrismaPublishedOutbox } from "../../src/infrastructure/prisma/retention.js";
import { createTestDatabase, resetDatabase } from "../support/database.js";

const db = createTestDatabase();
const daysAgo = (days: number) => new Date(Date.now() - days * 86_400_000);
const outboxRow = (aggregateId: string, publishedAt: Date | null) => ({
  aggregateId,
  type: "subscription.created",
  payload: {},
  createdAt: daysAgo(60),
  publishedAt,
});

beforeEach(() => resetDatabase(db));
after(() => db.$disconnect());

describe("PrismaPublishedOutbox", () => {
  test("deletes rows published before the cutoff and never an unpublished one", async () => {
    await db.outbox.createMany({
      data: [outboxRow("expired", daysAgo(10)), outboxRow("recent", daysAgo(1)), outboxRow("unpublished", null)],
    });

    assert.equal(await new PrismaPublishedOutbox(db).deleteBatch(daysAgo(7), 10), 1);

    const left = await db.outbox.findMany({ orderBy: { aggregateId: "asc" } });
    assert.deepEqual(
      left.map((row) => row.aggregateId),
      ["recent", "unpublished"],
    );
  });

  test("deletes no more than the limit at a time", async () => {
    await db.outbox.createMany({ data: ["a", "b", "c", "d", "e"].map((id) => outboxRow(id, daysAgo(10))) });
    const outbox = new PrismaPublishedOutbox(db);

    assert.equal(await outbox.deleteBatch(daysAgo(7), 3), 3);
    assert.equal(await outbox.deleteBatch(daysAgo(7), 3), 2);
    assert.equal(await db.outbox.count(), 0);
  });
});

describe("PrismaDeliveryHistory", () => {
  test("deletes deliveries whose event arrived before the cutoff, whatever their state", async () => {
    const { id: subscriptionId } = await db.subscription.create({
      data: { userId: "user-1", channel: "email", address: "ada@example.com", topic: "order.placed" },
    });
    await db.delivery.createMany({
      data: [
        {
          eventSource: "/orders",
          eventId: "1",
          subscriptionId,
          status: "sent",
          sentAt: daysAgo(40),
          createdAt: daysAgo(40),
        },
        { eventSource: "/orders", eventId: "2", subscriptionId, status: "pending", createdAt: daysAgo(40) },
        {
          eventSource: "/orders",
          eventId: "3",
          subscriptionId,
          status: "sent",
          sentAt: daysAgo(5),
          createdAt: daysAgo(5),
        },
      ],
    });

    assert.equal(await new PrismaDeliveryHistory(db).deleteBatch(daysAgo(30), 10), 2);

    const left = await db.delivery.findMany();
    assert.deepEqual(
      left.map((delivery) => delivery.eventId),
      ["3"],
    );
  });
});
