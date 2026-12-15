import assert from "node:assert/strict";
import { after, beforeEach, describe, test } from "node:test";
import { createTestDatabase, resetDatabase } from "../support/database.js";

const db = createTestDatabase();

beforeEach(() => resetDatabase(db));
after(() => db.$disconnect());

const subscription = { userId: "user-1", channel: "email", address: "ada@example.com", topic: "order.placed" } as const;

describe("database schema", () => {
  test("accepts only the order events as subscription topics", async () => {
    await assert.rejects(
      db.subscription.create({ data: { ...subscription, topic: "order.shipped" } }),
      /subscriptions_topic_order_event/,
    );
  });

  test("keeps a delivery's attempts, timestamps and claim consistent with its status", async () => {
    const { id: subscriptionId } = await db.subscription.create({ data: subscription });
    const delivery = { eventSource: "/order-pipeline", eventId: "e-1", subscriptionId };

    for (const [data, constraint] of [
      [{ attempts: 0 }, "deliveries_attempts_positive"],
      [{ status: "sent" }, "deliveries_sent_at_when_sent"],
      [{ status: "pending", sentAt: new Date() }, "deliveries_sent_at_when_sent"],
      [{ status: "failed", claimedAt: new Date() }, "deliveries_claimed_only_pending"],
    ] as const) {
      await assert.rejects(db.delivery.create({ data: { ...delivery, ...data } }), new RegExp(constraint));
    }
  });

  test("parks only unpublished outbox rows, and always with a reason", async () => {
    const row = { aggregateId: "s-1", type: "subscription.created", payload: {} };

    await assert.rejects(
      db.outbox.create({ data: { ...row, parkedAt: new Date(), lastError: "too large", publishedAt: new Date() } }),
      /outbox_parked_unpublished/,
    );
    await assert.rejects(db.outbox.create({ data: { ...row, parkedAt: new Date() } }), /outbox_parked_reason/);
  });

  test("numbers outbox rows in insertion order, whatever their ids", async () => {
    for (const id of ["0193c6b0-0000-7000-8000-00000000000c", "0193c6b0-0000-7000-8000-00000000000a"]) {
      await db.outbox.create({ data: { id, aggregateId: "s-1", type: "subscription.created", payload: {} } });
    }

    const rows = await db.outbox.findMany({ orderBy: { position: "asc" } });
    assert.deepEqual(
      rows.map((row) => row.id.slice(-1)),
      ["c", "a"],
    );
  });

  test("bounds every statement and idle transaction of the service's connections", async () => {
    const [settings] = await db.$queryRaw<{ statement: string; idle: string }[]>`
      SELECT current_setting('statement_timeout') AS "statement",
        current_setting('idle_in_transaction_session_timeout') AS "idle"`;
    assert.deepEqual(settings, { statement: "10s", idle: "30s" });
  });
});
