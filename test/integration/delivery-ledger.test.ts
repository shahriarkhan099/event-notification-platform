import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { after, beforeEach, describe, test } from "node:test";
import type { DeliveryKey, Lease } from "../../src/application/ports.js";
import { PrismaDeliveryLedger } from "../../src/infrastructure/prisma/delivery-ledger.js";
import { createTestDatabase, resetDatabase } from "../support/database.js";

const db = createTestDatabase();
const ledger = new PrismaDeliveryLedger(db, 300);
let subscriptionId: string;

const key = (eventId = "evt-1", eventSource = "/order-pipeline"): DeliveryKey => ({
  eventSource,
  eventId,
  subscriptionId,
});

async function claimed(target: PrismaDeliveryLedger, deliveryKey = key()): Promise<Lease> {
  const result = await target.claim(deliveryKey);
  assert.equal(result.status, "claimed");
  return result.lease;
}

const row = () => db.delivery.findFirstOrThrow({ where: { subscriptionId } });

beforeEach(async () => {
  await resetDatabase(db);
  ({ id: subscriptionId } = await db.subscription.create({
    data: { userId: "user-1", channel: "email", address: "ada@example.com", topic: "order.placed", status: "active" },
  }));
});
after(() => db.$disconnect());

describe("PrismaDeliveryLedger", () => {
  test("grants exactly one claim when workers race for the same delivery", async () => {
    const results = await Promise.all(Array.from({ length: 10 }, () => ledger.claim(key())));

    assert.equal(results.filter((result) => result.status === "claimed").length, 1);
    assert.equal(results.filter((result) => result.status === "in_flight").length, 9);
  });

  test("keeps events apart by source, even when one source contains the other's separator", async () => {
    await claimed(ledger, key("1", "/orders#eu"));
    await claimed(ledger, key("eu#1", "/orders"));

    assert.equal(await db.delivery.count(), 2);
  });

  test("a released claim can be taken again and keeps the attempt count and error", async () => {
    const lease = await claimed(ledger);
    assert.equal(await ledger.release(lease, "provider timeout"), true);

    assert.deepEqual(await ledger.claim(key()), { status: "claimed", lease: { ...key(), attempt: 2 } });
    assert.equal((await row()).lastError, "provider timeout");
  });

  test("an expired lease is taken over, so a crashed worker does not block delivery", async () => {
    const shortLease = new PrismaDeliveryLedger(db, 1);
    await shortLease.claim(key());
    assert.equal((await shortLease.claim(key())).status, "in_flight");

    await db.delivery.updateMany({ data: { claimedAt: new Date(Date.now() - 5_000) } });
    assert.deepEqual(await shortLease.claim(key()), { status: "claimed", lease: { ...key(), attempt: 2 } });
  });

  test("a worker whose lease expired cannot touch the new owner's delivery or a settled one", async () => {
    const shortLease = new PrismaDeliveryLedger(db, 1);
    const stale = await claimed(shortLease);
    await delay(1_100);
    const current = await claimed(shortLease);
    assert.equal(current.attempt, 2);

    assert.equal(await shortLease.release(stale, "late timeout"), false);
    assert.equal(await shortLease.markFailed(stale, "late failure"), false);
    assert.equal(await shortLease.markSuppressed(stale), false);
    assert.equal(await shortLease.markSent(stale), false);
    const owned = await row();
    assert.deepEqual([owned.status, owned.attempts, owned.lastError], ["pending", 2, null]);
    assert.ok(owned.claimedAt);

    assert.equal(await shortLease.markSent(current), true);
    assert.equal(await shortLease.release(stale, "late timeout"), false);
    assert.equal(await shortLease.markFailed(current, "after settling"), false);
    const settled = await row();
    assert.deepEqual([settled.status, settled.lastError, settled.claimedAt], ["sent", null, null]);
  });

  test("settled deliveries report their final state and are never claimed again", async () => {
    const outcomes = [
      ["evt-sent", (lease: Lease) => ledger.markSent(lease), "sent"],
      ["evt-suppressed", (lease: Lease) => ledger.markSuppressed(lease), "suppressed"],
      ["evt-failed", (lease: Lease) => ledger.markFailed(lease, "x".repeat(5_000)), "failed"],
    ] as const;

    for (const [eventId, settle, status] of outcomes) {
      const lease = await claimed(ledger, key(eventId));
      assert.equal(await settle(lease), true);
      assert.equal(await ledger.release(lease, "late release is ignored"), false);
      assert.deepEqual(await ledger.claim(key(eventId)), { status });
    }

    const sent = await db.delivery.findFirstOrThrow({ where: { eventId: "evt-sent" } });
    assert.ok(sent.sentAt);
    const failed = await db.delivery.findFirstOrThrow({ where: { eventId: "evt-failed" } });
    assert.equal(failed.lastError?.length, 1_000);
  });

  test("rejects a claim for a subscription that does not exist", async () => {
    await assert.rejects(ledger.claim({ ...key(), subscriptionId: randomUUID() }));
  });
});
