import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { after, beforeEach, describe, test } from "node:test";
import { SubscriptionLimitError } from "../../src/application/subscriptions.js";
import type { NewSubscription } from "../../src/domain/subscription.js";
import type { PrismaClient } from "../../src/infrastructure/prisma/client.js";
import { PrismaSubscriptionRepository } from "../../src/infrastructure/prisma/subscription-repository.js";
import { tracer } from "../../src/shared/tracing.js";
import { createTestDatabase, resetDatabase } from "../support/database.js";
import "../support/tracing.js";

const db = createTestDatabase();
const repository = new PrismaSubscriptionRepository(db);
const ada: NewSubscription = { userId: "user-1", channel: "email", address: "ada@example.com", topic: "order.placed" };
const LIMIT = 20;
const code = { hash: "hash-1", ttlSeconds: 900, cooldownSeconds: 60 };

beforeEach(() => resetDatabase(db));
after(() => db.$disconnect());

describe("PrismaSubscriptionRepository", () => {
  test("writes a pending subscription and its outbox event together", async () => {
    const { subscription, created } = await repository.create(ada, LIMIT);

    assert.deepEqual([created, subscription.status], [true, "pending"]);
    assert.match(subscription.id, /^[0-9a-f-]{36}$/);
    const outbox = await db.outbox.findMany();
    assert.deepEqual(
      outbox.map((row) => [row.aggregateId, row.type, row.payload]),
      [
        [
          subscription.id,
          "subscription.created",
          {
            subscriptionId: subscription.id,
            userId: "user-1",
            channel: "email",
            topic: "order.placed",
            status: "pending",
          },
        ],
      ],
    );
  });

  test("stamps each outbox event with the trace that wrote it", async () => {
    const traceparent = await tracer.startActiveSpan("POST /subscriptions", async (span) => {
      const { subscription } = await repository.create(ada, LIMIT);
      await repository.delete(subscription.id, ada.userId);
      span.end();
      return `00-${span.spanContext().traceId}-${span.spanContext().spanId}-01`;
    });
    await repository.create({ ...ada, topic: "order.rejected" }, LIMIT);

    const outbox = await db.outbox.findMany({ orderBy: { position: "asc" } });
    assert.deepEqual(
      outbox.map((row) => [row.type, row.traceparent]),
      [
        ["subscription.created", traceparent],
        ["subscription.deleted", traceparent],
        ["subscription.created", null],
      ],
    );
  });

  test("rolls the subscription back when the outbox write fails", async () => {
    const failingOutbox = db.$extends({
      query: { outbox: { create: () => Promise.reject(new Error("outbox unavailable")) } },
    }) as unknown as PrismaClient;

    await assert.rejects(new PrismaSubscriptionRepository(failingOutbox).create(ada, LIMIT), /outbox unavailable/);
    assert.equal(await db.subscription.count(), 0);
  });

  test("returns the original row for a repeated identity, even when requests race", async () => {
    const results = await Promise.all(Array.from({ length: 5 }, () => repository.create(ada, LIMIT)));

    assert.equal(new Set(results.map((result) => result.subscription.id)).size, 1);
    assert.equal(results.filter((result) => result.created).length, 1);
    assert.equal(await db.subscription.count(), 1);
    assert.equal(await db.outbox.count(), 1);
  });

  test("never lets concurrent requests take a user past the subscription limit", async () => {
    const addresses = Array.from({ length: 8 }, (_, index) => `ada+${index}@example.com`);

    const results = await Promise.allSettled(addresses.map((address) => repository.create({ ...ada, address }, 3)));

    assert.equal(results.filter((result) => result.status === "fulfilled").length, 3);
    for (const result of results.filter((candidate) => candidate.status === "rejected")) {
      assert.ok(result.reason instanceof SubscriptionLimitError);
    }
    assert.equal(await db.subscription.count({ where: { userId: "user-1" } }), 3);
    assert.equal((await repository.create({ ...ada, userId: "user-2" }, 3)).created, true);
  });

  test("starts a subscription active when the user already verified the same address", async () => {
    const { subscription } = await repository.create(ada, LIMIT);
    await repository.activate(subscription.id, ada.userId);

    const sameAddress = await repository.create({ ...ada, topic: "order.confirmed" }, LIMIT);
    const otherUser = await repository.create({ ...ada, userId: "user-2" }, LIMIT);

    assert.deepEqual([sameAddress.subscription.status, otherUser.subscription.status], ["active", "pending"]);
  });

  test("propagates database errors", async () => {
    await assert.rejects(repository.create({ ...ada, channel: "fax" as never }, LIMIT));
  });

  test("pages through one user's subscriptions to a topic in id order, optionally only active ones", async () => {
    for (const address of ["a@example.com", "b@example.com", "c@example.com"]) {
      await repository.create({ ...ada, address }, LIMIT);
    }
    await repository.create({ ...ada, topic: "order.confirmed" }, LIMIT);
    await repository.create({ ...ada, userId: "user-2" }, LIMIT);

    const first = await repository.list({ userId: "user-1", topic: "order.placed" }, { limit: 2 });
    assert.equal(first.items.length, 2);
    assert.ok(first.nextCursor);

    const second = await repository.list(
      { userId: "user-1", topic: "order.placed" },
      { limit: 2, after: first.nextCursor },
    );
    assert.deepEqual(
      second.items.map((item) => item.address),
      ["c@example.com"],
    );
    assert.equal(second.nextCursor, null);

    await repository.activate(second.items[0]!.id, "user-1");
    const active = await repository.list({ userId: "user-1", topic: "order.placed", status: "active" }, { limit: 10 });
    assert.deepEqual(
      active.items.map((item) => item.address),
      ["c@example.com"],
    );
  });

  test("lists every topic for a user when no topic is given", async () => {
    await repository.create(ada, LIMIT);
    await repository.create({ ...ada, topic: "order.confirmed" }, LIMIT);
    await repository.create({ ...ada, userId: "user-2" }, LIMIT);

    const page = await repository.list({ userId: "user-1" }, { limit: 10 });
    assert.deepEqual(page.items.map((item) => item.topic).sort(), ["order.confirmed", "order.placed"]);
  });

  test("deletes only the user's own subscription, with its history and code, and records the deletion", async () => {
    const { subscription } = await repository.create(ada, LIMIT);
    await repository.storeCode(subscription.id, code);
    await db.delivery.create({
      data: { eventSource: "/order-pipeline", eventId: "e-1", subscriptionId: subscription.id },
    });

    assert.equal(await repository.delete(subscription.id, "user-2"), false);
    assert.equal(await repository.delete(subscription.id, "user-1"), true);
    assert.equal(await repository.delete(subscription.id, "user-1"), false);

    assert.deepEqual(
      [await db.subscription.count(), await db.delivery.count(), await db.verificationCode.count()],
      [0, 0, 0],
    );
    const deleted = await db.outbox.findMany({ where: { type: "subscription.deleted" } });
    assert.deepEqual(
      deleted.map((event) => [event.aggregateId, event.payload]),
      [[subscription.id, { subscriptionId: subscription.id, userId: "user-1" }]],
    );
  });
});

describe("verification codes", () => {
  let subscriptionId: string;

  beforeEach(async () => {
    ({
      subscription: { id: subscriptionId },
    } = await repository.create(ada, LIMIT));
  });

  test("stores a code for a pending subscription and replaces it only after the cooldown", async () => {
    assert.equal(await repository.storeCode(subscriptionId, code), true);
    assert.equal(await repository.storeCode(subscriptionId, { ...code, hash: "hash-2" }), false);
    assert.equal((await db.verificationCode.findUniqueOrThrow({ where: { subscriptionId } })).codeHash, "hash-1");

    await db.verificationCode.update({
      where: { subscriptionId },
      data: { issuedAt: new Date(Date.now() - 61_000), attempts: 3 },
    });
    assert.equal(await repository.storeCode(subscriptionId, { ...code, hash: "hash-2" }), true);
    const replaced = await db.verificationCode.findUniqueOrThrow({ where: { subscriptionId } });
    assert.deepEqual([replaced.codeHash, replaced.attempts], ["hash-2", 0]);

    await repository.discardCode(subscriptionId);
    assert.equal(await db.verificationCode.count(), 0);
  });

  test("uses one attempt per guess, never more than allowed even when guesses race", async () => {
    await repository.storeCode(subscriptionId, code);

    const attempts = await Promise.all(
      Array.from({ length: 8 }, () => repository.useAttempt(subscriptionId, "user-1", 5)),
    );

    assert.equal(attempts.filter((attempt) => attempt.status === "attempted").length, 5);
    assert.ok(attempts.every((attempt) => attempt.status !== "attempted" || attempt.codeHash === "hash-1"));
    assert.equal(attempts.filter((attempt) => attempt.status === "no_code").length, 3);
  });

  test("offers no code once it has expired, nor before one was stored", async () => {
    assert.deepEqual(await repository.useAttempt(subscriptionId, "user-1", 5), { status: "no_code" });

    await repository.storeCode(subscriptionId, code);
    await db.verificationCode.update({ where: { subscriptionId }, data: { expiresAt: new Date(Date.now() - 60_000) } });
    assert.deepEqual(await repository.useAttempt(subscriptionId, "user-1", 5), { status: "no_code" });
  });

  test("hides other users' subscriptions and reports active ones", async () => {
    assert.deepEqual(await repository.useAttempt(subscriptionId, "user-2", 5), { status: "not_found" });
    assert.deepEqual(await repository.useAttempt(randomUUID(), "user-1", 5), { status: "not_found" });

    await repository.activate(subscriptionId, "user-1");
    assert.deepEqual(await repository.useAttempt(subscriptionId, "user-1", 5), { status: "active" });
    assert.equal(await repository.storeCode(subscriptionId, code), false);
  });

  test("activates once, dropping the code and recording one subscription.verified event", async () => {
    await repository.storeCode(subscriptionId, code);

    const [first, second] = await Promise.all([
      repository.activate(subscriptionId, "user-1"),
      repository.activate(subscriptionId, "user-1"),
    ]);

    assert.deepEqual([first?.status, second?.status], ["active", "active"]);
    assert.equal(await db.verificationCode.count(), 0);
    const verified = await db.outbox.findMany({ where: { type: "subscription.verified" } });
    assert.deepEqual(
      verified.map((event) => event.payload),
      [{ subscriptionId, userId: "user-1" }],
    );
    assert.equal(await repository.activate(subscriptionId, "user-2"), null);
  });
});
