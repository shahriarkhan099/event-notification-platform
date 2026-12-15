import assert from "node:assert/strict";
import { after, beforeEach, describe, test } from "node:test";
import { context, propagation, ROOT_CONTEXT } from "@opentelemetry/api";
import type { OutboundMessage } from "../../src/application/ports.js";
import { readOrderEvent } from "../../src/domain/order-events.js";
import { PrismaOutboxRelay } from "../../src/infrastructure/prisma/outbox-relay.js";
import { PrismaSubscriptionRepository } from "../../src/infrastructure/prisma/subscription-repository.js";
import { assertDocumentedMessage, examplesOf, messageNames } from "../support/contracts.js";
import { createTestDatabase, resetDatabase } from "../support/database.js";
import { upstream } from "../support/tracing.js";

const db = createTestDatabase();
const subscriptions = new PrismaSubscriptionRepository(db);

beforeEach(() => resetDatabase(db));
after(() => db.$disconnect());

const typeOf = ({ value }: { value: string }) => (JSON.parse(value) as { type: string }).type;

describe("contracts/asyncapi.yaml", () => {
  test("every event the outbox relay sends is documented, and it sends every documented one", async () => {
    await context.with(propagation.extract(ROOT_CONTEXT, upstream), async () => {
      const { subscription } = await subscriptions.create(
        { userId: "customer-1", channel: "sms", address: "+447700900123", topic: "order.rejected" },
        20,
      );
      await subscriptions.activate(subscription.id, subscription.userId);
      await subscriptions.delete(subscription.id, subscription.userId);
    });
    const sent: OutboundMessage[] = [];
    const publisher = {
      publish: (_topic: string, messages: OutboundMessage[]) => {
        sent.push(...messages);
        return Promise.resolve();
      },
    };
    const target = { topic: "notification.subscriptions", source: "/notification-platform" };

    await new PrismaOutboxRelay(db, publisher, target).publishBatch(10);

    assert.equal(sent.length, 3);
    for (const message of sent) assertDocumentedMessage(message);
    assert.deepEqual(new Set(sent.map(typeOf)), new Set(messageNames("publishSubscriptionEvents")));
  });

  test("documents a valid example of every event, and delivery reads every order event it receives", () => {
    for (const operation of ["publishSubscriptionEvents", "notifySubscribers"]) {
      const examples = examplesOf(operation);
      for (const example of examples) assertDocumentedMessage(example);
      assert.deepEqual(new Set(examples.map(typeOf)), new Set(messageNames(operation)));
    }
    for (const example of examplesOf("notifySubscribers")) assert.equal(readOrderEvent(example.value).kind, "order");
  });
});
