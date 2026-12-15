import assert from "node:assert/strict";
import { after, before, beforeEach, describe, test } from "node:test";
import type { Context, SQSEvent, SQSRecord } from "aws-lambda";
import { DeliveryIncompleteError } from "../../src/application/deliver-order.js";
import { createDelivery } from "../../src/bootstrap/delivery.js";
import { loadDeliveryConfig } from "../../src/infrastructure/config.js";
import { createTestDatabase, requireEnv, resetDatabase } from "../support/database.js";
import { RecordingMetrics } from "../support/fakes.js";
import { anOrderPlaced } from "../support/fixtures.js";
import { recordingLogger, silentLogger } from "../support/logger.js";
import { startFakeSns, type FakeSns } from "../support/sns.js";
import { waitFor } from "../support/wait.js";

const db = createTestDatabase();
const topicArn = "arn:aws:sns:eu-west-1:123456789012:fanout";
let handler: (event: SQSEvent, context: Context) => Promise<{ batchItemFailures: unknown[] }>;
let sns: FakeSns;

before(async () => {
  sns = await startFakeSns();
  Object.assign(process.env, {
    LOG_LEVEL: "silent",
    POWERTOOLS_METRICS_DISABLED: "true",
    AWS_REGION: "eu-west-1",
    AWS_ACCESS_KEY_ID: "test",
    AWS_SECRET_ACCESS_KEY: "test",
    AWS_ENDPOINT_URL_SNS: sns.url,
  });
  ({ handler } = await import("../../src/bootstrap/lambda.js"));
});
beforeEach(async () => {
  sns.published.length = 0;
  sns.hang = false;
  await resetDatabase(db);
});
after(async () => {
  await sns.close();
  await db.$disconnect();
});

function sqsEvent(body: string, group: string): SQSEvent {
  const eventSourceARN = "arn:aws:sqs:eu-west-1:123456789012:notification-delivery.fifo";
  return { Records: [{ messageId: "m-1", body, eventSourceARN, attributes: { MessageGroupId: group } } as SQSRecord] };
}

async function subscribe(userId: string, address: string, status: "pending" | "active" = "active") {
  return db.subscription.create({ data: { userId, channel: "sms", address, topic: "order.placed", status } });
}

function deliveryConfig(env: Record<string, string> = {}) {
  return loadDeliveryConfig({ DATABASE_URL: requireEnv("DATABASE_URL"), SNS_TOPIC_ARN: topicArn, ...env });
}

describe("Lambda entry", () => {
  test("delivers once to the ordering customer's verified subscriptions when invoked like the runtime does", async () => {
    const verified = await subscribe("user-1", "+8801712345678");
    await subscribe("user-1", "+8801712345670", "pending");
    await subscribe("user-2", "+8801712345679");
    const event = anOrderPlaced();
    const body = JSON.stringify(event);
    const context = { awsRequestId: "req-1", functionName: "notification-delivery" } as Context;

    assert.deepEqual(await handler(sqsEvent(body, event.data.orderId), context), { batchItemFailures: [] });
    assert.deepEqual(await handler(sqsEvent(body, event.data.orderId), context), { batchItemFailures: [] });

    const deliveries = await db.delivery.findMany();
    assert.deepEqual(
      deliveries.map((row) => [row.eventSource, row.eventId, row.subscriptionId, row.status, row.attempts]),
      [["/order-pipeline", event.id, verified.id, "sent", 1]],
    );
  });
});

describe("createDelivery", () => {
  test("publishes through SNS, rate limits through Redis, and closes both", async () => {
    const subscription = await subscribe("user-1", "+8801712345678");
    const metrics = new RecordingMetrics();
    const delivery = createDelivery(
      deliveryConfig({ REDIS_URL: requireEnv("REDIS_URL"), DELIVERY_RATE_LIMIT: "1" }),
      silentLogger,
      metrics,
    );
    const first = anOrderPlaced();

    try {
      assert.equal((await delivery.deliver(first)).sent, 1);
      assert.equal((await delivery.deliver(anOrderPlaced())).suppressed, 1);
    } finally {
      await delivery.close();
    }

    const [published = assert.fail("nothing published")] = sns.published;
    assert.equal(published.TopicArn, topicArn);
    const message = JSON.parse(published.Message ?? "") as Record<string, unknown>;
    assert.deepEqual(
      [message.messageType, message.subscriptionId, message.eventSource, message.eventId],
      ["notification", subscription.id, "/order-pipeline", first.id],
    );
    assert.equal(sns.published.length, 1);
    assert.deepEqual(
      metrics.recorded.map(({ attributes }) => attributes.outcome),
      ["sent", "suppressed"],
    );
  });

  test("abandons a send that outlives its deadline and leaves the delivery for a retry", async () => {
    await subscribe("user-1", "+8801712345678");
    sns.hang = true;
    const delivery = createDelivery(
      deliveryConfig({ DELIVERY_SEND_TIMEOUT_MS: "200" }),
      silentLogger,
      new RecordingMetrics(),
    );
    const started = Date.now();

    try {
      await assert.rejects(
        delivery.deliver(anOrderPlaced()),
        (error: unknown) => error instanceof DeliveryIncompleteError && error.unfinished[0]?.reason === "failed",
      );
    } finally {
      await delivery.close();
    }

    assert.ok(Date.now() - started < 5_000);
    const row = await db.delivery.findFirstOrThrow();
    assert.deepEqual([row.status, row.claimedAt], ["pending", null]);
    assert.match(row.lastError ?? "", /abort/i);
  });

  test("logs redis connection errors instead of crashing the process", async () => {
    const { logger, lines } = recordingLogger();
    const delivery = createDelivery(
      deliveryConfig({ REDIS_URL: "redis://127.0.0.1:1", DELIVERY_RATE_LIMIT: "1" }),
      logger,
      new RecordingMetrics(),
    );

    try {
      await waitFor(
        () => lines.find((line) => line.msg === "redis connection error"),
        "a redis connection error",
        5_000,
      );
    } finally {
      await delivery.close();
    }
  });
});
