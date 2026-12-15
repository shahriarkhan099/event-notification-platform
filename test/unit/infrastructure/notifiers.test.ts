import assert from "node:assert/strict";
import { describe, test } from "node:test";
import type { PublishCommand } from "@aws-sdk/client-sns";
import { LogNotifier } from "../../../src/infrastructure/notifiers/log-notifier.js";
import { deduplicationId, SnsNotifier } from "../../../src/infrastructure/notifiers/sns-notifier.js";
import { aSubscription, anOrderPlaced, anOrderRejected } from "../../support/fixtures.js";
import { recordingLogger } from "../../support/logger.js";

function recordingSns() {
  const commands: { command: PublishCommand; abortSignal: AbortSignal }[] = [];
  const notifier = new SnsNotifier(
    {
      send: (command, { abortSignal }) => {
        commands.push({ command, abortSignal });
        return Promise.resolve({});
      },
    },
    "arn:aws:sns:eu-west-1:123456789012:fanout",
  );
  return { commands, notifier };
}

const signal = new AbortController().signal;

describe("SnsNotifier", () => {
  test("publishes the notification with channel and type attributes for subscription filters", async () => {
    const { commands, notifier } = recordingSns();
    const subscription = aSubscription({ channel: "sms", address: "+8801712345678" });
    const event = anOrderPlaced({ orderId: "ord-9", qty: 3 });

    await notifier.send(subscription, event, signal);

    const { command, abortSignal } = commands[0]!;
    assert.equal(abortSignal, signal);
    assert.equal(command.input.TopicArn, "arn:aws:sns:eu-west-1:123456789012:fanout");
    assert.deepEqual(JSON.parse(command.input.Message ?? ""), {
      messageType: "notification",
      subscriptionId: subscription.id,
      customerId: "user-1",
      channel: "sms",
      address: "+8801712345678",
      deduplicationId: deduplicationId(event, subscription.id),
      eventSource: "/order-pipeline",
      eventId: event.id,
      eventType: "order.placed",
      orderId: "ord-9",
      sku: "mug",
      qty: 3,
    });
    assert.deepEqual(command.input.MessageAttributes, {
      channel: { DataType: "String", StringValue: "sms" },
      messageType: { DataType: "String", StringValue: "notification" },
    });
  });

  test("tells the customer why an order was rejected", async () => {
    const { commands, notifier } = recordingSns();

    await notifier.send(aSubscription(), anOrderRejected(), signal);

    const message = JSON.parse(commands[0]!.command.input.Message ?? "") as { reason?: string; eventType?: string };
    assert.deepEqual([message.reason, message.eventType], ["out_of_stock", "order.rejected"]);
  });

  test("sends a verification code through the subscription's channel", async () => {
    const { commands, notifier } = recordingSns();
    const subscription = aSubscription({ status: "pending" });

    await notifier.sendCode(subscription, "042917", signal);

    const { command } = commands[0]!;
    assert.deepEqual(JSON.parse(command.input.Message ?? ""), {
      messageType: "verification",
      subscriptionId: subscription.id,
      customerId: "user-1",
      channel: "email",
      address: "ada@example.com",
      code: "042917",
    });
    assert.equal(command.input.MessageAttributes?.messageType?.StringValue, "verification");
  });
});

describe("deduplicationId", () => {
  test("is stable for one notification and cannot be forged by separators in the parts", () => {
    const event = { source: "/orders#eu", id: "1" };

    assert.equal(deduplicationId(event, "sub-1"), deduplicationId({ ...event }, "sub-1"));
    assert.match(deduplicationId(event, "sub-1"), /^[0-9a-f]{64}$/);
    assert.notEqual(deduplicationId(event, "sub-1"), deduplicationId({ source: "/orders", id: "eu#1" }, "sub-1"));
    assert.notEqual(deduplicationId(event, "sub-1"), deduplicationId(event, "sub-2"));
  });
});

describe("LogNotifier", () => {
  test("logs the delivery and the verification code without the recipient address", async () => {
    const { logger, lines } = recordingLogger();
    const subscription = aSubscription();
    const notifier = new LogNotifier(logger);

    await notifier.send(subscription, anOrderPlaced());
    await notifier.sendCode(subscription, "042917");

    assert.deepEqual(
      lines.map((line) => [line.msg, line.subscriptionId]),
      [
        ["notification sent", subscription.id],
        ["verification code sent", subscription.id],
      ],
    );
    assert.equal(lines[1]?.code, "042917");
    assert.equal(JSON.stringify(lines).includes(subscription.address), false);
  });
});
