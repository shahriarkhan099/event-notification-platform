import assert from "node:assert/strict";
import { describe, test } from "node:test";
import type { SQSEvent, SQSRecord } from "aws-lambda";
import type { DeliverOrder } from "../../../src/application/deliver-order.js";
import type { OrderEvent } from "../../../src/domain/order-events.js";
import { createSqsHandler } from "../../../src/interfaces/lambda/sqs-handler.js";
import { anOrderPlaced } from "../../support/fixtures.js";
import { recordingLogger, silentLogger } from "../../support/logger.js";
import { finishedSpans, upstream } from "../../support/tracing.js";

const eventSourceARN = "arn:aws:sqs:eu-west-1:123456789012:notification-delivery.fifo";

function record(messageId: string, body: string, group?: string): SQSRecord {
  return {
    messageId,
    body,
    eventSourceARN,
    attributes: group === undefined ? {} : { MessageGroupId: group },
  } as SQSRecord;
}

const sqsEvent = (...records: SQSRecord[]): SQSEvent => ({ Records: records });

function deliverFailing(...failing: OrderEvent[]) {
  const delivered: string[] = [];
  const deliver: DeliverOrder = (event) => {
    if (failing.some(({ id }) => id === event.id)) return Promise.reject(new Error("db down"));
    delivered.push(event.id);
    return Promise.resolve({ eventId: event.id, sent: 1, skipped: 0, suppressed: 0, abandoned: 0 });
  };
  return { deliver, delivered };
}

describe("createSqsHandler", () => {
  test("reports only the records that need another receive", async () => {
    const good = anOrderPlaced();
    const failing = anOrderPlaced();
    const { deliver, delivered } = deliverFailing(failing);

    const result = await createSqsHandler(
      deliver,
      silentLogger,
    )(
      sqsEvent(
        record("delivered", JSON.stringify(good)),
        record("ignored", JSON.stringify({ type: "order.cancelled" })),
        record("malformed", "{not json"),
        record("failed", JSON.stringify(failing)),
      ),
    );

    assert.deepEqual(delivered, [good.id]);
    assert.deepEqual(result.batchItemFailures, [{ itemIdentifier: "malformed" }, { itemIdentifier: "failed" }]);
  });

  test("holds back the rest of an order's events after one fails, and keeps other orders flowing", async () => {
    const placed = anOrderPlaced({ orderId: "order-1" });
    const confirmed = { ...anOrderPlaced({ orderId: "order-1" }), type: "order.confirmed" as const };
    const otherOrder = anOrderPlaced({ orderId: "order-2" });
    const { deliver, delivered } = deliverFailing(placed);
    const { logger, lines } = recordingLogger();

    const result = await createSqsHandler(
      deliver,
      logger,
    )(
      sqsEvent(
        record("placed", JSON.stringify(placed), "order-1"),
        record("other", JSON.stringify(otherOrder), "order-2"),
        record("confirmed", JSON.stringify(confirmed), "order-1"),
        record("malformed", "{}", "order-3"),
        record("after-malformed", JSON.stringify(anOrderPlaced({ orderId: "order-3" })), "order-3"),
      ),
    );

    assert.deepEqual(delivered, [otherOrder.id]);
    assert.deepEqual(
      result.batchItemFailures.map(({ itemIdentifier }) => itemIdentifier),
      ["placed", "confirmed", "malformed", "after-malformed"],
    );
    const held = lines.filter((line) => line.msg === "held back behind a failed event of the same order");
    assert.deepEqual(
      held.map((line) => line.messageId),
      ["confirmed", "after-malformed"],
    );
  });

  test("logs an event with abandoned notifications at warn", async () => {
    const { logger, lines } = recordingLogger();
    const deliver: DeliverOrder = (event) =>
      Promise.resolve({ eventId: event.id, sent: 0, skipped: 0, suppressed: 0, abandoned: 2 });

    await createSqsHandler(deliver, logger)(sqsEvent(record("m-1", JSON.stringify(anOrderPlaced()), "order-1")));

    const delivered = lines.find((line) => line.msg.startsWith("order event delivered"));
    assert.deepEqual([delivered?.level, delivered?.abandoned], [40, 2]);
  });

  test("handles each event in a consumer span named after its queue", async () => {
    finishedSpans.reset();
    const { deliver } = deliverFailing();

    await createSqsHandler(
      deliver,
      silentLogger,
    )(sqsEvent(record("traced", JSON.stringify({ ...anOrderPlaced(), traceparent: upstream.traceparent }), "o-1")));

    const [span = assert.fail("no span")] = finishedSpans.getFinishedSpans();
    assert.deepEqual(
      [span.name, span.attributes["messaging.system"], span.parentSpanContext?.spanId],
      ["process notification-delivery.fifo", "aws_sqs", upstream.spanId],
    );
  });
});
