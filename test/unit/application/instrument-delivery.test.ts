import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { DeliveryIncompleteError, type DeliverOrder } from "../../../src/application/deliver-order.js";
import { instrumentDelivery } from "../../../src/application/instrument-delivery.js";
import { RecordingMetrics } from "../../support/fakes.js";
import { anOrderPlaced } from "../../support/fixtures.js";

const counts = (metrics: RecordingMetrics) =>
  metrics.recorded.map(({ name, value, attributes }) => [name, attributes.outcome, value]);

describe("instrumentDelivery", () => {
  test("counts each non-zero outcome of a finished delivery", async () => {
    const metrics = new RecordingMetrics();
    const report = { eventId: "e-1", sent: 2, skipped: 0, suppressed: 1, abandoned: 0 };

    const result = await instrumentDelivery(() => Promise.resolve(report), metrics)(anOrderPlaced());

    assert.equal(result, report);
    assert.deepEqual(counts(metrics), [
      ["notification.deliveries", "sent", 2],
      ["notification.deliveries", "suppressed", 1],
    ]);
  });

  test("counts the settled part of an incomplete delivery, what will be retried and lost leases", async () => {
    const metrics = new RecordingMetrics();
    const incomplete = new DeliveryIncompleteError(
      { eventId: "e-1", sent: 1, skipped: 1, suppressed: 0, abandoned: 1 },
      [
        { subscriptionId: "a", reason: "in_flight" },
        { subscriptionId: "b", reason: "failed", error: "provider down" },
        { subscriptionId: "c", reason: "lease_lost" },
      ],
    );
    const deliver: DeliverOrder = () => Promise.reject(incomplete);

    await assert.rejects(instrumentDelivery(deliver, metrics)(anOrderPlaced()), (error) => error === incomplete);
    assert.deepEqual(counts(metrics), [
      ["notification.deliveries", "sent", 1],
      ["notification.deliveries", "skipped", 1],
      ["notification.deliveries", "abandoned", 1],
      ["notification.deliveries", "retrying", 2],
      ["notification.deliveries", "lease_lost", 1],
    ]);
  });

  test("leaves out outcomes with nothing to count", async () => {
    const metrics = new RecordingMetrics();
    const incomplete = new DeliveryIncompleteError(
      { eventId: "e-1", sent: 0, skipped: 0, suppressed: 0, abandoned: 0 },
      [{ subscriptionId: "a", reason: "lease_lost" }],
    );

    await assert.rejects(instrumentDelivery(() => Promise.reject(incomplete), metrics)(anOrderPlaced()));
    assert.deepEqual(counts(metrics), [["notification.deliveries", "lease_lost", 1]]);
  });

  test("passes other failures through without counting", async () => {
    const metrics = new RecordingMetrics();
    await assert.rejects(
      instrumentDelivery(() => Promise.reject(new Error("db down")), metrics)(anOrderPlaced()),
      /db down/,
    );
    assert.equal(metrics.recorded.length, 0);
  });
});
