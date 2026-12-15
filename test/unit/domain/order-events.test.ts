import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { readOrderEvent, type OrderEvent } from "../../../src/domain/order-events.js";
import { anOrderPlaced, anOrderRejected } from "../../support/fixtures.js";

describe("readOrderEvent", () => {
  test("reads each order event a customer can subscribe to and drops unknown attributes", () => {
    const confirmed: OrderEvent = { ...anOrderPlaced(), type: "order.confirmed" };
    for (const event of [anOrderPlaced(), confirmed, anOrderRejected()]) {
      assert.deepEqual(readOrderEvent(JSON.stringify({ ...event, partitionkey: "customer-1" })), {
        kind: "order",
        event,
      });
    }
  });

  test("keeps the trace context of the producer", () => {
    const traced = { ...anOrderPlaced(), traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" };
    assert.deepEqual(readOrderEvent(JSON.stringify(traced)), { kind: "order", event: traced });
  });

  test("accepts events that omit optional attributes", () => {
    const minimal: Record<string, unknown> = { ...anOrderPlaced() };
    delete minimal.subject;
    delete minimal.time;
    assert.equal(readOrderEvent(JSON.stringify(minimal)).kind, "order");
  });

  test("accepts rejection reasons it does not know yet", () => {
    const event = anOrderRejected({ reason: "payment_declined" });
    assert.deepEqual(readOrderEvent(JSON.stringify(event)), { kind: "order", event });
  });

  test("ignores other event types on the same stream", () => {
    assert.deepEqual(readOrderEvent(JSON.stringify({ type: "order.cancelled" })), {
      kind: "ignored",
      type: "order.cancelled",
    });
  });

  test("marks unreadable bodies as malformed", () => {
    for (const raw of ["not json", "null", "[]", "42", JSON.stringify({ id: "evt-1" })]) {
      assert.equal(readOrderEvent(raw).kind, "malformed", raw);
    }
  });

  test("marks an order event with an invalid envelope or data as malformed", () => {
    const event = anOrderPlaced();
    const rejected = anOrderRejected();
    const invalid = [
      { ...event, specversion: "0.3" },
      { ...event, source: "" },
      { ...event, data: { ...event.data, customerId: "" } },
      { ...event, data: { ...event.data, qty: 1.5 } },
      { ...rejected, data: { ...rejected.data, reason: "" } },
    ];
    for (const candidate of invalid) {
      assert.equal(readOrderEvent(JSON.stringify(candidate)).kind, "malformed", JSON.stringify(candidate));
    }
  });
});
