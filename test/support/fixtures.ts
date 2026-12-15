import { randomUUID } from "node:crypto";
import type { OrderEvent } from "../../src/domain/order-events.js";
import type { Subscription } from "../../src/domain/subscription.js";

export function aSubscription(overrides: Partial<Subscription> = {}): Subscription {
  return {
    id: randomUUID(),
    userId: "user-1",
    channel: "email",
    address: "ada@example.com",
    topic: "order.placed",
    status: "active",
    createdAt: new Date("2026-12-01T00:00:00.000Z"),
    ...overrides,
  };
}

type OrderPlaced = Extract<OrderEvent, { type: "order.placed" }>;
type OrderRejected = Extract<OrderEvent, { type: "order.rejected" }>;

export function anOrderPlaced(data: Partial<OrderPlaced["data"]> = {}): OrderPlaced {
  const orderId = data.orderId ?? randomUUID();
  return {
    specversion: "1.0",
    id: randomUUID(),
    source: "/order-pipeline",
    type: "order.placed",
    subject: orderId,
    time: "2026-12-14T10:00:00.000Z",
    data: { orderId, customerId: "user-1", sku: "mug", qty: 1, ...data },
  };
}

export function anOrderRejected(data: Partial<OrderRejected["data"]> = {}): OrderRejected {
  const placed = anOrderPlaced(data);
  return { ...placed, type: "order.rejected", data: { ...placed.data, reason: "out_of_stock", ...data } };
}
