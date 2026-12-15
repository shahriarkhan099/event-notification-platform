import { z } from "zod";
import { cloudEventSchema } from "../shared/cloud-event.js";

export const ORDER_PLACED = "order.placed";
export const ORDER_CONFIRMED = "order.confirmed";
export const ORDER_REJECTED = "order.rejected";

/** The order events a customer can subscribe to. */
export const ORDER_EVENT_TYPES = [ORDER_PLACED, ORDER_CONFIRMED, ORDER_REJECTED] as const;

export type OrderEventType = (typeof ORDER_EVENT_TYPES)[number];

const orderData = z.object({
  orderId: z.string().min(1),
  customerId: z.string().min(1),
  sku: z.string().min(1),
  qty: z.int().positive(),
});

// Any non-empty reason is accepted, so the order pipeline can add reasons without breaking delivery.
const orderEventSchema = z.discriminatedUnion("type", [
  cloudEventSchema(ORDER_PLACED, orderData),
  cloudEventSchema(ORDER_CONFIRMED, orderData),
  cloudEventSchema(ORDER_REJECTED, orderData.extend({ reason: z.string().min(1) })),
]);

export type OrderEvent = z.infer<typeof orderEventSchema>;

export type OrderEventMessage =
  { kind: "order"; event: OrderEvent } | { kind: "ignored"; type: string } | { kind: "malformed"; reason: string };

/** Other event types share the orders stream, so they are ignored rather than treated as errors. */
export function readOrderEvent(raw: string): OrderEventMessage {
  let value: unknown;
  try {
    value = JSON.parse(raw);
  } catch {
    return { kind: "malformed", reason: "body is not valid JSON" };
  }

  const type = typeof value === "object" && value !== null && "type" in value ? value.type : undefined;
  if (typeof type !== "string") return { kind: "malformed", reason: "type is missing" };
  if (!isOrderEventType(type)) return { kind: "ignored", type };

  const parsed = orderEventSchema.safeParse(value);
  if (parsed.success) return { kind: "order", event: parsed.data };
  return { kind: "malformed", reason: z.prettifyError(parsed.error) };
}

export function isOrderEventType(type: string): type is OrderEventType {
  return (ORDER_EVENT_TYPES as readonly string[]).includes(type);
}
