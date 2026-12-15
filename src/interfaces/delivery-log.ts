import type { DeliveryReport } from "../application/deliver-order.js";
import type { Logger } from "../application/ports.js";
import type { OrderEvent } from "../domain/order-events.js";

/** An event whose deliveries were abandoned still counts as handled, so it is logged at warn to stand out. */
export function logDelivery(log: Logger, event: OrderEvent, report: DeliveryReport): void {
  const fields = { type: event.type, source: event.source, ...report };
  if (report.abandoned > 0) log.warn(fields, "order event delivered, some notifications abandoned");
  else log.info(fields, "order event delivered");
}
