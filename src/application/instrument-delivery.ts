import { DeliveryIncompleteError, type DeliverOrder, type DeliveryReport } from "./deliver-order.js";
import type { Metrics } from "./ports.js";

const OUTCOMES = ["sent", "skipped", "suppressed", "abandoned"] as const;

/**
 * Counts every outcome, including the settled part of a delivery that will be retried. Unfinished deliveries count as
 * `retrying`, or as `lease_lost` when another worker took them over.
 */
export function instrumentDelivery(deliver: DeliverOrder, metrics: Metrics): DeliverOrder {
  return async (event) => {
    try {
      const report = await deliver(event);
      record(metrics, report);
      return report;
    } catch (error) {
      if (error instanceof DeliveryIncompleteError) {
        record(metrics, error.report);
        const lost = error.unfinished.filter(({ reason }) => reason === "lease_lost").length;
        const retrying = error.unfinished.length - lost;
        if (retrying > 0) metrics.count("notification.deliveries", retrying, { outcome: "retrying" });
        if (lost > 0) metrics.count("notification.deliveries", lost, { outcome: "lease_lost" });
      }
      throw error;
    }
  };
}

function record(metrics: Metrics, report: DeliveryReport): void {
  for (const outcome of OUTCOMES) {
    if (report[outcome] > 0) metrics.count("notification.deliveries", report[outcome], { outcome });
  }
}
