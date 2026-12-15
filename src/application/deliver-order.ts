import type { OrderEvent } from "../domain/order-events.js";
import type { Subscription } from "../domain/subscription.js";
import { forEachConcurrently } from "../shared/async.js";
import { errorMessage } from "../shared/errors.js";
import type { DeliveryLedger, Lease, Logger, Notifier, RateLimiter, SubscriptionRepository } from "./ports.js";

export type DeliveryReport = {
  eventId: string;
  sent: number;
  /** Already settled by an earlier attempt: sent, suppressed or failed. */
  skipped: number;
  suppressed: number;
  /** Gave up after the last allowed attempt. */
  abandoned: number;
};

type Settled = Exclude<keyof DeliveryReport, "eventId">;

export type UnfinishedDelivery = {
  subscriptionId: string;
  /** `lease_lost`: this worker's claim expired and another worker took the delivery over. */
  reason: "in_flight" | "failed" | "lease_lost";
  error?: string;
};

/** Thrown when some deliveries must be retried. Settled ones stay settled, so a retry only redoes the rest. */
export class DeliveryIncompleteError extends Error {
  override readonly name = "DeliveryIncompleteError";

  constructor(
    readonly report: DeliveryReport,
    readonly unfinished: UnfinishedDelivery[],
  ) {
    super(`${unfinished.length} deliveries for event ${report.eventId} did not finish`);
  }
}

export type OrderDeliveryOptions = {
  subscriptions: SubscriptionRepository;
  ledger: DeliveryLedger;
  notifier: Notifier;
  rateLimiter?: RateLimiter | undefined;
  logger: Logger;
  maxAttempts: number;
  /** Shorter than the lease, so a send cannot still be running when another worker takes the delivery over. */
  sendTimeoutMs: number;
  concurrency: number;
  pageSize: number;
};

export type DeliverOrder = (event: OrderEvent) => Promise<DeliveryReport>;

type Outcome = Settled | "in_flight" | "lease_lost";

export function orderDelivery(options: OrderDeliveryOptions): DeliverOrder {
  const { subscriptions, ledger, notifier, rateLimiter, logger, maxAttempts, sendTimeoutMs, concurrency, pageSize } =
    options;

  function leaseLost(lease: Lease, during: string): "lease_lost" {
    logger.warn({ ...lease, during }, "delivery lease lost");
    return "lease_lost";
  }

  async function deliverTo(subscription: Subscription, event: OrderEvent): Promise<Outcome> {
    const claim = await ledger.claim({ eventSource: event.source, eventId: event.id, subscriptionId: subscription.id });
    if (claim.status === "in_flight") return "in_flight";
    if (claim.status !== "claimed") return "skipped";
    const { lease } = claim;

    let allowed: boolean;
    try {
      allowed = !rateLimiter || (await rateLimiter.tryAcquire(subscription.id));
      if (allowed) await notifier.send(subscription, event, AbortSignal.timeout(sendTimeoutMs));
    } catch (error) {
      const message = errorMessage(error);
      if (lease.attempt < maxAttempts) {
        if (!(await ledger.release(lease, message))) return leaseLost(lease, "release");
        throw error;
      }
      if (!(await ledger.markFailed(lease, message))) return leaseLost(lease, "markFailed");
      logger.warn({ ...lease, error: message }, "notification abandoned");
      return "abandoned";
    }

    if (!allowed) return (await ledger.markSuppressed(lease)) ? "suppressed" : leaseLost(lease, "markSuppressed");
    return (await ledger.markSent(lease)) ? "sent" : leaseLost(lease, "markSent");
  }

  // Only the customer who placed the order is notified, through the active subscriptions to this event type.
  return async function deliver(event) {
    const report: DeliveryReport = { eventId: event.id, sent: 0, skipped: 0, suppressed: 0, abandoned: 0 };
    const unfinished: UnfinishedDelivery[] = [];
    const audience = { userId: event.data.customerId, topic: event.type, status: "active" as const };

    let after: string | undefined;
    do {
      const page = await subscriptions.list(audience, { limit: pageSize, after });
      await forEachConcurrently(page.items, concurrency, async (subscription) => {
        try {
          const outcome = await deliverTo(subscription, event);
          if (outcome === "in_flight" || outcome === "lease_lost") {
            unfinished.push({ subscriptionId: subscription.id, reason: outcome });
          } else report[outcome] += 1;
        } catch (error) {
          unfinished.push({ subscriptionId: subscription.id, reason: "failed", error: errorMessage(error) });
        }
      });
      after = page.nextCursor ?? undefined;
    } while (after);

    if (unfinished.length > 0) throw new DeliveryIncompleteError(report, unfinished);
    return report;
  };
}
