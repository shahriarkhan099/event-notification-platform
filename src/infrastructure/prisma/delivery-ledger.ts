import type { ClaimResult, DeliveryKey, DeliveryLedger, Lease } from "../../application/ports.js";
import type { PrismaClient } from "./client.js";
import type { Prisma } from "./generated/client.js";

const MAX_ERROR_LENGTH = 1_000;

export class PrismaDeliveryLedger implements DeliveryLedger {
  constructor(
    private readonly db: PrismaClient,
    private readonly leaseSeconds: number,
  ) {}

  /** Inserts the row, or takes over a pending one whose lease has expired, in a single statement. */
  async claim({ eventSource, eventId, subscriptionId }: DeliveryKey): Promise<ClaimResult> {
    const [claimed] = await this.db.$queryRaw<{ attempts: number }[]>`
      INSERT INTO "deliveries"
        ("event_source", "event_id", "subscription_id", "status", "attempts", "claimed_at", "updated_at")
      VALUES (${eventSource}, ${eventId}, ${subscriptionId}::uuid, 'pending', 1, now(), now())
      ON CONFLICT ("event_source", "event_id", "subscription_id") DO UPDATE
        SET "attempts" = "deliveries"."attempts" + 1, "claimed_at" = now(), "updated_at" = now()
        WHERE "deliveries"."status" = 'pending'
          AND ("deliveries"."claimed_at" IS NULL
            OR "deliveries"."claimed_at" < now() - make_interval(secs => ${this.leaseSeconds}::int))
      RETURNING "attempts"`;
    if (claimed)
      return { status: "claimed", lease: { eventSource, eventId, subscriptionId, attempt: claimed.attempts } };

    const existing = await this.db.delivery.findUnique({
      where: { eventSource_eventId_subscriptionId: { eventSource, eventId, subscriptionId } },
      select: { status: true },
    });
    return { status: !existing || existing.status === "pending" ? "in_flight" : existing.status };
  }

  markSent(lease: Lease): Promise<boolean> {
    return this.settle(lease, { status: "sent", sentAt: new Date(), claimedAt: null, lastError: null });
  }

  markSuppressed(lease: Lease): Promise<boolean> {
    return this.settle(lease, { status: "suppressed", claimedAt: null });
  }

  markFailed(lease: Lease, error: string): Promise<boolean> {
    return this.settle(lease, { status: "failed", claimedAt: null, lastError: error.slice(0, MAX_ERROR_LENGTH) });
  }

  release(lease: Lease, error: string): Promise<boolean> {
    return this.settle(lease, { claimedAt: null, lastError: error.slice(0, MAX_ERROR_LENGTH) });
  }

  // A takeover increments attempts, so matching the leased attempt fences off a worker whose lease expired.
  private async settle(lease: Lease, data: Prisma.DeliveryUpdateManyMutationInput): Promise<boolean> {
    const { count } = await this.db.delivery.updateMany({
      where: {
        eventSource: lease.eventSource,
        eventId: lease.eventId,
        subscriptionId: lease.subscriptionId,
        status: "pending",
        attempts: lease.attempt,
      },
      data,
    });
    return count === 1;
  }
}
