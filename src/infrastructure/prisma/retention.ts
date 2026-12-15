import type { ExpiringRecords } from "../../application/ports.js";
import type { PrismaClient } from "./client.js";

/** Ages outbox rows by when they reached the broker. Unpublished rows are never deleted. */
export class PrismaPublishedOutbox implements ExpiringRecords {
  constructor(private readonly db: PrismaClient) {}

  deleteBatch(cutoff: Date, limit: number): Promise<number> {
    return this.db.$executeRaw`
      DELETE FROM "outbox"
      WHERE "id" IN (SELECT "id" FROM "outbox" WHERE "published_at" < ${cutoff} LIMIT ${limit})`;
  }
}

/** Ages deliveries by when their event first arrived, whatever state they ended in. */
export class PrismaDeliveryHistory implements ExpiringRecords {
  constructor(private readonly db: PrismaClient) {}

  deleteBatch(cutoff: Date, limit: number): Promise<number> {
    return this.db.$executeRaw`
      DELETE FROM "deliveries"
      WHERE ("event_id", "subscription_id") IN (
        SELECT "event_id", "subscription_id" FROM "deliveries" WHERE "created_at" < ${cutoff} LIMIT ${limit})`;
  }
}
