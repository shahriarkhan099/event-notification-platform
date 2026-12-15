import {
  UnpublishableMessageError,
  type EventPublisher,
  type OutboundMessage,
  type OutboxBacklog,
  type OutboxRelay,
  type ParkedEvent,
  type RelayBatch,
} from "../../application/ports.js";
import { CLOUD_EVENT_CONTENT_TYPE, type CloudEvent } from "../../shared/cloud-event.js";
import { traceSend } from "../../shared/tracing.js";
import type { PrismaClient } from "./client.js";

type OutboxRow = {
  id: string;
  aggregateId: string;
  type: string;
  payload: unknown;
  createdAt: Date;
  traceparent: string | null;
  tracestate: string | null;
};

type Transaction = Parameters<Parameters<PrismaClient["$transaction"]>[0]>[0];

const MAX_ERROR_LENGTH = 1_000;

/**
 * Rows go out in the order the database sequenced them, which no application clock can skew. They stay locked while
 * the batch is published, so concurrent relays never send the same row. Delivery is at least once: a crash after the
 * broker ack republishes the same event ids.
 */
export class PrismaOutboxRelay implements OutboxRelay {
  constructor(
    private readonly db: PrismaClient,
    private readonly publisher: EventPublisher,
    private readonly target: { topic: string; source: string },
    private readonly transactionTimeoutMs = 30_000,
  ) {}

  publishBatch(limit: number): Promise<RelayBatch> {
    return this.db.$transaction(
      async (tx) => {
        // A row behind a parked row of the same aggregate waits for it, so consumers still see each aggregate in order.
        const rows = await tx.$queryRaw<OutboxRow[]>`
          SELECT o."id"::text, o."aggregate_id" AS "aggregateId", o."type", o."payload", o."created_at" AS "createdAt",
            o."traceparent", o."tracestate"
          FROM "outbox" o
          WHERE o."published_at" IS NULL AND o."parked_at" IS NULL
            AND NOT EXISTS (
              SELECT 1 FROM "outbox" p
              WHERE p."aggregate_id" = o."aggregate_id" AND p."parked_at" IS NOT NULL AND p."published_at" IS NULL)
          ORDER BY o."position"
          LIMIT ${limit}
          FOR UPDATE OF o SKIP LOCKED`;
        if (rows.length === 0) return { published: 0, parked: [] };

        try {
          await this.send(rows);
        } catch (error) {
          if (!(error instanceof UnpublishableMessageError)) throw error;
          return this.isolate(tx, rows);
        }
        await markPublished(tx, rows);
        return { published: rows.length, parked: [] };
      },
      { timeout: this.transactionTimeoutMs },
    );
  }

  async backlog(): Promise<OutboxBacklog> {
    const [backlog] = await this.db.$queryRaw<[OutboxBacklog]>`
      SELECT
        COALESCE(EXTRACT(EPOCH FROM now() - min("created_at") FILTER (WHERE "parked_at" IS NULL)), 0)::float8
          AS "oldestAgeSeconds",
        (count(*) FILTER (WHERE "parked_at" IS NOT NULL))::int AS "parked"
      FROM "outbox"
      WHERE "published_at" IS NULL`;
    return backlog;
  }

  // The broker rejects a batch as a whole, so the rows are sent one at a time to find the ones it will never accept.
  private async isolate(tx: Transaction, rows: OutboxRow[]): Promise<RelayBatch> {
    const published: OutboxRow[] = [];
    const parked: ParkedEvent[] = [];
    for (const row of rows) {
      if (parked.some((event) => event.aggregateId === row.aggregateId)) continue;
      try {
        await this.send([row]);
        published.push(row);
      } catch (error) {
        if (!(error instanceof UnpublishableMessageError)) throw error;
        const lastError = error.message.slice(0, MAX_ERROR_LENGTH);
        await tx.outbox.update({ where: { id: row.id }, data: { parkedAt: new Date(), lastError } });
        parked.push({ id: row.id, aggregateId: row.aggregateId, type: row.type, error: lastError });
      }
    }
    await markPublished(tx, published);
    return { published: published.length, parked };
  }

  private send(rows: OutboxRow[]): Promise<void> {
    const { topic } = this.target;
    return traceSend({ system: "kafka", destination: topic }, rows, () =>
      this.publisher.publish(
        topic,
        rows.map((row) => this.toMessage(row)),
      ),
    );
  }

  private toMessage(row: OutboxRow): OutboundMessage {
    const event: CloudEvent<unknown> = {
      specversion: "1.0",
      id: row.id,
      source: this.target.source,
      type: row.type,
      subject: row.aggregateId,
      time: row.createdAt.toISOString(),
      datacontenttype: "application/json",
      data: row.payload,
      ...(row.traceparent && { traceparent: row.traceparent }),
      ...(row.tracestate && { tracestate: row.tracestate }),
    };
    return {
      key: row.aggregateId,
      value: JSON.stringify(event),
      headers: { "content-type": CLOUD_EVENT_CONTENT_TYPE },
    };
  }
}

async function markPublished(tx: Transaction, rows: OutboxRow[]): Promise<void> {
  await tx.outbox.updateMany({ where: { id: { in: rows.map((row) => row.id) } }, data: { publishedAt: new Date() } });
}
