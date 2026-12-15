import type {
  CodeToStore,
  Page,
  PageRequest,
  SubscriptionFilter,
  SubscriptionRepository,
  VerificationAttempt,
} from "../../application/ports.js";
import { SubscriptionLimitError } from "../../application/subscriptions.js";
import {
  SUBSCRIPTION_CREATED,
  SUBSCRIPTION_DELETED,
  SUBSCRIPTION_VERIFIED,
  type NewSubscription,
  type Subscription,
  type SubscriptionStatus,
} from "../../domain/subscription.js";
import { currentTraceContext } from "../../shared/tracing.js";
import type { PrismaClient } from "./client.js";

const columns = {
  id: true,
  userId: true,
  channel: true,
  address: true,
  topic: true,
  status: true,
  createdAt: true,
} as const;

/** First key of the two-key advisory locks that serialise each user's subscription changes. */
const USER_LOCK_NAMESPACE = 7_301;

export class PrismaSubscriptionRepository implements SubscriptionRepository {
  constructor(private readonly db: PrismaClient) {}

  create(input: NewSubscription, limit: number): Promise<{ subscription: Subscription; created: boolean }> {
    return this.db.$transaction(async (tx) => {
      // Held until commit, so two requests from one user cannot both pass the limit or race on the same identity.
      await tx.$executeRaw`SELECT pg_advisory_xact_lock(${USER_LOCK_NAMESPACE}::int, hashtext(${input.userId}))`;

      const existing = await tx.subscription.findUnique({ where: { identity: input }, select: columns });
      if (existing) return { subscription: existing, created: false };
      if ((await tx.subscription.count({ where: { userId: input.userId } })) >= limit) {
        throw new SubscriptionLimitError(limit);
      }

      // An address the user already verified needs no second code.
      const verified = await tx.subscription.findFirst({
        where: { userId: input.userId, channel: input.channel, address: input.address, status: "active" },
        select: { id: true },
      });
      const subscription = await tx.subscription.create({
        data: { ...input, status: verified ? "active" : "pending" },
        select: columns,
      });
      // Contact addresses are personal data, so they stay out of events.
      await tx.outbox.create({
        data: {
          aggregateId: subscription.id,
          type: SUBSCRIPTION_CREATED,
          payload: {
            subscriptionId: subscription.id,
            userId: subscription.userId,
            channel: subscription.channel,
            topic: subscription.topic,
            status: subscription.status,
          },
          ...currentTraceContext(),
        },
      });
      return { subscription, created: true };
    });
  }

  async list(
    { userId, topic, status }: SubscriptionFilter,
    { limit, after }: PageRequest,
  ): Promise<Page<Subscription>> {
    const rows = await this.db.subscription.findMany({
      where: { userId, ...(topic && { topic }), ...(status && { status }), ...(after && { id: { gt: after } }) },
      orderBy: { id: "asc" },
      take: limit + 1,
      select: columns,
    });
    const items = rows.slice(0, limit);
    return { items, nextCursor: rows.length > limit ? (items.at(-1)?.id ?? null) : null };
  }

  delete(id: string, userId: string): Promise<boolean> {
    return this.db.$transaction(async (tx) => {
      const { count } = await tx.subscription.deleteMany({ where: { id, userId } });
      if (count === 0) return false;
      await tx.outbox.create({
        data: {
          aggregateId: id,
          type: SUBSCRIPTION_DELETED,
          payload: { subscriptionId: id, userId },
          ...currentTraceContext(),
        },
      });
      return true;
    });
  }

  async storeCode(subscriptionId: string, { hash, ttlSeconds, cooldownSeconds }: CodeToStore): Promise<boolean> {
    const stored = await this.db.$queryRaw<unknown[]>`
      INSERT INTO "verification_codes" ("subscription_id", "code_hash", "attempts", "issued_at", "expires_at")
      SELECT "id", ${hash}, 0, now(), now() + make_interval(secs => ${ttlSeconds}::int)
      FROM "subscriptions"
      WHERE "id" = ${subscriptionId}::uuid AND "status" = 'pending'
      ON CONFLICT ("subscription_id") DO UPDATE
        SET "code_hash" = excluded."code_hash", "attempts" = 0, "issued_at" = excluded."issued_at",
          "expires_at" = excluded."expires_at"
        WHERE "verification_codes"."issued_at" < now() - make_interval(secs => ${cooldownSeconds}::int)
      RETURNING 1 AS "stored"`;
    return stored.length > 0;
  }

  async discardCode(subscriptionId: string): Promise<void> {
    await this.db.verificationCode.deleteMany({ where: { subscriptionId } });
  }

  // Counting the attempt and reading the hash in one statement means concurrent guesses cannot exceed the limit.
  async useAttempt(id: string, userId: string, maxAttempts: number): Promise<VerificationAttempt> {
    const [row] = await this.db.$queryRaw<{ status: SubscriptionStatus; codeHash: string | null }[]>`
      WITH target AS (
        SELECT "id", "status" FROM "subscriptions" WHERE "id" = ${id}::uuid AND "user_id" = ${userId}
      ), attempted AS (
        UPDATE "verification_codes" v SET "attempts" = v."attempts" + 1
        FROM target
        WHERE v."subscription_id" = target."id" AND target."status" = 'pending'
          AND v."attempts" < ${maxAttempts}::int AND v."expires_at" > now()
        RETURNING v."code_hash"
      )
      SELECT target."status"::text AS "status", (SELECT "code_hash" FROM attempted) AS "codeHash" FROM target`;
    if (!row) return { status: "not_found" };
    if (row.status === "active") return { status: "active" };
    return row.codeHash ? { status: "attempted", codeHash: row.codeHash } : { status: "no_code" };
  }

  activate(id: string, userId: string): Promise<Subscription | null> {
    return this.db.$transaction(async (tx) => {
      const { count } = await tx.subscription.updateMany({
        where: { id, userId, status: "pending" },
        data: { status: "active" },
      });
      if (count === 1) {
        await tx.verificationCode.deleteMany({ where: { subscriptionId: id } });
        await tx.outbox.create({
          data: {
            aggregateId: id,
            type: SUBSCRIPTION_VERIFIED,
            payload: { subscriptionId: id, userId },
            ...currentTraceContext(),
          },
        });
      }
      return tx.subscription.findFirst({ where: { id, userId }, select: columns });
    });
  }
}
