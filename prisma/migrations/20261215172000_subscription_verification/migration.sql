-- Only verified subscriptions are notified. Existing subscriptions stay active; new ones start pending.
CREATE TYPE "SubscriptionStatus" AS ENUM ('pending', 'active');
ALTER TABLE "subscriptions" ADD COLUMN "status" "SubscriptionStatus" NOT NULL DEFAULT 'active';
ALTER TABLE "subscriptions" ALTER COLUMN "status" SET DEFAULT 'pending';

-- Events still waiting in the outbox say so too, as the contract now requires.
UPDATE "outbox"
SET "payload" = "payload" || '{"status": "active"}'
WHERE "type" = 'subscription.created' AND "published_at" IS NULL AND NOT "payload" ? 'status';

CREATE TABLE "verification_codes" (
    "subscription_id" UUID NOT NULL,
    "code_hash" TEXT NOT NULL,
    "attempts" INTEGER NOT NULL DEFAULT 0,
    "issued_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "expires_at" TIMESTAMPTZ(3) NOT NULL,

    CONSTRAINT "verification_codes_pkey" PRIMARY KEY ("subscription_id"),
    CONSTRAINT "verification_codes_attempts_not_negative" CHECK ("attempts" >= 0)
);

ALTER TABLE "verification_codes"
  ADD CONSTRAINT "verification_codes_subscription_id_fkey"
  FOREIGN KEY ("subscription_id") REFERENCES "subscriptions"("id") ON DELETE CASCADE ON UPDATE CASCADE;

-- Subscriptions to anything but an order event could never be notified. They are deleted before the column is
-- constrained. Their unpublished events go too, and a deletion is announced only where the creation already was.
WITH removed AS (
  DELETE FROM "subscriptions"
  WHERE "topic" NOT IN ('order.placed', 'order.confirmed', 'order.rejected')
  RETURNING "id", "user_id"
), unannounced AS (
  DELETE FROM "outbox" o USING removed r
  WHERE o."aggregate_id" = r."id"::text AND o."published_at" IS NULL
)
INSERT INTO "outbox" ("id", "aggregate_id", "type", "payload")
SELECT gen_random_uuid(), r."id"::text, 'subscription.deleted',
  jsonb_build_object('subscriptionId', r."id", 'userId', r."user_id")
FROM removed r
WHERE EXISTS (SELECT 1 FROM "outbox" o WHERE o."aggregate_id" = r."id"::text AND o."published_at" IS NOT NULL);

ALTER TABLE "subscriptions"
  ADD CONSTRAINT "subscriptions_topic_order_event"
  CHECK ("topic" IN ('order.placed', 'order.confirmed', 'order.rejected'));
