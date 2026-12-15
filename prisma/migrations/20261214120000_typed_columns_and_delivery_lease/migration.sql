-- Converts columns in place so existing rows survive. Timestamps were written as UTC.

CREATE TYPE "Channel" AS ENUM ('email', 'sms');
CREATE TYPE "DeliveryStatus" AS ENUM ('pending', 'sent', 'suppressed', 'failed');

ALTER TABLE "subscriptions"
  ALTER COLUMN "id" SET DATA TYPE UUID USING "id"::uuid,
  ALTER COLUMN "channel" SET DATA TYPE "Channel" USING "channel"::"Channel",
  ALTER COLUMN "created_at" SET DATA TYPE TIMESTAMPTZ(3) USING "created_at" AT TIME ZONE 'UTC';

CREATE INDEX "subscriptions_topic_id_idx" ON "subscriptions"("topic", "id");

ALTER TABLE "outbox"
  ALTER COLUMN "created_at" SET DATA TYPE TIMESTAMPTZ(3) USING "created_at" AT TIME ZONE 'UTC',
  ALTER COLUMN "published_at" SET DATA TYPE TIMESTAMPTZ(3) USING "published_at" AT TIME ZONE 'UTC';

DELETE FROM "deliveries" d
WHERE NOT EXISTS (SELECT 1 FROM "subscriptions" s WHERE s."id"::text = d."subscription_id");

DROP INDEX "deliveries_event_id_subscription_id_key";

ALTER TABLE "deliveries"
  DROP CONSTRAINT "deliveries_pkey",
  DROP COLUMN "id",
  ALTER COLUMN "subscription_id" SET DATA TYPE UUID USING "subscription_id"::uuid,
  ALTER COLUMN "status" SET DATA TYPE "DeliveryStatus" USING "status"::"DeliveryStatus",
  ALTER COLUMN "status" SET DEFAULT 'pending',
  ALTER COLUMN "created_at" SET DATA TYPE TIMESTAMPTZ(3) USING "created_at" AT TIME ZONE 'UTC',
  ALTER COLUMN "sent_at" SET DATA TYPE TIMESTAMPTZ(3) USING "sent_at" AT TIME ZONE 'UTC',
  ADD COLUMN "attempts" INTEGER NOT NULL DEFAULT 1,
  ADD COLUMN "claimed_at" TIMESTAMPTZ(3),
  ADD COLUMN "last_error" TEXT,
  ADD COLUMN "updated_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
  ADD CONSTRAINT "deliveries_pkey" PRIMARY KEY ("event_id", "subscription_id");

ALTER TABLE "deliveries" ALTER COLUMN "updated_at" DROP DEFAULT;

CREATE INDEX "deliveries_subscription_id_idx" ON "deliveries"("subscription_id");

ALTER TABLE "deliveries"
  ADD CONSTRAINT "deliveries_subscription_id_fkey"
  FOREIGN KEY ("subscription_id") REFERENCES "subscriptions"("id") ON DELETE CASCADE ON UPDATE CASCADE;
