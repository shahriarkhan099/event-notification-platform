-- An event is identified by its source and id in separate columns, so no separator can make two events collide.
-- Every delivery recorded so far was for an order pipeline event.
ALTER TABLE "deliveries" ADD COLUMN "event_source" TEXT NOT NULL DEFAULT '/order-pipeline';
ALTER TABLE "deliveries" ALTER COLUMN "event_source" DROP DEFAULT;

ALTER TABLE "deliveries"
  DROP CONSTRAINT "deliveries_pkey",
  ADD CONSTRAINT "deliveries_pkey" PRIMARY KEY ("event_source", "event_id", "subscription_id"),
  ADD CONSTRAINT "deliveries_attempts_positive" CHECK ("attempts" >= 1),
  ADD CONSTRAINT "deliveries_sent_at_when_sent" CHECK (("status" = 'sent') = ("sent_at" IS NOT NULL)),
  ADD CONSTRAINT "deliveries_claimed_only_pending" CHECK ("status" = 'pending' OR "claimed_at" IS NULL);
