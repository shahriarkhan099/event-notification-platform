-- Orders now reach only the ordering customer's subscriptions, so lookups start from the user.
DROP INDEX "subscriptions_topic_id_idx";
CREATE INDEX "subscriptions_user_id_topic_id_idx" ON "subscriptions"("user_id", "topic", "id");

-- Outbox ids become CloudEvent ids. Existing ids keep their relative order and sort before every new UUIDv7.
ALTER TABLE "outbox" ALTER COLUMN "id" DROP DEFAULT;
ALTER TABLE "outbox"
  ALTER COLUMN "id" SET DATA TYPE UUID USING ('00000000-0000-7000-8000-' || lpad(to_hex("id"), 12, '0'))::uuid;
DROP SEQUENCE "outbox_id_seq";

-- Contact addresses no longer leave the service in events.
UPDATE "outbox"
SET "payload" = ("payload" - 'address') || jsonb_build_object('subscriptionId', "aggregate_id")
WHERE "type" = 'subscription.created';

UPDATE "outbox"
SET "payload" = "payload" || jsonb_build_object('subscriptionId', "aggregate_id")
WHERE "type" = 'subscription.deleted' AND NOT "payload" ? 'subscriptionId';
