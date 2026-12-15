-- The relay publishes in the order of a database sequence, which no application clock can skew.
-- Existing rows are numbered in the order the relay has used so far.
CREATE SEQUENCE "outbox_position_seq" AS BIGINT;
ALTER TABLE "outbox" ADD COLUMN "position" BIGINT;
UPDATE "outbox" o
SET "position" = ordered."position"
FROM (SELECT "id", row_number() OVER (ORDER BY "id") AS "position" FROM "outbox") ordered
WHERE o."id" = ordered."id";
SELECT setval('"outbox_position_seq"', (SELECT COALESCE(max("position"), 0) + 1 FROM "outbox"), false);
ALTER TABLE "outbox"
  ALTER COLUMN "position" SET NOT NULL,
  ALTER COLUMN "position" SET DEFAULT nextval('"outbox_position_seq"');
ALTER SEQUENCE "outbox_position_seq" OWNED BY "outbox"."position";
CREATE UNIQUE INDEX "outbox_position_key" ON "outbox"("position");

-- A row the broker can never accept is parked with the reason, so it stops blocking the rows behind it.
ALTER TABLE "outbox"
  ADD COLUMN "parked_at" TIMESTAMPTZ(3),
  ADD COLUMN "last_error" TEXT,
  ADD CONSTRAINT "outbox_parked_unpublished" CHECK ("parked_at" IS NULL OR "published_at" IS NULL),
  ADD CONSTRAINT "outbox_parked_reason" CHECK ("parked_at" IS NULL OR "last_error" IS NOT NULL);

DROP INDEX "outbox_published_at_id_idx";
CREATE INDEX "outbox_published_at_parked_at_position_idx" ON "outbox"("published_at", "parked_at", "position");
CREATE INDEX "outbox_aggregate_id_idx" ON "outbox"("aggregate_id");
