-- Lets the prune job find expired deliveries without scanning the table.
-- CONCURRENTLY keeps deliveries flowing while the index builds. It cannot run inside a transaction, so this migration
-- holds no other statement. An interrupted build leaves an invalid index behind: drop it before deploying again.
CREATE INDEX CONCURRENTLY IF NOT EXISTS "deliveries_created_at_idx" ON "deliveries"("created_at");
