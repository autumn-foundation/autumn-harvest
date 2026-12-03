-- Revert issue #2795. Build the four prefix indexes again.
--
-- A plain `CREATE INDEX` takes `SHARE` on its table for the whole build, so
-- writes to that table wait. `lock_timeout` bounds the wait for the lock, not
-- the build. On a large payload ref table, build the key index first with
-- `CREATE INDEX CONCURRENTLY IF NOT EXISTS`, outside a transaction. The
-- `IF NOT EXISTS` below then skips it.
SET LOCAL lock_timeout = '5s';

CREATE INDEX IF NOT EXISTS idx_harvest_payload_refs_key
    ON harvest_payload_refs (blob_key);
CREATE INDEX IF NOT EXISTS idx_harvest_completion_deliveries_exec
    ON harvest_completion_deliveries (workflow_exec_id);
CREATE INDEX IF NOT EXISTS idx_harvest_start_throttle_bucket
    ON harvest_start_throttle (bucket_key);
CREATE INDEX IF NOT EXISTS harvest_calendar_exclusions_name_idx
    ON harvest_calendar_exclusions (calendar_name);
