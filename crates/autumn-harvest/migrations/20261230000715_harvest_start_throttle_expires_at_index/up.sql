-- The expiry index for the start-throttle scanner (issue #2835).
--
-- The due read of the scanner now starts at the ready buckets, so it reads
-- no row of an exhausted bucket. A row past its `schedule_to_start` deadline
-- must still time out while its bucket is exhausted. This partial index
-- finds those rows. Without it, the read scans the whole backlog for them on
-- each tick.
--
-- Only a row with a deadline is in the index. A deferral without one pays
-- nothing. `docs/performance-start-throttle-due-scan.md` has the numbers.
--
-- The plain build takes `SHARE` on `harvest_start_throttle` for the build.
-- That blocks deferrals and fires. Reads continue. On a large backlog, build
-- the index first:
--   CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_harvest_start_throttle_expires_at
--       ON harvest_start_throttle (expires_at) WHERE expires_at IS NOT NULL;
-- The block below accepts a prebuilt index only if its definition matches
-- and it is valid. It raises an error otherwise.
SET LOCAL lock_timeout = '5s';

DO $$
DECLARE
    existing_def text;
    existing_valid boolean;
BEGIN
    SELECT pg_get_indexdef(i.indexrelid), i.indisvalid
      INTO existing_def, existing_valid
      FROM pg_index i
     WHERE i.indexrelid = to_regclass('idx_harvest_start_throttle_expires_at');
    IF existing_def IS NOT NULL AND NOT EXISTS (
        SELECT 1 FROM pg_index i
         WHERE i.indexrelid = to_regclass('idx_harvest_start_throttle_expires_at')
           AND i.indrelid = 'harvest_start_throttle'::regclass
    ) THEN
        RAISE EXCEPTION
            'idx_harvest_start_throttle_expires_at already exists on another table -- rename or drop it before retrying this migration: %',
            existing_def;
    ELSIF existing_def IS NULL THEN
        CREATE INDEX idx_harvest_start_throttle_expires_at
            ON harvest_start_throttle (expires_at)
            WHERE expires_at IS NOT NULL;
    ELSIF regexp_replace(existing_def, '^CREATE INDEX \S+ ON (ONLY )?\S+ ', '') <>
          'USING btree (expires_at) WHERE (expires_at IS NOT NULL)'
    THEN
        RAISE EXCEPTION
            'idx_harvest_start_throttle_expires_at already exists with an unexpected definition -- rename or drop it before retrying this migration: %',
            existing_def;
    ELSIF NOT existing_valid THEN
        RAISE EXCEPTION
            'idx_harvest_start_throttle_expires_at already exists but is INVALID -- DROP INDEX CONCURRENTLY it and retry the out-of-band build before retrying this migration';
    END IF;
END $$;
