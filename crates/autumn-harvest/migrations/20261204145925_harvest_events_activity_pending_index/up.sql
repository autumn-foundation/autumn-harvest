-- Index for the pending-activity read of an activity start and finish
-- (issue #2784).
--
-- The start, the completion and the failure of an activity read the events
-- of one activity id under the execution row lock
-- (`worker::activity_start::load_activity_events`). No other index serves
-- that read. Each index on `harvest_events` that leads with
-- `workflow_exec_id` makes the read visit every event of the run. The events
-- of one run sit on separate heap pages, so the read cost about one buffer
-- for each event of the run. A run of `n` sequential activities thus read
-- about `3n²` buffers across these writes.
--
-- This index keys the read on the run and the activity id. On the issue
-- fixture, the read of a 200-activity run fell from 606 buffers to 5. See
-- docs/performance-activity-pending-read.md.
--
-- The index is partial on the four event types that the read matches. An
-- `ActivityStarted` row and every other event type pay no write cost. The
-- read names the same four types as literal SQL, not as a bind, so a generic
-- plan can prove the predicate.
--
-- ## Build cost and the zero-downtime recipe
--
-- The plain build takes `SHARE` on `harvest_events`. It blocks every append
-- for the length of the build. On a live, large deployment, build the index
-- out of band first, then run this migration:
--   CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_harvest_events_activity_pending
--       ON harvest_events (workflow_exec_id, (event_data #>> '{data,activity_id}'))
--       WHERE event_type IN ('ActivityScheduled', 'ActivityCompleted',
--                            'ActivityFailed', 'ActivityTimedOut');
-- The partitioned layout (issue #958) cannot build an index CONCURRENTLY on
-- its parent. For that layout, follow the per-leaf recipe in
-- 20260905181020_harvest_usage_activity_lookback_index/up.sql, with this
-- index name, key and predicate.
--
-- The block below accepts a prebuilt index only if its definition matches
-- and it is valid. It raises an error otherwise.
SET LOCAL lock_timeout = '5s';

DO $$
DECLARE
    existing_index_oid oid;
    existing_def text;
    existing_valid boolean;
BEGIN
    SELECT pg_class.oid, pg_get_indexdef(pg_class.oid), pg_index.indisvalid
      INTO existing_index_oid, existing_def, existing_valid
    FROM pg_class
    JOIN pg_index ON pg_index.indexrelid = pg_class.oid
    WHERE pg_class.relname = 'idx_harvest_events_activity_pending'
      AND pg_index.indrelid = 'harvest_events'::regclass;

    IF existing_index_oid IS NULL THEN
        -- lock-safety: allow blocking-index #2784 operators prebuild it CONCURRENTLY
        CREATE INDEX idx_harvest_events_activity_pending
            ON harvest_events (workflow_exec_id, (event_data #>> '{data,activity_id}'))
            WHERE event_type IN ('ActivityScheduled', 'ActivityCompleted',
                                 'ActivityFailed', 'ActivityTimedOut');
    ELSIF regexp_replace(existing_def, '^CREATE INDEX \S+ ON (ONLY )?\S+ ', '') <>
          'USING btree (workflow_exec_id, ((event_data #>> ''{data,activity_id}''::text[]))) WHERE (event_type = ANY (ARRAY[''ActivityScheduled''::text, ''ActivityCompleted''::text, ''ActivityFailed''::text, ''ActivityTimedOut''::text]))'
    THEN
        RAISE EXCEPTION
            'idx_harvest_events_activity_pending already exists with an unexpected definition -- rename or drop it before retrying this migration: %',
            existing_def;
    ELSIF NOT existing_valid THEN
        RAISE EXCEPTION
            'idx_harvest_events_activity_pending already exists but is INVALID -- DROP INDEX CONCURRENTLY it and retry the out-of-band build before retrying this migration';
    END IF;
END $$;
