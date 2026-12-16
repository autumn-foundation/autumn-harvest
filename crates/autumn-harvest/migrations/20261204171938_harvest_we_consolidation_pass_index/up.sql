-- Consolidation pass index for the dispatcher read (issue #2540).
--
-- One firing of `agent_consolidate_all` reads the last pass of each due
-- agent. The pass carries the agent id in the search attribute
-- `agent_consolidation_of`. The GIN index on `search_attrs` names every pass
-- of the agent that retention keeps. So each read fetched all of them from
-- the heap, sorted them and returned one row. Its cost grew with the history.
--
-- This index holds the sort key of the read in its order: the agent, then a
-- running pass first, then the newest start. A backward scan returns the
-- first row and stops. `execution::LATEST_CONSOLIDATION_PASS_SQL` writes the
-- same expressions.
--
-- The index is partial on the key. A run with no pass attribute is not in
-- it, so it pays no write cost. `search_attrs` and `state` are in other
-- indexes already, so no update loses HOT.
--
-- On a live deployment, use the concurrent form. It cannot run inside
-- Diesel's migration transaction. Build the index first:
--   CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_harvest_we_consolidation_pass
--       ON harvest_workflow_executions
--          (workflow_name, (search_attrs -> 'agent_consolidation_of'),
--           (state = 'RUNNING'), started_at)
--       WHERE (search_attrs -> 'agent_consolidation_of') IS NOT NULL;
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
    WHERE pg_class.relname = 'idx_harvest_we_consolidation_pass'
      AND pg_index.indrelid = 'harvest_workflow_executions'::regclass;

    IF existing_index_oid IS NULL THEN
        -- lock-safety: allow blocking-index #2540 operators prebuild it CONCURRENTLY
        CREATE INDEX idx_harvest_we_consolidation_pass
            ON harvest_workflow_executions
               (workflow_name, (search_attrs -> 'agent_consolidation_of'),
                (state = 'RUNNING'), started_at)
            WHERE (search_attrs -> 'agent_consolidation_of') IS NOT NULL;
    ELSIF regexp_replace(existing_def, '^CREATE INDEX \S+ ON (ONLY )?\S+ ', '') <>
          'USING btree (workflow_name, ((search_attrs -> ''agent_consolidation_of''::text)), ((state = ''RUNNING''::text)), started_at) WHERE ((search_attrs -> ''agent_consolidation_of''::text) IS NOT NULL)'
    THEN
        RAISE EXCEPTION
            'idx_harvest_we_consolidation_pass already exists with an unexpected definition -- rename or drop it before retrying this migration: %',
            existing_def;
    ELSIF NOT existing_valid THEN
        RAISE EXCEPTION
            'idx_harvest_we_consolidation_pass already exists but is INVALID -- DROP INDEX CONCURRENTLY it and retry the out-of-band build before retrying this migration';
    END IF;
END $$;
