-- Mesh index for the mesh LLM budget (issue #2841).
--
-- A `MeshBudget` sums the cost ledger of every run of one mesh in a window,
-- before each model turn. The mesh is the search attribute `agent_mesh`. The
-- GIN index on `search_attrs` names every run of the mesh that retention
-- keeps. So the read fetched each of those runs from the heap, and its cost
-- grew with the retained history.
--
-- A ledger row is never newer than the end of its run. Only a run that is
-- active, or that ended in the window, can hold a row in the window. This
-- index finds those runs by the mesh and a range on the end time. A run
-- that has not ended sorts as `infinity`, so it is always in the range.
--
-- The index is partial on the key. A run with no mesh is not in it, so a
-- run outside every mesh pays no write cost. `completed_at` and
-- `search_attrs` are in other indexes already, so no update loses HOT.
--
-- On a live deployment, use the concurrent form. It cannot run inside
-- Diesel's migration transaction. Build the index first:
--   CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_harvest_we_agent_mesh
--       ON harvest_workflow_executions
--          ((search_attrs -> 'agent_mesh'),
--           (COALESCE(completed_at, 'infinity'::timestamptz)))
--       WHERE (search_attrs -> 'agent_mesh') IS NOT NULL;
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
    WHERE pg_class.relname = 'idx_harvest_we_agent_mesh'
      AND pg_index.indrelid = 'harvest_workflow_executions'::regclass;

    IF existing_index_oid IS NULL THEN
        -- lock-safety: allow blocking-index #2841 operators prebuild it CONCURRENTLY
        CREATE INDEX idx_harvest_we_agent_mesh
            ON harvest_workflow_executions
               ((search_attrs -> 'agent_mesh'),
                (COALESCE(completed_at, 'infinity'::timestamptz)))
            WHERE (search_attrs -> 'agent_mesh') IS NOT NULL;
    ELSIF regexp_replace(existing_def, '^CREATE INDEX \S+ ON (ONLY )?\S+ ', '') <>
          'USING btree (((search_attrs -> ''agent_mesh''::text)), COALESCE(completed_at, ''infinity''::timestamp with time zone)) WHERE ((search_attrs -> ''agent_mesh''::text) IS NOT NULL)'
    THEN
        RAISE EXCEPTION
            'idx_harvest_we_agent_mesh already exists with an unexpected definition -- rename or drop it before retrying this migration: %',
            existing_def;
    ELSIF NOT existing_valid THEN
        RAISE EXCEPTION
            'idx_harvest_we_agent_mesh already exists but is INVALID -- DROP INDEX CONCURRENTLY it and retry the out-of-band build before retrying this migration';
    END IF;
END $$;

-- The planner reads no statistics from a partial index. Without them it
-- guesses about 0.5% of the table for the mesh and a third of it for the end
-- time. On a short history it then probes the ledger once for each run, and
-- the read costs ten times the buffers of a hash join. These statistics give
-- it the real share of each mesh and of each end time. ANALYZE fills them,
-- so autovacuum keeps them current.
--
-- Statistics on expressions need Postgres 14. An older server skips them.
-- The read is then still correct and bounded, but its plan can be the probe.
DO $$
BEGIN
    IF current_setting('server_version_num')::int >= 140000 THEN
        EXECUTE $stats$
            CREATE STATISTICS IF NOT EXISTS harvest_we_agent_mesh_stats (mcv, dependencies)
                ON (search_attrs -> 'agent_mesh'),
                   (COALESCE(completed_at, 'infinity'::timestamptz))
                FROM harvest_workflow_executions
        $stats$;
    END IF;
END $$;
