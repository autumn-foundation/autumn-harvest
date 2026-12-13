-- The line counter of the durable workflow log (issue #2872): its table and
-- functions. The next migration installs the triggers.
--
-- `store::append_workflow_logs` admits lines against a per-run cap. Before
-- this migration, it counted each stored line of the run on each decision
-- cycle. So a run paid O(lines²) over its life. Now it reads one row of this
-- table.
--
-- ## The counter
--
-- `lines` is the count of the real lines of a run. The truncation marker,
-- `seq = 9223372036854775807`, is not a line. Statement triggers on
-- `harvest_workflow_logs` keep the count exact:
--
-- - An `INSERT` adds the new lines of each run. When the run has no row, it
--   inserts the full count of the run. That count sees the new lines, so a
--   run with lines from before this migration gets an exact first row.
-- - Two transactions can insert the first lines of one run at once. Each
--   then inserts the counter row. The second waits for the first, and its
--   `ON CONFLICT` branch adds only its own lines.
-- - A `DELETE` subtracts the deleted lines. When the run has no row, it
--   inserts the count of the lines that stay. So a delete and a first insert
--   of one run meet on the primary key too. A run that a cascade deletes
--   gets no row.
-- - A `TRUNCATE` truncates the counter too.
-- - An `UPDATE` changes no count. No code updates a log row.
--
-- The foreign key removes the row of a run with the run.
--
-- ## No seed
--
-- These migrations count no stored line. A run with no row gets one on its
-- next insert. Until then, the append counts the lines of the run, as before.
--
-- ## Privileges
--
-- The functions are `SECURITY DEFINER`. So a role that writes logs needs no
-- grant on the counter, and an older binary keeps working. Each function
-- pins `search_path` with `pg_catalog` first and `pg_temp` last. So a role
-- that can create objects in the schema cannot replace an operator or a
-- function that the body calls. A temporary table cannot shadow the counter.
--
-- ## Lock cost
--
-- The foreign key takes `SHARE ROW EXCLUSIVE` on
-- `harvest_workflow_executions` until the commit. This migration reads no
-- rows, so the lock is short. The triggers go in the next migration, so no
-- transaction holds locks on both tables. When another session holds a
-- conflicting lock for 5 s, the migration fails. Run it again.
SET LOCAL lock_timeout = '5s';

CREATE TABLE harvest_workflow_log_counts (
    workflow_exec_id UUID   PRIMARY KEY
        REFERENCES harvest_workflow_executions (id) ON DELETE CASCADE,
    lines            BIGINT NOT NULL
);

COMMENT ON TABLE harvest_workflow_log_counts IS
    'The real line count of each run in harvest_workflow_logs. Triggers on that table keep it exact.';

DO $harvest_workflow_log_counts$
BEGIN
    EXECUTE pg_catalog.format($harvest_workflow_log_lines_fn$
CREATE FUNCTION harvest_workflow_log_lines(run UUID)
RETURNS BIGINT
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, %I, pg_temp
AS $harvest_workflow_log_lines_body$
    SELECT lines FROM harvest_workflow_log_counts WHERE workflow_exec_id = run
$harvest_workflow_log_lines_body$
$harvest_workflow_log_lines_fn$, current_schema());

    EXECUTE pg_catalog.format($harvest_workflow_log_count_apply_fn$
CREATE FUNCTION harvest_workflow_log_count_apply()
RETURNS TRIGGER
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, %I, pg_temp
AS $harvest_workflow_log_count_apply_body$
DECLARE
    run RECORD;
BEGIN
    -- The truncate of the log holds `ACCESS EXCLUSIVE`, so no writer runs now.
    IF TG_OP = 'TRUNCATE' THEN
        BEGIN
            TRUNCATE harvest_workflow_log_counts;
        EXCEPTION WHEN object_in_use THEN
            -- The outer statement uses the counter, so a nested `TRUNCATE`
            -- fails. `DELETE` empties it instead.
            DELETE FROM harvest_workflow_log_counts;
        END;
        RETURN NULL;
    END IF;
    -- `changed` is the transition table of the statement. The loop locks
    -- the rows in key order, so two statements cannot deadlock on them.
    FOR run IN
        SELECT workflow_exec_id, count(*) AS n
          FROM changed
         WHERE seq <> 9223372036854775807
         GROUP BY workflow_exec_id
         ORDER BY workflow_exec_id
    LOOP
        IF TG_OP = 'DELETE' THEN
            UPDATE harvest_workflow_log_counts
               SET lines = lines - run.n
             WHERE workflow_exec_id = run.workflow_exec_id;
            IF NOT FOUND THEN
                -- The count sees the lines that stay. `HAVING` skips a run
                -- that a cascade deletes, because its foreign key would fail.
                INSERT INTO harvest_workflow_log_counts AS c (workflow_exec_id, lines)
                SELECT run.workflow_exec_id, count(*)
                  FROM harvest_workflow_logs
                 WHERE workflow_exec_id = run.workflow_exec_id
                   AND seq <> 9223372036854775807
                HAVING EXISTS (SELECT 1 FROM harvest_workflow_executions
                                WHERE id = run.workflow_exec_id)
                ON CONFLICT (workflow_exec_id)
                DO UPDATE SET lines = c.lines - run.n;
            END IF;
            CONTINUE;
        END IF;
        UPDATE harvest_workflow_log_counts
           SET lines = lines + run.n
         WHERE workflow_exec_id = run.workflow_exec_id;
        IF NOT FOUND THEN
            -- The count sees the new lines, and each older line too.
            INSERT INTO harvest_workflow_log_counts AS c (workflow_exec_id, lines)
            SELECT run.workflow_exec_id, count(*)
              FROM harvest_workflow_logs
             WHERE workflow_exec_id = run.workflow_exec_id
               AND seq <> 9223372036854775807
            ON CONFLICT (workflow_exec_id)
            DO UPDATE SET lines = c.lines + run.n;
        END IF;
    END LOOP;
    RETURN NULL;
END
$harvest_workflow_log_count_apply_body$
$harvest_workflow_log_count_apply_fn$, current_schema());
END
$harvest_workflow_log_counts$;

COMMENT ON FUNCTION harvest_workflow_log_lines(UUID) IS
    'The real line count of a run, read from harvest_workflow_log_counts. NULL when the run has no row.';
COMMENT ON FUNCTION harvest_workflow_log_count_apply() IS
    'Applies the real lines of each INSERT, DELETE or TRUNCATE on harvest_workflow_logs to harvest_workflow_log_counts.';
