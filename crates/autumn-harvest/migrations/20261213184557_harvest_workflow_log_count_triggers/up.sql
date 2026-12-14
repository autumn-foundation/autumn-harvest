-- The triggers of the log line counter (issue #2872).
--
-- The previous migration adds `harvest_workflow_log_counts` and its
-- functions. This one installs the triggers on `harvest_workflow_logs`. It
-- counts no stored line: see the previous migration.
--
-- ## Lock cost
--
-- `CREATE TRIGGER` takes `SHARE ROW EXCLUSIVE` on `harvest_workflow_logs`
-- until the commit. This migration reads no rows, so the lock is short. It
-- locks no other table, so it cannot deadlock a transaction that writes a
-- log line and then updates its run. Each decision commit that writes a log
-- line waits for this migration. When another session holds a conflicting
-- lock for 5 s, the migration fails. Run it again.
SET LOCAL lock_timeout = '5s';

CREATE TRIGGER harvest_workflow_log_count_insert_trg
    AFTER INSERT ON harvest_workflow_logs
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT
    EXECUTE FUNCTION harvest_workflow_log_count_apply();

CREATE TRIGGER harvest_workflow_log_count_delete_trg
    AFTER DELETE ON harvest_workflow_logs
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT
    EXECUTE FUNCTION harvest_workflow_log_count_apply();

CREATE TRIGGER harvest_workflow_log_count_truncate_trg
    AFTER TRUNCATE ON harvest_workflow_logs
    FOR EACH STATEMENT
    EXECUTE FUNCTION harvest_workflow_log_count_apply();
