-- Rollback: the results of local bodies whose attempt did not commit.
--
-- Dropping the table drops its foreign key, which locks the hot executions
-- table for a moment. A held lock fails the rollback after 5 s.
SET LOCAL lock_timeout = '5s';

DROP INDEX IF EXISTS harvest_kept_local_results_attempt;

DROP TABLE IF EXISTS harvest_kept_local_results;
