-- Removes the log line counter. Deploy the older release first, because
-- this release reads `harvest_workflow_log_lines(uuid)`. Run the down
-- migration of the triggers first.
--
-- `DROP TABLE` removes the foreign key, and so its triggers on
-- `harvest_workflow_executions`. That takes `ACCESS EXCLUSIVE` on it for a
-- short time.
SET LOCAL lock_timeout = '5s';

DROP FUNCTION IF EXISTS harvest_workflow_log_count_apply();
DROP FUNCTION IF EXISTS harvest_workflow_log_lines(UUID);
DROP TABLE IF EXISTS harvest_workflow_log_counts;
