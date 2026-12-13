-- Removes the triggers of the log line counter. The counter then stops
-- following the log, so deploy the older release first.
--
-- `DROP TRIGGER` takes `ACCESS EXCLUSIVE` on `harvest_workflow_logs` for a
-- short time. Each log write queues behind it while it waits.
SET LOCAL lock_timeout = '5s';

DROP TRIGGER IF EXISTS harvest_workflow_log_count_truncate_trg ON harvest_workflow_logs;
DROP TRIGGER IF EXISTS harvest_workflow_log_count_delete_trg ON harvest_workflow_logs;
DROP TRIGGER IF EXISTS harvest_workflow_log_count_insert_trg ON harvest_workflow_logs;
