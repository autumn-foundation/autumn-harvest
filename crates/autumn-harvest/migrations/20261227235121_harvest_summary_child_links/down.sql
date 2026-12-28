-- Removes the child links of the purged parents. Deploy the older release
-- first, because this release writes and reads the table.
--
-- After a rollback, an erasure of a purged parent does not reach a child
-- on another shard whose result the relay delivered. Erase each such child
-- by its own id.
--
-- `DROP TABLE` takes `ACCESS EXCLUSIVE` on the links table, and a short
-- lock on `harvest_execution_summaries` to drop the foreign key.
SET LOCAL lock_timeout = '5s';

DROP TABLE IF EXISTS harvest_summary_child_links;
