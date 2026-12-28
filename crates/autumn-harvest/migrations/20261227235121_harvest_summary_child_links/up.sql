-- The child links that a purge keeps with the summary of a parent.
--
-- Retention can purge a parent into a row of `harvest_execution_summaries`.
-- The purge removes the history of the parent. That history named each
-- child that the parent started. The relay deletes its row of a child on
-- another shard when it delivers the result of the child. So after the
-- purge, no row of the parent shard named such a child, and an erasure of
-- the parent did not reach it.
--
-- The purge now copies each child id of another shard from the history
-- into this table, in the transaction of the delete. An erasure of the
-- summary reads the table. The SQLite backend gets the same table in
-- `crates/autumn-harvest-sqlite/src/schema.rs`.
--
-- A row holds two ids and no payload. The foreign key removes the links of
-- a summary when the summary GC removes the summary. A parent purged before
-- this migration has no links.
--
-- ## Cost
--
-- A purge with a summary policy reads the child start events of each
-- purged run. It writes one row for each child on another shard only. No
-- other path writes the table. No table has a foreign key to this table.
--
-- ## Locks
--
-- The foreign key takes `SHARE ROW EXCLUSIVE` on
-- `harvest_execution_summaries` for a short time. Only retention and
-- erasure write that table. The `lock_timeout` bounds the wait.
SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS harvest_summary_child_links (
    parent_id UUID NOT NULL
        REFERENCES harvest_execution_summaries (execution_id) ON DELETE CASCADE,
    child_id  UUID NOT NULL,
    PRIMARY KEY (parent_id, child_id)
);
