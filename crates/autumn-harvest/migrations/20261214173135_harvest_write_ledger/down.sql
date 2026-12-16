-- Removes the write ledger (issue #3072). Deploy the older release first,
-- because this release writes and reads these tables.
--
-- A rollback drops each ledger row, each sealed key and the cursor. Turn
-- the export off first, and wait until `last_acked_seq` equals
-- `last_assigned_seq`, so the sink holds every record. A later redo starts
-- the seq at 1 again, so a receiver must start a new stream for it.
--
-- `DROP TABLE` takes `ACCESS EXCLUSIVE` on each ledger table only. No other
-- table has a foreign key or a trigger that names them.
SET LOCAL lock_timeout = '5s';

DROP TABLE IF EXISTS harvest_write_ledger_cursor;
DROP TABLE IF EXISTS harvest_write_ledger_keys;
DROP TABLE IF EXISTS harvest_write_ledger;
DROP FUNCTION IF EXISTS harvest_write_ledger_cursor_forward();
DROP FUNCTION IF EXISTS harvest_write_ledger_keys_immutable();
DROP FUNCTION IF EXISTS harvest_write_ledger_stamp_once();
