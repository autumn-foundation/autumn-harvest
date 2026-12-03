-- Issue #2795. Drop four indexes that another index on the same table covers.
--
-- A b-tree on `(a)` serves no query that a b-tree on `(a, b)` cannot serve,
-- when both have no predicate and the same operator class on `a`. The
-- leading-prefix range of `(a, b)` holds the same tuples. So the shorter
-- index adds only write cost.
--
-- | Dropped index                             | Covered by                                     |
-- |-------------------------------------------|------------------------------------------------|
-- | `idx_harvest_payload_refs_key`            | `harvest_payload_refs_pkey`                    |
-- | `idx_harvest_completion_deliveries_exec`  | `harvest_completion_deliveries_unique_target`  |
-- | `idx_harvest_start_throttle_bucket`       | `idx_harvest_start_throttle_bucket_deferred`   |
-- | `harvest_calendar_exclusions_name_idx`    | `harvest_calendar_exclusions_unique`           |
--
-- None of the four backs a constraint. The Ledger audit of issue #2795
-- measured the first two. Without the key index, a payload ref insert writes
-- 40.5% less WAL. Without the execution index, a delivery insert writes 23.2%
-- less WAL, and an outcome update 22.8% less. No reader gets more expensive.
-- Each reader moves to the covering index, with the same buffer count.
-- `docs/performance-redundant-prefix-indexes.md` records the measurement.
--
-- The gate `redundant_prefix_index_tests` reads the catalog of a migrated
-- database. It fails on any index of this shape, so no migration adds one
-- back.
--
-- ## Lock cost and the zero-downtime recipe
--
-- None of the four tables is hot. `DROP INDEX` (not `CONCURRENTLY`) takes
-- `ACCESS EXCLUSIVE` on its table for a short time. While it waits, each
-- later read and write of that table queues behind it. `lock_timeout` bounds
-- that wait (issue #1810). When it fires, run the migration again.
--
-- On a live, large deployment, drop the two measured indexes out of band
-- first. Run each statement on its own, outside a transaction:
--
--     DROP INDEX CONCURRENTLY IF EXISTS idx_harvest_payload_refs_key;
--     DROP INDEX CONCURRENTLY IF EXISTS idx_harvest_completion_deliveries_exec;
--
-- The migration then finds them gone and takes no lock on those tables.
--
-- Index state only: no column change, no data migration, no `WorkflowEvent`
-- variant, no replay impact.
SET LOCAL lock_timeout = '5s';

-- lock-safety: allow blocking-index #2795 harvest_payload_refs is not hot, see the header
DROP INDEX IF EXISTS idx_harvest_payload_refs_key;
-- lock-safety: allow blocking-index #2795 harvest_completion_deliveries is not hot, see the header
DROP INDEX IF EXISTS idx_harvest_completion_deliveries_exec;
-- lock-safety: allow blocking-index #2795 harvest_start_throttle is not hot, see the header
DROP INDEX IF EXISTS idx_harvest_start_throttle_bucket;
-- lock-safety: allow blocking-index #2795 harvest_calendar_exclusions is not hot, see the header
DROP INDEX IF EXISTS harvest_calendar_exclusions_name_idx;
