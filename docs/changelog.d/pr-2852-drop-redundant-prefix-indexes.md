## Ledger: drop four redundant prefix indexes (issue #2795, PR #2852)

A catalog audit of all 75 tables found four non-unique indexes whose key is
the leading prefix of another index on the same table. Neither index of a
pair has a predicate. So the shorter index served no query that the longer
one could not serve, and only added write cost.

- **Migration `20261202192955_harvest_drop_redundant_prefix_indexes`.**
  Drops `idx_harvest_payload_refs_key`,
  `idx_harvest_completion_deliveries_exec`,
  `idx_harvest_start_throttle_bucket` and
  `harvest_calendar_exclusions_name_idx`. None backs a constraint. None of
  the tables is hot. `lock_timeout` bounds the wait, and the header gives
  the `DROP INDEX CONCURRENTLY` recipe for a large deployment. No column
  change, no `WorkflowEvent` variant, no replay impact.
- **Measurement.** A payload ref insert writes 40.5% less WAL. A completion
  delivery insert writes 23.2% less, and an outcome update 22.8% less. Each
  reader moves to the covering index with the same buffer count.
  `docs/performance-redundant-prefix-indexes.md` has the full record.
- **Gate.** `redundant_prefix_index_tests` reads the catalog of a migrated
  database and fails on any covered prefix index. A probe test proves that
  the query flags a plain prefix and spares the unique, partial, `INCLUDE`,
  expression, sort order and operator class shapes.
- The Ledger plan pages name the covering index for each statement that
  named a dropped one.
