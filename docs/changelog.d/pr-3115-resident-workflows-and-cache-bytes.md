## Resident workflows on SQLite, one cold history read, a byte-bounded cache (issue #2914)

- **SQLite resident workflows.** `SqliteRuntime` now keeps a parked
  workflow future beside its cached history. The next decision cycle of
  the run resumes the future and feeds it only the new events. The body
  does not replay. The feature is on by default.
  `SqliteRuntime::set_resident_workflows(false)` turns it off. A resident
  counts against the history cache budget: 8 KiB plus half of its history
  bytes. A cancel, an update, a write of another connection, a failed
  commit, a registry change or a cap change drops the resident. The next
  cycle then replays cold. A run that ends outside its cycle, such as by a
  terminate, a timeout or a cascade, loses its resident at once. A `TEMP`
  trigger of the runtime connection records each run that leaves `RUNNING`. Each cycle records `harvest.workflow.resident` with the outcome
  (`hit`, `cold`, `declined`, or the reason that the run did not park), as on Postgres. The
  drive clock of a resumed cycle is the clock of that cycle.
- **One cold history read on Postgres.** A worker with no cache entry
  used to read the full history twice before the first decision. It now
  reads the next event id, then reads the history once.
- **Byte budget for `WorkflowCache`.** The cache now has a byte limit
  beside its entry limit. Each entry charges an estimate:
  `256 + 3 × history JSON bytes`, plus `8 KiB + half the JSON bytes`
  when it holds a parked future. `WorkerConfig::with_workflow_cache_bytes`
  sets the limit. The new field `WorkerRuntimeConfig::workflow_cache_bytes`
  carries it to `Worker::new`, so an embedder that builds a
  `WorkerRuntimeConfig` by hand must set it. `DEFAULT_WORKFLOW_CACHE_BYTES` is 256 MiB. The heartbeat
  cohort key holds the budget, so the outlier detector compares only
  workers with the same budget. The gauge
  `harvest.workflow.cache_bytes` reports the charged total. Workers that
  share a recorder report the sum of their caches. The starter
  dashboard has a panel for it.
  `docs/rnd/2026-12-13-workflow-cache-entry-bytes.md` records the
  measurement behind the estimate.

No new `WorkflowEvent` variant and no migration. Evidence:

- `crates/autumn-harvest-sqlite/src/runtime/resident_tests.rs`: body runs,
  cold parity, outcomes, clock, cancel, foreign write, budget, update,
  shared state, failed commit, terminate, cascade seal and rollback.
- `tests/integration/cold_history_read_tests.rs` (one full read on a cold
  start).
- `cache.rs` unit tests, `tests/workflow_cache_entry_bytes.rs`, and the
  builder, effective config and sampler tests for the byte budget.
