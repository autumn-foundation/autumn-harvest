## SQLite: workflow admission options (issue #2936)

`SqliteRuntime::register_workflow` no longer panics on an admission option.
`unsupported_workflow_feature` is gone. Each option now runs on SQLite with
the Postgres semantics:

- **`concurrency`.** `concurrency_key` is stamped on the run.
  `cancel_running` asks the oldest open run of the key to cancel, with the
  Postgres reason.
- **`quota`.** Admission counts the active runs and history bytes of the
  key, and refuses with `SqliteError::QuotaExceeded`. A run that a
  quota holds retries with jitter. The LLM budget of the key reaches each
  activity through `ActivityContext`. This backend has no dead letter
  queue, so `max_dead_letters` never refuses.
- **`max_input_bytes`.** The start cap is the larger of the declared and the
  global caps.
- **`debounce`, `batch`, `throttle`.** `SqliteRuntime::admit_start` holds a
  start in `harvest_debounce`, `harvest_event_batches` or
  `harvest_start_throttle`. Pass 0 of each drive fires due rows. The next
  wake includes their deadlines. `pending_starts` lists the held rows.
  `start_workflow` refuses a deferrable start with
  `SqliteError::DeferrableStart`.

The plugin start route answers `202` for a held start and the flat `429`
body for a quota refusal, as on Postgres.

**Invariants.** No new `WorkflowEvent` variant. `harvest_events` stays
append-only. The SQLite schema adds four tables, two key columns and their
partial indexes.

**Tests.** `crates/autumn-harvest-sqlite/tests/integration/admission/` has
a test file per option. Each one mirrors its Postgres test, and each new
history replays with `ReplaySucceeded` on `WorkflowReplayer`.
`tests/sqlite_plugin/admission_parity.rs` covers the HTTP answers. The
planning record is [`DESIGN-2936.md`](../design/DESIGN-2936.md).
