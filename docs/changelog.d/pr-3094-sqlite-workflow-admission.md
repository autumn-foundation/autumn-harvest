## SQLite: workflow admission options (issue #2936)

`SqliteRuntime::register_workflow` no longer panics on an admission option.
`unsupported_workflow_feature` is gone. Each option now runs on SQLite with
the Postgres semantics:

- **`concurrency`.** `concurrency_key` is stamped on the run.
  `cancel_running` asks the oldest open runs of the key to cancel, with the
  Postgres reason. The quota does not count a run that the start
  supersedes.
- **`quota`.** Admission counts the active runs and history bytes of the
  key, and refuses with `SqliteError::QuotaExceeded`. A parent whose child
  a quota refuses retries after a jittered backoff of 0.5 to 3 s. A held
  start that a quota refuses at its fire waits 5 s. A schedule slot that a
  quota refuses stays due. A batch run takes its keys from its first
  payload. The LLM budget of the key reaches each
  activity through `ActivityContext`. This backend has no dead letter
  queue, so `max_dead_letters` never refuses.
- **`max_input_bytes`.** The start cap is the larger of the declared and the
  global caps.
- **`debounce`, `batch`, `throttle`.** `SqliteRuntime::admit_start` holds a
  start in `harvest_debounce`, `harvest_event_batches` or
  `harvest_start_throttle`. Pass 0 of each drive fires due rows. The next
  wake includes their deadlines. `pending_starts` lists the held rows.
  `start_workflow` refuses a deferrable start with
  `SqliteError::DeferrableStart`. A signal-with-start that creates a
  debounced run is refused too. The outbox relay starts at once, as on
  Postgres. Two options that apply to one input are refused with the
  Postgres messages, and so is a batch outside the Postgres bounds.
  `register_workflow` panics on a zero concurrency limit or a throttle that
  can never admit, as the Postgres build refuses them.

The plugin start route answers `202` for a held start and the flat `429`
body for a quota refusal, as on Postgres. `HarvestSqlite::admit` gives an
embedder the same admission.

The SQLite plugin serves the admission admin routes with the Postgres
bodies: `GET /admin/concurrency`, `/admin/debounce`, `/admin/start-throttle`,
`/admin/quotas` and `/batches/pending`. `GET`, `POST` and `DELETE
/admin/start-throttle/{workflow_name}/override` set, clear and read a TTL
override of a static throttle. `SqliteRuntime::set_throttle_override` and
`clear_throttle_override` give an embedder the same override, and
`SqliteReader` gives the views. The route parity guard no longer lists a
gap of this issue.

**Invariants.** No new `WorkflowEvent` variant. `harvest_events` stays
append-only. The SQLite schema adds four tables, two key columns and their
partial indexes. The runtime parity guard classes each admission field as
honored.

**Tests.** `crates/autumn-harvest-sqlite/tests/integration/admission/` has
a test file per option. Each one mirrors its Postgres test, and each new
history replays with `ReplaySucceeded` on `WorkflowReplayer`.
`tests/sqlite_plugin/admission_parity.rs` covers the HTTP answers and the
admin routes. The
planning record is [`DESIGN-2936.md`](../design/DESIGN-2936.md).
