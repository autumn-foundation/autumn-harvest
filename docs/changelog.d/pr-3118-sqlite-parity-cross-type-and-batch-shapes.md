## Phase X.Y — SQLite parity: cross-type continue-as-new and batch shapes (issue #2019)

Part of epic #2019. The plan is `docs/design/DESIGN-2019.md`.

**Cross-type continue-as-new (issue #2943).** `continue_as_new_as_type` now
runs on SQLite. The checks follow the Postgres order: a blank target, a DAG
target, an unregistered target, the successor slot, the input cap of the
target, then its quota key. A failed check ends the run `FAILED` with the
Postgres error text. The successor takes the defaults, the concurrency key
and the quota key of its type. `WorkflowContinuedAsNew` records the target
type. The plugin run chain follows a successor of another type.

**Batch shapes (issue #2944).** SQLite now accepts each batch shape that
Postgres accepts:

- Two local activities in one batch. The first one runs. The next one runs
  on the next cycle.
- A cancellable timer await beside a mutex acquire or an external activity.
  A run that waits for a key fires no timer, so `MutexGranted` replays.
- A side effect, a marker or a timer event beside an external activity.
- A command that the last cycle does not await. A completing run records no
  event for it. A failing run records a fresh activity dispatch as
  abandoned, with a non-retryable `ActivityFailed`.

**Workflow pause (issue #2938).** `SqliteRuntime::pause_workflow` and
`resume_workflow` follow the Postgres rules. A pause appends
`WorkflowExecutionPaused` and stores `paused_at`, `pause_reason` and
`pause_actor`. A resume appends `WorkflowExecutionResumed` and shifts the
open deadlines by the pause span, with the Postgres bound. A paused run
buffers signals, refuses updates, accepts cancel and terminate, and counts
toward its quota, its `max_active_runs` and its schedule limit. A pause past
`max_workflow_pause_duration` resumes with the actor `auto-resume(timeout)`.
`RunState` gains `Paused`. A paused SQLite run also holds its activities and
timers, because they run inside the cycle. Three nullable columns migrate an
older file. No new `WorkflowEvent` variant.

**Activity and queue pause (issue #2938).** `SqliteRuntime::pause_activity`,
`resume_activity`, `list_paused_activities`, `pause_queue`, `resume_queue`
and `list_paused_queues` follow the Postgres rules and return the Postgres
result types. A hold holds the pending tasks of one activity type or one
queue and writes nothing to the history. A held task does not time out on
its start budget, and its `schedule_to_close` deadline still applies. A
resume credits the held time to the start budget. A run has no queue on
SQLite, so a queue hold holds activity tasks only. Two new tables and two
partial indexes of the `PENDING` task rows reach an older file on its next
open. `SqliteError` gains `InvalidPause`.

**Pause routes on the SQLite plugin (issue #2938).** The SQLite
`HarvestPlugin` serves the workflow pause and resume routes, their by-id
forms, the activity and queue pause and resume routes, and
`GET /admin/queues/paused`. Each keeps the Postgres body, status codes,
admin gate and audit row. A call on a failed run with a live retry acts on
the retry. `HarvestSqlite` gains `pause_activity`, `resume_activity`,
`pause_queue`, `resume_queue` and `list_paused_queues`. The shared wire
contract gains a check for each pause answer, and the Postgres tests run
it too.

**Engine fixes.** The conformance suite found three Postgres defects:

- The external matcher stopped at a side effect, a marker or a timer event,
  so replay wedged. It now reads past them.
- A batch with two local activities ran the last one, so the first call
  read the result of the second. The worker now runs the first one.
- An external activity park dropped the deadline of an awaited timer, so
  the timer never woke the run. The park now keeps it.

**Reset and batch routes (issue #2939).** The SQLite plugin now serves
`POST /workflows/{id}/reset`, `POST /workflows/batch_reset`,
`POST /workflows/batch_start`, `GET` and `POST /batch-operations`,
`GET /batch-operations/{id}` and
`POST /dags/{dag_name}/runs/{run_exec_id}/retry`. Each one answers the
Postgres body, status codes and texts, and writes the Postgres audit row.
The handlers reuse the Postgres request types, response types and error
maps. A DAG retry plans with the Postgres `resolve_retry_plan` and forks
through the SQLite reset. `SqliteRuntime::fork` forks a run with the
Postgres request, result and refusals. A recorded fork serves each activity
from its source record, and fails a cycle that asks for an effect that the
record cannot serve. Retention keeps each run that an open recorded fork
reads. `SqliteRuntime::rerun` starts a new run from the recorded start
parameters of a finished run, and seals the source when the new run takes
its key. The new pure module `autumn_harvest::rerun_plan` holds the rerun
gates and texts of both backends. The plugin serves
`POST /workflows/{id}/fork` and `POST /workflows/{id}/rerun` with the
Postgres bodies, status codes and audit rows. The describe body of a run on
SQLite gains `start_source` and `start_source_ref`.

**Schedule fields and routes (issue #2940).** A schedule create and patch
on the SQLite plugin take each field of the Postgres body, with the
Postgres validation. The plugin serves `/calendars` and
`/calendars/{name}`, the schedule decision routes, the stored and
candidate previews and the herd forecast. Each route answers the Postgres
body and status codes. The preview and herd routes run the Postgres
projection, so both backends share it. `SqliteRuntime` gains
`list_calendars`, `calendar`, `create_calendar`,
`replace_calendar_exclusions`, `delete_calendar` and
`list_schedule_decisions`. `ScheduleSummary` gains `config`, the stored
spec. The plugin also serves `/admin/schedules/{id}/runs` and
`POST /admin/schedules/{id}/backfill`, and each schedule entry shows
`last_backfill`. Each SQLite run of a schedule records its origin and its
slot in two new columns of `harvest_executions`, which an old file gains on
open. `SqliteRuntime` gains `schedule_runs`, `schedule_run_summary`,
`backfill_schedule` and `last_backfills`, over the new
`harvest_backfill_log` table. A manual trigger takes the schedule
retry policy and spends a slot of `max_runs`. Past `end_at` or `max_runs`
it returns the new `ScheduleTrigger::Exhausted`, and the route answers
`409`, as on Postgres.

No new `WorkflowEvent` variant and no Postgres migration. The conformance rule N7
masks the `lock_seq` of a `MutexGranted`, because Postgres takes it from one
sequence for the whole database.

Tests: `crates/autumn-harvest-sqlite/tests/integration/continue_as_new.rs`,
`terminal_drain.rs`, `local_activities.rs`, `workflow_mutex.rs` and
`external_activities.rs`. The core replay and worker unit tests cover the
engine fixes. The conformance scenarios `cross_type_continue_as_new`,
`two_local_activities`, `acquire_beside_cancellable_timer`,
`external_beside_cancellable_timer`, `side_effect_after_external` and the
`unawaited_*` scenarios compare each shape with Postgres. The plugin test
`the_run_chain_follows_a_cross_type_successor` covers the chain read.
`crates/autumn-harvest-sqlite/tests/integration/workflow_pause.rs` covers
the pause rules, and each history there replays on the core replayer.
`activity_pause.rs` and `queue_pause.rs` there cover the hold rules. The
plugin test `crates/autumn-harvest-plugin/tests/sqlite_plugin/reset_parity.rs`
covers the reset and batch routes, and each new run there replays on the
core replayer. `schedule_calendars.rs` and `schedule_decision_log.rs` in
the SQLite integration tests cover the calendars and the decision filter.
`schedule_runs.rs` and `schedule_backfill.rs` there cover the run history
and the backfill, and each backfilled history replays on the core
replayer.
The plugin test `schedule_routes_parity.rs` covers the schedule routes.
