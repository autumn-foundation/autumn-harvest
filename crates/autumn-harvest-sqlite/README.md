# autumn-harvest-sqlite

An **embedded, single-writer SQLite** persistence backend for the
[`autumn-harvest`](../autumn-harvest) durable-workflow engine — for edge,
local-first, and single-server deployments where there is no database server to
run.

The valuable, hard part of `autumn-harvest` — the deterministic replay engine
(`run_workflow`, `WorkflowEvent`, the history matcher, `WorkflowContext`) — is
backend-neutral. This crate reuses that core **wholesale** and reimplements only
*persistence* (the event store, the task queue + durable timers, and the worker
pass) on embedded SQLite via `rusqlite` (`bundled`, so **no system SQLite and no
Docker are required**). It pulls in `autumn-harvest` with
`default-features = false`, so no Diesel/Postgres comes along.

A history written by this backend is byte-identical, per event, to one the
Postgres backend would write, so it replays unchanged on the core
`WorkflowReplayer`.

## When to use it

- **Edge / local-first / embedded** — the workflow engine ships *inside* your
  binary; there is no separate service to deploy or operate.
- **One volume, or a slot fleet over several hosts** — each SQLite file has
  one writer process. Several plugin processes on one volume elect that
  writer, take over the files of a process that exits, and share tasks
  through the task market. Slot mode spreads the runs over many files, and
  slot ownership spreads those files over several hosts. A slot of another
  host answers through its owner. See
  [`docs/sqlite-plugin.md`](../../docs/sqlite-plugin.md#slot-mode).
- **Development, tests, demos, CLIs** — an in-memory database gives you a full
  durable-workflow runtime with zero setup.

## When *not* to use it

Reach for the Postgres core ([`autumn-harvest`](../autumn-harvest)) instead when
you need:

- **Crash recovery across hosts with no data loss.** A process on the same
  volume takes over the files of a process that exits. A slot fleet host
  takes over the slot files of a failed host from their replica. By
  default it loses up to `rpo_secs` of acknowledged writes, and Postgres
  loses none. The plugin option `ship_before_ack` loses none. Without
  a replica, the new owner starts from its own copy of each file, or from
  none. The control Harvest file does not move to another host (#2948).
- **High throughput** — a single writer with `BEGIN IMMEDIATE` is not built for
  a fleet claiming thousands of tasks per second.
- **The rest of sharding and of the management API.** A search, a batch
  operation and a runtime schedule still use the control file only. Some
  fleet reads, such as the run list, read only the slot files of their own
  host (#2949). Three task routes answer `501` (#2948).
- **Load shedding, the retry jitter of a dispatched activity, the retry
  of a start-to-close timeout and the full preflight.** The `load_shed`
  option sheds no start. A dispatched activity retries at the base delay
  of its policy. A start-to-close timeout is terminal, and
  `GET /admin/preflight` runs a subset of the Postgres checks (#3195).

These are gaps, not non-goals: each has an issue under epic #2019 (see
below).

A `#[dag]` runs here too: `register_dag` and `trigger_dag` (issue #2934).
So does a worker session: `ctx.create_session(..)` pins its members to this
runtime (issue #2935).

To run this backend inside an Autumn app, use `HarvestPlugin` with its
`sqlite` feature. It drives this runtime and serves the core management
routes. See [`docs/sqlite-plugin.md`](../../docs/sqlite-plugin.md) (issue #2467).

## Quickstart

```rust
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{ExecutionOutcome, SqliteError, SqliteRuntime};

#[workflow]
async fn process_order(ctx: &WorkflowContext, order: serde_json::Value) -> Result<String, String> {
    let reservation: String = ctx
        .execute_activity(&reserve_inventory_info(), order)
        .await
        .map_err(|e| e.to_string())?;
    Ok(format!("confirmed: {reservation}"))
}

// The `#[activity]` body runs with a real `ActivityContext` (issue #2024). The
// same fn runs unchanged on the Postgres backend.
#[activity]
async fn reserve_inventory(ctx: &ActivityContext, order: serde_json::Value) -> Result<String, String> {
    Ok(format!("reserved {order} on attempt {}", ctx.attempt()))
}

#[tokio::main]
async fn main() -> Result<(), SqliteError> {
    let mut rt = SqliteRuntime::open_in_memory()?;    // or open("workflows.db") for durability
    rt.register_workflow(&process_order_info());
    rt.register_activity(&reserve_inventory_info());

    let exec = rt.start_workflow("process_order", serde_json::json!({"item": "widget"}))?;
    rt.run_until_idle().await?;                        // drive the polling loop to quiescence

    if let ExecutionOutcome::Completed(output) = rt.outcome(exec)? {
        println!("{output}");
    }
    Ok(())
}
```

A complete, runnable version is in
[`examples/quickstart.rs`](examples/quickstart.rs).

## Key concepts

- **Single-writer contract (`BEGIN IMMEDIATE`).** One writer process owns one
  SQLite file. A task claim takes the database write lock up front and flips the
  oldest ready task to `RUNNING` — exactly-once by construction, replacing
  Postgres's `SELECT … FOR UPDATE SKIP LOCKED`. `open` enforces the contract
  (issue #1834): it locks `<database>.lock`, and a second runtime on the same
  file fails fast with `SqliteError::DatabaseLocked`. The lock dies with its
  process, so a crash leaves no stale lock. `held_by_another_process(path)`
  probes the lock with no wait. The plugin uses it to share one volume of
  Harvest files between several processes (#2948).
- **Write fence of a fleet file.** `SqliteRuntime::open_fenced(path, fence)`
  installs a commit hook before the first write, migration included. A closed
  `WriteFence` rolls each commit back with `SqliteError::Fenced`, and the first
  refusal is final. A fenced open records its epoch, and refuses a file that
  records a newer one. See ADR 0026 in the repository docs.
- **Polling drive model.** SQLite has no push notification, so instead of
  `LISTEN`/`NOTIFY` you *drive* the runtime: `poll_once` / `run_until_blocked` /
  `run_until_idle` drain all ready work and re-run the workflow until every run
  is terminal or blocked on external input. Live progress goes to a
  `ProgressSink` after each commit, in the same process only.
- **Queries (issue #2022).** `rt.query(exec, "name", args).await` calls a
  handler that `ctx.register_query` registered. It replays the stored history
  to the run's frontier and writes nothing. A terminal run answers with the
  state at its recorded end.
- **List and describe (issue #2027).** `list_executions(&filter)` pages runs
  newest first. It filters by workflow name, workflow id prefix, state, start
  time and search attributes. `describe(exec)` reads one run with its
  payloads. `SqliteReader::open(path)` gives the same reads without the
  writer. `ctx.upsert_search_attrs` and the memo of
  `start_workflow_with_options` are stored on the run.
- **Durability & crash recovery.** All state is in the database. Dropping the
  runtime and re-`open`-ing the same file is a faithful restart: any task left
  `RUNNING` by a crash is reclaimed and the workflow resumes purely by
  deterministic replay. Activity execution is therefore **at-least-once** — write
  activity bodies to be idempotent. See
  [`examples/durability.rs`](examples/durability.rs).
- **Updates (issue #2025).** `update(exec, name, input)` runs a registered
  update handler and returns its result. A validator rejection writes no event.
  An accepted update writes `UpdateAdmitted` and then `UpdateCompleted` or
  `UpdateFailed`, in one transaction. The handler runs on a separate replay,
  so state that it writes does not reach the workflow body.
- **Pause and resume (issue #2938).** `pause_workflow(exec, reason, actor)`
  moves a run to `PAUSED`, and `resume_workflow(exec, actor)` moves it back
  and shifts its open deadlines by the pause span. The rules follow Postgres.
  A paused run runs no cycle, so its activities and timers wait too. A pause
  past `max_workflow_pause_duration` resumes itself. A pause does not move
  the chain deadline.
- **Run ceilings.** `set_run_ceilings(RunCeilings)` takes the
  `max_workflow_execution_timeout`, `max_workflow_chain_timeout` and
  `max_workflow_attempts` of `HarvestBuilder`. The rules follow Postgres.
  The execution ceiling caps the run timeout of a start. The chain ceiling
  caps the chain cap of a start and is its default. A detached child gets
  no run timeout and no chain cap. The attempts ceiling caps the retry
  policy that a start stores, and the attempts of an override at a
  failure. A drive at or past the chain deadline ends the run
  `TIMED_OUT`, as the Postgres scan does.
- **Activity and queue pause (issue #2938).** `pause_activity(name, reason,
  actor)` and `pause_queue(name, reason, actor)` hold the pending tasks of
  one activity type or one queue. A resume credits the held time to the
  start budget of each held task. The rules and result types follow
  Postgres. A queue hold also holds the decision cycles of each run on the
  queue, as a Postgres hold holds its workflow tasks.
- **Fork and rerun (issue #2939).** `fork(exec, request)` copies a history
  prefix of a run to a new run, and leaves the source as it was.
  `rerun(exec, request)` starts a new run from the recorded start parameters
  of a finished run. Both take the Postgres rules and texts.
- **Idempotent starts by default (issue #1068).** `start_workflow_with_id`
  applies the `AllowDuplicate` reuse policy. A duplicate `(workflow_name,
  workflow_id)` **attaches** to the existing, non-sealed run instead of
  starting a second one. The new call's input is discarded. Use
  `start_workflow_with_reuse_policy` for the full `WorkflowIdReusePolicy`
  matrix — reject, replace-if-failed, or terminate-and-restart.
- **Keyed signals and signal-with-start (issue #2028).**
  `send_signal_idempotent(exec, name, payload, key)` stages a signal once per
  key, so a retried webhook is safe. `send_signal_by_workflow_id` signals the
  running run of a `(workflow_name, workflow_id)` key and refuses a terminal
  one. `signal_with_start` starts a run and signals it, or signals the run
  that exists, in one transaction.
- **Update-with-start.** `update_with_start` starts a run and admits one
  update, or admits it to the run that exists. A fresh start and its update
  commit together, so a refused update starts no run. The handler runs in
  the call, and the outcome carries its result.
- **Cancel and terminate (issue #2021).** `cancel(exec, reason)` is
  cooperative. The next drive replays the body with
  `ctx.cancellation_reason()` set, so the body can run cleanup activities. The
  run then ends `CANCELLED`. `terminate(exec, reason)` ends the run
  `TERMINATED` at once. Both record the core `WorkflowCancelled` event, as
  Postgres does.
- **Long-lived runs (issue #2023).** `ctx.continue_as_new(input)` seals the
  run `CONTINUED_AS_NEW` and starts a successor with the same `workflow_id`, in
  one transaction. Replayed signals stay with the old run, as on Postgres. A
  backlog past the history caps moves to the successor.
  `run_until_blocked` returns `RunState::ContinuedAsNew(successor)`. The #1804
  history caps apply with the Postgres defaults: 50,000 events and 50 MiB per
  run. A run that reaches a cap fails. Its error is `HistoryCapReason` JSON. Change
  the caps with `set_history_event_hard_cap` and `set_history_byte_hard_cap`.
- **Timers, mutex, local activities, timeout and retry (issue #2029).**
  `ctx.start_timer` and `TimerHandle` arm, cancel and reset durable timers.
  `ctx.mutex(key).acquire()` grants a key in FIFO order, and a waiting run
  returns `RunState::WaitingMutex(key)`. `#[activity(local = true)]` runs
  inline after its decision commits. `#[workflow(execution_timeout = ..)]` ends a
  late run `TIMED_OUT`. `#[workflow(retry = ..)]` starts a retry run, which
  `successor(exec)` returns. Each records the Postgres events.
- **Schedules, retention and the append-only guard (issue #2031).**
  `upsert_schedule` stores a core `WorkflowSchedule`. Each `poll_once` pass
  fires the due slots. A reopen keeps every slot. The tick honors each
  schedule field that Postgres honors, such as catch-up, the overlap
  policies, jitter and calendars. An operator override can set each field
  that a Postgres override sets, `queue_name` included. `create_calendar`,
  `replace_calendar_exclusions` and `delete_calendar` manage the named
  calendars, under the Postgres rules. `schedule_runs` lists the runs of a
  schedule with their origin and slot. `backfill_schedule` starts the runs
  of planned past slots, as the Postgres backfill route does.
  `purge_terminal(older_than)`
  removes old terminal runs and keeps live ones. A `PurgePolicy` with a
  summary policy demotes each removed run into a summary row, as on
  Postgres. Two triggers keep
  `harvest_events` append-only, the analog of the Postgres guard of issue
  #1817. They refuse each `UPDATE` that no sanctioned writer makes, and an
  `INSERT OR REPLACE`. The guard has two sanctioned writers.
  `erase_workflow_payloads` tombstones the payloads of a terminal run, as
  the Postgres erasure does, and refuses a run under an active legal hold.
  `sweep_codec_reencryption_once` moves each stored codec envelope onto the
  active key, as the Postgres rotation sweep does. Only the ciphertext
  changes, and a compare-and-swap makes it lose to an erasure.
- **Dead letters.** A run that reaches a history cap writes one dead letter,
  as on Postgres. Each Harvest file holds the dead letters of its own runs.
  `list_dead_letters`, `aggregate_dead_letters`, `replay_dead_letter`, the
  discard methods and `redrive_dead_letter` act on them. A redrive reopens
  the `FAILED` run. The quota check counts the dead letters of a key.

## Gaps

Every feature is meant to run on both backends. Each gap has an issue under
epic #2019, and `docs/sqlite-backend.md` §12 lists them. Until its issue
ships, a gap is rejected by name:

- Distributed / multi-writer workers; the takeover of the control Harvest
  file across hosts (#2948). A fleet host takes over the tenant and slot
  files of a lapsed host from their replica.
- Sharding (#2949). `HarvestPlugin` serves the management API of
  Postgres since issue #2941. Slot mode places runs and code schedules on
  slot files. An `all_writable_shards` schedule fires on each slot file.
  A `Distributed`, `Shard` or `ResidencyKey` child starts in the file of
  its slot through the relay.

Some gaps are silent, not rejected: load shedding, the retry jitter of a
dispatched activity, the terminal start-to-close timeout and the preflight
subset (#3195). `docs/sqlite-backend.md` §12 states each one.

A batch that breaks a solo rule is not a gap. Postgres refuses it too: a
mutex acquire or an external activity beside another awaitable, or a local
activity beside a durable awaitable. A workflow reaching it is rejected
**loudly, by name**, never silently dropped. The run then ends `FAILED` with
`error_type = "UnsupportedFeature"` (issue #1834).

Since issue #2607, the backend runs external (task-token) activities. A
dispatcher reads `list_external_handoffs`, then settles each token with
`complete_external` or `fail_external`. See
[§9a of the docs guide](../../docs/sqlite-backend.md#9a-external-activities).
`HarvestPlugin` serves the external token routes and the handoff reads on
this backend too. `retry_activity_now` and `fail_activity_now` retry or
fail one activity task, as the Postgres operator routes do.

Since issue #2026, the backend supports child workflows and signal, cancel and
await between runs. See
[§9 of the docs guide](../../docs/sqlite-backend.md#9-child-workflows-and-commands-between-runs).

The `autumn-harvest-conformance` crate runs one corpus of workflows on this
backend and on Postgres, and checks that the outcomes match (issue #2030). See
[`crates/autumn-harvest-conformance/README.md`](../autumn-harvest-conformance/README.md).

## Learn more

- **Docs guide:** [`docs/sqlite-backend.md`](../../docs/sqlite-backend.md) — a
  task-oriented walkthrough of the whole surface.
- **Runnable examples:** [`examples/quickstart.rs`](examples/quickstart.rs) and
  [`examples/durability.rs`](examples/durability.rs). For a whole application on
  this backend, see
  [`examples/claude-agent-daemon/`](../../examples/claude-agent-daemon/) — a local
  daemon that runs Claude agent sessions as durable workflows.
- **API reference:** `cargo doc --open -p autumn-harvest-sqlite` — the
  crate-level docs are the canonical design/contract document.
- **Why this crate exists (and why it is not a core trait):**
  [`docs/rnd/sqlite-feasibility.md`](../../docs/rnd/sqlite-feasibility.md) — the
  R&D decision record behind the companion-crate shape, including the
  module-by-module Postgres-coupling audit and the capabilities the
  single-writer model gives up.
