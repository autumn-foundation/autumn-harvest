# autumn-harvest-conformance

The cross-backend conformance suite (issue #2030). It runs one corpus of
workflows on Postgres and on SQLite, and compares the results. The crate is
not published.

## Run it

```sh
cargo test -p autumn-harvest-conformance
```

Each test starts its own Postgres 16 container, so Docker must run. To use a
migrated Postgres instead, set `HARVEST_TEST_DATABASE_URL`. The tests then
share its `default` queue, so add `-- --test-threads=1`.

CI runs the suite in the `test-db-linux` job, from the
`linux autumn-harvest-conformance conformance` row of
`.github/ci/integration-suites.txt`. The job runs for each PR that changes a
file outside `docs/` and `*.md`.

## What one test checks

A scenario is a workflow, an input, signals sent before the first cycle and
a script of steps. The Postgres driver runs it on a real `Worker`. The SQLite
driver runs it on an in-memory `SqliteRuntime`. Both use the wall clock.

For a scenario that SQLite supports, the test asserts:

1. The same executions: the root, each continue-as-new successor and each
   child.
2. The same history for each execution, after the comparison rules below.
3. The same outcome and the same update results.
4. Rule R1: each history replays with `ReplaySucceeded` on the core
   `WorkflowReplayer`. Rule R2: a history that an operator cancelled or
   terminated gets the same verdict on both backends. The core replayer
   does not model an operator end.
5. Rule C1: the workflow code emits each command that the scenario covers.
   The replay debugger shows the commands on each backend. A kind in
   `NOT_SEEN_IN_REPLAY` needs its event instead, if it has one.
6. Rule O1: a scenario that names an output completes with it on each
   backend. Two runs that fail alike would pass the comparison alone.

A `Step::Reclaim` loses the claim of a body that waits, as a crash does
(issue #3016). Postgres stops its worker. The drain cancels the body, and
the worker gives the claim back. A new worker then claims the task again.
SQLite drops the drive instead, and the next drive reclaims the task.

For a primitive that SQLite rejects, the test asserts that SQLite fails the
run with `error_type = "UnsupportedFeature"` and the exact feature token. It
does not run that scenario on Postgres.

## Comparison rules

The comparison is strict, except for these rules in `compare.rs`:

| Rule | What it relaxes | Why |
|------|-----------------|-----|
| N1 | Drops `ActivityStarted`. | Both backends record it, but its place on Postgres depends on timing. The matcher skips it. |
| N2 | Masks `timestamp` and each `*_at` key at the top of the event data. Gives each UUID an alias by first appearance, such as `<id2>`. The outcome gets the same aliases. | Each backend mints its own ids and instants. An alias keeps the relations between ids. |
| N3 | Masks the value of a `Uuid`, `Random` or `Now` side effect. | The runtime seeds it from the execution id or the clock. |
| N4 | Moves the external signal, cancel and await requests to the front of each run of command events. | Postgres writes them in a phase of their own. The matcher reads each kind with its own cursor. |
| N5 | Sorts each run of `ActivityCompleted` events by activity alias. | Postgres finishes parallel activities in any order. The matcher finds each result by its activity id. |
| N6 | Moves each race-loser cancellation to the end of its run of command events. | Postgres writes the cancellations after the other command events of the cycle. |
| N7 | Masks the `lock_seq` of a `MutexGranted`. | Postgres takes it from one sequence for the whole database. A replay reads the recorded value. |

Add a rule only with its reason, here and in `compare.rs`.

## Coverage guards

`coverage.rs` runs without Docker:

- Each `WorkflowCommand` kind that SQLite accepts has a scenario that
  compares it with Postgres.
- Each kind that SQLite rejects has a rejection scenario. So does each kind
  in `REJECTED_IN_LAST_CYCLE`.
- `REJECTED_IN_LAST_CYCLE` matches the arms of the SQLite terminal drain.
- Each named rejection in `crates/autumn-harvest-sqlite/src/runtime/` has a
  rejection scenario, or a reason in `UNREACHABLE_REJECTIONS`.
- Each rejection scenario and each unreachable rejection is a gap in
  `COMMAND_GAPS`, with its issue. Or it is a rule that Postgres shares, in
  `POSTGRES_RULES`, with its evidence. A stale entry fails.
  `cargo xtask audit parity-gaps` fails a change that adds a gap.
- Each `#[dag]` feature has a scenario that runs on both backends.
  `dags.rs` reads the built graph of each DAG scenario. It destructures
  each `DagTask` and matches each DAG enum with no wildcard, so a new DAG
  feature does not compile until it has a `DagFeature`. Each field of
  `DagInfo` is a graph field, or it names the suite where it is classified.

`timing.rs` runs without Docker too. Each corpus activity has a retry
policy, and each retry waits its base delay for every jitter seed.
`all_activities` names each `#[activity]` of `corpus.rs`. The race loser of
`race_timer_wins` retries after the race timer.

`commands.rs` maps each `WorkflowCommand` variant with no wildcard arm. A new
variant fails to compile until its author classifies it.

## DAG scenarios

`dags.rs` holds a scenario for each DAG feature. One scenario can cover
several features. A `#[dag]` lowers to a
shadow workflow, so the drivers run it as a workflow with a null input.
The Postgres worker also drains `DAG_QUEUE`, so a node on its own queue
runs. A level holds at most one activity that can fail, because rule N5
sorts completions only. A gate signal arrives before the first cycle.

## Add a scenario

1. Write the workflow and a constructor in `corpus.rs`. Name the scenario
   after the constructor.
2. Add the constructor to the `scenarios` list in `main.rs`.
3. Wait on events, never on sleeps. Before a step that needs a parked run,
   await an event that the first cycle writes, such as the `parked()`
   marker. A timer that the script races must be at least one second longer
   than the script needs.
4. Wrap a positive retry backoff in `exact`. Postgres jitters an activity
   retry backoff. SQLite waits the base delay, so a jittered backoff can
   change the history (issue #2517). Add the activity to
   `shared_activities`, so the timing guard reads it.
5. List each command that the workflow emits in `covers`.
6. To settle an external activity, await `ActivityAwaitingExternal`, then
   add a `CompleteExternal` or `FailExternal` step. Each driver reads the
   pending handoff by its activity name, as a dispatcher does.

## Known Postgres defects

Three scenarios fail on Postgres. SQLite gives the expected result each time.
Each test carries `#[ignore]` with the reason:

- `same_cycle_signal_to_new_child`: a signal to a detached child in the cycle
  that spawns it. Postgres can deliver it twice, or fail the parent on a
  duplicate `event_id`.
- `same_cycle_cancel_of_new_child`: the same shape with a cancel. Postgres can
  append a second `ExternalCancelDelivered` after `WorkflowCompleted`.
- `signal_handler_wakes_a_parked_condition`: a run that waits in
  `await_condition` with no command. Postgres fails it with "workflow
  suspended without emitted commands".

Run them with `cargo test -p autumn-harvest-conformance -- --ignored`.
