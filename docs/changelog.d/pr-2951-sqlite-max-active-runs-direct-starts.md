## SQLite: `max_active_runs` counts direct starts (issue #2951)

On SQLite, `max_active_runs` counted only the runs that the schedule
started. A run that `start_workflow` or `POST /workflows/{name}/start`
started did not count. So a DAG at `max_active_runs = 1` with an active
direct run still accepted a `trigger_dag`. A schedule tick under `skip` and
`trigger_schedule` had the same gap.

`schedule::active_runs` now counts as the Postgres
`schedule_running_basis` does. A `RUNNING` run counts when its type or its
schedule name is the schedule name. One `COUNT(*)` reads each row once, so
a scheduled run of the type counts once. SQLite refuses a cross-type
successor until issue #2943. That successor keeps the schedule name, so it
counts. Postgres also counts `PAUSED`. Issue #2938 adds that state to
SQLite.

- **Index.** `idx_harvest_executions_type_state` on
  `harvest_executions (workflow_name, state)`. `migrate` builds it on each
  open, so an older file gets it. Each term of the count seeks on an index
  with the state, so a tick does not read the closed history of the type.
  `operator::count` now scans this index, not the table.
  The index is not partial. A partial `RUNNING` index would stop serving
  the count once issue #2938 adds `PAUSED`. Each insert and each state
  change updates it. The first open of an older file builds it once.
- **Ledger.** The census holds the new statement and the new index. It
  also gains the three `harvest_start_throttle` statements of
  `runtime/open.toml`, which the plan of the count reads. The plan pages
  of `schedule` and `operator` are regenerated.
- **Behavior change.** An active direct run now fills a slot of the
  schedule of its type. This matches Postgres.
- **`autoresearch`.** The nightly schedule now has `max_active_runs = 2`.
  A night still starts beside a `run` session and waits for the lab mutex,
  as its e2e test and README say. With one, the `run` session filled the
  limit, on Postgres before and on SQLite now.
- **No migration.** No `WorkflowEvent` variant and no Postgres change.
- **Tests.** `a_directly_started_run_counts_toward_max_active_runs`
  (`trigger_dag`), `skip_counts_a_directly_started_run` (the tick),
  `a_trigger_under_skip_counts_a_directly_started_run`
  (`trigger_schedule`). Unit tests in `schedule.rs` prove the cross-type
  successor, the single count, the closed run, and the plan of the count.
