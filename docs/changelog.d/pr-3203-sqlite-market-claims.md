## SQLite task market: claims and settling (issue #3195, part)

Closes the "Task market: claim and settle" gaps of the SQLite backend,
and fixes one flaky test.

- **A body whose claim is gone stops.** Each heartbeat flush of a remote
  body checks the fence of its claim, also with no new details. When a
  sweep, a close or an expiry took the claim, the body stops and the
  serving loop takes the next claim. Twin of the Postgres lease-lost cancel.
- **A quarantine fails the run.** `SqliteRuntime::quarantine_remote_task`
  writes the dead letter, records the attempt, fails the task and seals the
  run `FAILED` in one transaction, then records
  `harvest.task.quarantined`. A workflow that catches activity errors can
  no longer go on past a poison pill. `poison_pill::QUARANTINE_REASON` now
  builds without the `db` feature.
- **The file wakes at remote deadlines.** The next wake of a SQLite file
  includes the start deadline of a published remote task and the total
  deadline of each remote task, so the market expiry no longer waits for
  the five-second driver pass.
- **An unrun claim keeps its start deadline.** The market row has a new
  nullable `return_reason` column. A claim that goes back at a stop, a drain, a
  missing handler or a damaged admission writes `released`, and the driver
  calls the new `SqliteRuntime::release_unstarted_remote_task`, which keeps
  the start deadline, as the Postgres `release_unstarted_claim` does. A
  claim past a deadline writes `late`. A publish clears the column.
- **A capped remote run stops publishing each pass.** A parked remote run
  now wakes only when the dispatch gate (concurrency cap, cost hold,
  labels) lets one of its ready tasks go.
- **A reclaimed attempt counts once.** A claim of a dead claimant whose
  body started records one timed-out attempt in the metrics, as the
  Postgres timeout enforcer does. The `remote_attempt_recorded` mark stops
  a second count.
- **A market expiry and a late post count the attempt once.** The market
  expiry of a claimed task first asks the driver
  (`SqliteRuntime::remote_task_expires`, no writes), then takes the row
  with a fenced write that sets the reason `expired`. A serving process
  holds the attempt metric and the breaker outcome of its body
  (`run_remote_task_held`, `RemoteRecords`) until its post answers. A post
  that finds the reason `expired` discards them, so the driver alone
  records the timed-out attempt and counts the breaker. A post whose claim
  a sweep returned discards them too when the reclaim recorded the
  attempt (`reclaim_records_attempt`). A give back at a
  stop writes `stopped`, and the driver returns it with the new
  `SqliteRuntime::return_stopped_remote_task`, which records no attempt.
- **Flaky test.** `a_drain_deadline_releases_a_market_claim_without_a_strike`
  now waits for the body to start before the drain. A drain during the
  admission wait unclaimed the row to `PENDING`.

Tests: twins in `remote_tasks`, `remote_close_pause`,
`remote_decision_waits` and `sqlite::market::serving_tests`.
