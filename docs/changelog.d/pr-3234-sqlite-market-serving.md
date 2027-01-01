## SQLite parity: task market count races and concurrent claims (issue #3234)

Part of epic #2019. It fixes the two count races of issue #3234, and lets a
serving process run more than one market claim at once.

- **A cut body of a swept claim counts its breaker.** A sweep can reclaim
  a task with a heartbeat or a start-to-close timeout while its body runs.
  The reclaim on the driver records the attempt and reports nothing to a
  breaker. The next fence check cut the body, so no records came, and no
  breaker heard the timeout. The check now reads the row first
  (`Market::driver_counts`). On a reclaim that recorded the attempt, it
  marks the new `autumn_harvest_sqlite::CutReport`, and the drop of the
  body reports a retryable failure. A stop, a drain, a cancel and an
  expiry cut the body with no count, as before. The body runs through the
  new `run_remote_task_cuttable`.
- **An expiry that falls back to a reclaim counts the cut attempt.** A
  pause or a resume between the expiry check and the expiry made the
  expiry time out nothing, and the fallback reclaim ran. The row still
  said `expired`, so the late body of the claimant discarded its records,
  and nobody counted the breaker. The fallback is now the new
  `SqliteRuntime::return_expired_remote_task`. It records the timed-out
  attempt once and counts the breaker of the driver for an admitted
  claim, as the expiry does. The market row keeps the claim that the
  expiry took in the new `expired_attempt` and `expired_reclaims` columns,
  which a publish keeps. So a body that settles after the task went out
  again still reads the expiry and counts no second breaker failure.
- **A serving process runs up to `max_concurrent_activities` claims.** The
  activity serving loop claimed and ran one task at a time. It now keeps up
  to `WorkerConfig::max_concurrent_activities` claims in flight, as a
  Postgres worker does. `market::Serving` has a new `slots` field.
  Decisions still run one at a time on the one decider runtime.

No migration, no new `WorkflowEvent` variant. Tests:
`remote_close_pause::an_expiry_that_falls_back_to_a_reclaim_records_the_attempt_and_the_breaker`
and its unadmitted twin in `autumn-harvest-sqlite`; six `cut_body` cases,
`a_process_runs_up_to_its_slot_count_of_claims_at_once` and
`a_stop_gives_back_each_claim_in_flight` in the plugin serving tests.
