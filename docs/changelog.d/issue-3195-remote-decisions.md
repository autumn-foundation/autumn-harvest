## Parity — local attempts and remote decision closes (issue #3195)

Part of the "Remote decisions" group of issue #3195. The issue stays open.

- **Postgres: a foreign append no longer runs a local body again.** The
  external outbox, an update, a remote activity result or a child result
  can take the event id of a local attempt while the body runs. The worker
  now appends the attempt after those events, as the SQLite settle does.
  Before, the conflict re-drove the workflow task and the body ran again.
- **Postgres: a failed commit of a local result no longer runs the body
  again.** The commit retries in place on a deadlock or a serialization
  failure. A result that outlasts the retries stays in the worker for 10
  minutes, keyed by run, activity and attempt. The next claim of the task in
  that process commits it and runs no body. A claim of another process
  still runs the body again. Both SQLite guides state that gap.
- **SQLite: a stall cut keeps the frozen target policy.** A cut of a stalled
  claim has no verdict. Its close now reads the target types that the last
  verdict of the run froze, so a target type that only the decider
  registers keeps its quota key, concurrency limit and run timeout.
- **Both backends: the fork override result cap has tests.** A declared
  `max_result_bytes` raises the cap of an override output. An activity that
  this process does not register gets the global cap.

No new `WorkflowEvent` variant, no migration and no new SQL. Tests:
`local_attempt_settle_tests` (Postgres, three tests),
`remote_frozen_triggers::failed::a_stall_cut_starts_the_target_with_the_policy_of_the_last_verdict`
(SQLite), and `an_override_output_passes_the_declared_result_cap` on both
backends.
