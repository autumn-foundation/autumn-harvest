## Ledger: one read for the registration pass of each scheduler tick

Each scheduler tick checked each code-declared workflow schedule against its
stored row with two point reads, also on a converged shard. An idle tick sent
`2N + 10` statements for `N` schedules, every second, on every worker.

- **Change.** `register_workflow_schedules_fenced` reads the rows of all its
  schedules once, with `load_registered_rows`, and checks each schedule in
  memory with `converged_workflow_row`. After a write, each later check of the
  pass reads its own rows only, so it sees the write and the row transfer of
  a pass with many writes stays linear. No migration, no
  schema change, no `WorkflowEvent` variant, no replay impact.
- **Measurement.** Statements per idle tick fall from 110, 410 and 1,610 to
  11 for 50, 200 and 800 schedules. Buffers fall 92.3%, 96.9% and 98.4%.
  `docs/performance-scheduler-registration-pass.md` has the full record.
- **Harness.** `scheduler_registration_pass_perf::zz_capture_scheduler_registration_pass_evidence`.
  The normalized table digest is identical before and after, after the idle
  window and after a drift tick.
