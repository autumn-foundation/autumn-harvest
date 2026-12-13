## A line counter for the durable workflow log (issue #2872)

`store::append_workflow_logs` counted every stored line of the run on each
decision cycle. At 1,000 lines per run, Ledger measured that count as the
largest statement by shared buffers: 24.7% of the workload (issue #2872). Its cost grew with the stored
lines, so a run paid O(lines²) over its life.

- New table `harvest_workflow_log_counts`, one row per run. Statement
  triggers on `harvest_workflow_logs` keep it exact: an insert adds the new
  real lines, a delete subtracts them, and a truncate resets the counter.
  The truncation marker is not a line. When a run has no row, an insert or
  a delete seeds it, so a delete that races a first insert stays exact.
- The insert trigger seeds a missing row with the full count of the run.
  So the migrations count no stored line and hold their locks for a moment
  only. Two first inserts of one run race on the primary key, and the
  second adds only its own lines.
- The append now runs one read and the insert. The read probes the marker,
  reads the counter through `harvest_workflow_log_lines(uuid)` and checks
  the seqs of the batch. A run with no counter row counts its lines once.
  A truncated run pays for the probe only.
- The functions are `SECURITY DEFINER`, so no role needs a new grant.
  Their `search_path` puts `pg_catalog` first, so a role that can create
  objects in the schema cannot replace an operator in a body.
- New migration `20261213192342_harvest_dead_letter_count_search_path`
  puts `pg_catalog` first for the four DLQ counter functions of issue
  #2677, which had the unsafe order.
- New migrations `20261213184556_harvest_workflow_log_counts` (the table
  and the functions) and `20261213184557_harvest_workflow_log_count_triggers`
  (the triggers). They are separate, so no transaction locks both
  `harvest_workflow_executions` and `harvest_workflow_logs`. The `down.sql`
  of the triggers empties the counter, so a redo starts exact.
- Restore: after a data-only restore, run
  `TRUNCATE harvest_workflow_log_counts` before workers start. See
  `docs/runbooks/backup-restore.md`.
- `count_workflow_logs` keeps the full count. It is an operator read and the
  ground truth of the tests.
- No `WorkflowEvent` variant, no event rewrite, no replay impact.

Tests: `workflow_log_counts_tests`. An append of 5 lines over 600 stored
lines read 600 log rows before and reads 5 now (the test bound is 20). A
seeded random sequence of appends, re-drives, the cap and erasures keeps
the counter exact. A run with lines from before the migrations keeps its
cap. Two first appends, and a delete against a first insert in each order,
stay exact. Each race commits only once the second write waits for its
lock. A redo of the trigger migration, one statement over two runs, a
delete, an erasure, a cascade and a truncate keep the counter exact. A role
with no counter grant appends and erases. Each `SECURITY DEFINER` function
puts `pg_catalog` first. The log and DLQ counter suites pass. Plan:
`docs/design/DESIGN-2872.md`.
