# DESIGN-2872: a line counter for the durable workflow log

Issue #2872. Ledger found that `store::append_workflow_logs` counts every
stored line of the run on each decision cycle. At 1,000 lines per run, the
count is the largest statement by shared buffers: 24.7% of the workload.
The figures in this record come from the Ledger profile in the issue.

## Facts

- The append runs three statements: a marker probe, a `COUNT(*)` and an
  `INSERT ... ON CONFLICT DO NOTHING`.
- The count reads each stored line of the run. Its cost grows with the
  stored lines, so a run that logs on each cycle pays O(lines²).
- Most count buffers are heap fetches. The visibility map does not cover
  recent rows, so no index removes them.
- `seq` is epoch-prefixed, not a dense ordinal. So the `min`/`max` span of
  issue #2083 cannot bound the count.
- The count excludes the marker and the seqs of the batch. A re-driven
  batch must not use its own budget twice.
- Writers of `harvest_workflow_logs`: the append, the erase delete, the
  shard rebalance stage (insert) and discard (delete), and the cascade
  from `harvest_workflow_executions`.

## Brainstorm

1. A `log_lines` column on `harvest_workflow_executions`, set by the append
   (issue option 1).
2. A narrow counter table, kept by statement triggers on the log table, as
   the DLQ depth counter does (issue #2677).
3. A counter that the append writes, in its own table.
4. An in-memory count on the worker.
5. A cap check on `max(seq)`, as issue #2083 does.
6. A partial index or `LIMIT max_lines` on the count.
7. Accept the cost (issue option 3).

## Reverse brainstorm: how to make it worse

- Let the counter drift. A high count drops lines early. A low count stores
  lines past the cap.
- Count a re-driven batch twice. That fires a false truncation marker.
- Miss a writer, for example a release N-1 worker during a roll, the shard
  stage, the erase, a cascade or a `TRUNCATE`.
- Seed the counter in the migration under a lock that blocks each log
  insert, and so each decision commit, for a full table scan.
- Update the wide, hot execution row on each cycle. That adds WAL, dead
  versions and a lock-order risk with the decision owner fence.
- Add a counter that a role without a grant cannot read.
- Make two first appends of one run seed the counter twice.

Each item maps to a rule or a test below.

## Six hats

- **White (facts).** Count buffers per call: 10.5, 67.7 and 101.9 at 100,
  500 and 1,000 lines. A primary key read is about 5 buffers.
- **Red (gut).** A trigger counter is the pattern that the team already
  trusts (#2677, #2259, #2724). A second hand-written writer is not.
- **Black (risks).** A trigger costs each log insert statement. A counter
  can drift. A migration locks the log table. Lock order can change.
- **Yellow (value).** The count becomes a key read. The cost per cycle no
  longer grows with the run. The total workload buffers fall by about a
  fifth at 1,000 lines.
- **Green (ideas).** Seed the counter lazily in the trigger, not in the
  migration. Fold the marker probe, the counter read and the batch check
  into one statement. Fall back to the old count only when no counter row
  exists.
- **Blue (process).** RED tests first, then the migration and the code.
  Then the Ledger profile, the upgrade guide and a review.

## Decision

Option 2: a new table `harvest_workflow_log_counts`, one row per run, kept
by statement triggers on `harvest_workflow_logs`.

- `lines` is the count of the real (non-marker) lines of the run.
- An `INSERT` trigger adds the new real lines of each run. When no row
  exists, it inserts the full count of the run. The count sees the new
  rows, so a run with lines from before the migration gets an exact seed.
  `ON CONFLICT DO UPDATE` adds only the new lines, so a concurrent first
  append does not count twice.
- A `DELETE` trigger subtracts the deleted real lines. When no row exists,
  it inserts the count of the lines that stay. So a delete that races a
  first insert meets it on the primary key, and neither write is lost. A
  run that a cascade deletes gets no row.
- A `TRUNCATE` trigger truncates the counter.
- The foreign key to `harvest_workflow_executions` cascades, so a deleted
  run takes its counter with it.
- The trigger functions are `SECURITY DEFINER`. Their `search_path` puts
  `pg_catalog` first, so a role cannot replace an operator in a body. The
  review found the unsafe order in the DLQ counter functions too, so a third
  migration fixes them. A read function, `harvest_workflow_log_lines(uuid)`, is
  too. So no role needs a new grant, and release N-1 keeps working.
- The migrations seed nothing, so their locks are short. The first adds the
  table and the functions. Its foreign key locks
  `harvest_workflow_executions`. The second adds the triggers, which lock
  `harvest_workflow_logs`. So no transaction locks both tables, as in
  issue #2724.
- `TRUNCATE harvest_workflow_log_counts` repairs a drift. Each run then
  seeds its row again on its next insert.

`append_workflow_logs` runs one read and the insert:

```text
existing = COALESCE(counter, full count) - stored lines of this batch
```

The full count runs only for a run with no counter row: a run with no
lines, or a run whose lines predate the migration. The batch check reads at
most one index entry for each line of the batch.

`count_workflow_logs` keeps the full count. It is an operator read, and it
stays the ground truth that the tests compare the counter against.

Known limits:

- Two transactions that write lines of one run now wait for each other on
  the counter row. Decisions of one run are serial, so this is rare.
- At `REPEATABLE READ` or `SERIALIZABLE`, the second of two such writers
  fails with a serialization error. The log persist drops the lines of that
  cycle. The worker uses the server default level, which is
  `READ COMMITTED` unless an operator changes it.
- An execution delete fires the delete trigger once per run, through the
  cascade. This cost is not measured.
- A write that skips the triggers makes the counter drift: a data-only
  restore, `session_replication_role = replica` or a disabled trigger.
  `TRUNCATE harvest_workflow_log_counts` repairs it.

Out of scope: the SQLite backend. Its count reads a covering index in the
local file, with no heap fetches.

## Acceptance criteria

1. The append reads a bounded number of log rows, whatever the stored
   count. RED test: `append_reads_a_bounded_number_of_log_rows`.
2. `lines` equals the real line count after appends, re-drives, the cap,
   the marker and deletes. A seeded random sequence checks it.
3. A run with lines and no counter row keeps its cap, and gets an exact
   counter on its next append.
4. Two concurrent first appends of one run give an exact counter.
5. An erase, a `TRUNCATE` and a cascade delete keep the counter exact.
6. The existing `workflow_logs_tests` pass unchanged.
7. `migration_lock_safety`, `ledger-profiles` and `comment-hygiene` pass.
8. A role with no grant on the counter appends and erases.
