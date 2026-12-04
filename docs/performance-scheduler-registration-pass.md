# The registration pass of each scheduler tick

Each worker runs a scheduler tick every second, on each shard. The tick first
runs a registration pass over the workflow schedules that the code declares.
Issue #1157 made a converged pass read-only: it writes nothing when each stored
row already matches the code. But the check still read the stored row of each
schedule with two point reads. `find_converged_workflow_schedule` read the
target row, then read the holder of the workflow name again. So an idle tick
sent `2N + 10` statements for `N` registered schedules, every second, on every
worker.

The pass now reads the stored rows of all its schedules with one statement,
`load_registered_rows`. It checks each schedule in memory with
`converged_workflow_row`, the same two lookups as before. A write in the pass
drops the snapshot for the rest of that pass. Each later check then reads the
rows of its own schedule only, one statement of at most two rows, so it sees
each earlier write. A pass with many writes reads each row a bounded number of
times, not once for each write.

> **This is a reference measurement, not an SLO.** It comes from one machine
> with one Postgres 16 configuration. Reproduce it before you design against
> it.

## TL;DR

* **Statements per idle tick fall from 110, 410 and 1,610 to 11** for 50,
  200 and 800 registered schedules. The count no longer depends on `N`. Tool:
  `pg_stat_statements` calls over 10 ticks.
* **The registration reads were 90.9%, 97.6% and 99.4% of all calls** of the
  tick, and 92.1%, 97.7% and 98.9% of its buffers.
* **Total buffers of the window fall 92.3%, 96.9% and 98.4%**: 1,693 → 130,
  8,190 → 250 and 48,550 → 790 for 10 ticks.
* **`idx_scan` on `harvest_schedules` falls from 16,000 to 0** for the window
  at 800 schedules. Heap blocks fall from 16,751 to 1,033, and index blocks
  from 32,510 to 215.
* **A drift tick also sends fewer statements**: 132 → 80, 487 → 280 and
  1,907 → 1,080, when each tenth schedule has a new input. After the first
  write, each check reads its own rows, one statement instead of two.
* **Results are identical.** The normalized digest of the table is the same
  before and after the change, at each size, after the converged window and
  after the drift tick. The window writes no row: the full digest of the table
  does not change across it.
* **No index, no migration, no schema change.** No temp blocks before or after.

## The workload

`scheduler_registration_pass_perf.rs` drives the public entry point
`tick_once_sharded_with_backoff` on one shard. The fixture has `N` workflow
schedules with a production mix:

* Daily cron, weekday cron, hourly-multiple intervals and daily intervals.
  No schedule is due in the window, so each tick is idle, as most ticks are.
* An input on each third schedule. Each fifth input carries a 2 KB parameter
  block.
* Jitter on each seventh schedule, five queues, and an operator pause on each
  twentieth schedule.

The harness converges the shard with one tick, pauses, vacuums and settles.
It then resets `pg_stat_statements` and runs 10 idle ticks. After the window,
a drift tick gives each tenth schedule a new input. That tick exercises the
write path and the reload of the snapshot.

The schedule count of a deployment is the number of scheduled workflow types.
It is small next to the event log, but each worker pays the cost every
second. A fleet of 20 workers with 200 schedules sent about 8,000 registration
reads per second to one shard. It now sends 20.

## Profile

Baseline, 800 schedules, 10 ticks (`baseline-capture.txt`):

| statement | calls | % of calls | buffers | % of buffers |
|---|--:|--:|--:|--:|
| registration point reads (2 shapes) | 16,000 | 99.4 | 48,000 | 98.9 |
| all other statements | 100 | 0.6 | 550 | 1.1 |

The other statements are inherent work of the tick: the admission gates, the
run defaults, the schedule overrides and their fingerprint, the due-schedule
scan and the buffered-run scan. Each runs once per tick.

After, 800 schedules (`after-capture.txt`): 110 calls, 790 buffers. The one
batched read is 10 calls and 240 buffers, 9.1% of calls and 30.4% of buffers.
The due-schedule scan and the buffered-run scan are the other two reads of the
table, 240 buffers each.

## Plan

Before, each schedule ran two index scans on
`harvest_schedules_workflow_name_unique` (or `harvest_schedules_dag_name_key`),
3 buffers each:

```
Index Scan using harvest_schedules_workflow_name_unique on public.harvest_schedules
  Index Cond: (harvest_schedules.workflow_name = 'sched_reg_wf_00007'::text)
  Buffers: shared hit=3
```

After, one read per tick. At 800 rows the planner reads the 24 heap pages:

```
Seq Scan on public.harvest_schedules  (rows=800 loops=1)
  Filter: (harvest_schedules.workflow_name = ANY ('{...}'::text[]))
  Buffers: shared hit=24
```

The table holds one row per scheduled workflow type and DAG, so the scan reads
the rows that the pass needs. Both unique indexes can serve the predicate when
the table holds many rows that the pass does not name. The full plans are in
`docs/perf-artifacts/scheduler-registration-pass/`.

## Measurement

Tool: `pg_stat_statements`, one database per size, 10 idle ticks.

| schedules | calls/tick before | calls/tick after | buffers before | buffers after | Δ buffers | WAL bytes before / after | temp blocks |
|--:|--:|--:|--:|--:|--:|--:|--:|
| 50 | 110 | 11 | 1,693 | 130 | -92.3% | 0 / 0 | 0 / 0 |
| 200 | 410 | 11 | 8,190 | 250 | -96.9% | 0 / 0 | 0 / 0 |
| 800 | 1,610 | 11 | 48,550 | 790 | -98.4% | 0 / 0 | 0 / 0 |

An earlier after capture showed 103 WAL bytes at 50 schedules, from the
batched `SELECT`. It pruned a heap page that the fixture pause left with dead
tuples. That is page pruning on a read, not a write of the pass. The committed
capture shows none.

The converging tick, which inserts every row, sends the same 560, 2,210 and
8,810 statements before and after. That path is out of scope.

## Equivalence

* `converged_workflow_row` keeps both lookups of the old check. The target row
  is the row of the DAG name, or else the row of the workflow name. The holder
  of the workflow name must be that same row. `dag_name` and `workflow_name`
  are each unique, so each lookup finds one row at most.
* The batched read returns each row whose `workflow_name` or `dag_name` names
  a schedule of the pass. Each lookup is keyed by one of those names, so no
  row outside the result can change an answer.
* A write path drops the snapshot. The check of each later schedule reads its
  own rows again, so it sees the write, as the separate reads did. An earlier
  revision reloaded the whole batch after each write. That made the row
  transfer of a pass with many writes quadratic, about 320,000 rows for 800 new
  schedules, while the statement count stayed the same. The per-schedule reads
  after a write bound it again.
* `find_converged_workflow_schedule`, which the upsert and the public
  registration entry points call, uses the same function over a one-schedule
  read. So the tick and the upsert agree by construction.
* The digests: the normalized table digest drops `id`, `created_at`,
  `updated_at`, `next_run_at` and `last_run_at`, which a fresh registration
  sets from the clock or at random. At each size it is identical before and
  after the change, after the converged window and after the drift tick.
* `an_idle_tick_sends_a_bounded_number_of_statements` fails before the change
  (42 and 162 scans of the table per idle tick for 20 and 80 schedules) and
  passes after it. The existing registration, update and codec tests that run
  without Docker pass unchanged.

## Not changed

The DAG registration pass, `dag_registration_is_converged`, has the same
shape: two reads per registered DAG per tick. The harness registers no DAG, so
this change leaves it. It is the next candidate.

## Reproduce

```sh
# A Postgres 16 with pg_stat_statements preloaded, as a superuser.
export HARVEST_TEST_DATABASE_URL=postgres://postgres@127.0.0.1:5432/postgres

PERF_LABEL=baseline cargo test -p autumn-harvest --features db,testing \
    --test integration -- --ignored --exact \
    scheduler_registration_pass_perf::zz_capture_scheduler_registration_pass_evidence

# The structural test needs a plain database only.
cargo test -p autumn-harvest --features db,testing --test integration \
    -- scheduler_registration_pass_perf
```

Check out the RED commit for the baseline and the next commit for the after
capture. Each capture takes about 15 s.
