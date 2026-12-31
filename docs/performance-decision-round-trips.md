# Hot path: three round trips for each task transaction

The [round-trip page](performance-hot-path-round-trips.md) cut the claim to
four round trips. It left the transactions of a task as they were: each
statement waited for the reply of the one before. This page measures what
those waits cost, and removes most of them.

> **This is a reference measurement, not an SLO.** It comes from one 4-core
> box with the database, the worker and the load generator on it.
> Reproduce it before you design against it.

## TL;DR

* **Each transaction of a plain run now takes three round trips.** The first
  one carries `BEGIN` and the reads. The second one carries the writes. The
  third one is `COMMIT`.
* **With 1 ms of network round trip, a worker of default size runs 1.55
  times as fast.** The median moves from 100.1 to 153.4 workflows/s.
* **On loopback the same worker runs 1.20 times as fast.** A wait costs less
  there, but each one still wakes the worker and the server.
* **The new build is faster in each of the 36 pairs.**
* **No statement changes its order, its lock or its snapshot.** The server
  runs the same statements one after another. The worker does not wait
  between them.

## Round trips for each transaction

The bench runs behind a proxy that adds 20 ms of round trip. The server logs
each statement. [`round-trips.py`](perf-artifacts/decision-round-trips/round-trips.py)
counts the gaps of each transaction.

| Transaction | Before | After |
|:--|--:|--:|
| Terminal decision | 16 | **3** |
| Activity completion | 9 | **3** |
| Activity start | 7 | **3** |
| Scheduling decision | 6 | **3** |
| Claim | 4 | 4 |

Each number is a median over the second half of the run, when the
connections are warm. The reads before a decision transaction are not in the
table. They go in one pipeline too: see
[the reads of a decision](#the-reads-of-a-decision).

Two cases cost more than the table shows:

* **A cold connection prepares its statements.** Each first use of a statement
  adds one round trip. In the budget test the first terminal decision of a
  connection took 10 to 14. A pool pays this once for each connection.
* **An activity can end after its sibling woke the run.** No parked task is
  left to wake. The completion then marks the claimed task and reads the due
  tasks, one statement after another. In the budget test it took 6.

## The three rules

`tx_pipeline::TxStart` opens a transaction whose `BEGIN` shares a pipeline
with its first reads.

1. **Only reads and row locks go out with `BEGIN`.** `BEGIN` can fail while
   the session lives, for example on a query cancel. The statements after it
   then run in autocommit. A read leaves nothing behind. A write would commit
   on its own.
2. **Writes go out after the replies that allow them.** They share one
   pipeline, because the `COMMIT` has not gone out yet.
3. **`COMMIT` goes out alone, after every reply.** A statement can fail in the
   client before it is sent. The server then sees no error. A `COMMIT` in the
   same pipeline would keep a part of the writes.

`formal/verus/src/tx_pipeline.rs` proves that a transaction under these rules
applies all of its writes or none, for each fault of each statement. It also
proves that rule 1 and rule 3 are needed.

## What each transaction sends

| Transaction | With `BEGIN` | The writes |
|:--|:--|:--|
| Activity start | the execution lock, the pending check, the next event id | the start marker with the claim check, the event |
| Activity end | the execution lock, the pending check, the next event id | the task row with the claim check, the event, the wake |
| Scheduling decision | the state of the run, `FOR UPDATE` | the events, one insert for each task row, the park |
| Terminal decision | the state of the run, `FOR UPDATE`, the pending signals, the claim lock, the block marker, the mutex probe | the event, the execution row, the task row, then the reads of the open children, the mutex keys and the triggers |

**A lost claim rolls back.** The claim check was a statement of its own in
the write path, so the event never went out. Now the event is on the server
when the reply says that the claim is lost. The transaction then rolls back,
and each row is as before.

**A rare case takes the old path.** These cases run their statements one
after another, as before: an event append that needs a fence of its own, an
offloaded result, a stored fan-out result, LLM cost rows, staged writes, a
worker session, and a decision with more commands than plain activities. A
terminal decision with an open child, a trigger or a mutex waiter does the
extra work after the pipeline, in the same transaction.

**A batch of up to eight tasks goes as single-row inserts.** The connection
caches the text of a one-row task insert only
([issue #2651](performance-hot-path-statement-cache.md)). An insert of
several rows was prepared for each decision, and that costs one round trip.
In a pipeline the single rows cost none.

**The terminal persist opens no savepoint.** No caller commits after an error
of its body, so the savepoint protected nothing.

## The reads of a decision

A decision read the execution, the history, the timers, the signals and the
history size one after another. They now go in one pipeline, for a cold and
for a resident run. In owner mode the execution row decides which history read
runs, so owner mode keeps its order.

* **The second history load is gone.** The decision loaded its history again
  after the wake ingest. When a timer is due or a signal is pending, it now
  reads only the events that are newer than its first load.
* **The pause read before the persist runs only when it matters.** The lock
  of the persist transaction reads the same state. A suspension and a plain
  completion rely on that lock. Every other outcome reads first, as before.
  So does each early exit of a suspension or a completion: a capability miss,
  a breached history cap and a failed count of the new events.

## Throughput

Six alternating pairs of the `throughput` cell of `e2e_bench` for each row,
2,000 workflows, one shard, three activities for each workflow. The base is
`trunk-dev` at `4c7ef5e`. The table gives the median workflows/s of each
build, and the median of the six ratios.

| Round trip | Slots (workflow x activity) | In flight | Before | After | Ratio |
|:--|:--|--:|--:|--:|--:|
| 1 ms | 20 x 50 (default) | 80 | 100.1 | 153.4 | **1.55** |
| 1 ms | 8 x 16 | 32 | 58.8 | 91.3 | **1.57** |
| 1 ms | 64 x 128 | 256 | 130.2 | 188.5 | **1.43** |
| loopback | 20 x 50 (default) | 80 | 225.0 | 271.0 | **1.20** |
| loopback | 8 x 16 | 32 | 181.8 | 217.2 | **1.19** |
| loopback | 64 x 128 | 256 | 246.8 | 295.9 | **1.19** |

**The 64 x 128 row at 1 ms is a lower bound.** The load generator starts each
run through the same proxy. The new build ended runs faster than the
generator started them. It held 38 to 57 runs in flight, not 256.

Host: 4 logical CPUs, 15 GB. PostgreSQL 16 on the same host, with
`fsync = off` and `synchronous_commit = off`. Measured on 2026-12-29. Raw
output: [`perf-artifacts/decision-round-trips/`](perf-artifacts/decision-round-trips/).

## The queries

The functions that send these statements, for the
[ledger](ledger/README.md):

| Pipeline | Functions |
|:--|:--|
| Each transaction | `TxStart::send` |
| Reads of a decision | `load_sized_rows`, `load_sized_rows_since`, `send_wake_reads`, `ingest_wake_reads` |
| Persist | `lock_execution_state`, `park_if_paused` |
| Scheduling decision | `send_task_rows`, `park_statement` |
| Terminal decision | `read_nd_blocked`, `send_completed_update`, `load_open_children`, `db_ops::load_terminal_keys`, `load_terminal_execution`, `load_triggers_for`, `evaluate_triggers_with_reads` |
| Wake of an activity end | `load_already_due`, `finish_wake` |

## What stays

* **The claim takes four round trips.** Its writes depend on a row that the
  claim statement finds, so the rechecks follow it.
* **`COMMIT` keeps its own round trip.** See rule 3.
* **The start of a workflow kept its old form here.** A
  [later change](performance-workflow-start-round-trips.md) cut it to three
  round trips.
* **SQLite does not change.** It runs in the process of the worker, so it has
  no round trip.

## Reproducing

```bash
# The proxy and the paired runs of the claim demand page.
rustc -O docs/perf-artifacts/claim-demand/delay-proxy.rs -o delay-proxy
./delay-proxy 500 &   # 1 ms of round trip, port 55433 to port 55432
docs/perf-artifacts/claim-demand/paired.sh before after out 6 \
  postgres://postgres:postgres@127.0.0.1:55433/postgres 20x50:80 8x16:32 64x128:256
```

For the round trips, set `log_min_duration_statement = 0` and
`log_line_prefix = '%m|%p|%x|'`, run the bench behind `delay-proxy 10000`, and
pass the log to `round-trips.py`.

The tests of the change:

| Test | Proves |
|:--|:--|
| `round_trip_pipeline_db_tests` | a proxy counts three round trips for each transaction of a real worker; a lost claim and a settled activity leave every row unchanged; a failed `BEGIN` commits nothing |
| `formal/verus/src/tx_pipeline.rs` | the transaction is atomic for each fault |
| `activity_claim_epoch_tests`, `terminal_write_ownership_tests`, `late_signal_completion_tests`, `pause_tests` | the outcomes of the sequential form still hold |
