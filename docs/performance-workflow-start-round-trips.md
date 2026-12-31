# Hot path: three round trips for a workflow start

The [decision round-trip page](performance-decision-round-trips.md) cut each
transaction of a task to three round trips. The start of a workflow kept its
old form: each statement waited for the reply of the one before. This page
measures what those waits cost, and removes most of them.

> **This is a reference measurement, not an SLO.** It comes from one 4-core
> box with the database and the load generator on it. Reproduce it before you
> design against it.

## TL;DR

* **A fresh start now takes three round trips.** It took 8, and 10 with the
  admission gate that the management API uses.
* **With 1 ms of network round trip, one connection starts 2.39 times as many
  workflows, and 3.02 times as many with the gate.**
* **On loopback the ratios are 1.45 and 1.82.**
* **A start that attaches to a run takes 5 round trips.** It took 8.
* **The start insert has one text now, and it stays prepared.** Each set of
  options had its own text, and the server planned each start again.
* **Worker throughput does not change.** No task transaction of a plain run
  uses this path.

## Round trips of a start

The bench runs behind a proxy that adds 20 ms of round trip. The server logs
each statement.
[`start-trips.py`](perf-artifacts/workflow-start-round-trips/start-trips.py)
counts the gaps of each start.

| Start | Before | After |
|:--|--:|--:|
| Fresh, no gate | 8 | **3** |
| Fresh, with the admission gate | 10 | **3** |
| Attach to a run that holds the id | 8 | **5** |

Each number is a median, on a warm connection. The raw traces are in
[`round-trips.txt`](perf-artifacts/workflow-start-round-trips/round-trips.txt).

Two cases cost more than the table shows:

* **A cold connection prepares its statements.** Each first use of a
  statement adds one round trip. A pool pays this once for each connection.
* **A process with no notify sender sends the wake itself.** A worker or a
  scheduler registers its pool, and the sender then sends each wake after the
  commit. A process that only starts workflows, with no registered pool, sends
  the wake in the start transaction. That adds round trips, as before.

## What a start sends

| Round trip | Statements |
|:--|:--|
| 1 | `BEGIN`, the build policy of the queue, the admission lock of the key, a probe of the key |
| 2 | the run, the `WorkflowStarted` event, the first task |
| 3 | `COMMIT` |

The transaction follows [the three rules](performance-decision-round-trips.md#the-three-rules)
of `tx_pipeline`. No statement takes a new lock or changes its lock order.

**The probe selects the form.** It reports a key that no run holds. The start
then sends its three inserts at once. In each other case the start runs its
old statements in the same transaction.

**The run insert decides.** A writer without the admission lock can take the
key after the probe. The insert keeps its `ON CONFLICT DO NOTHING`, so it
returns no row. The transaction then rolls back, and the start runs in the
old form. The event and the task can be in that transaction with no error,
because the id of a start can name a run that exists. So no other reply can
decide.

**The probe reads the reconciled seal.** The insert does not see a
`MIGRATED` seal whose run ended on its new shard. `RejectDuplicate` and
`AllowDuplicateFailedOnly` must refuse or attach to one. The probe reads it
for those two policies.

`formal/verus/src/start_pipeline.rs` proves that both forms leave the same
rows and give the same result, for each fault and for a rival. It also proves
that the rollback and the duty of the probe are needed.

**These starts keep the old form.** Each one has a statement or a refusal
between its inserts:

* a start of a schedule slot, which reads the result of the last run
* a start with a quota that has a cap
* a start with `CancelRunning` on a concurrency key
* a start of a debounced workflow that must be refused
* an input over its cap, a codec error, or a `start_at` in the past
* a start under a DR fence

They still gain from the shared first round trip and from the prepared insert.

## One text for the start insert

An absent option rendered `DEFAULT`, so each set of present options gave a new
SQL text. A start has 28 options. So the start insert was
[left out](performance-hot-path-statement-cache.md) of the prepared
statements, and the server parsed and planned it for each start.

An absent option now binds `NULL`. The insert has one text, and a connection
prepares it once. No column behind such an option has a database default, so
the stored row is the same.
`table_split_db_tests::an_absent_option_stores_what_a_left_out_column_stores`
fails when a migration adds one.

The change is in `split_insertable!`, so the inserts of a task and of a
schedule have one text too.

## Throughput

Six alternating pairs of `workflow_start_bench`, two seconds for each cell. A
writer owns one connection, and starts workflows with fresh ids one after
another. The base is `trunk-dev` at `c2f2f94`. The table gives the median
starts/s of each build, and the median of the six ratios.

| Round trip | Start | Writers | Before | After | Ratio | Faster pairs |
|:--|:--|--:|--:|--:|--:|--:|
| 1 ms | fresh, no gate | 1 | 80.0 | 188.9 | **2.39** | 6 of 6 |
| 1 ms | fresh, no gate | 8 | 697.7 | 1,484.0 | **2.14** | 6 of 6 |
| 1 ms | fresh, gated | 1 | 62.7 | 189.9 | **3.02** | 6 of 6 |
| 1 ms | fresh, gated | 8 | 542.2 | 1,483.3 | **2.76** | 6 of 6 |
| 1 ms | attach | 1 | 79.8 | 118.2 | **1.53** | 6 of 6 |
| 1 ms | attach | 8 | 694.1 | 1,019.8 | **1.48** | 6 of 6 |
| loopback | fresh, no gate | 1 | 661.2 | 982.8 | **1.45** | 6 of 6 |
| loopback | fresh, no gate | 8 | 2,594.1 | 3,233.6 | **1.23** | 6 of 6 |
| loopback | fresh, gated | 1 | 501.5 | 869.9 | **1.82** | 6 of 6 |
| loopback | fresh, gated | 8 | 1,772.3 | 3,023.9 | **1.74** | 6 of 6 |
| loopback | attach | 1 | 870.3 | 899.8 | **1.02** | 3 of 6 |
| loopback | attach | 8 | 2,533.6 | 2,740.2 | **1.09** | 5 of 6 |

**An attach on loopback does not change much.** It saves three waits, and a
wait costs little there.

**A worker keeps its rate.** Four pairs of the `throughput` cell of
`e2e_bench` with a default worker gave a median ratio of 1.00 on loopback and
1.02 at 1 ms. The load generator of that bench starts its runs faster. It held
73 runs in flight at 1 ms, not 65.

Host: 4 logical CPUs, 15 GB. PostgreSQL 16 on the same host, with
`fsync = off` and `synchronous_commit = off`. Measured on 2026-12-31. Raw
output:
[`perf-artifacts/workflow-start-round-trips/`](perf-artifacts/workflow-start-round-trips/).

## The queries

The functions that send these statements, for the
[ledger](ledger/README.md):

| Round trip | Functions |
|:--|:--|
| 1 | `TxStart::send`, `read_build_policy`, `lock_execution_admission`, `probe_vacancy` |
| 2 | `insert_run`, `PreparedAppend::send`, `PreparedBatch::send` |

## What did not help

Three pairs ran with the triggers and the check constraints of the hot tables
removed. The ratios were 0.94, 1.09 and 1.09, so the change would be at most
the noise of the bench. The guards stay.

## What stays

* **SQLite does not change.** It runs in the process of the caller, so it has
  no round trip.
* **An attach takes five round trips.** Its insert conflicts first. Its lookup
  is [not cached](performance-hot-path-statement-cache.md), so it takes two.

## Reproducing

```bash
cargo bench -p autumn-harvest --features db --bench workflow_start_bench --no-run
rustc -O docs/perf-artifacts/claim-demand/delay-proxy.rs -o delay-proxy
./delay-proxy 500 &   # 1 ms of round trip, port 55433 to port 55432
docs/perf-artifacts/workflow-start-round-trips/paired.sh before after 6 \
  postgres://postgres:postgres@127.0.0.1:55433/postgres
```

For the round trips, set `log_min_duration_statement = 0` and
`log_line_prefix = '%m|%p|%x|'`, run the bench behind `delay-proxy 10000`, and
pass the log to `start-trips.py`.

The tests of the change:

| Test | Proves |
|:--|:--|
| `start_pipeline_db_tests` | a proxy counts the round trips for each option set; each reuse policy resolves against each prior run; a rival after the probe wins the key; a start with a taken id writes nothing |
| `table_split_db_tests` | an absent option stores what a left-out column stores |
| `formal/verus/src/start_pipeline.rs` | the pipelined start equals the sequential start |
