# Hot path: a decision starts its own activity

The [three round trips page](performance-decision-round-trips.md) made each
task transaction short. This page removes two of them. A decision now writes
its activity as claimed and started, and the same worker runs the body right
after the commit. The activity costs no claim, no start transaction and no
queue wait. See [the design](design/DESIGN-eager-activity-start.md) and
[the operations page](operations/eager-activity-start.md).

> **This is a reference measurement, not an SLO.** It comes from one 4-core
> box with the database, the worker and the load generator on it.
> Reproduce it before you design against it.

## TL;DR

* **A worker of default size runs 1.28 times as fast on loopback.** The
  median moves from 213.0 to 272.4 workflows/s.
* **With 1 ms of network round trip, it runs 1.29 times as fast.** The median
  moves from 122.2 to 157.2 workflows/s.
* **The new form is faster in each of the 36 pairs.**
* **With the setting off, the new build keeps the speed of the old build.**
* **The server does 27% fewer transactions and 20% fewer statements** for the
  same runs.
* **SQLite does the same with less work, but the wall time does not show
  it.** See [SQLite](#sqlite).

## Throughput

Six alternating pairs of the `throughput` cell of `e2e_bench` for each row,
2,000 workflows, one shard, three activities for each workflow. Both arms are
one binary. `HARVEST_BENCH_EAGER` turns the setting off and on. The table
gives the median workflows/s of each arm, and the median and the range of the
six ratios.

| Round trip | Slots (workflow x activity) | In flight | Off | On | Ratio | Range |
|:--|:--|--:|--:|--:|--:|:--|
| loopback | 20 x 50 (default) | 80 | 213.0 | 272.4 | **1.28** | 1.23 to 1.33 |
| loopback | 8 x 16 | 32 | 166.4 | 196.8 | **1.18** | 1.17 to 1.22 |
| loopback | 64 x 128 | 256 | 232.8 | 301.7 | **1.27** | 1.25 to 1.36 |
| 1 ms | 20 x 50 (default) | 80 | 122.2 | 157.2 | **1.29** | 1.27 to 1.32 |
| 1 ms | 8 x 16 | 32 | 77.6 | 86.5 | **1.15** | 1.04 to 1.25 |
| 1 ms | 64 x 128 | 256 | 153.6 | 168.1 | **1.12** | 1.03 to 1.29 |

**Each row is a lower bound where the load runs out.** The generator starts
the runs on the same box, or through the same proxy. The worker ended them
faster than the generator started them. With the setting on, the 64 x 128
rows held 12 to 18 runs in flight, not 256. The default row held 48 of 80 on
loopback, and 24 of 80 at 1 ms.

One run in flight at a time shows the latency of a run, not the capacity of
the worker:

| Round trip | Off | On | Ratio | Range |
|:--|--:|--:|--:|:--|
| loopback | 7.3 | 8.7 | **1.19** | 1.16 to 1.21 |
| 1 ms | 4.3 | 6.4 | **1.48** | 1.43 to 1.51 |

### Against the old build

A third arm runs the build before the change, in six balanced rounds of the
default row on loopback. The medians are 226.3 workflows/s for the old build,
229.7 for the new build with the setting off, and 295.8 with it on. So the new
code costs nothing when it is off, and the gain against the old build is 1.30
times.

## What the server saves

`pg_stat_statements` over one run of the default loopback row for each arm:

| Total of the run | Off | On | Change |
|:--|--:|--:|--:|
| Transactions | 30,762 | 22,436 | −27% |
| Statements | 344,710 | 275,771 | −20% |
| Execution time | 24.9 s | 18.0 s | −28% |
| WAL | 74.4 MB | 67.0 MB | −10% |

The start transaction of each activity is gone. Most claims of an activity
row are gone too. The WAL falls less, because the same events and rows are
still written. Only the row updates of the claim and of the start are gone.

## The queries

The functions that send the new statements, for the
[ledger](ledger/README.md):

| Function | What it sends |
|:--|:--|
| `read_queue_gate` | The shared queue-pause lock, then the pauses of the queue and of the activity types. It goes out with the `BEGIN` of the decision. |
| `send_started_row` | One insert of a row that is `RUNNING` from its first version, in the pipeline of the writes. |
| `send_fenced_park` | The park of the workflow row, which also matches the claim of the decision. |

None of them adds a round trip. The [round-trip
test](performance-decision-round-trips.md#reproducing) counts three for each
decision with the setting on.

## SQLite

A cycle starts the activity that the next claim would take. The claim and the
start transaction of that activity are gone, so an activity takes two write
transactions, not five. Instructions fall by 3.7% to 6.5%, and `pwrite64`
calls by 20%. Six pairs of wall time could not show a change. See
[the SQLite hot path](performance-sqlite-hot-path.md).

## What stays

* **A decision with another command goes to the queue.** A timer, a child or
  an open activity in the same decision keeps the old path on Postgres. So a
  run with parallel branches gains less than the sequential runs here.
* **An activity that needs a gate of the claim goes to the queue.** A
  concurrency key and a rate limit are examples.
* **The workflow task keeps its claim.** A prototype let the end of an
  activity claim the workflow row in the same way. It added 2 to 3 percent,
  so it was not built.
* **A run that is alone waits for its wake.** With one run in flight on
  loopback, the next decision came 29 ms after the end of an activity on
  average, 12.5 ms at the median and 64 ms at p90. The claim and the decision
  take about 4 ms of that. A busy worker does not have this wait, so it costs
  latency and not throughput. This change does not touch it.

## Reproducing

```bash
# The proxy of the claim demand page.
rustc -O docs/perf-artifacts/claim-demand/delay-proxy.rs -o delay-proxy
./delay-proxy 500 &   # 1 ms of round trip, port 55433 to port 55432
cargo build --release -p autumn-harvest --features db,testing --bench e2e_bench
docs/perf-artifacts/eager-activity-start/paired.sh <e2e_bench> out 6 \
  postgres://postgres:postgres@127.0.0.1:55433/postgres 20x50:80 8x16:32 64x128:256
```

Host: 4 logical CPUs, 15 GB. PostgreSQL 16 on the same host, with
`fsync = off` and `synchronous_commit = off`. Measured on 2026-12-30. Raw
output: [`perf-artifacts/eager-activity-start/`](perf-artifacts/eager-activity-start/).

The tests of the change:

| Test | Proves |
|:--|:--|
| `eager_activity_start_db_tests` | the start, each reason to queue a row, a failed, a slow and a cut `COMMIT`, a late hand-off, a lost claim and a shutdown |
| `replay::tests` | a new command beside a started activity is no drift |
| `formal/verus/src/eager_start.rs` | the permit reserve holds for each run of decisions |
| `formal/tla/ActivityClaim.tla` | the claim protocol holds for a row that is born started |
