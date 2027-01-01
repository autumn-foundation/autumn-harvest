# The temporary tables of a claim, a first cycle and a close on SQLite

Three statements of `SqliteRuntime` each fill a temporary B-tree that holds
nothing useful. `SQLite` gives each B-tree its own page cache, and the
statement drops both when it ends. This page measures that cost.

Baseline at `trunk-dev` `1f57fae`. The [change](#change) below removes the
three tables: -34.12% heap bytes and -3.19% `Ir` for one short run.

Each number is an instruction count (`valgrind --tool=callgrind`) or a heap
count (`valgrind --tool=dhat`). Wall-clock time is not evidence on this
shared machine.

## Workload

Two committed harnesses drive whole runs from their start to their end:

- [`runtime_throughput_profile`](../crates/autumn-harvest-sqlite/benches/runtime_throughput_profile.rs):
  `M` short runs of three activities on one database. `M=300` less `M=100`,
  divided by 200, is the cost of one run with no setup. `claimed` turns the
  eager activity start off. `idle` drives the fleet with `run_until_idle`.
  `file` uses a database file.
- [`dag_drive_profile`](../crates/autumn-harvest-sqlite/benches/dag_drive_profile.rs):
  one `#[dag]` run. `mapped` maps one activity over `N` orders. `graph` has
  `N` layers of ten nodes. `cold` replays each decision.

## Profile

Whole program:

| Workload | `Ir` | Heap bytes | Heap blocks |
|---|---:|---:|---:|
| short runs, M=100 | 345,335,473 | 156,630,020 | 198,024 |
| short runs, M=300 | 933,535,194 | 445,726,467 | 539,428 |
| short runs, claimed, M=100 | 358,808,510 | 163,577,932 | 204,098 |
| short runs, claimed, M=300 | 969,030,883 | 467,399,698 | 558,217 |
| short runs, idle, M=100 | 356,245,654 | 161,022,489 | 203,055 |
| short runs, idle, M=300 | 960,093,761 | 454,673,736 | 553,364 |
| short runs, file, M=100 | 345,071,613 | 203,819,317 | 162,081 |
| short runs, file, M=300 | 927,529,298 | 587,652,831 | 432,488 |
| `mapped` N=200, cold | 254,720,761 | 82,072,102 | 182,877 |
| `mapped` N=800, cold | 835,503,214 | 284,072,109 | 638,539 |
| `mapped` N=200, resident | 273,283,030 | 99,627,403 | 183,234 |
| `mapped` N=800, resident | 1,310,403,891 | 608,263,774 | 884,382 |
| `graph` N=24, cold | 1,326,830,907 | 291,466,291 | 1,718,275 |
| `graph` N=24, resident | 948,078,129 | 215,437,677 | 1,011,925 |

Top self entries of the claimed short runs at M=300:

| Self entry | `Ir` | Share |
|---|---:|---:|
| `sqlite3VdbeExec` | 107,139,493 | 11.06% |
| `_int_malloc` | 60,061,897 | 6.20% |
| `memcpy` | 54,229,126 | 5.60% |
| `memset` | 50,819,678 | 5.24% |
| `_int_free` | 32,572,834 | 3.36% |
| `malloc` | 23,815,190 | 2.46% |
| `releaseMemArray` | 20,314,210 | 2.10% |
| `vdbeRecordCompareString` | 17,554,477 | 1.81% |
| `sqlite3BtreeIndexMoveto` | 15,559,907 | 1.61% |
| `free` | 15,153,460 | 1.56% |

The instruction profile is flat. The heap profile is not. Top sites by the
function of this crate that reaches them, for the short runs at M=300:

| Function | Heap bytes | Heap blocks |
|---|---:|---:|
| `queue::next_ready_task` | 20.32% | 1.77% |
| `store::append_event_seq` | 19.66% | 13.20% |
| `queue::insert_activity` | 7.14% | 6.40% |
| `store::take_start_pending` | 7.05% | 0.96% |
| `remote_task::close_running` | 6.71% | 0.63% |

The page cache and the B-tree handle of a temporary table are 19.96% of all
heap bytes in `next_ready_task`, 6.66% in `take_start_pending` and 6.66% in
`close_running`. That is 33.28% in total. No other function opens one in this
workload. The same three functions are 6.92%, 1.20% and 0.68% of the `Ir` of
the claimed runs.

## Hypothesis

`EXPLAIN` names a different cause in each statement:

- `next_ready_task`: the filter of the worker build tests
  `name IN (...)` over the three reserved session steps. `SQLite` fills a
  temporary B-tree for an `IN` list of more than two constants. Each claim
  that reaches a task fills it.
- `take_start_pending`: an `UPDATE ... RETURNING` keeps its output rows in a
  temporary B-tree.
- `close_running`: the `UPDATE` changes `state`, a column of the index that
  it searches. So `SQLite` first collects the rows in a temporary B-tree. It
  opens the table even when no row matches, and a run with no remote task
  has no match.

None of the three needs the table. A chain of `=` tests reads the same
names. A plain `UPDATE` by primary key reports if it changed the row, and a
read then gives the queue. A probe of the index can tell that a run has no
remote task.

## Change

- The two filters that name the reserved session steps use `=` tests, not an
  `IN` list. One filter reads the worker build, and one the served queues.
- `take_start_pending` runs a plain `UPDATE`. Only the call that changed the
  row then reads the queue. The `UPDATE` still decides which call records the
  start metric.
- `close_running` first asks `has_running`, a seek that opens no table. The
  `UPDATE` runs only when the run has a running remote task. Such a close
  costs one more seek.

The claimed tasks, the stored rows and the metrics do not change.

Same harnesses, same session, same machine:

| Workload | `Ir` before | `Ir` after | Delta |
|---|---:|---:|---:|
| short runs, M=100 | 345,335,473 | 336,184,591 | -2.65% |
| short runs, M=300 | 933,535,194 | 905,647,298 | -2.99% |
| short runs, claimed, M=100 | 358,808,510 | 349,528,567 | -2.59% |
| short runs, claimed, M=300 | 969,030,883 | 944,193,199 | -2.56% |
| short runs, idle, M=100 | 356,245,654 | 347,584,164 | -2.43% |
| short runs, idle, M=300 | 960,093,761 | 933,753,032 | -2.74% |
| short runs, file, M=100 | 345,071,613 | 336,719,030 | -2.42% |
| short runs, file, M=300 | 927,529,298 | 902,228,968 | -2.73% |
| `mapped` N=200, cold | 254,720,761 | 250,386,112 | -1.70% |
| `mapped` N=200, resident | 273,283,030 | 269,215,020 | -1.49% |
| `mapped` N=800, cold | 835,503,214 | 818,727,942 | -2.01% |
| `mapped` N=800, resident | 1,310,403,891 | 1,295,822,116 | -1.11% |
| `graph` N=24, cold | 1,326,830,907 | 1,321,431,395 | -0.41% |
| `graph` N=24, resident | 948,078,129 | 942,456,633 | -0.59% |
| one short run | 2,940,999 | 2,847,314 | -3.19% |
| one short run, claimed | 3,051,112 | 2,973,323 | -2.55% |
| one short run, idle | 3,019,241 | 2,930,844 | -2.93% |
| one short run, file | 2,912,288 | 2,827,550 | -2.91% |

| Workload | Bytes before | Bytes after | Delta | Blocks before | Blocks after | Delta |
|---|---:|---:|---:|---:|---:|---:|
| short runs, M=100 | 156,630,020 | 106,892,864 | -31.75% | 198,024 | 193,804 | -2.13% |
| short runs, M=300 | 445,726,467 | 297,363,467 | -33.29% | 539,428 | 527,400 | -2.23% |
| short runs, claimed, M=100 | 163,577,932 | 114,295,784 | -30.13% | 204,098 | 200,147 | -1.94% |
| short runs, claimed, M=300 | 467,399,698 | 318,873,938 | -31.78% | 558,217 | 546,070 | -2.18% |
| short runs, idle, M=100 | 161,022,489 | 111,947,889 | -30.48% | 203,055 | 199,250 | -1.87% |
| short runs, idle, M=300 | 454,673,736 | 306,654,528 | -32.56% | 553,364 | 541,568 | -2.13% |
| short runs, file, M=100 | 203,819,317 | 154,593,069 | -24.15% | 162,081 | 158,058 | -2.48% |
| short runs, file, M=300 | 587,652,831 | 439,130,564 | -25.27% | 432,488 | 420,390 | -2.80% |
| `mapped` N=200, cold | 82,072,102 | 61,795,206 | -24.71% | 182,877 | 181,166 | -0.94% |
| `mapped` N=200, resident | 99,627,403 | 79,370,803 | -20.33% | 183,234 | 181,527 | -0.93% |
| `mapped` N=800, cold | 284,072,109 | 204,589,725 | -27.98% | 638,539 | 632,043 | -1.02% |
| `mapped` N=800, resident | 608,263,774 | 528,562,935 | -13.10% | 884,382 | 877,847 | -0.74% |
| `graph` N=24, cold | 291,466,291 | 267,518,291 | -8.22% | 1,718,275 | 1,716,268 | -0.12% |
| `graph` N=24, resident | 215,437,677 | 191,524,269 | -11.10% | 1,011,925 | 1,009,928 | -0.20% |
| one short run | 1,445,482 | 952,353 | -34.12% | 1,707 | 1,668 | -2.28% |
| one short run, claimed | 1,519,109 | 1,022,891 | -32.67% | 1,771 | 1,730 | -2.32% |
| one short run, idle | 1,468,256 | 973,533 | -33.69% | 1,752 | 1,712 | -2.28% |
| one short run, file | 1,919,168 | 1,422,687 | -25.87% | 1,352 | 1,312 | -2.96% |

The gain is heap bytes. The `Ir` gain of each workload is under 5%, and the
`graph` runs gain the least, because their cost is mostly the replay. The
bytes are short-lived, so the peak heap hardly moves: 4,330,469 to 4,236,106
bytes for the short runs at M=300.

Three tests read the `EXPLAIN` of the statements and fail when a temporary
table comes back.

## Postgres

Postgres tests a short `IN` list of constants in the row filter, with no
temporary table. So the change has no Postgres part.

## What is left

- `store::append_event_seq` is now the largest heap site of the short runs.
- `remote_task::CANDIDATES_SQL`, the publish of the task market, has a
  `NOT IN` list of the same three names. No harness here hosts a market, so
  its cost is not measured.

## Reproduce

```bash
BIN=$(cargo bench -p autumn-harvest-sqlite --bench runtime_throughput_profile \
  --no-run --message-format=json | jq -r 'select(.executable != null) | .executable')
for M in 100 300; do
  export SQLITE_THROUGHPUT_WORKFLOWS=$M
  valgrind --tool=callgrind --callgrind-out-file=cg.$M "$BIN"
  valgrind --tool=dhat --num-callers=40 --dhat-out-file=dhat.$M "$BIN"
done
callgrind_annotate --inclusive=yes cg.300
```

`SQLITE_THROUGHPUT_EAGER=0` selects the claimed runs,
`SQLITE_THROUGHPUT_MODE=idle` the fleet and `SQLITE_THROUGHPUT_DB=<directory>`
the file. [`performance-dag-drive.md`](performance-dag-drive.md) gives the
command for the DAG runs.
