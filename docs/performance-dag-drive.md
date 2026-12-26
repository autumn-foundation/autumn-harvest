# A `#[dag]` run from its trigger to its end

`run_unified_dag` walks the graph of every `#[dag]` run, on Postgres and on
SQLite. Each cold decision walks it from the first level again. The other
DAG pages measure offline tools. This page measures the run itself.

Baseline at `trunk-dev` `131c5f4`. The [change](#change) below builds the
input of a node only at its dispatch: -24.39% `Ir` and -42.42% heap blocks
for a cold 24-layer graph.

## Workload

[`benches/dag_drive_profile.rs`](../crates/autumn-harvest-sqlite/benches/dag_drive_profile.rs)
is new. It triggers one DAG on an in-memory `SqliteRuntime` and drives it
with `run_until_blocked` until it completes. `DAG_PROFILE_SHAPE` selects:

- `mapped`: `extract` returns `N` orders, `charge` maps over them,
  `summarize` reads every result, and `notify` reads the summary.
- `graph`: `N` layers of ten nodes. Each node binds the outputs of two nodes
  of the layer before it, and returns ten orders.

Each order has the ~230-byte payload of `runtime_drive_profile.rs`.
`DAG_PROFILE_RESIDENT=0` turns resident workflows off, so each decision
replays the run cold. A resident run also replays cold when its worker
restarts, when the cache evicts it, and when an activity fails
(`ResumeDeclined::InexactResolution`).

```bash
BIN=$(cargo bench -p autumn-harvest-sqlite --bench dag_drive_profile \
  --no-run --message-format=json | jq -r 'select(.executable != null) | .executable')
for r in 1 0; do
  for s in "mapped 200" "mapped 800" "graph 6" "graph 24"; do
    set -- $s
    export DAG_PROFILE_SHAPE=$1 DAG_PROFILE_N=$2 DAG_PROFILE_RESIDENT=$r
    valgrind --tool=callgrind --callgrind-out-file=cg.$1.$2.r$r "$BIN"
    valgrind --tool=dhat --num-callers=40 --dhat-out-file=dhat.$1.$2.r$r "$BIN"
  done
done
callgrind_annotate --inclusive=yes cg.graph.24.r0
```

## Profile

Total `Ir`, callgrind, whole program:

| Shape | N | Resident `Ir` | Cold `Ir` |
|---|---:|---:|---:|
| `mapped` | 200 | 233,732,463 | 229,694,135 |
| `mapped` | 400 | 495,247,720 | 419,318,232 |
| `mapped` | 800 | 1,216,315,488 | 800,666,938 |
| `graph` | 6 | 228,532,788 | 271,003,316 |
| `graph` | 12 | 437,728,561 | 623,346,334 |
| `graph` | 24 | 857,726,562 | 1,630,245,681 |

The resident `mapped` run is quadratic. That is the re-park cost of issue
#3166, not a cost of the walker. The cold `graph` run replays each layer
once per later layer, so it is quadratic in the depth.

Inclusive rows of the cold runs:

| Function | `graph` N=24 | `mapped` N=800 |
|---|---:|---:|
| `dag::run_unified_dag` | 39.75% | 18.84% |
| `dag::bind_activity_input` | 17.17% | 2.11% |
| Drop of the `run_unified_dag` future | 9.14% | 2.57% |
| `HistoryMatcher::scan_activity_terminal` | 7.41% | 5.28% |

Top self entries of the cold `graph` run at N=24:

| Self entry | `Ir` | Share |
|---|---:|---:|
| `_int_malloc` | 263,019,831 | 16.13% |
| `_int_free` | 195,336,534 | 11.98% |
| `malloc` | 119,568,533 | 7.33% |
| `btree::map::IntoIter::dying_next` | 83,421,600 | 5.12% |
| `free` | 76,989,584 | 4.72% |
| `malloc_consolidate` | 71,686,783 | 4.40% |
| `memcpy` | 57,661,870 | 3.54% |
| `String::clone` | 57,086,766 | 3.50% |

Dhat, whole program:

| Run | Bytes | Blocks |
|---|---:|---:|
| `graph` N=24, cold | 356,804,381 | 2,767,442 |
| `graph` N=24, resident | 167,489,656 | 898,485 |
| `mapped` N=800, cold | 188,211,661 | 732,936 |
| `mapped` N=800, resident | 497,624,108 | 843,592 |

Top allocation sites of the cold `graph` run at N=24:

| Site | Bytes | Blocks |
|---|---:|---:|
| `bind_activity_input` copies the bound outputs | 35.9% | 45.9% |
| `scan_activity_terminal` copies the recorded output | 17.8% | 22.9% |
| Decode of the stored events | 8.9% | 10.9% |
| `append_event_seq`, for `ActivityScheduled` | 3.9% | 0.3% |
| `next_ready_task` decodes the input of the task | 3.0% | 3.6% |

In the cold `mapped` run at N=800 the walker copies the mapped array once per
node and each item once per instance. With `bind_activity_input` that is
9.9% of the bytes and 25.7% of the blocks.

## Hypothesis

The walker builds the input of each node before it dispatches the node. The
input is a deep copy of each bound output. A replayed node then matches its
recorded event by name and drops the copy unread. Only a live dispatch and
the strict matcher read an input.

If the dispatch takes a function that builds the input, a replayed node
copies nothing. The bound outputs do not change after their level, so a later
build gives the same input. In the cold `graph` run that removes up to 45% of
the blocks. The resident run dispatches each node once, so it keeps its copies.

## Change

`run_unified_dag` passes a function that builds the input of a node, or of
one mapped instance. `WorkflowContext::execute_activity_deferred` runs it
only for a live dispatch or for the strict matcher. The walker borrows the
mapped array and does not copy it. The walker also no longer keeps a copy of
the input of each node with a compensator. The unwind builds that input from
the same outputs. The commands, the events and the errors do not change.

Same harness, same session, callgrind whole program:

| Shape | N | Mode | Before `Ir` | After `Ir` | Delta |
|---|---:|---|---:|---:|---:|
| `graph` | 6 | cold | 271,003,316 | 250,317,820 | -7.63% |
| `graph` | 12 | cold | 623,346,334 | 528,209,519 | -15.26% |
| `graph` | 24 | cold | 1,630,245,681 | 1,232,684,873 | -24.39% |
| `mapped` | 200 | cold | 229,694,135 | 212,839,240 | -7.34% |
| `mapped` | 400 | cold | 419,318,232 | 385,595,578 | -8.04% |
| `mapped` | 800 | cold | 800,666,938 | 734,410,047 | -8.28% |
| `graph` | 6 | resident | 228,532,788 | 229,741,625 | +0.53% |
| `graph` | 12 | resident | 437,728,561 | 440,261,681 | +0.58% |
| `graph` | 24 | resident | 857,726,562 | 862,659,416 | +0.58% |
| `mapped` | 200 | resident | 233,732,463 | 232,032,913 | -0.73% |
| `mapped` | 400 | resident | 495,247,720 | 491,760,803 | -0.70% |
| `mapped` | 800 | resident | 1,216,315,488 | 1,208,709,137 | -0.63% |

Dhat, whole program:

| Shape | N | Mode | Bytes before | Bytes after | Delta | Blocks before | Blocks after | Delta |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| `graph` | 6 | cold | 55,902,970 | 49,425,476 | -11.59% | 321,739 | 257,742 | -19.89% |
| `graph` | 24 | cold | 356,804,381 | 238,216,845 | -33.24% | 2,767,442 | 1,593,467 | -42.42% |
| `mapped` | 200 | cold | 53,600,586 | 49,687,173 | -7.30% | 199,343 | 161,512 | -18.98% |
| `mapped` | 800 | cold | 188,211,661 | 172,558,948 | -8.32% | 732,936 | 581,698 | -20.63% |
| `graph` | 24 | resident | 167,489,656 | 167,506,568 | +0.01% | 898,485 | 898,494 | +0.00% |
| `mapped` | 800 | resident | 497,624,108 | 495,736,054 | -0.38% | 843,592 | 826,775 | -1.99% |

The gain is in the cold replay. A run that stays resident dispatches each
node once, so it still copies each input once. The resident `graph` run
costs up to 0.58% more `Ir`, with the same heap blocks.

## What is left

- `scan_activity_terminal` copies each recorded output out of the history:
  39.7% of the blocks of the cold `graph` run at N=24 after the change.
- The last reader of an output could take it and not copy it. That would cut
  the copies of a live dispatch too. It needs a count of the readers of each
  output, compensators and conditions included.
- The resident `mapped` run is still quadratic. See issue #3166.
