# Entity replay: the byte count behind a recorded checkpoint decision

This page measures part of idea 3 of the
[entity snapshot replay profile](performance-entity-snapshot-replay.md#ideas-not-implemented).
After each op, `checkpoint_due` (`crates/autumn-harvest/src/entity.rs`)
decides if the run takes a checkpoint. One input of that decision is the
serialized size of the loaded history. `loaded_history_bytes` serializes
every event to get it. The decision is a recorded side effect, so a replay
reads the recorded answer and drops the computed one.

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`) or a `dhat` allocation count. Wall-clock
timing is not admissible evidence on this shared-vCPU machine.

## Workload

[`benches/entity_snapshot_replay_profile.rs`](../crates/autumn-harvest/benches/entity_snapshot_replay_profile.rs)
replays a recorded entity history. The
[profile page](performance-entity-snapshot-replay.md#workload) describes the
`counter` and `cart` shapes. This page uses the `interleaved` layout, one op
per decision, and three modes:

- `query`: `executor::drive_query_replay`, then the entity state query. Each
  entity query on SQLite does this. On Postgres, a query on a terminal run
  does this, and so does a query that the state projection cannot answer.
- `replay`: `executor::run_workflow` over a history whose ops are all
  recorded. This is a cold decision with no new op to finish, for example
  one that wakes a handler in the middle of its op.
- `live`: `executor::run_workflow` over a history that ends with a new op
  signal. This is a cold decision that finishes one op. It is the control.

```bash
BIN=$(cargo bench -p autumn-harvest --features testing \
  --bench entity_snapshot_replay_profile --no-run --message-format=json 2>/dev/null \
  | jq -r 'select(.reason=="compiler-artifact" and .target.name=="entity_snapshot_replay_profile") | .executable')
P=ENTITY_SNAPSHOT_REPLAY_PROFILE
for shape in cart counter; do
  for n in 200 800; do
    export ${P}_SHAPE=$shape ${P}_N=$n ${P}_HISTORY=$shape-$n.json
    env ${P}_MODE=record "$BIN"
    for mode in query replay live; do
      fn=replay; [ $mode = query ] && fn=query
      env ${P}_MODE=$mode valgrind --tool=callgrind --branch-sim=no --cache-sim=no \
        --toggle-collect="entity_snapshot_replay_profile::$fn" \
        --callgrind-out-file="cg.$shape.$n.$mode" "$BIN"
    done
  done
  env ${P}_MODE=query valgrind --tool=dhat --dhat-out-file="dhat.$shape" "$BIN"
done
callgrind_annotate --inclusive=yes cg.cart.800.query
```

The `--toggle-collect` run counts only the bench function that it names. It
leaves out the file read, its decode and the history check. The `dhat` run
counts the whole program, the recording decode included.

## Baseline

Measured at `trunk-dev` `3d82af8`. The second column is the inclusive share
of `json_bytes`, the body of `loaded_history_bytes`.

| Shape | N | Mode | `Ir` | `json_bytes` |
|---|---:|---|---:|---:|
| cart | 200 | query | 118,945,487 | 25.42% |
| cart | 800 | query | 795,190,814 | 25.68% |
| counter | 200 | query | 3,900,885 | 37.10% |
| counter | 800 | query | 14,602,911 | 39.57% |
| cart | 200 | replay | 117,912,286 | 25.64% |
| cart | 800 | replay | 795,812,036 | 25.66% |
| counter | 200 | replay | 3,918,883 | 36.93% |
| counter | 800 | replay | 14,636,724 | 39.48% |
| cart | 200 | live | 118,990,028 | 25.17% |
| cart | 800 | live | 796,645,945 | 25.60% |
| counter | 200 | live | 3,924,633 | 36.74% |
| counter | 800 | live | 14,647,314 | 39.42% |

The largest inclusive rows of the cart query at N=800. They do not nest in
each other:

| Function | `Ir` | Share |
|---|---:|---:|
| The drop of the context and its history | 252,311,382 | 31.73% |
| `commit_op`, mostly the decode of the recorded snapshot | 229,665,622 | 28.88% |
| `checkpoint_due`, mostly `json_bytes` | 204,921,273 | 25.77% |

`dhat`, whole program, `query`, N=800:

| Shape | Total bytes | Total blocks | Peak bytes |
|---|---:|---:|---:|
| cart | 366,618,147 | 2,607,960 | 215,797,669 |
| counter | 8,328,331 | 39,370 | 5,389,634 |

## Hypothesis

`side_effect` calls its closure only at the live frontier. `checkpoint_due`
computes the byte count before that call, so a replay pays for it too. If
the closure computes the count, a drive with no live op serializes nothing.
The bound is the `json_bytes` share above. A drive with a live op still
needs the count, so the `live` mode should not move.

## Change

1. `checkpoint_due` computes the byte count inside the `side_effect`
   closure. Only a live decision runs that closure.
2. `json_bytes` counts with the counting writer of `cache.rs`. It no longer
   builds the JSON text of each event to measure it.

Part 1 has one exception, which keeps each decision as it was. A matcher
that owns its history moves the output of a matched activity out of its
event. A count after that match misses the output, so the run would pass its
byte budget with no checkpoint. The first version of this change did that,
and `large_activity_results_force_a_checkpoint` failed. So
`HistoryMatcher::loaded_bytes_can_shrink` is true for an owned history with
an `ActivityCompleted` event, and the count then runs at the same place as
before. A lent matcher never changes an event. The decision cycles of the
Postgres worker and of `SqliteRuntime` lend their history, so they always
wait. A query owns its history, so a query waits only when the run completed
no activity.

Part 2 removes a cost that part 1 alone added. With part 1 alone, the `live`
mode rose by 2.46% for the cart and by 1.79% for the counter at N=800. The
late count grew its text buffers on a fuller heap.

## Result

Same harness, same machine, same session. The history files are the ones
that the baseline read.

| Shape | N | Mode | Before `Ir` | After `Ir` | Delta |
|---|---:|---|---:|---:|---:|
| cart | 200 | query | 118,945,487 | 88,788,052 | -25.35% |
| cart | 800 | query | 795,190,814 | 590,497,246 | -25.74% |
| counter | 200 | query | 3,900,885 | 2,454,812 | -37.07% |
| counter | 800 | query | 14,602,911 | 8,828,699 | -39.54% |
| cart | 200 | replay | 117,912,286 | 87,756,003 | -25.58% |
| cart | 800 | replay | 795,812,036 | 591,303,350 | -25.70% |
| counter | 200 | replay | 3,918,883 | 2,472,075 | -36.92% |
| counter | 800 | replay | 14,636,724 | 8,862,512 | -39.45% |
| cart | 200 | live | 118,990,028 | 111,579,767 | -6.23% |
| cart | 800 | live | 796,645,945 | 746,824,906 | -6.25% |
| counter | 200 | live | 3,924,633 | 3,295,756 | -16.02% |
| counter | 800 | live | 14,647,314 | 12,126,893 | -17.21% |

At cart N=800, `checkpoint_due` fell from 204,921,273 to 709,180 `Ir` in the
query (-99.65%), and from 204,649,325 to 154,899,745 in the live decision
(-24.31%).

`dhat`, whole program, `query`, N=800:

| Shape | Counter | Before | After | Delta |
|---|---|---:|---:|---:|
| cart | total bytes | 366,618,147 | 320,676,899 | -12.53% |
| cart | total blocks | 2,607,960 | 2,598,654 | -0.36% |
| counter | total bytes | 8,328,331 | 7,815,819 | -6.15% |
| counter | total blocks | 39,370 | 36,167 | -8.14% |

Peak heap did not move.

`entity_decision_profile` drives a whole entity on `SqliteRuntime`, one op at
a time. Its cycles already pass a kept count to each other, so they gain
little. Callgrind, whole program:

| N | Before `Ir` | After `Ir` | Delta |
|---:|---:|---:|---:|
| 100 | 186,485,344 | 185,632,379 | -0.46% |
| 200 | 471,837,181 | 469,727,353 | -0.45% |

## What is left

Inclusive shares of the cart query at N=800 after the change:

- The drop of the context and its history: 42.73%. It frees the events that
  the query loaded.
- `commit_op`: 35.73%, mostly the decode of each recorded snapshot. A query
  needs only the last snapshot, but the replay decodes each one.

A cold live decision still counts the loaded history once, 20.74% of the cart
decision. The store reads each row, so it could keep the sizes at load. That
is the rest of idea 3.

## Not measured

- An entity whose ops run activities. Its query keeps the early count and
  gains only from the counting writer.
- The Postgres read of the history before a replay.

Host: 4 logical CPUs, valgrind-3.22.0, measured 2026-12-22.
