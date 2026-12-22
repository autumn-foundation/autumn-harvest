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
