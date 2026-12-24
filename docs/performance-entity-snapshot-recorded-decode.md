# Entity snapshot replay: the clone of each recorded snapshot

This page measures idea 4 of the
[entity snapshot replay profile](performance-entity-snapshot-replay.md#ideas-not-implemented).
A replayed entity op reads its recorded snapshot with
`HistoryMatcher::match_entity_snapshot`
(`crates/autumn-harvest/src/replay/side_effects.rs`). The matcher holds the
history behind the matcher lock, so it returns a deep copy of the recorded
`Value`. `record_snapshot` (`crates/autumn-harvest/src/entity.rs`) then
decodes that copy with `serde_json::from_value` and drops what is left of
it. The copy exists only to be decoded and freed.

Every number below is a deterministic instruction count
(`valgrind --tool=callgrind`) or a `dhat` allocation count. Wall-clock
timing is not admissible evidence on this shared-vCPU machine.

## Workload

[`benches/entity_snapshot_replay_profile.rs`](../crates/autumn-harvest/benches/entity_snapshot_replay_profile.rs)
replays a recorded entity history through `executor::run_workflow`. That is
the cold decision of a worker after a cache miss, an owner disk-cache hit or
a declined resident. The
[profile page](performance-entity-snapshot-replay.md#workload) describes the
`counter` and `cart` shapes. The cart state grows to 20 KB with 200 items.
This page uses the `interleaved` layout: one op per decision.

```bash
BIN=$(cargo bench -p autumn-harvest --features testing \
  --bench entity_snapshot_replay_profile --no-run --message-format=json 2>/dev/null \
  | jq -r 'select(.reason=="compiler-artifact" and .target.name=="entity_snapshot_replay_profile") | .executable')
export ENTITY_SNAPSHOT_REPLAY_PROFILE_LAYOUT=interleaved
for shape in cart counter; do
  for n in 200 800; do
    export ENTITY_SNAPSHOT_REPLAY_PROFILE_SHAPE=$shape ENTITY_SNAPSHOT_REPLAY_PROFILE_N=$n \
      ENTITY_SNAPSHOT_REPLAY_PROFILE_HISTORY=$shape-$n.json
    ENTITY_SNAPSHOT_REPLAY_PROFILE_MODE=record "$BIN"
    valgrind --tool=callgrind --branch-sim=no --cache-sim=no \
      --toggle-collect='entity_snapshot_replay_profile::replay' \
      --callgrind-out-file="cg.$shape.$n" "$BIN"
  done
  ENTITY_SNAPSHOT_REPLAY_PROFILE_N=800 ENTITY_SNAPSHOT_REPLAY_PROFILE_HISTORY=$shape-800.json \
    valgrind --tool=dhat --dhat-out-file="dhat.$shape" "$BIN"
done
callgrind_annotate --inclusive=yes cg.cart.800
```

The `--toggle-collect` run counts only the bench function `replay`. It
leaves out the file read, its decode and the history check. The `dhat` run
counts the whole program, the recording decode included.

## Baseline

Measured at `trunk-dev` `a85f396`.

| Shape | N | `replay` `Ir` |
|---|---:|---:|
| cart | 200 | 172,382,236 |
| cart | 800 | 1,175,133,343 |
| counter | 200 | 4,372,133 |
| counter | 800 | 16,443,618 |

The rows below are inclusive shares of `replay`. They nest, so they do not
sum.

| Function | cart 200 | cart 800 | counter 200 | counter 800 |
|---|---:|---:|---:|---:|
| `commit_op` | 48.85% | 49.66% | 16.59% | 17.61% |
| `record_snapshot` | 44.50% | 43.83% | 16.57% | 17.51% |
| `match_entity_snapshot` (the `Value` clone) | 24.42% | 24.70% | 6.19% | 6.51% |
| `from_value::<EntitySnapshot<S>>` | 15.96% | 16.16% | 8.75% | 9.27% |
| The drop of the context and its history | 21.65% | 21.63% | 20.76% | 16.39% |
| `loaded_history_bytes` | 17.54% | 17.38% | 33.12% | 35.16% |

At cart N=800 the clone is 290,233,023 `Ir`. All of it is
`Value::clone`: 292,713,190 `Ir` of `BTreeMap::clone_subtree` across both
call sites, with `String::clone` the largest part.

`dhat`, whole program, N=800:

| Shape | Total bytes | Total blocks | Peak bytes |
|---|---:|---:|---:|
| cart | 463,508,107 | 3,312,060 | 215,428,519 |
| counter | 9,384,899 | 45,786 | 5,397,411 |

## Hypothesis

`match_entity_snapshot` clones the recorded `Value` because it cannot lend
it out of the matcher lock. The decode can run inside the lock instead.
`EntitySnapshot<S>` deserializes from `&Value`, so the deep copy, its map
nodes and its drop go away. The decode from a reference copies each string
that the state keeps, which the owned decode moved. So the saving is the
map structure, the strings that the state does not keep, and the free of
the copy. It is bounded above by the clone, 24.70% of the cart replay.

## Change

`HistoryMatcher::read_entity_snapshot` takes a `read` closure and runs it
on the recorded value in place, inside the matcher lock. The public
`match_entity_snapshot` keeps its signature and calls it with
`Value::clone`. `EntitySnapshotMatch` gains a type parameter that defaults
to `Value`, so existing callers do not change.
`WorkflowContext::record_entity_snapshot` takes the same closure.
`record_snapshot` passes a decode of `EntitySnapshot<S>` from `&Value`.
An omitted snapshot reads as `None` and keeps the state, as before. A
snapshot that does not decode still records the same drift error. A
captured scope value is now moved into its command, not cloned.

The decode is user code that now runs under the matcher lock. A panic in
it would poison the lock, and the executor reclaims the history through
that lock after a handler panic. So `record_entity_snapshot` catches the
panic inside the lock and resumes it after the guard drops. The test
`a_panicking_snapshot_decode_does_not_poison_the_matcher` fails without
the catch. The catch moved the counters by under 0.05%.

## Result

Same harness, same machine, same session. The history files are the ones
the baseline read.

| Shape | N | Before `Ir` | After `Ir` | Delta |
|---|---:|---:|---:|---:|
| cart | 200 | 172,382,236 | 117,875,677 | -31.62% |
| cart | 800 | 1,175,133,343 | 795,834,240 | -32.28% |
| counter | 200 | 4,372,133 | 3,922,355 | -10.29% |
| counter | 800 | 16,443,618 | 14,653,731 | -10.89% |

At cart N=800, `commit_op` fell from 583,584,273 to 221,800,128 `Ir`
(-62.0%). The saving is larger than the clone. The owned decode also freed
the map nodes of the copy, and the allocator spent less in
`malloc_consolidate`.

`dhat`, whole program, N=800:

| Shape | Counter | Before | After | Delta |
|---|---|---:|---:|---:|
| cart | total bytes | 463,508,107 | 366,112,951 | -21.01% |
| cart | total blocks | 3,312,060 | 2,601,949 | -21.44% |
| counter | total bytes | 9,384,899 | 8,337,191 | -11.16% |
| counter | total blocks | 45,786 | 39,378 | -14.00% |

Peak heap did not move by more than 0.02%.

## What is left

Inclusive shares of the cart N=800 replay after the change:

- The drop of the context and its history: 31.95%. Inside it, the drop of a
  `BTreeMap<String, RegisteredCalendar>` costs 32,946,677 `Ir` of
  `dying_next` self cost, 4.14% of the replay. That map is not measured
  here yet.
- `loaded_history_bytes`: 25.66% (idea 3, count the loaded bytes at load).
  A replay no longer pays it. See
  [the replayed checkpoint decision](performance-entity-replayed-checkpoint.md).
- `commit_op`: 27.87%, now mostly the borrowed decode of the snapshot.
