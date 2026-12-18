# Entity cold cycle bytes on the SQLite runtime

A keyed entity on `SqliteRuntime` gets one op at a time. Each drive runs a
resident cycle, then a cold cycle. The cold cycle counts the bytes of the
whole history again. This page measures that count and the change that
removes it.

This page follows idea 3 of
[`performance-entity-history-bytes.md`](performance-entity-history-bytes.md).
Baseline at `trunk-dev` `3806a5e`. The [change](#change) below passes the
count of a declined resident to the cold cycle: -34.23% `Ir` at N=400.

## Workload

[`benches/entity_decision_profile.rs`](../crates/autumn-harvest-sqlite/benches/entity_decision_profile.rs),
unchanged. It runs an `Entity::<Counter>::run` loop on an in-memory
`SqliteRuntime` and sends `ENTITY_DECISION_PROFILE_N` ops, one
`signal_with_start` and one `run_until_blocked` each.

Each drive runs two cycles:

1. The resident future resumes with the op signal. It handles the op live.
   Its matcher kept the byte count of the history from the last cycle, so
   it counts only the new events.
2. A lone signal wait declines with `ResumeDeclined::NoResolution`. The
   driver then builds a new matcher over the same history. That matcher
   has no count, so `checkpoint_due` serializes every event again.

So the cold cycle costs O(N) per op and O(N²) per run.

```bash
BIN=$(cargo bench -p autumn-harvest-sqlite --bench entity_decision_profile \
  --no-run --message-format=json | jq -r 'select(.executable != null) | .executable')
for n in 100 200 400; do
  ENTITY_DECISION_PROFILE_N=$n valgrind --tool=callgrind --branch-sim=no \
    --cache-sim=no --callgrind-out-file=cg.$n "$BIN"
done
callgrind_annotate --inclusive=yes cg.400
ENTITY_DECISION_PROFILE_N=200 valgrind --tool=dhat --num-callers=30 \
  --dhat-out-file=dhat.200 "$BIN"
```

## Profile

Total `Ir`, callgrind, whole program:

| N | Total `Ir` | `WorkflowContext::loaded_history_bytes` | Share |
|---:|---:|---:|---:|
| 100 | 286,508,454 | 71,644,822 | 25.01% |
| 200 | 900,868,836 | 286,429,004 | 31.79% |
| 400 | 3,167,808,862 | 1,147,580,809 | 36.23% |

`loaded_history_bytes` grows 4.00x, then 4.01x, for each doubling of N.
It is the largest quadratic term left.

Inclusive rows at N=400:

| Function | Inclusive `Ir` | Share |
|---|---:|---:|
| `Entity::run_loop` | 2,832,015,707 | 89.40% |
| `entity::checkpoint_due` | 1,221,434,269 | 38.56% |
| `WorkflowContext::loaded_history_bytes` | 1,147,580,809 | 36.23% |
| `entity::record_snapshot` | 626,079,076 | 19.76% |
| `HistoryMatcher::match_entity_snapshot` | 254,844,857 | 8.04% |
| `Published::of` | 149,694,540 | 4.73% |
| `sqlite3_step` | 147,130,068 | 4.64% |

Top self entries at N=400:

| Self entry | `Ir` | Share |
|---|---:|---:|
| `format_escaped_str_contents` | 544,394,757 | 17.19% |
| `_int_free` | 292,535,522 | 9.23% |
| `malloc` | 210,707,252 | 6.65% |
| `memcpy` | 158,058,265 | 4.99% |
| `free` | 133,182,904 | 4.20% |
| `_int_malloc` | 132,916,106 | 4.20% |
| `Value::serialize` (recursive) | 102,689,622 | 3.24% |
| `BTreeMap` `IntoIter::dying_next` | 87,170,458 | 2.75% |
| `String::clone` | 79,636,611 | 2.51% |
| `format_escaped_str` | 66,628,633 | 2.10% |

Dhat at N=200: 251,849,019 bytes in 1,352,227 blocks in total.
`loaded_history_bytes` allocates 47,746,688 bytes in 140,316 blocks of
them, 18.96% of the bytes.

## Hypothesis

The parked matcher of the resident cycle holds the byte count of the
first events of the history. Its count is from the last cycle, so it
covers all but the last few events. The cold matcher reads the same
history. If the driver passes that count to the cold matcher, the cold
cycle counts only the events after it. `loaded_history_bytes` should then
fall from O(N) to O(1) per op.

## Change

`ResidentWorkflow::counted_prefix` reads the kept count of the parked
matcher before a resume. It returns the count only when the matcher gave
back exactly `delta_start` events, the same check that a resume makes.
On a decline, the driver passes the count to the cold cycle.
`WorkflowContext::lend_history_counted` lends the history and seeds the
new matcher with it. Then `loaded_bytes` counts only the events after it.

Both drivers do this: `SqliteRuntime::drive_loaded_cycle`, through the new
`counted` argument of `run_workflow_lending_history_keep`, and the Postgres
worker in `worker/workflow_task.rs`. A decline with
`HistoryNotReturned` reloads the history, so it passes no count.

The seeded count is the count that a successful resume would use. The
first `delta_start` events are the events that the resident gave back,
and a lent matcher never changes an event. So each count equals a fresh
count of the same events, and each checkpoint decision is the same. The
matcher refuses a seed when it owns its events or holds fewer events than
the count. Four unit tests check these cases, and one resident test checks
the decline path end to end.

Same harness, same session, callgrind whole program:

| N | Before `Ir` | After `Ir` | Delta |
|---:|---:|---:|---:|
| 100 | 286,508,454 | 216,277,153 | -24.51% |
| 200 | 900,868,836 | 607,213,461 | -32.60% |
| 400 | 3,167,808,862 | 2,083,313,442 | -34.23% |

`loaded_history_bytes` at N=400 fell from 1,147,580,809 to 5,945,851 `Ir`
(-99.48%). It now grows 2.0x per doubling of N, so it is linear.

Dhat at N=200:

| Counter | Before | After | Delta |
|---|---:|---:|---:|
| Total bytes | 251,849,019 | 204,597,015 | -18.76% |
| Total blocks | 1,352,227 | 1,213,307 | -10.27% |
| `loaded_history_bytes` bytes | 47,746,688 | 480,256 | -98.99% |
| `loaded_history_bytes` blocks | 140,316 | 1,396 | -99.01% |

## What is left

The total still grows 2.81x, then 3.43x, per doubling, because the cold
cycle replays the whole run. Inclusive rows at N=400 after the change:

| Function | Inclusive `Ir` | Share |
|---|---:|---:|
| `Entity::run_loop` | 1,747,276,750 | 83.87% |
| `entity::record_snapshot` | 655,394,311 | 31.46% |
| `HistoryMatcher::match_entity_snapshot` | 273,747,642 | 13.14% |
| `EntityMessage::<Add>` deserialize | 206,395,348 | 9.91% |
| `WorkflowContext::begin_signal_wait` | 156,471,112 | 7.51% |
| `Published::of` | 153,178,400 | 7.35% |
| `sqlite3_step` | 147,059,527 | 7.06% |

The replay of each snapshot and each op signal is the quadratic term now.
Idea 4 of the earlier page, to skip the cold cycle after a live op, removes
it. That changes the resident protocol, so it needs a design decision.
