# Entity history bytes on the SQLite runtime

A keyed entity on `SqliteRuntime` gets one op at a time. Each op is one
drive of `run_until_blocked`. This page measures that workload end to end
and finds where it spends its instructions.

Baseline at `trunk-dev` `cf5afbc`. The [change](#change) below keeps the
byte count of a lent history in the matcher: -26.33% `Ir` at N=400.

## Workload

[`benches/entity_decision_profile.rs`](../crates/autumn-harvest-sqlite/benches/entity_decision_profile.rs)
runs an `Entity::<Counter>::run` loop on an in-memory `SqliteRuntime`. It
sends `ENTITY_DECISION_PROFILE_N` ops. Each op is one `signal_with_start`,
then one `run_until_blocked`. The state is a running total and the last 8
notes of about 60 bytes, so each snapshot stays near 600 bytes. The run
takes no checkpoint at these sizes, so its history grows by about three
events per op.

Each drive runs two cycles:

1. The resident future resumes with the op signal. It handles the op live
   and appends the snapshot and the checkpoint decision.
2. The next cycle sees only the events that cycle 1 wrote. A resident
   future does not resume a lone signal wait (`ResumeDeclined::NoResolution`),
   so this cycle replays the whole run cold, then parks on the next op.

The harness asserts that the handler ran `n(n+3)/2` times, which is this
pattern. It also asserts the projected total.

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

| N | Total `Ir` | `HistoryMatcher::loaded_bytes` | Share |
|---:|---:|---:|---:|
| 100 | 356,359,775 | 141,564,024 | 39.73% |
| 200 | 1,181,181,372 | 570,777,335 | 48.32% |
| 400 | 4,301,573,978 | 2,285,345,235 | 53.13% |

The total grows 3.31x, then 3.64x, for each doubling of N, so the run is
quadratic. `loaded_bytes` grows 4.03x, then 4.00x. It is the quadratic
term.

Inclusive rows at N=400:

| Function | Calls | Inclusive `Ir` | Share |
|---|---:|---:|---:|
| `Entity::run_loop` | | 3,965,892,705 | 92.20% |
| `entity::checkpoint_due` | 80,600 | 2,359,361,953 | 54.85% |
| `WorkflowContext::loaded_history_bytes` | 800 | 2,285,469,235 | 53.13% |
| `entity::record_snapshot` | | 622,882,087 | 14.48% |
| `HistoryMatcher::match_entity_snapshot` | | 252,662,162 | 5.87% |

Top self entries at N=400:

| Self entry | `Ir` | Share |
|---|---:|---:|
| `format_escaped_str_contents` | 1,081,767,781 | 25.15% |
| `_int_free` | 321,145,126 | 7.47% |
| `memcpy` | 234,584,778 | 5.45% |
| `malloc` | 221,516,162 | 5.15% |
| `Value::serialize` (recursive) | 187,937,113 | 4.37% |
| `_int_malloc` | 187,920,925 | 4.37% |
| `free` | 139,908,448 | 3.25% |
| `BTreeMap` `IntoIter::dying_next` | 87,170,458 | 2.03% |
| `String::clone` | 79,636,611 | 1.85% |
| `SerializeMap::serialize_entry` | 71,025,612 | 1.65% |

Dhat at N=200: 299,024,055 bytes in 1,490,746 blocks in total.
`loaded_bytes` allocates 94,936,192 bytes in 278,835 blocks of them,
31.75% of the bytes.

## Findings

`checkpoint_due` asks for the loaded history bytes once per cycle. The run
keeps the answer for one event count, so it asks again after each new
event. `loaded_bytes` serializes every loaded event to a `Vec` to count its
bytes. With two cycles per op, the run serializes its whole history twice
per op. Over N ops that is O(N²) events.

The cycle 1 matcher is the parked matcher of the last cold cycle. That
cycle already counted every event before the new op. Only the new events
need a count.

## Change

`HistoryMatcher::loaded_bytes` keeps `(count, bytes)` of a lent history
in `lent_prefix_bytes`. The next call counts only the events after
`count`. A lent matcher keeps each event whole, so the count of its first
events stays true. The parked matcher keeps it across `reclaim_events` and
`restore_events`, because the driver must lend back the same events. So
the resident cycle counts only the events of the new op.

An owned matcher moves a matched activity output out of its event, so it
keeps no count and counts all its events on each call, as before. A view
cut and a failed reclaim drop the count. Each count equals a fresh count
of the same events, so each checkpoint decision is the same. Four unit
tests in `replay/tests.rs` check these cases.

Same harness, same session, callgrind whole program:

| N | Before `Ir` | After `Ir` | Delta |
|---:|---:|---:|---:|
| 100 | 356,359,775 | 286,386,522 | -19.64% |
| 200 | 1,181,181,372 | 894,001,882 | -24.31% |
| 400 | 4,301,573,978 | 3,168,776,961 | -26.33% |

`loaded_history_bytes` at N=400 fell from 2,285,469,235 to 1,149,188,951
`Ir` (-49.72%). It is still 36.27% of the total, because the cold cycle
counts the whole history once per op.

Dhat at N=200:

| Counter | Before | After | Delta |
|---|---:|---:|---:|
| Total bytes | 299,024,055 | 251,849,023 | -15.78% |
| Total blocks | 1,490,746 | 1,352,227 | -9.29% |
| `loaded_history_bytes` bytes | 94,936,192 | 47,746,688 | -49.71% |
| `loaded_history_bytes` blocks | 278,835 | 140,316 | -49.68% |

## Ideas, not implemented

1. **Keep the byte count of the lent prefix in the matcher.** Done: see
   [Change](#change).
2. **Count with a writer that stores nothing.** The `Vec` growth, its
   `realloc` copies and its free go away. The escape scan stays.
3. **Count the cold cycle from the parked count.** The cold cycle builds a
   new matcher over the same history, so it counts every event again.
   That is the 36.27% that remains at N=400. The driver could pass the
   count of the parked matcher to the new one.
4. **Skip the cold cycle after a live op.** Cycle 2 replays the run only to
   confirm the signal wait, so it is O(N) per op. Not measured apart.
   That changes the resident protocol, so it needs a design decision.
