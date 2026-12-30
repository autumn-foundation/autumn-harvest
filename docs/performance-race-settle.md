# The settle scan of a signal or child race with a deadline

`wait_for_signal_timeout` and `spawn_child_workflow_timeout` race a result
against a durable timer. A replay settles each recorded race again. Each
settle reads the history from the race to its end, so a replay of R races
costs O(R²). A run whose decisions replay cold then costs O(R³).

The replay matcher is core code. Both backends run it.

Baseline at `trunk-dev` `f8bb79f`. The [change](#change) below looks up the
events by id: -50.91% `Ir` for the inbox at `N`=400.

## Workload

[`benches/composition_drive_profile.rs`](../crates/autumn-harvest-sqlite/benches/composition_drive_profile.rs)
is new. It drives runs that wait on signals, deadlines and child runs, on an
in-memory `SqliteRuntime`. `COMPOSITION_PROFILE_SHAPE` selects:

- `signals_timeout`: an inbox. The run waits for an order with a one-hour
  deadline, charges it, and repeats `N` times. Each signal wins.
- `deadlines`: a poller. The run waits for a `stop` signal with a one-hour
  deadline, charges one order, and repeats `N` times. Each deadline wins.
- `children_timeout`: the run starts one child with a one-hour deadline and
  repeats `N` times. Each child wins.
- `signals`, `children` and `children_fleet` have no deadline. They are the
  controls.

Each order has the ~230-byte payload of `runtime_drive_profile.rs`.

```bash
BIN=$(cargo bench -p autumn-harvest-sqlite --bench composition_drive_profile \
  --no-run --message-format=json | jq -r 'select(.executable != null) | .executable')
for s in signals_timeout deadlines children_timeout; do
  for n in 100 200 400; do
    export COMPOSITION_PROFILE_SHAPE=$s COMPOSITION_PROFILE_N=$n
    valgrind --tool=callgrind --callgrind-out-file=cg.$s.$n "$BIN"
  done
done
callgrind_annotate --inclusive=yes cg.signals_timeout.400
```

The totals move by about 0.1% between runs, because the maps of the engine
use a random hash seed.

## Profile

Total `Ir`, callgrind, whole program:

| Shape | N=100 | N=200 | N=400 | N=400 / N=200 |
|---|---:|---:|---:|---:|
| `signals_timeout` | 639,149,501 | 2,590,744,414 | 13,183,972,182 | 5.09x |
| `deadlines` | 526,775,645 | 1,840,777,551 | 7,636,827,077 | 4.15x |
| `children_timeout` | 535,652,893 | 1,814,482,891 | 7,558,006,834 | 4.17x |
| `signals` (control) | | 243,896,194 | 457,055,255 | 1.87x |

At N=400 the inbox costs 28.8 times as much with a deadline as without one.
A run that waits on a race does not resume in memory, so each decision
replays it cold.

The scans to the end of the history, inclusive, at N=400:

| Shape | Scan | Share of `Ir` |
|---|---|---:|
| `signals_timeout` | `settle_race_signal_won` looks for a late fire of the deadline | 41.69% |
| `signals_timeout` | `history_contains_timer_started` looks for the start of the deadline | 10.47% |
| `deadlines` | `match_signal_or_timer` looks for a late signal of the same name | 21.12% |
| `children_timeout` | `settle_race_child_won` looks for a late fire of the deadline | 31.29% |

The first row is the top self entry of the whole program: 41.48%. The next
self entries of `signals_timeout` are `history_contains_timer_started`
(7.42%), `_int_free` (5.97%), `malloc` (3.92%) and `memcmp` (3.47%).

## Hypothesis

Each scan asks one question about one id: the next unconsumed fire of a
timer, the start of a timer, or the next unclaimed signal of a name. In the
usual run the answer is "none", so the scan reads the whole tail. An index
of timer and signal positions answers each question with one map lookup. One
build reads the history once per replay. The settle of R races then costs
O(R), not O(R²), and up to 52% of the `Ir` of `signals_timeout` goes away.

## Change

`replay/race_index.rs` holds one position index per kind of event: timer
starts, timer fires and signals. Each one turns on after its walks have read
as many events as the history holds, so a replay with one race builds
nothing. A kind that no race asks for costs nothing. The start of a timer
that the last race matched needs no lookup.

The signal and the child race share the fire lookup. Each lookup gives the
event that the walk gave, so the consumed events, the commands and the
results do not change. A property test compares the index with the walk. The
skip list is the one that `formal/verus/src/scan_skip.rs` proves.

Same harness, same session, callgrind whole program:

| Shape | N | Before `Ir` | After `Ir` | Delta |
|---|---:|---:|---:|---:|
| `signals_timeout` | 100 | 639,149,501 | 536,998,430 | -15.98% |
| `signals_timeout` | 200 | 2,590,744,414 | 1,774,455,040 | -31.51% |
| `signals_timeout` | 400 | 13,183,972,182 | 6,472,535,594 | -50.91% |
| `children_timeout` | 100 | 535,652,893 | 502,198,269 | -6.25% |
| `children_timeout` | 200 | 1,814,482,891 | 1,528,418,054 | -15.77% |
| `children_timeout` | 400 | 7,558,006,834 | 5,261,688,676 | -30.38% |
| `deadlines` | 100 | 526,775,645 | 513,557,832 | -2.51% |
| `deadlines` | 200 | 1,840,777,551 | 1,694,850,186 | -7.93% |
| `deadlines` | 400 | 7,636,827,077 | 6,200,805,519 | -18.80% |
| `signals`, cold (control) | 400 | 2,901,709,802 | 2,904,974,556 | +0.11% |
| `children` (control) | 200 | 1,608,481,921 | 1,609,581,675 | +0.07% |

At N=400 the fire lookup is now 1.30% of `signals_timeout`, and the signal
lookup is 1.42% of `deadlines`. `replay_steps_grow_near_linearly_for_every_shape`
counts the steps of one replay. Without the index, a doubling of N from 256
to 512 took 3.98 times the steps. The test now holds it under 2.5 times.

Dhat, whole program, N=200:

| Shape | Bytes before | Bytes after | Delta | Blocks before | Blocks after | Delta |
|---|---:|---:|---:|---:|---:|---:|
| `signals_timeout` | 402,672,371 | 402,845,503 | +0.04% | 3,058,291 | 3,058,892 | +0.02% |
| `children_timeout` | 349,682,261 | 350,195,073 | +0.15% | 2,370,752 | 2,371,561 | +0.03% |
| `deadlines` | 336,695,882 | 336,870,082 | +0.05% | 2,969,895 | 2,970,497 | +0.02% |

`ConsumedView::contains` has an `#[inline]` hint. The new caller made the
compiler emit a call in every scan: +0.8% `Ir` for the cold `signals` run.
The hint takes that back.

## Tried and dropped

One index for all three kinds, with a map entry per timer, cost 6.7% of
`deadlines` at N=400. It added 1.9% `Ir` at N=100 and 4.8% heap bytes at
N=200. One index per kind has neither cost.

## What is left

- A run that waits on a race never resumes in memory, so each decision
  replays cold. That keeps these runs quadratic, and costs most of what is
  left. A resident resume of a race needs a design decision.
- Each cold replay tears down the deadline of every past race again.
  `queue::delete_pending_timer` is 15.95% of `signals_timeout` at N=400
  after the change, one SQL `DELETE` per past race per decision.
  [`performance-race-timer-teardown.md`](performance-race-timer-teardown.md)
  takes this cost away.
- `run_until_blocked` drives a parent once for each child that ends. The
  `children` shape at N=400 costs 5,929,832,067 `Ir`, and the same tree under
  `run_until_idle` costs 654,836,755. The first is quadratic in the number of
  children.
