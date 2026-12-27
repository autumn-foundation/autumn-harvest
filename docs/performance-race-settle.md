# The settle scan of a signal or child race with a deadline

`wait_for_signal_timeout` and `spawn_child_workflow_timeout` race a result
against a durable timer. A replay settles each recorded race again. Each
settle reads the history from the race to its end, so a replay of R races
costs O(R²). A run whose decisions replay cold then costs O(R³).

The replay matcher is core code. Both backends run it.

Baseline at `trunk-dev` `f8bb79f`.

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
