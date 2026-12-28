# A parent that joins many child runs on SQLite

`run_until_blocked` drives a parent and each child run that it waits on. The
parent runs one decision cycle after each child ends. That cycle parks on
each child that is still open, so it emits their start commands again.

Baseline at `trunk-dev` `278b5dc`.

## Workload

[`benches/composition_drive_profile.rs`](../crates/autumn-harvest-sqlite/benches/composition_drive_profile.rs),
shape `children`. One order run starts one child run per line item, `N` in
all, and joins them. Each child runs one activity. One `run_until_blocked`
call drives the whole tree on an in-memory `SqliteRuntime`.

```bash
BIN=$(cargo bench -p autumn-harvest-sqlite --bench composition_drive_profile \
  --no-run --message-format=json | jq -r 'select(.executable != null) | .executable')
for n in 100 200 400 800; do
  COMPOSITION_PROFILE_SHAPE=children COMPOSITION_PROFILE_N=$n \
    valgrind --tool=callgrind --callgrind-out-file=cg.$n "$BIN"
done
callgrind_annotate --inclusive=yes cg.800
COMPOSITION_PROFILE_SHAPE=children COMPOSITION_PROFILE_N=400 \
  valgrind --tool=dhat --num-callers=40 --dhat-out-file=dhat.400 "$BIN"
```

The totals move by about 0.1% between runs, because the maps of the engine
use a random hash seed.

## Profile

Callgrind, whole program:

| N | `Ir` | Growth |
|---:|---:|---:|
| 100 | 629,558,518 | |
| 200 | 1,854,404,055 | 2.95x |
| 400 | 6,432,910,892 | 3.47x |
| 800 | 25,311,762,334 | 3.93x |

Dhat, whole program: 790,560,908 bytes in 1,947,907 blocks at N=200, and
1,922,209,068 bytes in 7,153,112 blocks at N=400.

Inclusive share of the `Ir`:

| Cost | N=200 | N=400 | N=800 |
|---|---:|---:|---:|
| Replay of the parent body | 43.93% | 50.21% | 51.62% |
| ↳ `order`, which builds the input of each child | 19.79% | 22.62% | 22.87% |
| Settle of the suspended cycle (`drive_suspension`) | 33.07% | 33.05% | 36.47% |
| ↳ `apply_commands` | 17.95% | 18.73% | 22.25% |
| ↳↳ `composition::start_child` | 7.42% | 8.33% | 12.38% |
| ↳ `classify_block` | 8.14% | 10.30% | 12.15% |

`store::execution_state` is one `SELECT` of a run state. It is 17.21% at
N=800, from two callers: `apply_commands` and `classify_block`.

The top self entries at N=800 are `_int_malloc` (9.14%), `_int_free` (7.02%),
`start_child` (4.77%, and 7.18% with its inlined compare loop), `malloc`
(4.59%) and `memcpy` (3.19%).

## Hypothesis

A parent cycle that parks on `K` open children writes nothing for them. It
still does this work:

- `start_child` looks for the recorded start of each child from the first
  event of the history. That is O(K²) per cycle, and O(N³) for the run.
- `apply_commands` reads the state of the parent after each of the `K`
  commands. A command that wrote nothing cannot have sealed the parent.
- `classify_block` reads the state of all `K` children. It then returns the
  first one that the drive did not find blocked.

The commands arrive in the order of their recorded starts. A lookup that
goes on from the last start reads the history once per cycle. One state read
serves a row of commands that write nothing. A lazy search stops at the first
child that it can return. At N=800 that removes up to 34% of the `Ir`.
