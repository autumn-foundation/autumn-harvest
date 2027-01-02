# SQLite throughput: grouped syncs and overlapping bodies

**Outcome: two changes shipped.** A run syncs 43% less often when one drive
runs it alone, and 75% less often in a fleet pass. Bodies that wait on I/O
overlap, so their throughput grows with the number of slots.
[ADR 0027](adr/0027-sqlite-grouped-syncs-and-concurrent-bodies.md) has the
design and the durability argument.

| Shape, 3 activities per run, on a file | Measure | Before | After | Change |
|---|---|---:|---:|---:|
| `run_until_blocked` per run | `fsync` calls per run | 9.21 | 5.24 | −43% |
| `run_until_idle`, 1 slot | `fsync` calls per run | 9.24 | 5.24 | −43% |
| `run_until_idle`, 50 slots | `fsync` calls per run | 9.24 | 2.30 | −75% |
| `run_until_idle`, 50 slots | `pwrite64` calls per run | 167.9 | 168.7 | +0.5% |
| `run_until_blocked`, memory | instructions per run | 2,827,870 | 2,879,790 | +1.8% |
| `run_until_idle`, 50 slots, memory | instructions per run | 2,913,528 | 3,062,587 | +5.1% |

The syncs and the instructions are counts from `strace -c` and
`valgrind --tool=callgrind`, so they repeat. The cost per run is the
difference of two run counts, which cancels the setup.

A tracer that slows the run adds syncs in the pass with 50 slots. No commit
stays unsynced for more than 20 ms, so a slower pass needs more barriers.
Plain `strace` makes that run 10 times as slow and then counts 3.0. Use
`--seccomp-bpf`, and trace only the syncs.

The wall clock varies on a shared machine, so read it as context. The median
of three runs, on a disk that syncs in about 0.2 ms:

| Shape | Before | After |
|---|---:|---:|
| 400 runs, `run_until_blocked` | 425 runs/s | 451 runs/s |
| 400 runs, `run_until_idle`, 1 slot | 439 runs/s | 474 runs/s |
| 400 runs, `run_until_idle`, 50 slots | 415 runs/s | 652 runs/s |

Bodies that wait 5 ms each, 200 runs. One slot is the serial order that each
drive had before:

| Slots | Runs per second |
|---|---:|
| 1 | 44 |
| 50 | 467 |

A slower disk gains more from fewer syncs. A network disk often syncs in
1 ms or more, and the syncs then dominate the run.

An in-memory database gains nothing from the first change and pays the small
instruction cost above.

## Where the syncs went

One run of 3 activities made 9 syncs: the start, the first-cycle marker, 3
decisions, 3 results and the end. Checkpoints add about 0.2.

- The marker and the results now share the sync of the next decision. That
  leaves the start, 3 decisions and the end.
- In a pass with slots, the decisions of up to 50 runs share one sync. That
  leaves the start and the end of each run, and a few syncs per pass.

The start and the end stay, because an API caller relies on both.

`CommitSync::relax` and `RelaxedSync::restore_level` change the sync level
around each relaxed commit. They compile two `PRAGMA` statements each time,
which is most of the added instructions. `CommitSync::barrier` writes one row,
and a sequential run never needs it.

## Where the time of a body went

`run_until_idle` awaited each body before it looked at the next run. The pass
now decides runs until each slot has a run with a ready task, then it runs
those bodies together. One fan-out uses several slots in the same way.
`ready_lanes` counts the ready tasks of a decided run, so that a run takes no
more slots than it can use.

## Reproduce

```sh
cargo bench -p autumn-harvest-sqlite --bench runtime_throughput_profile --no-run
# Use the path that cargo prints.
BIN=target/release/deps/runtime_throughput_profile-<hash>

# Syncs per run in a fleet pass: the difference of two run counts.
for runs in 100 200; do
  SQLITE_THROUGHPUT_WORKFLOWS=$runs SQLITE_THROUGHPUT_DB=/var/tmp/bench \
  SQLITE_THROUGHPUT_MODE=idle SQLITE_THROUGHPUT_SLOTS=50 \
    strace -f --seccomp-bpf -c -e trace=fsync,fdatasync "$BIN"
done

# Bodies that wait 5 ms.
SQLITE_THROUGHPUT_BODY_US=5000 SQLITE_THROUGHPUT_DB=/var/tmp/bench \
SQLITE_THROUGHPUT_MODE=idle SQLITE_THROUGHPUT_SLOTS=50 "$BIN"
```

## What is left

- Each start syncs alone. Queued starts could share a sync.
- A run on a file makes about 168 `pwrite64` calls. Each commit writes each
  page that it changed, so fewer and larger transactions would cut them.
- A pass ends with its longest body. A new command waits for it.

## See also

- [`performance-sqlite-hot-path.md`](performance-sqlite-hot-path.md): the
  statements, the warm history and the eager start.
- [`performance-sqlite-driver-idle.md`](performance-sqlite-driver-idle.md):
  the wait of an idle driver.
