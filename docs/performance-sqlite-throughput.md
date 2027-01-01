# SQLite throughput: grouped syncs and overlapping bodies

**Outcome: two changes shipped.** A run syncs 43% less often when one drive
runs it alone, and 74% less often in a fleet pass. Bodies that wait on I/O
overlap, so their throughput grows with the number of slots.
[ADR 0027](adr/0027-sqlite-grouped-syncs-and-concurrent-bodies.md) has the
design and the durability argument.

| Shape, 3 activities per run, on a file | Measure | Before | After | Change |
|---|---|---:|---:|---:|
| `run_until_blocked` per run | `fsync` calls per run | 9.21 | 5.21 | −43% |
| `run_until_idle`, 1 slot | `fsync` calls per run | 9.24 | 5.24 | −43% |
| `run_until_idle`, 50 slots | `fsync` calls per run | 9.24 | 2.38 | −74% |
| `run_until_idle`, 50 slots | `pwrite64` calls per run | 168.0 | 168.5 | +0.3% |
| `run_until_blocked`, memory | instructions per run | 2,755,518 | 2,798,935 | +1.6% |
| `run_until_idle`, 50 slots, memory | instructions per run | 2,839,996 | 2,957,290 | +4.1% |

The syncs and the instructions are counts from `strace -c` and
`valgrind --tool=callgrind`, so they repeat. The cost per run is the
difference of two run counts, which cancels the setup.

The wall clock varies on a shared machine, so read it as context. The median
of three runs, on a disk that syncs in about 0.2 ms:

| Shape | Before | After |
|---|---:|---:|
| 400 runs, `run_until_blocked` | 419 runs/s | 501 runs/s |
| 400 runs, `run_until_idle`, 1 slot | 445 runs/s | 526 runs/s |
| 400 runs, `run_until_idle`, 50 slots | 445 runs/s | 646 runs/s |
| 200 runs with 5 ms bodies, 1 slot, then 50 slots | 45 runs/s | 486 runs/s |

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
    strace -f -c -e trace=fsync,fdatasync,pwrite64 "$BIN"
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
