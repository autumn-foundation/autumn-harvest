## Hot path — SQLite groups its syncs and overlaps its activity bodies

**Fewer syncs.** The commit of an activity result, of a fired timer and of
the first-cycle marker now shares the sync of a later commit. In a pass over
many runs, the decisions share one sync too. A barrier syncs before a body
runs, before the drive waits for a body, and before a drive call returns. So
a body never runs under an activity id that a power loss can drop, and a
caller never acts on a commit that a power loss can drop. A start, a signal,
each other command and the end of a run still sync alone. So does a decision
that another party can act on, such as a progress chunk or a child start. A
replicated file, a file under an ownership epoch and a file outside WAL mode
sync each commit, as before.

**Overlapping bodies.** `SqliteRuntime::set_max_concurrent_activities` sets
how many bodies one drive runs at once. A bare runtime keeps 1. **The plugin
now honors `WorkerConfig::max_concurrent_activities`, which is 50 by default.**
Before, it ignored the option on SQLite and ran the bodies one by one. Bodies
of different runs and of one fan-out now overlap while they await, as on
Postgres. Set the option to 1 to keep the old order, or declare
`max_concurrent = 1` with a `concurrency_key` on an activity that must not
overlap. A race, a worker session and a local activity stay serial.

**A failed sync stops the file.** A failed `fsync` over unsynced commits
closes the runtime to each later write, `is_fenced()` is true and the driver
stops. Open the file again. The new `has_unsynced_commits()` tells whether a
commit still waits for its sync.

**`ship_before_ack` no longer refuses a write that the replica holds.** A
write that waited for the replica also waited for each later commit of the
driver. So it could get `503` and `NotDurable` while another run made
progress. It now waits only for the commits up to its own.

Measured with runs of 3 activities: 5.2 syncs per run, not 9.2, and 2.3 in a
pass with 50 slots. 200 runs with 5 ms bodies go from 44 to 467 runs per
second. See `docs/performance-sqlite-throughput.md` and ADR 0027.

No new event. The SQLite schema gains the table `harvest_sync_barrier`, which
each open creates. Proof: `formal/tla/CommitSync.tla`. Tests:
`runtime::commit_sync_tests`, `concurrent_bodies` and
`the_driver_runs_as_many_bodies_as_the_worker_config_allows`.

**Sandbox fix in the same PR.** A dropped Firecracker launcher now unlocks its
lease. Before, a fork of another thread could hold the lock for a moment, so
a sweep saw the dead owner as live and left its cgroup for a later sweep.
