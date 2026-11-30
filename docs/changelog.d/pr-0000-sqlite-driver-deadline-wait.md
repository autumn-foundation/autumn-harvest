## SQLite — an idle driver waits for its next deadline, not the tick

**Performance and latency** (implemented): the SQLite driver task of `autumn-harvest-plugin` no longer polls on a fixed tick. [ADR 0021](../adr/0021-sqlite-driver-deadline-wait.md) has the decision.

- **A due item fires at its time.** After an idle pass, the driver reads `SqliteRuntime::next_wake_after(pass_started)`. It sleeps until that deadline, until the next retention pass, or until the ceiling, whichever comes first. A command still wakes it at once. A due timer, retry backoff, run backoff, run deadline or schedule slot thus fires at its time, not up to one tick (250 ms by default) late.
- **An idle driver runs no pass between deadlines.** It used to run a full `poll_once` pass on each tick, four each second by default, even with no work due for hours.
- **A ceiling bounds each wait.** The ceiling is 5 seconds, or the tick when the tick is longer. The sleep runs on the monotonic clock, so a jump of the wall clock delays a deadline by at most the ceiling.
- **A failed pass waits one tick.** A broken run thus retries at the old rate and cannot spin the task. A healthy deadline that comes sooner still ends the wait.
- **No update hook and no `PRAGMA data_version` watch.** The writer lock refuses a second writer, and each write of this process is a driver command. A hook or a watch would have nothing to detect.
- **`harvest.sqlite.tick_ms` changes meaning.** It now sets the wait after a failed pass and the interval of the tenant wake sweep. It no longer bounds how late a due item of an open file fires.

**Measurements.** [`docs/performance-sqlite-driver-idle.md`](../performance-sqlite-driver-idle.md) has the method and each number. The new harness `crates/autumn-harvest-plugin/benches/sqlite_driver_idle_profile.rs` ran on the base commit and on the change.

- An idle pass costs about 151,000 instructions for each parked run (callgrind). With 1,000 parked runs, the idle driver went from 604 million to 31 million instructions each second, and the idle app from 86.9 to 4.7 ms of CPU each second (−95%).
- Under traffic, a durable timer of one second fired 99.2 ms late on average (p90 197 ms, max 250 ms) before, and 3.3 ms (p90 4 ms, max 5 ms) after.
- One `next_wake_after` read costs about 3% of an idle pass.

**Invariant notes.** No new `WorkflowEvent` variant, no migration and no new query. `next_wake_after` already has its Ledger profile.

**Tests.** `an_idle_driver_wakes_at_the_next_deadline_not_the_tick` runs a 1-second durable timer under a 60-second tick and expects it to finish within 10 seconds. It failed before the change. Unit tests cover the clean wait, the failed wait and `until_ms` at its extremes. A property test checks that each wait stays within the ceiling, the deadline and, after a failure, the tick.
