# ADR 0021: An idle SQLite driver waits for its next deadline

## Status

Accepted.

## Context

- The SQLite driver task owns the only write handle on the Harvest file.
  Each write reaches it as a command, and a command wakes it at once.
- After an idle pass the driver slept one tick, 250 ms by default, and then
  drove every running run again. A due timer, a retry backoff or a schedule
  slot thus fired up to one tick late. An idle app with one timer an hour
  out still ran four full passes each second.
- `SqliteRuntime::next_wake_after` already reads the earliest due time of
  the file. A fleet tenant uses it to report when a closed tenant must open
  again.
- SQLite has no `LISTEN`/`NOTIFY`. An update hook and a commit hook fire
  only for changes on their own connection. `PRAGMA data_version` changes
  only for a commit of another connection.

## Decision

1. **The wait ends at the next deadline.** After a pass with no progress
   and no error, the driver reads `next_wake_after(pass_started)`. It
   sleeps until that time, until the next retention pass, or until the
   ceiling, whichever comes first. A command still wakes it at once.
2. **A ceiling bounds each wait.** The ceiling is 5 seconds, or the tick
   when the tick is longer. The sleep runs on the monotonic clock, and a
   deadline is wall-clock time. A jump of the wall clock thus delays a
   deadline by at most the ceiling.
3. **A failed pass waits one tick.** A pass that reports an error, or a
   failed read of the next deadline, waits one tick, as before. A broken
   run thus retries at the old rate and cannot spin the task.
4. **No hooks and no `data_version` watch.** The writer lock refuses a
   second writer, so no commit can come from another connection. Each
   write of this process arrives as a command. A hook or a watch would
   have nothing to detect.

## Consequences

[The measurements](../performance-sqlite-driver-idle.md) back each claim
below.

- A due item fires at its time, not up to one tick late. Under traffic, a
  timer of one second fired 99 ms late on average before, and 3 ms after.
- An idle driver runs one pass for each deadline, and at least one pass
  each ceiling. It no longer runs a pass on each tick. With 1,000 parked
  runs, the idle app uses 95% less CPU.
- `harvest.sqlite.tick_ms` now sets the retry wait of a failed pass and the
  interval of the tenant wake sweep. It no longer sets how late a due item
  of an open file fires.
- Each idle point sends one more read, `next_wake_after`. It reads the
  running runs through the state index, and the timers and the tasks of
  each run by key. It costs about 3% of an idle pass.
- A deadline that a pass cannot clear stays at or before `pass_started`.
  The read skips it, so it cannot make the driver spin. A run that fails
  holds such a deadline, and its failed pass waits one tick. A slot of a
  schedule that cannot fire is retried at the ceiling.
- If the single-writer contract ever admits a second writer, its commits
  reach the driver only at the ceiling. A cheap `PRAGMA data_version` check
  would then let the driver skip a pass that has nothing new.
