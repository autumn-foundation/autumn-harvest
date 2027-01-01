# ADR 0027: The SQLite drive groups its syncs and overlaps its bodies

## Status

Accepted.

## Context

- One activity of a sequential run cost two synced commits: the decision and
  the result. A run of `k` activities made `2k + 3` of them, counted from its
  start. On most disks the syncs are the largest part of a short run.
- A fleet pass synced each decision alone, although the decisions of many
  runs came one after the other.
- One file ran one activity body at a time. So a body that waits 200 ms on an
  HTTP call held each other run of the file for 200 ms. Postgres runs up to
  `WorkerConfig::max_concurrent_activities` bodies in one worker, and the
  plugin ignored that option on SQLite.
- [ADR 0019](0019-sqlite-drive-path.md) kept the sync of a result, and left
  a group of commits with one sync to its own decision. This is that
  decision.

## Decision

1. **A result shares the sync of a later commit.** The commit of a successful
   result, of a fired timer and of the first-cycle marker runs at
   `synchronous = NORMAL`.
2. **The decisions of a pass share a sync.** With more than one activity
   slot, a pass decides several runs before it runs their bodies. Each
   decision but the last one runs at `NORMAL`. A decision that another party
   can act on stays at `FULL`. Examples are a progress chunk, a child start
   and the cancel of another run.
3. **A barrier comes before each effect.** The drive syncs at these points:
   - before a body runs, if a decision is not synced
   - before the drive waits for a body
   - before a public drive call returns, with a result or with an error
   - when the caller drops a drive that runs bodies
   - 20 ms after the oldest unsynced commit, or after one body that blocks
     its thread for longer
4. **Each other commit stays at `FULL`.** That is a start, the end of a run,
   a signal, each other command, a retry and a failure.
5. **Bodies overlap.** `SqliteRuntime::set_max_concurrent_activities(n)` sets
   the cap. A bare runtime keeps 1. The plugin sets
   `WorkerConfig::max_concurrent_activities`, which is 50 by default. The cap
   is for each file.

The rule is in the module `commit_sync`, the lanes are in `worker::lanes`, and
the split of a cycle is in `runtime::drains`.

## Why each part is safe

**The order of the WAL.** The WAL is one sequence. A sync makes each earlier
commit durable, and a power loss drops only the newest commits. So a durable
commit never depends on a lost one. A crash of the process alone loses
nothing, because the commits are in the page cache.

**A lost result.** The body runs again, as after a crash between a body and
its commit. Activity bodies are at-least-once, and `ctx.idempotency_key()`
is the same in both runs. The window grows from the time of one commit to at
most 20 ms, or one body if that is longer.

**A decision that is not synced.** An activity id is random. If a power loss
dropped the decision after the body ran, the next decision would schedule
another id. The body would then run under another idempotency key, and the
provider would charge twice. So no body starts before its decision is
durable.

**A failed sync.** The kernel can report a failed `fsync` once and drop the
pages. The next `fsync` then reports success. With each commit synced, the
failed commit rolls back and nothing else is at risk. With a group, the
earlier commits are at risk, and no later sync helps. So a failed sync over
an unsynced commit closes the runtime. Its commit hook refuses each later
write, `is_fenced()` is true, and the plugin driver stops. Postgres panics on
the same error for the same reason.

No call site has to report the failure. The one conversion of a `SQLite` error
counts the failed writes and syncs of the process, and the commit hook
compares the count. A claim commit counts as unsynced here, although no
barrier covers it. The sync can drop its pages too, and each later commit
would then follow a hole in the WAL. The count names no file. So a failure on one file can also
close another file of the process that had an unsynced commit then.

After such a failure the page cache can still hold commits that the disk does
not. So each open of a grouped file first runs a checkpoint. It writes the
pages again, into the database file, and syncs them. A reader with an old
snapshot can keep a part of the WAL out of that checkpoint.

A barrier can also fail because another writer holds the file, or because the
disk is full. Nothing is lost then. The commits stay unsynced, the bodies go
on, and the drain tries again after 1 s.

**The barrier is a write.** An empty transaction at `FULL` syncs nothing. So
the barrier changes the one row of `harvest_sync_barrier`. Any `FULL` commit
that wrote a page is a barrier too, so most barriers write nothing.

**The checkpoint.** The default hook of SQLite drops the error of a
checkpoint, and a checkpoint can be the first to see a failed sync. So a
grouped file has its own hook with the same threshold.

**Overlapping bodies.** One task runs each body, each claim and each commit.
The connection is lent for one synchronous step at a time. So two bodies
never share a transaction, and the file keeps one writer. No other cycle and
no command of a run starts while its bodies run, as before.

**Timeouts.** The bodies share a thread with the claims and the commits of
the drain. A body that blocks it holds the others, which can have their
answer already. So does a commit that waits for another writer. The
start-to-close and the heartbeat budget of a body do not count that time.

**A full concurrency key.** A wide fan-out on one key leaves most lanes with
no task. One lane of each run waits for the key, and the others sleep. So the
end of a body costs one look for each run, not one scan for each lane.

These files sync each commit, as before: a replicated file, a file under an
ownership epoch, and a file that is not in WAL mode. Another host can read
them from a copy.

## What changes for a user

- Bodies of different runs, and bodies of one fan-out, overlap in an app that
  uses the plugin. Set `max_concurrent_activities = 1` to keep the old order.
  An activity that must not overlap declares
  `max_concurrent = 1, concurrency_key = ".."`, as on Postgres.
- Results land in the order in which the bodies end.
- A crash of the process can leave as many started bodies as the cap allows.
  Each one runs again.
- A budget check reads the cost of the calls that ended. So calls that
  overlap can pass a budget together, as on Postgres.
- A body that blocks its thread still blocks each other body.
- A reader in another process can see the progress of a live run before it is
  durable, for 20 ms or for one blocking body. It never sees the end of a run
  early.

## What stays serial

- The branches of an open activity race, because only the winner may run.
- The members of a worker session.
- The attempts of a local activity. They run inside a decision. The pass
  first runs the bodies of the runs that decided earlier.
- The `_as_of` drives, so a simulation stays deterministic.

## Consequences

- A run of 3 activities makes 5.2 syncs, not 9.2. In a pass with 50 slots it
  makes 2.4. See
  [the throughput page](../performance-sqlite-throughput.md).
- 200 runs with 5 ms bodies end 10 times as fast.
- A start and each other command still sync alone. A group of queued commands
  could share one sync too. The reply of each one would have to wait for it.
- A pass still holds the writer until its bodies end. So a command waits for
  the longest body of the pass.
- A new kind of commit in the drive is synced by default. Relax it only with
  an argument here and a test in `commit_sync_tests`.

## Alternatives

- **`synchronous = NORMAL` for the whole file.** It is faster, and a power
  loss then drops a run that an API call reported as complete.
- **Sync the result, and relax the decision.** It saves as many syncs in a
  sequential run. It breaks the rule on the activity id.
- **A body on its own Tokio task.** It would use more cores. A body would
  then lose the task locals of the driver, and a dropped drive would leave it
  running with no owner.
- **Many writers on one file.** SQLite has one write lock for a file. Slot
  files already split the runs over files
  ([ADR 0026](0026-sqlite-shards-on-the-fleet.md)).

## Proof

- `formal/tla/CommitSync.tla` checks that each body has a durable decision,
  and that each returned commit is durable. Its counter-examples remove the
  body barrier, the exit barrier, the stop after a failed sync and the
  checkpoint of the open.
- `runtime::commit_sync_tests` copies the file at each sync. The copy is what
  a power loss keeps. The tests open it at each body, at each return, on an
  error and while the drive waits.
- `concurrent_bodies` in the integration tests uses a rendezvous of bodies.
  A serial drive cannot pass it.
