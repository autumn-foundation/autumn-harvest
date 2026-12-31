# Eager activity start

A decision that schedules an activity now starts it on the same worker. It
is on by default, on Postgres and on SQLite. No migration and no new event
come with it. See
[Eager activity start](../operations/eager-activity-start.md).

## What changes

- **The start order.** A plain activity can start before older rows that
  wait in the queue. A reserve of activity slots keeps the claim loops
  running. The queued rows still start in
  [claim order](../operations/claim-order.md).
- **An explicit priority.** It orders the rows of the queue. It does not
  hold back a row that starts with its decision.
- **`ActivityStarted`.** It commits with `ActivityScheduled` for such a row.
  A tool that reads the task queue sees no `PENDING` state for it. With
  decision boundaries on, the start comes before the `DecisionCommitted` of
  its decision, not after it.
- **Schedule-to-start.** The wait of such a row is near zero. So
  `harvest.queue.schedule_to_start` shows a lower p99. Alert on
  `harvest.queue.oldest_pending_age` too.
- **The claim metrics.** Fewer claims take an activity row.

## Who is affected

- A worker that needs a strict priority order between activities.
- A test or a tool that expects a `PENDING` activity row after a decision.
- A test that compares the exact order of events. A start needs a free slot,
  so a worker with few activity slots can write either order. Turn the
  setting off in such a test.
- Code that builds `WorkerConfig` or `WorkerRuntimeConfig` as a literal. Add
  `eager_activity_start: true`.

On Postgres, a worker with queue weights, fairness keys, priority ageing, an
adaptive limit, a cost hold, a dispatch channel, owner mode, a DR fence or a
payload store does not change.

## What to do

Nothing for most fleets. To keep the old order:

```rust
use autumn_harvest::builder::WorkerConfig;

let config = WorkerConfig::default().with_eager_activity_start(false);
assert!(!config.eager_activity_start);
```

## Rolling deploy

Old and new workers can share a database. An old worker reads the rows and
the history of a new one. A start that a new worker did not finish goes back
to the queue, and either worker can run the next attempt.

This release also fixes a replay defect of older workers. A run issues a new
command while one of its activities runs, as in
`join!(slow(), async { wait_for_signal().await; next().await })`. An older
worker then reports drift when the start event of that activity is already
in history. An eager start writes that event with the schedule, so an older
worker sees it more often. If your workflows have this shape, keep the start
off until each worker runs this release.
