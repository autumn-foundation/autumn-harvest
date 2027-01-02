# Eager activity start

A decision that schedules an activity writes the row as claimed and
started. The same worker runs the body right after the commit. There is no
claim, no notification and no start transaction for that row. It is on by
default, on Postgres and on SQLite.

Without it, a plain activity takes three transactions before its body runs:
the decision, the claim and the start. The worker that decides nearly always
takes the row back. So most of that work moves a row from a worker to
itself.

The history does not change its shape. `ActivityScheduled` and
`ActivityStarted` are the same events, in the same order for each activity.
They now commit together. A replay reads them as before.

[`DESIGN-eager-activity-start.md`](../design/DESIGN-eager-activity-start.md)
holds the argument for each rule.

## Which rows start with their decision

An eager start skips the claim, so it skips each gate of the claim. A row
that needs a gate goes to the queue as before:

- a concurrency key, a rate limit or a fairness key;
- a worker session, or a `requires` list of capabilities;
- a circuit breaker;
- a WASM guest;
- a run that is pinned to another build;
- a queue that the worker does not serve;
- a start-to-close or a heartbeat timeout under one second, or less than one
  second to the schedule-to-close deadline;
- a paused queue or a paused activity type.

A queue pause stays exact. After `pause_queue` returns, no decision starts a
row of that queue. An activity-type pause has no lock, on a claim or here. A
decision that already commits when the pause returns can still start up to 8
rows of that type. Their next attempts are held.

On Postgres, a decision starts at most 8 rows, all on one queue. That is the
queue of its first activity on a served queue. The other rows of the same
decision go to the queue in the same commit.

On Postgres, a decision starts rows only when it has nothing but activity
schedules, markers and side effects. Any other command sends all its rows to
the queue. Examples are a timer, a child, a mutex, a search attribute, an
update result, a progress chunk, the current details and a durable log line.
A wait for an activity that still runs is one too.

Three more rules on Postgres:

- An external signal, cancel or await is an exception. The worker writes it
  first, with the other commands of this list in the same decision. The
  activities that remain can then start.
- An activity of a worker session sends all rows of its decision to the
  queue. So does an activity with a dynamic rate-limit key.
- A decision with no activity on a queue that the worker serves starts
  nothing.

A decision that these rules send to the queue counts no outcome. SQLite has
none of these rules, and it counts each row.

On SQLite, a decision starts one row at most, and only the row that the next
claim would take. The claim order does
not change there.

## The claim order

An eager row does not wait behind the rows of the queue. This is the one
behavior change. A permit reserve bounds it on Postgres:

- An eager start always leaves one activity slot free for each database
  that the worker claims from.
- While the last claim shows a backlog, it leaves a quarter of the slots
  free.

So the claim loops always have a slot, and the queued rows still start in
[claim order](claim-order.md). With `max_concurrent_activities = 1`, no row
starts with its decision.

An explicit priority orders the queue only. A worker that needs a strict
order turns the setting off.

## Workers that never start a row eagerly

On Postgres, the setting has no effect on a worker with one of these. The
first three need one ordered claim for each row. The last three need statements of their
own in the transaction of the decision.

- queue weights, fairness keys or priority ageing;
- an adaptive limit or a cost hold;
- a dispatch channel;
- owner mode;
- a DR generation fence;
- a payload store (`HarvestBuilder::payload_store`).

On SQLite, a cost hold sends a row to the queue only while it holds. A
payload store does not matter there.

## What happens on a fault

| Fault | Result |
|---|---|
| The decision rolls back | There is no row. The next decision starts again. |
| The reply of the `COMMIT` is lost | The worker gives the row back. If the commit took effect, the queue runs attempt 2. |
| The hand-off to the body takes longer than its bound | The worker does not run the body. It gives the row back, and the queue runs attempt 2. |
| The worker crashes | Orphan reclaim takes the row, as for each started row. |
| The worker lost its claim of the run | The decision rolls back, and it starts no row. |
| The row closes during a slow hand-off | The body does not run, and the row stays closed. |
| Shutdown begins | The body runs in the drain, as each running body does. |

The table is for Postgres. On SQLite, a crash or a dropped drive before the
body puts the row back with no attempt spent. The next claim records a second
`ActivityStarted` for the same attempt, and `ctx.earlier_starts()` counts it.
The queue form does the same after a start.

The hand-off bound is one second. It is less in two cases:

- a quarter of the shortest attempt timeout, or of the time to the
  schedule-to-close deadline;
- on a worker with a heartbeat interval under one second, half of the time
  in which no peer can see the worker as stale.

After a hand-off of 50 ms or more, the worker reads the claim again before
the body. A cancel, a terminate or a run deadline that closed the row then
stops the body.

A row that is given back used one attempt, and its body did not run. The next
attempt always runs, with any `max_attempts`. A later failure then has one
retry less, as after a worker crash.

## Turn it off

```rust
use autumn_harvest::builder::WorkerConfig;

let config = WorkerConfig::default().with_eager_activity_start(false);
assert!(!config.eager_activity_start);
```

- The switch belongs to each worker. Workers with and without it can share a
  shard, and no migration is needed.
- `GET /admin/config` reports the value as `eager_activity_start`.
- `WorkerRuntimeConfig` has the same field. A struct literal of
  `WorkerConfig` or `WorkerRuntimeConfig` needs
  `eager_activity_start: true`.
- SQLite: see [`sqlite-backend.md`](../sqlite-backend.md).
- The `e2e_bench` binary reads `HARVEST_BENCH_EAGER`. Unset keeps it off, as
  the published numbers were taken. `1` or `on` turns it on.

## Observe it

`harvest.activity.eager_start` counts each row of a decision that could
start rows. The label `outcome` is `started`, or the reason why the row went
to the queue:

| `outcome` | Meaning |
|---|---|
| `started` | The row started with its decision. |
| `no_capacity` | No activity slot was free above the reserve, or the decision had more than 8 rows. |
| `held` | The queue or the activity type is paused, or the run is past its deadline. On SQLite, also an active cost hold. |
| `concurrency_key`, `rate_limit`, `fairness_key`, `session`, `capabilities`, `circuit_breaker`, `sandboxed` | The row needs that gate of the claim. |
| `other_build`, `not_registered` | This worker cannot run the row. |
| `other_queue` | This worker does not serve the queue. On Postgres, also a row on another queue than the first row of the decision. |
| `short_timeout` | An attempt timeout is under one second, or the schedule-to-close deadline is that close. |

On Postgres, a high `no_capacity` share means that the activity slots are
full. Add workers or raise `max_concurrent_activities`. On SQLite, a decision
starts one row at most. So each other row of a fan-out counts as
`no_capacity`, which is normal. The claim starts those rows at once, up to
`max_concurrent_activities`.

The built-in scrape endpoint renders the counter as
`harvest_activity_eager_start_total`.

`harvest.queue.schedule_to_start` counts an eager row too, with a wait near
zero. So its p99 can stay low while a few queued rows wait. Read it with
`harvest.queue.oldest_pending_age`, which sees queued rows only.

## Evidence

- [`performance-eager-activity-start.md`](../performance-eager-activity-start.md)
  measures both arms of one binary.
- `eager_activity_start_db_tests.rs` tests the start, each hold, a slow, a
  failed and a cut `COMMIT`, a late hand-off, a lost claim and a shutdown.
- `formal/tla/ActivityClaim.tla` checks the claim protocol with a row that
  is born started. `formal/verus/src/eager_start.rs` proves the permit
  reserve. See [`testing/formal-methods.md`](../testing/formal-methods.md).

## See also

- [`claim-order.md`](claim-order.md): the order of the queued rows.
- [`claim-batch.md`](claim-batch.md): one claim takes up to 8 rows.
