# Design: eager activity start

## Problem

A decision that schedules an activity writes a `PENDING` row and commits. A
worker then claims the row in a second transaction. It records
`ActivityStarted` in a third one. Only then does the body run.

On Postgres, a plain step costs about one claim, one start transaction and
one queue wait. In a run of sequential activities, the same worker nearly
always takes the row back. So most of this work moves a row from a worker to
itself. On SQLite, the claim and the start are about a quarter of the run.

## Decision

The transaction of the decision writes the activity row as claimed and
started by the deciding worker:

- the row is `RUNNING`, with `attempt = 1`, this worker and a start time;
- `ActivityStarted` goes into the same event insert, after
  `ActivityScheduled`.

The worker runs the body right after the commit. There is no claim, no
notification and no start transaction.

The setting is `WorkerConfig::with_eager_activity_start`. It is on by
default. SQLite has the same switch on its runtime.

## Which rows start eagerly

An eager start skips the claim. So it skips every gate of the claim. The
rule is simple: a row that needs a gate goes to the queue.
`autumn_harvest::eager_start` holds that rule for both backends.

`StartNeeds` names the gates of one row: a concurrency key, a rate limit, a
fairness key, a session, required capabilities, a circuit breaker, a WASM
guest and another build. A row on a queue that the worker does not serve
goes to the queue too. So does a row with an attempt timeout under one
second, or with less than one second to its total deadline.

### Postgres

The switch is also off for a worker with queue weights, fairness keys,
priority ageing, an adaptive limit, a cost hold or a dispatch channel. Those
need ordered claims. It is off in owner mode, under a DR fence and with a
payload store.

The decision must be a plain activity suspension. It can hold activity
schedules, markers and side effects only. Each other command has a statement
of its own, and the locks of the queue gate must not wait behind it. So such
a decision uses the old path. So does a fork, and a run with a pending
cancel. A decision with an external signal, cancel or await writes those
commands first. Its remaining activities can then start.

A decision starts at most 8 rows, and it reads the gate of one queue only.
The other rows of the decision go to the queue in the same transaction.

### SQLite

One file runs one body at a time. So a decision starts at most one row. The
cycle transaction reads the next ready task with the statement of the claim,
as its last write. It starts that task only when this cycle scheduled it. So
a new task never passes an older ready task, and holds, served queues and
builds apply as they do in a claim.

A fork, a decision of another process and a run that the cycle seals start
nothing. There is no permit reserve and no hand-off bound, because the drain
of the same drive runs the body next.

A crash or a dropped drive before the body leaves a `RUNNING` row. The next
open or the next drive puts it back, as it does after a claim. A reclaim on
SQLite spends no attempt. So the next claim keeps the attempt number, records
a second `ActivityStarted`, and counts one earlier start.

## The permit reserve

An eager row starts ahead of the rows that wait in the queue. That can break
the claim order. A permit reserve bounds it.

An eager start takes a permit only while more than one free permit for each
claim target stays free. While the last claim shows a backlog, a quarter of
the permits stays free. A claim of workflow tasks only does not change that
flag, because it could see no activity row. So the claim loops keep a permit
that no run of decisions takes. Each queued row then starts in queue order,
at the rate of the reserved permits or better.

A lock excludes the other decisions between the read of the free permits and
the take. It does not exclude the claim loops. So one decision can use a
permit of the reserve when a loop takes permits in that short time. The loop
then waits for the next free one.

The worker takes the permits before the write, and never waits for one in an
open transaction.

## The queue pause stays exact

`pause_queue` promises that no claim commits after it returns. A claim keeps
that promise with a shared advisory lock and a later pause read. The eager
decision uses the same two statements. They go out with the `BEGIN`, after
the lock of the execution row. The lock form is `try`, so it never waits.
When the lock fails, or the queue or the activity type is paused, every row
goes to the queue.

## The start event in history

The next decision of a run can come while its activity runs, for example
after a signal. History then holds the start event of that activity. Before
this change, a claim wrote that event later, so the next decision seldom
saw it. The replay left it at the cursor, and a new command met it there and
diverged. The scan of an open activity now consumes its start and heartbeat
events, as the scan of a settled one does. Two like events had the same
defect, and got the same rule: a failed attempt of a local activity, and an
extended deadline of an external one.

## Ownership of an eager row

An eager row has an owner from its first version. Three cases need care.

**A stale decision.** A worker can lose its claim of the workflow row and
still commit, because the park matched the row by id only. Its activity rows
were `PENDING` before, so a live peer took them. As `RUNNING` rows they
belong to a stale worker. So the park of an eager decision also matches the
worker, the attempt and the crash strikes. No match rolls the decision back.

**An unknown commit.** The connection can break after `COMMIT` went out. The
row is then `RUNNING` under a live worker, and no body runs. Orphan reclaim
skips it, because the worker lives. So the worker settles it:

1. It locks the execution row. That waits for the lost transaction to end.
2. It gives the row back with a write that matches the id, the worker, the
   attempt and the start time.

The write changes nothing when the commit failed. When it succeeded, the row
goes back to `PENDING` with `attempt = 1`, and the next claim runs attempt
2. That is the result of a worker crash after the start, so no new case
reaches the workflow. The settle repeats until it succeeds. It holds no
permit. A row whose hand-off took too long is given back in the same way.

**A slow hand-off.** Today the start transaction checks the claim again. An
eager row skips that check. So the worker measures the time from the write
of the row to the start of the body. Past a bound the worker gives the row
back and runs nothing. A peer takes the row from a live worker only after a
timeout, a passed deadline or a stale heartbeat. The bound is shorter than
each of them:

- it is one second at most;
- it is a quarter of the shortest attempt timeout, and of the time to the
  total deadline;
- it is half of the time in which no peer can see the worker as stale. The
  last heartbeat can be one interval old at the write.

A cancel, a terminate and a run deadline close the row at any time. So after
50 ms the worker reads the claim before the body, and a closed row runs
nothing. A usual hand-off takes a few milliseconds and pays no round trip. In
those milliseconds the close races the body, as it does after a start
transaction.

At shutdown a started row runs under the drain. It is never given back as
unstarted, because that would restore `attempt` and record a second start
for one attempt.

## The quiet leader wake

Each finished decision wakes the leader claim loop. The wake finds the row
that the decision wrote. When every row of the decision started eagerly,
there is nothing to claim. So the decision skips that wake. It keeps the
wake for a freed permit, and for a run that an inline external operation made
due again.

## Rejected

- **Write `PENDING`, then claim by id in the same transaction.** It keeps
  the start transaction, and a keyed `UPDATE` costs as much as a row of a
  batch claim. It saves almost nothing when Postgres is the limit.
- **Claimed but not started.** It keeps the start transaction. It measured
  1.09x where the full form measured 1.36x.
- **Eager workflow wake.** The end of an activity could claim the workflow
  row in the same way. It added 2 to 3 percent. The stop rule was 5.
- **A probe of the backlog in the decision.** Rows that nobody can claim,
  such as rows at a concurrency cap, would turn the eager start off.
