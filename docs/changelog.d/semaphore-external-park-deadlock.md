## An external completion no longer deadlocks with the worker on Postgres (issue #3156 context)

A run that waits on an external activity and wakes for another reason, such
as a timer, persists its cycle again. That persist holds the execution row.
It then locked the external task row. A completion locks the task row first,
then the execution row. The two orders closed a cycle, and Postgres aborted
one side with `deadlock detected`. When it aborted the completion, the API
caller got the error. CI hit it in the conformance scenario
`external_beside_cancellable_timer`: 4 of 100 same-commit reruns failed on
`trunk-dev`, and 0 of 200 fail with this change.

The worker now reads the task row with no lock
(`worker::read_external_task_for_park`). Each writer of the task state locks
the execution row before it writes, so the read still sees the committed
state. A completion that commits later finds the task parked, and its own
wake moves it. SQLite is not affected: it has one writer and no row locks.

A workflow reset that races an external completion can still deadlock. The
lock-order table in `docs/architecture.md` lists it as known cycle row 21,
and issue #3156 tracks the fix.

Tests: `the_worker_park_read_never_waits_on_an_external_task_row` and
`the_worker_park_path_takes_no_external_task_row_lock` in
`tx_conflict_retry_tests`. Both fail when the locked read returns.

This change also ships in PR #3147, commit `0f7d506`. The two copies are
identical, so either merge order is clean.
