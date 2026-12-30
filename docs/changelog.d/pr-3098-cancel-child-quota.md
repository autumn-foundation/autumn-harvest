## A cancel ends a parent that waits for a child quota (issue #3098)

A child start over its quota rolls the decision cycle of its parent back, and
the parent tries again after a backoff. A cancel could wait there until the
quota freed.

- **SQLite.** The refused cycle never reached the cancel seal. A pending
  cancel now seals the run in place of the refused cycle. A child in a slot
  file that is out of reach does the same.
- **Postgres.** A cancel already ended a parked parent at once. But a cancel
  that a non-cancellable block had deferred could still wait. The refused
  cycle rolled back the close marker of the block, so the block looked open.
  The worker now counts the markers of the refused cycle too. This covers an
  awaited child, a detached child of a cycle that returns, and a detached
  child next to a local activity.
- **Both.** A child start in an open non-cancellable block still waits for its
  quota.
- **Replay.** `WorkflowReplayer` accepts a body that completes at a
  `WorkflowCancelled` seal and emits a command there, as it accepts one at a
  `WorkflowFailed` tail. No recorded event is left to compare.

The new function `cancellation_scope::open_non_cancellable_blocks_after` holds
the shared rule. No new `WorkflowEvent` variant and no migration.

Tests: `child_quota_cancel_db_tests.rs` on Postgres and `admission/quota.rs` on
SQLite. Each new history replays with `ReplaySucceeded`.
