## Engine: `ActivityContext::earlier_starts()` on Postgres (issue #3015)

Part of epic #2972, phase 2 ("the unknown outcome"), fault path P3 of
`docs/design/DESIGN-2972-2-unknown-outcome.md` (option O6). An agent tool
reads the count to refuse a second run of a plain write. `attempt() > 1`
is not enough for that: a dead-letter redrive puts a new row on the queue
at attempt 1 (hub correction K1).

New public API on `ActivityContext`:

- `earlier_starts() -> u32`: the earlier claims of this activity whose
  handler may have started. It is `max(attempt() - 1, n)`, where `n` is
  the count that the backend found. With no backend count it is
  `attempt() - 1`. It is `0` on a first claim and after a release of a
  claim that never started. A reclaim or a lease giveback after a start
  keeps `attempt`, so it counts. The count can be too high, never too low.
- `with_earlier_starts(n)`: sets the backend count. The engine calls it.
  A test calls it to stand in for a backend.

On Postgres, `n` counts the `ActivityStarted` events of the activity
before this claim. Only the full-history branch of the start transaction
counts them. That branch runs for a task row with no activity id, which is
the redrive row. It reads the history that the branch already loads, so no
query changes and no query is added. The lost-start reconcile read gives
the same count. Its history also holds the start of this claim, so it
leaves that one out. A row with an activity id gives `n = 0`, because
`attempt` already counts its earlier claims.

The SQLite backend keeps `attempt() - 1` until issue #3016 adds its
`reclaims` column.

Determinism: the count is activity-side. No workflow reads it, and no
event records it. There is no new `WorkflowEvent` variant, no migration
and no new SQL. `harvest-verify.model.toml` (version 2026.12.11) lists
`earlier_starts` as an activity-side non-sink.

Tests: `tests/integration/activity_earlier_starts_db_tests.rs` (new) runs a
real worker against Postgres. `earlier_starts_counts_the_starts_of_a_redriven_task`
quarantines a started claim at threshold 1, redrives it, and sees
attempt 1 with one earlier start. Other cases cover a first claim (0), an
unstarted release (0), an orphan reclaim (at least 1), a lease giveback
(at least 1) and the lost-start reconcile read. Unit tests cover the getter
floor and the start count.
