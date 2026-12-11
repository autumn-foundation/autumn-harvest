## SQLite entity state projection (issue #2259)

The SQLite backend now keeps `harvest_entity_state`, the newest state snapshot
of each entity key, as the Postgres engine does. An `AFTER INSERT` trigger on
`harvest_events` writes the row in the transaction that appends a
`SideEffectRecorded` event of kind `EntityState`. A row of the same run moves
forward by `seq`. A row of another run moves when the new event has a larger
`rowid`. Retention deletes the row with its run.

`SqliteRuntime::entity_state` and `SqliteReader::entity_state` read it. A key
with no snapshot since the upgrade has no row, and the caller reads the
history. A reader of a file that no runtime of this version opened finds no
row.

Why: littleguy read the state of its assistant by a walk of the events of a
long run, newest first, with `json_extract` on each event. On a Sprite that
read took 0.3 s to 1.5 s. A read of the projection takes one row.

No new `WorkflowEvent` variant. No change to `harvest_events`. The schema step
is idempotent, so an older file gains the table and the trigger at its next
open.

Tests: `tests/integration/entity_state_projection.rs` (newest snapshot,
continue-as-new, delete and retention, an older file, only snapshot events,
commit atomicity and forward-only moves) and the plan check
`entity_state::tests::the_read_seeks_by_key`.
