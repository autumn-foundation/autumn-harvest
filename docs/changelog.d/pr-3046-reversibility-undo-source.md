## Agent: read the source of an undo token through the sealed `UndoSource` (issue #3046)

Part of epic #2972, phase 3 ("compensation"). Record sections 4, 5.4 and
11 (question 12) of `docs/design/DESIGN-2972-3-compensation.md`.

**The reader.** `agent_tool_compensate` now reads the recorded forward
call of a token through `reversibility::UndoSource`. The trait is sealed:
only `postgres::Sources` and `sqlite::Sources` implement it, over their
refine reads. No query is new. Install one with the new
`AgentHarness::undo_source`. Without one, each compensation still gives
`Refused { code: "undo_source_missing" }`, and the token stays open.

**Erasure (R26).** The reader walks the parent chain from the run of the
call to the root. A tombstone in any run of the chain gives `Erased`,
before any payload is decoded. Erasure reaches only children on the same
shard, so the walk covers a child on another shard too.

**Statuses.**

- A ref outside the tree of the root gives `not_in_tree`.
- A missing run, or a history that retention deleted, gives `Expired`.
- A failed read gives `source_unreadable`, and the token stays open. A
  Postgres reader with the wrong codecs fails closed this way. A SQLite
  database in memory has no file, so it cannot serve undo.
- A ref with no recorded token gives the new code `no_token`.
- A ref that matches tokens of two runs gives the new code
  `call_ambiguous`. An inline delegate can repeat the step and call id of
  its parent.
- After an earlier start, a status that leaves the token open gives
  `InDoubt`. The earlier start may have run the inverse.

The read keeps the cancel grace of its attempt. The reader finds a token
in an `agent_tool_effect` result, and in an `agent_tool_reconcile` result
that the `IfPresent` rule kept.

`holds_tombstone` moved from the eval module to `reversibility`, so the
compensator and `eval::task_of` share one predicate.

No new `WorkflowEvent` variant, no patch, no migration and no SQL. A run
that does not opt in records the same bytes.

Tests: `reversibility/source_tests.rs`; `tests/agent_reversibility.rs`
module `undo_source`; `tests/agent_reversibility_postgres.rs`, starting
with `an_erased_postgres_source_gives_erased_with_no_decode`; and the
registry tests, which now read through `sqlite::Sources`.
