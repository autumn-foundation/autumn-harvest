## Agent: compensate memory edits and swarm claims under their legacy keys (issue #3051)

Part of epic #2972, phase 3 ("compensation"). Record sections 5.2 and 5.5
of `docs/design/DESIGN-2972-3-compensation.md`.

**Memory.** The memory store tool returns an undo token from the
`agent_tool_effect` activity. A tracked edit stamps its legacy
`EditKey` on the entry that it writes, in the new field
`MemoryBlock::writers`. The undo of an `add` removes only that entry. An
`add` of text that is already there returns `Inverse::Discard`, and its
undo is `AlreadyRestored`. The undo of a `replace` or a `remove` restores
the old text with its flow labels and its place. After a clear it gives
`Conflict`, so it never brings back erased text. The store applies each
undo once for its undo key.

**Store API.** `MemoryStore` gains `compensates`, `apply_tracked` and
`undo_edit`, each with a safe default. The in-memory, SQLite and Postgres
stores implement them. `MemoryBlock` gains a public field, so a struct
literal of it outside the crate breaks. Use `MemoryBlock::new`.

**Swarm.** `swarm_claim` compensates by a release at its claimed epoch, as
the member of the forward session. A claim of an item that the member
already held returns `Inverse::Discard`, so its undo keeps the older
claim.

**Harness.** `agent_tool_compensate` no longer refuses a workspace tool
that compensates. Its token covers its target outside the workspace, and
the registry undoes its files by a head move.

A re-run matches its write by the legacy key. A re-run that cannot tell
what the first run changed keeps no token. The class clamp still holds,
so both tools stay P or R in a unit until it lifts. No `WorkflowEvent`
variant, no migration and no SQL are new. A run with no opt-in runs the
plain call and writes the same bytes.
