## Agent: fold the compensation registry and undo a live run with `tool_undo` (issue #3041)

Part of epic #2972, phase 3 ("compensation"). Record sections 5.4 and 7
of `docs/design/DESIGN-2972-3-compensation.md`.

**The registry.** A run that passed the patch
`agent_reversibility_compensation` folds a registry from its recorded
outcomes. Each outcome that holds an undo token adds one entry, with refs
only: the round, the position, the call id, the step and the unit. Each
recorded compensation status folds into its entry with
`kernel::fold_token`, so a settled token never compensates again. Replay
rebuilds the registry from history. The registry does not use `Saga`.

**The triggers.**

- A person sends `tool_undo:{round}:{position}:{call_id}` with an
  `UndoRequest` payload. The run reads the undo signal of each entry
  before each turn. The `undo` answer routes of #3045 deliver it. Until
  then an embedder sends it through the engine.
- The end of a probe (`task.probe`) and of a draw (`task.draw`)
  compensates each open token of the tree.
- A cancel alone compensates nothing.

**The pass (V22).** An undo covers the suffix from the newest entry back
to the named step. It runs newest first, one `agent_tool_compensate` for
each open token, and stops at the first status that is not a success.
The kernel adds `compensated`, `Pass`, `pass_step`, `pass_runs` and
`undo_allowed`. Only `Restored`, `AlreadyRestored`, `Fenced` and
`NotLanded` are a success. The undo needs the unit of the named step to
be open. After a pivot, or in a later unit, the workflow refuses the whole
undo with `Refused { code: "unit_committed" }`, and no inverse runs. A
token with no `valid_until` gives `Expired` and runs nothing. A failed
activity reads as `InDoubt`.

**The note.** After a live undo, the workflow appends a fixed-text user
message to the transcript before the next turn. It starts with
`reversibility::UNDO_NOTE_HEAD`, names each call that the undo reached
with its status, and names at most 16 calls one by one. It holds no
requester text, no tool text and no code that is not fixed.

While the class clamp holds (until #3052), an app tool with a token is a
pivot, so its undo gets `unit_committed`. The compensate reads the
forward call through the source reader of #3046. Until then a live undo
gives `undo_source_missing`, the token stays open, and the pass stops.

An evaluation stubs `agent_tool_compensate` with `undo_source_missing`.
A run that does not opt in records the same bytes and reads no undo
signal. No new `WorkflowEvent` variant, no new patch, no migration and no
SQL.

Tests: `tests/agent_reversibility.rs` module `live_undo`, starting with
`the_note_reaches_the_model_before_the_next_turn`;
`reversibility/registry_tests.rs` (the suffix, the stop at a failure,
`unit_committed` after a memory write, the probe end, the fork end and a
cancel); `reversibility/registry.rs`; the kernel `pass_tests`; and the V22
theorems in `formal/verus/src/agent_reversibility.rs`.
