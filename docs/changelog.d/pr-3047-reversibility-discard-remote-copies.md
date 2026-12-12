## Agent: expire and discard remote before-images on compensation and erasure (issue #3047)

Part of epic #2972, phase 3 ("compensation"). Record sections 5.4 and 6
of `docs/design/DESIGN-2972-3-compensation.md`. A `Remote` before-image
is a copy of payload data outside Harvest, so erasure must reach it.

**The undo window (#3033).** No other ticket built it, so this one does.
`DEFAULT_UNDO_WINDOW` (24 h), `MAX_UNDO_WINDOW` (720 h) and
`AgentHarness::undo_window` ship. The capture gives the tool
`ctx.undo_deadline`. The effect and the reconcile clamp each token to the
lower of the tool bound and their clock plus W, through the new kernel
function `undo_valid_until`. A window of zero keeps no token.

**Expiry.** The capture refuses a copy that expires after the deadline,
or has no expiry, as `capture_late_expiry`, and deletes it. A token whose
copy outlives its `valid_until` is dropped with the new
`Violation::LateExpiry`. A copy from a tool that cannot delete it caps the
class at `Residue`.

**Discard.** `Tool::discards_before_image` and
`Tool::discard_before_image` are new provided methods. The default
refuses. The harness deletes a copy under the context of the recorded
call when it refuses the capture, drops the token, or settles the token by
a compensation, on both backends. Each delete keeps the cancel grace, at
most `DISCARD_TIMEOUT` (30 s). An expired copy is skipped.

**Erasure hook.** The engine adds `erase::ErasureHook` and
`register_erasure_hook`. The three Postgres erase entry points run each
hook for each execution node, before the tombstone, inside the erase
transaction. The hook gets the connection and the execution id only. A
copy that a hook cannot delete is an `EraseFailure` of its node, and so
is a history or an activity that does not decode. A hook error, such as a
failed read, fails the whole erasure. `postgres::Discards` is the agent hook. It
reads the history through the erase connection and deletes each recorded
copy. Register it in each process that serves the erase route.

**Kernel and proof.** `undo_valid_until` and `remote_expiry_kept` are
mirrored in `formal/verus/src/agent_reversibility.rs` (V24). The clamp
never raises a tool bound, and the window bounds the life of each kept
copy.

No migration, no new query and no new `WorkflowEvent` variant. A run that
does not opt in records the same bytes. `harvest_events` gains no writer:
the hook reads before the erasure writes.

Tests: `reversibility/discard_tests.rs` and `kernel.rs` `window_tests`;
`tests/agent_reversibility.rs` mod `remote_copy`;
`tests/agent_reversibility_postgres.rs`
`a_postgres_erasure_discards_the_remote_image`; and
`tests/integration/erasure_hook_db_tests.rs` in the engine.
