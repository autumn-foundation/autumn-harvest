## Agent: effect keys, the phase 3 `Tool` methods and the undo wire types (issue #3035)

Part of epic #2972, phase 3 ("compensation"). Record sections 5.1, 5.3,
5.4, 6, 7 and 9 of `docs/design/DESIGN-2972-3-compensation.md`.

**Effect keys (K6).**

- `reversibility::kernel::{KeyPurpose, purpose_byte, key_preimage}` are
  new. The preimage is `"AH" || 0x01 || purpose || u64be(len run_id) ||
  run_id || u32be(step) || u64be(len call_id) || call_id`.
- `reversibility::effect_key(purpose, run_id, step, call_id)` hashes it
  with SHA-256. A key is `ah1f-`, `ah1u-` or `ah1x-` plus 64 hex digits,
  69 characters (`EFFECT_KEY_LEN`).
- `ToolContext::effect_key()` and `ToolContext::compensation_key()` are
  new. They read only the run id, the step and the call id, so they stay
  the same across the workspace re-run and the authorization re-run.
- `("r", 2, "3:c")` and `("r:2", 3, "c")` join alike with `:`, and their
  keys differ. A forward key never equals an undo key.
- The memory store and the swarm board keep their legacy keys in v1
  (record section 5.2).

**The phase 3 `Tool` methods.** Each has a safe default, so no app tool
breaks:

- `compensates()` and `captures()` default to `false`.
- `classify(input, ctx)` returns the static bound `reversibility()` with
  the basis `Declared`.
- `execute_effect(input, ctx)` wraps `execute` and returns `Executed` with
  no token and no echo.
- `compensate(token, ctx)` returns `CompensationStatus::Unsupported`.

`ToolContext.precondition` and `ToolContext.undo_deadline` (#3033) are new.
`ToolContext::new` sets `None`, and no activity sets them yet.

**The undo wire types.** Phase 3 fills the opaque `Classified` and
`UndoToken` of phase 2 in place (#3011). Both keep their path, derive no
`Hash` or `Default`, and stay `Send` and `Sync`.

- `Precondition`, `BeforeImage`, `BeforeImageRef`, `Inverse`, `Fence`,
  `CompensationStatus` and `UndoIntent` are new. Each decodes an unknown
  kind to its catch-all `Unknown`.
- `UndoToken` is a struct with the version `v`. Each later field takes a
  serde default. A token of an unknown `v` decodes, and `is_supported()`
  reads false.
- `UndoToken::with_valid_until` only lowers the bound (#3033).
  `BeforeImage::remote` and `BeforeImageRef::remote` take an expiry, so a
  tool cannot leave it out. A decoded `Remote` with no expiry still decodes.
- `TargetRef` holds at most 512 bytes. A longer decoded ref reads as
  invalid, never as a decode error.
- `Executed` is the result of `execute_effect`. It has no serde.
- `Reconciled::with_undo` sets the token of a `Landed` result.

**Fields on existing types.** Each takes `serde(default,
skip_serializing_if)`, so old JSON decodes and an unset field writes no
byte:

- `ToolCallRequest.precondition` and `ToolCallRequest.undo_intent`;
- `ToolOutcome.undo: Option<Box<UndoToken>>`.

`fit_recorded` in the harness keeps an outcome with a token under the
result cap. A token larger than one result share is dropped at once. A
cap with no room drops the token before the class. A dropped token fails
closed: the call has no undo, and the run goes on.

**The undo signals.** `undo_signal(round, position, call_id)` builds
`tool_undo:{round}:{position}:{call_id}`. `undo_authorization_signal(call_ref,
wait)` builds `undo_authorization:{call_ref}:{wait}`. `UNDO_REQUEST_TREE` is
`undo_request:tree`. Each sits under its reserved prefix. Their payloads
are `UndoRequest { requested_by }` and `TreeUndoRequest { calls:
Vec<CallRef>, requested_by }`, refs only.

**Verus.** V17 is proved in `formal/verus/src/agent_reversibility.rs`:
`key_preimage` is injective over `(purpose, run_id, step, call_id)`, and a
forward preimage never equals an undo preimage. The copies of
`purpose_byte`, `push_u64`, `push_u32`, `push_bytes` and `key_preimage`
mirror the kernel.

No new `WorkflowEvent` variant, no migration, no SQL and no patch id.
Nothing sets the new fields yet, so no recorded byte changes.

Tests: kernel `two_tuples_that_join_alike_give_different_preimages`;
`key.rs` `a_naive_join_collides_and_the_key_does_not`, `the_key_is_stable`
and two property tests; `undo.rs` `each_catch_all_decodes`,
`a_token_of_an_unknown_version_decodes_and_is_not_supported`,
`the_valid_until_only_goes_down` and `old_json_decodes_and_keeps_its_bytes`;
`undo_signal.rs` `each_undo_name_builder_returns_a_reserved_name`; `tool.rs`
`the_phase_3_methods_default_to_no_undo` and
`the_keys_of_a_call_are_stable_across_re_runs`; `harness.rs`
`an_outcome_with_an_undo_fits_the_result_cap`.
