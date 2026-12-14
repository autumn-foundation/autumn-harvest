## Agent: bind an imported MCP inverse only to a proved target (issue #3063)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Record
sections 4 (R28) and 5.1 of `docs/design/DESIGN-2972-4-mcp.md`.

**The proof.** A target from `$.args` proves nothing about the prior
state: a forward `add_member` can succeed for a user who was already a
member. So the adapter of an imported tool admits an inverse only with one
of two proofs, given by `Entry::proof`.

- `Proof::Classify`: the new `EntryConfig::classify` read names a read
  tool, its pinned digest, its params from `$.args` and `$.key`, and the
  `present` pointer of its answer. The adapter runs it in
  `agent_tool_effect`, before the send. A target that already holds the
  effect makes the forward a no-op. It mints an `Inverse::Discard` token,
  whose undo is `AlreadyRestored`, so the call lands under its bound. A
  read that fails and a read of another shape refuse the forward before
  the send, as `NoEffect`. A re-run refuses it as a refused re-run.
  A classify read on an entry with a readback proof decides the token
  too, so a no-op never mints an inverse.
- `Proof::Readback`: the new `InverseConfig::readback` read finds the
  effect of the forward key. At compensation, each `$.result` target binds
  only when the read gives the same value at the same pointer. A read that
  fails or finds nothing gives `Unsupported`. A read that names another
  target gives `Unsupported` and demotes the pair with the new
  `UndoFault::Unconfirmed`.

**The class.** With no proof the forward gates as `Irreversible`,
`compensates()` is false and an undo is `Unsupported`. A proved entry is
`Residue` at best. A `$.result` target is unconfirmed at the decision, so a
readback proof raises the scope to `Write` and the table asks for the
forward at any scope. `granted` now takes the `Proof` of the entry.

**The token.** `McpTool::execute_effect` mints an `Inverse::Mcp` token only
for a call that carries its recorded entry digest, so only a run where
phase 3 acts mints one. The token names that digest, the inverse tool and
the bound arguments, and it is bounded by `MAX_INVERSE_ARGS` (2048 bytes).
`McpTool::compensate` checks the token against the entry, asks the
transport for an authorization first, runs the readback, then runs the
inverse. A success is `Restored`. A failed inverse demotes the pair
(#3062), now reachable end to end.

**Pins.** Each read pins its definition. `Entry::check_reads` runs at each
recheck, so a read that drifts or is no longer listed demotes the pair
(`PinError::Read`, `ReadMissing`, `ReadFreeParam`). Each read is part of the
entry, so it changes the entry digest. Load refuses a read that names the
forward or the inverse, a read param from `$.result`, a readback with no
`$.key` param or with an `$.args` param that the token does not carry, an
unused readback, and a classify read with no inverse.

**Determinism.** No `WorkflowEvent` variant, migration, patch id or SQL is
new, and no stored shape changes. A run that registers no imported tool
records the same bytes.

**Tests.** `mcp_import/tests.rs` adds
`an_unconfirmed_result_target_is_refused`,
`a_failed_readback_gives_unsupported`,
`an_inverse_with_no_proof_is_unsupported`,
`a_no_op_forward_does_not_compensate`,
`a_no_op_forward_lands_as_c_with_a_discard_token`,
`a_classify_read_decides_the_token_of_a_readback_entry`,
`the_effect_route_keeps_an_imported_token_under_the_cap`,
`a_failed_imported_inverse_demotes_the_pair`, `a_read_drift_demotes_its_pair`,
`the_manifest_checks_each_read` and `the_manifest_checks_each_readback`. `tests/agent_reversibility.rs` adds
`a_proved_imported_call_records_a_token_and_compensates`, which runs a
SQLite workflow, replays it strictly and compensates the recorded call.
