## Agent: review fixes of the imported MCP tools (epic #2972, phase 4)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Record
section 5.1 of `docs/design/DESIGN-2972-4-mcp.md`.

- **A refusal on a re-run.** A refusal of an imported tool before the send
  proves only that this attempt sent nothing. After an earlier start the
  tool-call activity now records it as a refused re-run, `Unknown` with the
  cause `rerun` (V12), never `NoEffect`. That covers the classify read of
  a re-run, a digest mismatch, a cancel, an expiry and a trusted refusal.
- **A benign `tools/list_changed`.** The tool-call activity checks a stale
  pinned pair again before it reads the live class of an opted-in call
  (`AgentHarness::refresh_imported`). A notification for another tool no
  longer raises the class to the top cell, so it no longer fails the bound
  re-check or demotes the tool in the run tree. A real diff still demotes
  the pair.
- **A no-op forward.** A classify read that finds the effect present now
  mints an `Inverse::Discard` token. Its undo is `AlreadyRestored` and
  sends nothing. The call lands as C, so a benign no-op is no longer a
  violation that demotes the tool. `proof::no_op` names the case.
- **A classify read on a readback entry.** `proof::mints` now reads the
  prior state for each proof. A present target mints the no-op token, so
  an undo never takes back an object that existed before the run.
- **The input schema.** An input schema over `MAX_INPUT_SCHEMA` (16 KiB of
  canonical JSON) reaches the model as an open object, as the description
  is cut at `MAX_DESCRIPTION`.
- **Gates.** The SQLite parity census and the runtime parameter inventory
  (`docs/design/DESIGN-2391.md`) list `WorkflowInfo.mcp_hints`.
- **Records.** The hub wire table names the three activities that read
  `entry_digest`. Hub section 1.3 states the run demotion key as built.
  The record, the guide and the upgrade guide state that a demotion of the
  import client is per worker.

**Determinism.** No `WorkflowEvent` variant, migration, patch id or SQL is
new, and no stored shape changes. A run that registers no imported tool
records the same bytes.

**Tests.** `mcp_import/tests.rs` adds
`an_imported_refusal_after_an_earlier_start_is_a_rerun`,
`a_benign_list_changed_keeps_the_pinned_class_of_a_call`,
`a_no_op_forward_lands_as_c_with_a_discard_token`,
`a_classify_read_decides_the_token_of_a_readback_entry` and
`an_oversized_input_schema_is_not_sent_to_the_model`.
