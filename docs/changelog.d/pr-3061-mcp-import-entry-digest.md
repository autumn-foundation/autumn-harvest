## Agent: record the entry digest of an imported MCP call (issue #3061)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Record
sections 5.1 and 6 of `docs/design/DESIGN-2972-4-mcp.md`, and the wire table
of hub section 1.3.

**The recorded digest.** The model-turn activity records the digest of the
manifest entry that applies to an imported call, in the same pass as its
class. `ModelTurn.entry_digests` keys each digest by the index of its call.
The workflow copies the digest into the new field
`ToolCallRequest.entry_digest`. So a replay never reads the live manifest,
and a manifest change after the decision replays unchanged.

- Only a run where phase 3 acts records a digest: it passed the phase 3
  patch, and its mode is `Enforce`. A `Shadow` run and a run with no opt-in
  record none.
- A tool with no entry, a stale pair and a demoted pair have no live entry,
  so they record none.
- The digests are part of the turn, so they count toward the result cap. A
  turn that does not fit with them becomes the oversized turn, which ends
  the run as `reply_too_large`.

**Only the effect route reads it.** A request with a digest goes to the
effect route. The harness passes the digest to the tool in the new field
`ToolContext::entry_digest`.

- The effect route refuses a digest of another shape, and a digest for a
  tool that is not imported, before the tool runs.
- The plain route refuses a digest.
- The adapter compares the digest with its live entry after its recheck of
  a stale pair. It refuses the send when they differ, with the mark of a
  refusal before the send, so the activity records `NoEffect` on a first
  start, and a refused re-run after an earlier start.
- A reconcile can run the forward again, so `agent_tool_reconcile` passes
  the digest of the forward to the tool too. A changed entry refuses the
  re-run, and the outcome stays `Unknown`.

**Determinism.** No `WorkflowEvent` variant, migration, patch id or SQL is
new. Both new fields take `serde(default, skip_serializing_if)`. A run that
registers no imported tool records the same bytes.

**Tests.** `types.rs` adds
`an_old_tool_call_request_decodes_and_an_unset_entry_digest_is_omitted` and
`an_old_turn_decodes_and_unset_entry_digests_are_omitted`.
`tests/agent_reversibility.rs` adds
`a_manifest_change_after_the_decision_replays_unchanged` and
`a_run_that_does_not_act_records_no_entry_digest`. `mcp_import/tests.rs`
adds `the_turn_records_the_entry_digest_with_the_class`,
`the_adapter_refuses_a_digest_that_is_not_its_live_entry`,
`only_the_effect_route_reads_the_entry_digest`,
`the_entry_digests_count_toward_the_result_cap` and
`a_reconcile_checks_the_entry_digest_of_the_forward`.
