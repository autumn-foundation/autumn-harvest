## Agent: refuse an imported undo when the entry digest changed (issue #3062)

Part of epic #2972, phase 4 ("MCP manifest and export hints"). Record
section 5.1 of `docs/design/DESIGN-2972-4-mcp.md`, and section 5.4 of the
phase 3 record.

**The check.** Before an inverse runs, `agent_tool_compensate` compares
three entry digests. These are the digest that the forward request recorded
(`ToolCallRequest.entry_digest`), the digest that an `Inverse::Mcp` token
names, and the live digest of the tool. They must agree.

- A mismatch gives `Refused { code: "entry_digest_changed" }`. The status
  settles the token, so the pass stops and the run logs it for a person.
- A tool that is not an imported adapter has no live digest. So a forward or
  a token that names a digest refuses its undo, a wrapper included. A call
  with no digest anywhere is checked as before.
- A stale pair is checked again first, inside the stage budget of the
  attempt. A benign `tools/list_changed` passes. A pair that cannot be
  listed gives `Refused { code: "entry_unchecked" }`, which keeps the token
  open, and demotes nothing.
- After an earlier start of the activity, a refusal gives `InDoubt`, as
  for every other check (#2975).

**Every path.** Live undo, end compensation, the readback and the
post-terminal `agent_compensation` run each schedule
`agent_tool_compensate`, so the one check holds on each path. The
compensate context now carries the recorded digest in
`ToolContext::entry_digest`.

**Demotion.** A mismatched undo, and a failed inverse, demote the pair that
the forward recorded, keyed `(server, tool, entry_digest)`, with the new
cause `Drift::Undo(UndoFault)`. A forward of another pin demotes nothing,
because the live pin is a new decision of the operator. Only a run where
phase 3 acts records a digest, so a `Shadow` run demotes nothing. A refusal
before the send is no failure. A retry of an idempotent inverse counts as a
failure only on its last attempt.

**Determinism.** No `WorkflowEvent` variant, migration, patch id, SQL or
stored shape is new. A native tool keeps every status it had.

**Tests.** `mcp_import/tests.rs` adds `a_digest_mismatch_refuses_an_undo`,
`an_undo_rechecks_a_stale_pair`, `a_native_tool_refuses_an_imported_undo`,
`a_mismatched_undo_after_an_earlier_start_is_in_doubt` and
`a_failed_undo_demotes_the_pair`.
