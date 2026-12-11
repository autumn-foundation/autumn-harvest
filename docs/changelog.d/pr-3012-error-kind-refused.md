## Agent: `ErrorKind::Refused` for a call that changed nothing (issue #3012)

Part of epic #2972, phase 2 ("the unknown outcome"). Record row R9 of
`docs/design/DESIGN-2972-2-unknown-outcome.md`: a validation error must not
read as an unknown outcome and gate its tool.

- `ErrorKind::Refused` (`refused`) is new. The tool checked its input before
  it acted and changed nothing. It is not retryable.
  `AgentError::refused(message)` builds one.
- The built-in argument errors move to it: each check of the `memory` tool
  and of `memory::apply_op`, the swarm input and context checks, the
  `run_code` input decode, and the `load_skill` and workflow-run stand-ins.
- `SwarmError::Invalid`, `NoMain` and `NoItem` convert to `Refused`.
  `Contended`, `Workspace` and `Backend` stay `Tool`.
- A workspace over its cap after the tool ran stays `Tool`, so the model
  still reads it. So does a sandbox policy denial.
- Consolidation and the refine lesson write read a refused memory edit as
  before. They accept `Tool` too, for an app store and for an error that an
  older build stored.
- The refine lesson write records the text of a failed write, which names
  the kind. A refused edit keeps the name `Tool` there, so the recorded
  bytes stay the same. So does a state-memory edit, which the workflow
  makes. Its text reaches the input of the next model turn, so a strict
  replay of an older history still matches.
- A memory store keeps the kind of a failed edit as text. A build before
  this change reads `refused` as `tool`.
- The `FileMemoryStore` of the autoresearch example keeps the kind of a
  failed edit too, so a retry of its key returns `Refused`. A file from an
  older build holds the message only, and it reads as `Tool`.

No new `WorkflowEvent` variant, no migration, no SQL and no patch id. The
model reads only the message of a tool error, and no message changes, so a
run records the same tool result bytes as before.

Upgrade guide: `docs/upgrading/agent-unknown-outcome.md`, section 1.

Tests: `error.rs` `refused_is_not_retryable`;
`reversibility/refused_tests.rs` `each_compiled_in_tool_refuses_invalid_arguments`
(a table over each compiled-in tool) and
`a_refused_memory_edit_changes_nothing`; `refine/lessons.rs`
`a_refused_lesson_write_records_the_text_of_before`; `swarm/mod.rs`
`a_check_before_the_write_is_a_refusal`; `stores.rs`
`a_stored_refusal_round_trips_and_an_older_build_reads_it_as_tool`; the
store suite `a_failed_memory_edit_keeps_its_error` on SQLite and Postgres;
`agent_workspace.rs` `a_workspace_cap_still_reaches_the_model`.
