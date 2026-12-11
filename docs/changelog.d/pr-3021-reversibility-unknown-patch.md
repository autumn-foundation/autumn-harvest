## Agent: add the `agent_reversibility_unknown` patch and pass the approval name to a tool (issue #3021)

Part of epic #2972, phase 2 ("the unknown outcome"), sections 5.3, 5.5
and 6.2 of `docs/design/DESIGN-2972-2-unknown-outcome.md`. Phase 2 changes
workflow commands, so an older run must replay unchanged. This change adds
the patch that gates those commands.

- An opted-in run whose effective mode is not `Off` asks the
  `agent_reversibility_unknown` patch right after its mode (hub section
  2.1, step 5). A durable agent asks it at each op start. A fan-out child
  and a draw ask it too.
- An opted-in run under a ceiling of `Off` records the
  `agent_reversibility` marker only.
- A run that passed the patch sets `ToolCallRequest.approval` to the name
  of the approval signal of an approved call, after an `Approve` or an
  `Edit`. The tool-call activity copies it into `ToolContext.approval`.
- `AgentHarness::enforce_ceiling_for_tests` is a hidden hook that raises
  the ceiling to `Enforce`, so the phase 2 tests can run that mode. The
  public builder still refuses `Enforce`. Issue #3031 removes the hook.

A run with no opt-in and no fault records the same bytes as before. A
history from before the patch replays strictly. Section 6 of
`docs/upgrading/agent-unknown-outcome.md` states the drain rule.

There is no new `WorkflowEvent` variant, no migration and no SQL. Tests:
`tests/agent_reversibility.rs` checks the markers under an `Off`, a
`Shadow` and an `Enforce` ceiling, and the approval name of an approved
call. It replays a history pinned before the patch,
`tests/fixtures/pre_3021_history.json`, under `Shadow` and `Enforce`.
