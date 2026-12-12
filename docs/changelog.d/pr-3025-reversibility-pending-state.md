## Agent: keep the pending entries of a durable agent across ops (issue #3025)

Part of epic #2972, phase 2 ("the unknown outcome"), sections 5.3 and 5.5
of `docs/design/DESIGN-2972-2-unknown-outcome.md`. A pending entry of the
gate of #3024 used to vanish at the end of its op.

- New field `AgentState.unresolved`, the pending state of each tool by tool
  name. An op under `Enforce` that passed the phase 2 patch reads it at its
  start and writes it back at its end. It crosses ops and continue-as-new.
- No control op clears it. `ClearTranscript`, `ResetMemory` and
  `ResetWorkspace` keep each entry and the sticky overflow flag.
- An empty map writes no key, and an op that is not under `Enforce` with
  the patch keeps the field as it was. So a run with no opt-in records the
  same bytes as before.
- `reversibility::Unresolved`, `Pending` and `Unresolveds` are public. The
  stored form writes only the parts that a state holds, and a stored state
  over the bound of 4 keeps its gate.

There is no new `WorkflowEvent` variant, no migration, no SQL and no new
patch id. `Enforce` stays refused until #3031. Tests: `tests/agent_reversibility.rs`,
module `pending_state`, runs a durable agent with five unknown outcomes
through every control op and continue-as-new, with a strict replay. It
also replays a pinned history from before the patch, with a timeout in two
ops, on an `Enforce` worker. The unit tests cover the stored form and the
mode rule of the op.
