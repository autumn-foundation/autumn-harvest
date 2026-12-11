## Agent: read the outcome kind of a tool call in the workflow (issue #3022)

Part of epic #2972, phase 2 ("the unknown outcome"), section 6.2 of
`docs/design/DESIGN-2972-2-unknown-outcome.md` and hub sections 2.3 and
M7. Phase 1 read every error as an unknown outcome, because it had no
outcome kind.

- A run that passed the `agent_reversibility_unknown` patch folds each
  tool call by its recorded `ToolOutcome.kind`. `no_effect` and
  `awaiting_authorization` land nothing. `effect` takes the role of its
  live class, or reads as `unknown` with no class. `unknown` is P for a
  shared call.
- An outcome with no kind reads as `unknown` when it is an error, and as
  `effect` otherwise (K3). The read writes no kind.
- A catch-all `OutcomeKind::Other`, or a catch-all `UnknownCause::Other`,
  fails the workflow task through the contained-panic path, so a newer
  worker can run it.
- A run without the patch keeps the phase 1 rule, also when a phase 2
  activity serves it.

There is no new `WorkflowEvent` variant, no migration, no SQL and no new
patch id. A run with no opt-in records the same bytes as before. Tests:
`reversibility::landing` unit tests cover each mode, each kind and both
catch-alls. `tests/agent_reversibility.rs` runs an app `Clean` workspace
tool whose `Unknown` outcome is P, and whose `Refused` error lands nothing,
with a strict replay. Section 8 of `docs/upgrading/agent-unknown-outcome.md`
states the change.
