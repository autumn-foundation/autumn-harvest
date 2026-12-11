## Agent: reconcile an unknown outcome with `agent_tool_reconcile` (issue #3023)

Part of epic #2972, phase 2 ("the unknown outcome"), section 5.5 of
`docs/design/DESIGN-2972-2-unknown-outcome.md`, R10 and hub section 2.1.
Many tools can say whether a write landed. Harvest now asks them.

- New activity `agent_tool_reconcile` (`start_to_close` 2 minutes,
  `schedule_to_close` 10 minutes, exponential retry), in `activities()`
  and in `sqlite::register`. Its input is the new
  `ReconcileRequest { call, unknown }`, which refuses an unknown field.
- The activity repeats the harness checks of the last dispatch of the
  call, so a call after a connect wait keeps its `authorization_waits`.
  It then calls
  `Tool::reconcile` with the key of the call and the recorded attempt plus
  one. `Landed` is `effect`, `NotLanded` is `no_effect`, and `Unknowable`,
  a failed check or an error that is not retryable is `unknown`. A
  retryable error runs again until `schedule_to_close`.
- `AgentHarness::tool_reconcile` runs one reconcile, and
  `harness::RECONCILE_FAILED` names its retryable error.
- Under `Enforce` and the phase 2 patch, `run_tool` runs the reconcile
  inline after a reconcilable `unknown` outcome. The kernel `merge` (V15)
  gives the kind. The model reads one result per call id: the output, the
  readback text, or a text that a person must confirm the call.
- An activity error, a timeout, an input over the caps or an undecodable
  result leaves the call unresolved, and never fails the run (R10).
- An evaluation stubs the reconcile, so the call stays unresolved.

There is no new `WorkflowEvent` variant, no migration, no SQL and no new
patch id. Under `Off` and `Shadow` no reconcile runs, and a run with no
opt-in records the same bytes as before. Tests: `tests/agent_reversibility.rs`
runs each result, a reconcile that fails until `schedule_to_close` and a
`Shadow` run, each with a strict replay. `reversibility::reconcile_tests`
covers the checks, the result cap, the request decode and the merge.
Section 9 of `docs/upgrading/agent-unknown-outcome.md` states the change.
