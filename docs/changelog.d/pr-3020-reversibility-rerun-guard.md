## Agent: do not run a tool call again after a re-dispatch (issue #3020)

Part of epic #2972, phase 2 ("the unknown outcome"), fault path P3 and
risks R1 to R3 of `docs/design/DESIGN-2972-2-unknown-outcome.md`. Before
this change, a crash, an orphan reclaim, a lease giveback or a DLQ redrive
ran a tool call again. A send could land twice.

- New `AgentHarness::tool_call_with_starts` takes the count of the earlier
  starts of the activity. `agent_tool_call` passes
  `ActivityContext::earlier_starts()`. `tool_call_with` is the first start.
- The harness applies the kernel guard `may_execute` (V11) after its
  checks and before the open of the workspace. A call with an earlier start
  runs only when its tool is confined, a trusted read or idempotent.
- Any other call ends as `Unknown{Rerun}`, and the model reads
  `outcome_unknown`. The refused re-run is a fault path, so its kind is set
  in every mode (M9).
- `ToolContext.attempt` is now `earlier_starts + 1`.
- New `AgentHarness::rerun_in_doubt(true)` turns the guard off for an app
  that relied on at-least-once runs.
- On SQLite the tool call now runs as its `#[activity]` body with a
  context, so it reads the reclaims count of #3016. A runtime whose shared
  state the app holds keeps the old closure and logs a warning.

Section 7 of `docs/upgrading/agent-unknown-outcome.md` states the change
for apps.

There is no new `WorkflowEvent` variant, no migration, no SQL and no patch
id. Tests: `tests/crash_resume.rs` aborts a process inside a tool call. A
plain write does not run again, and the model reads `outcome_unknown`. An
idempotent write runs again at attempt 2. The new
`tests/agent_reversibility_postgres.rs` quarantines a started call at
threshold 1, redrives it, and the tool does not run. `tests/tool_authorization.rs`
shows that a run after a connect has attempt 1. The unit tests in
`src/reversibility/rerun_tests.rs` cover each safe repeat, the opt-out,
the order before the workspace open, and small result caps.
