## Agent: run guarded writes through `agent_tool_effect` (issue #3037)

Part of epic #2972, phase 3 ("compensation"). Record sections 4, 5.4 and 6
of `docs/design/DESIGN-2972-3-compensation.md`.

**The route.** A run that passed the `agent_reversibility_compensation`
patch sends a call to the new activity `agent_tool_effect` when the call
holds a capture, a precondition or an undo intent (M6). Every other call
stays on `agent_tool_call`. A run with no opt-in, or under a ceiling of
`Off`, never schedules the new activity.

- The workflow copies `Classified.precondition` of the capture into
  `ToolCallRequest.precondition`. It never copies the before-image.
- The workflow sets `ToolCallRequest.undo_intent` only for a tool with
  `compensates()`. The model-turn activity lists those calls in the new
  field `ModelTurn.compensates`, under the patch only.
- `agent_tool_effect` sets `ToolContext.precondition` and calls
  `Tool::execute_effect`. It runs on Postgres through `activities()` and
  on SQLite through `sqlite::register`.

**Refusals.** Each of these is refused before the tool runs, as
`NoEffect`:

- on `agent_tool_effect`: a request with no opt-in, an `Unknown`
  precondition, a precondition for a tool that does not capture or that
  uses the workspace, and an `Unknown` undo intent;
- on `agent_tool_call`: a request that carries a precondition or an undo
  intent.

**The echo.** A tool returns `Executed.precondition_echo`. A missing or
different echo records `Violation::PreconditionEcho` in the new field
`ToolOutcome.violations`, and drops the undo token. The workflow counts
that outcome as a violation: the unit commits or breaches, the tool is
demoted, and each later shared step asks. The token stays only for the
intent `Token` and a tool with `compensates()`.

**Old workers (R12).** A worker of an earlier release has no handler for
`agent_tool_effect`. On Postgres it releases the workflow task that would
schedule the activity by capability miss, so it never runs the write
unguarded. Past the redelivery budget such a run fails. So
drain the workers of the previous release, and register
`agent_tool_effect` on each worker, before a ceiling above `Off` reaches
a tool with `captures()` or `compensates()`.

Both new fields take `serde(default, skip_serializing_if)`, so a run that
does not opt in writes no new byte. No new `WorkflowEvent` variant, no
migration and no SQL. A history from before the patch still schedules
`agent_tool_call` on replay, also on a worker whose tool now captures and
compensates.

Tests: `tests/agent_reversibility.rs` module `effect`:
`an_old_fleet_never_runs_a_request_with_a_precondition`,
`a_guarded_write_runs_through_the_effect_activity`,
`a_concurrent_write_after_the_capture_gives_no_effect`,
`a_missing_echo_halts_with_a_violation`,
`only_a_compensating_tool_gets_an_undo_intent` and
`a_run_that_is_off_never_schedules_the_effect`;
`a_history_from_before_the_compensation_patch_replays_strictly`;
`tests/agent_reversibility_postgres.rs`
`a_capture_is_recorded_before_the_dispatch_on_postgres` and
`an_old_fleet_releases_a_guarded_write_on_postgres`; the harness tests
in `reversibility/effect_tests.rs`; and
`an_outcome_with_a_violation_fits_the_result_cap`.
