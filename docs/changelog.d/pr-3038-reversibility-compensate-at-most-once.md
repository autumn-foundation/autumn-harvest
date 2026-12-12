## Agent: compensate an undo token at most once with `agent_tool_compensate` (issue #3038)

Part of epic #2972, phase 3 ("compensation"). Record sections 5.4 and 7
of `docs/design/DESIGN-2972-3-compensation.md`.

**The activity.** The new activity `agent_tool_compensate` runs the
inverse of one undo token. It runs on Postgres through `activities()` and
on SQLite through `sqlite::register`. Its input `CompensateRequest` holds
refs only: the root of the run tree and a `CallRef`. Its result
`Compensated` holds a `CompensationStatus` with a fixed code, never tool
text. No workflow schedules it yet: the registry of #3041 and the run
`agent_compensation` of #3048 do.

**The checks.** `AgentHarness::compensate_call_with_starts` checks the
recorded forward call and its token before the inverse, in this order:

- a token of an unknown version gives `Unsupported`, and a target over
  its cap gives `target_invalid`;
- a forward call with no opt-in gives `not_opted_in`;
- the token key must equal the forward key, recomputed from the run id,
  the step and the call id (`key_mismatch`);
- the tool must be in the recorded mandate (`tool_missing`), and must
  compensate without the workspace (`Unsupported`);
- the tool effect must not be wider than the recorded scope and effect
  sets (`effect_wider`), and its labels must not grow (`labels_changed`);
- a token with no `valid_until`, or a past one, gives `Expired`.

**At most once (V20).** The kernel adds `may_compensate`, `fold_token`,
`settles` and `after_failure`. A re-dispatch after the inverse landed
gives `InDoubt` and runs nothing. A refusal after an earlier start gives
`InDoubt` too. A failure or a timeout of the inverse gives `InDoubt` with
no retry. Only a token built with the new
`UndoToken::with_idempotent_inverse` runs again after an earlier start,
and retries a transient failure with `RetryPolicy::exponential(3, 1s)`.
`rerun_in_doubt` does not reach this guard. The fold never goes back: a
settled token stays settled, whatever status follows. Only
`undo_source_missing`, `source_unreadable` and `NeedsAuthorization` leave
a token open. Verus proves V20 for recorded statuses; issue #2975 owns an
attempt with no recorded result.

**The principal.** The inverse runs `Tool::compensate` under the recorded
`ToolCallRequest.principal` of the forward call, never a principal of
the input. A refusal of the tool keeps no tool code (`tool_refused`). An
authorization ask gives `NeedsAuthorization`.

**The source.** The sealed `UndoSource` reader ships with #3046. Until
then each compensation gives `Refused { code: "undo_source_missing" }`,
and the token stays open.

`UndoToken` gains the field `idempotent`, which takes
`serde(default, skip_serializing_if)`. A run that does not opt in records
the same bytes. No new `WorkflowEvent` variant, no patch, no migration and
no SQL.

Tests: `tests/agent_reversibility.rs` module `compensate`, starting with
`a_redispatch_after_the_inverse_landed_is_in_doubt_and_the_inverse_ran_once`;
`reversibility/compensate_tests.rs`; `tests/engine_activities.rs`; and the
V20 theorems in `formal/verus/src/agent_reversibility.rs`.
