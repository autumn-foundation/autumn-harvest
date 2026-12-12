## Agent: capture the before-image before dispatch (issue #3036)

Part of epic #2972, phase 3 ("compensation"). Record sections 5.4 and 6
of `docs/design/DESIGN-2972-3-compensation.md`.

**The patch.** An opted-in run that passed the `agent_reversibility_unknown`
patch now asks `agent_reversibility_compensation` next
(`reversibility::COMPENSATION_PATCH`). `RevRun.compensation` holds the
answer. A run with no opt-in, or under a ceiling of `Off`, asks neither.

**What the workflow knows.** A run that passed the patch sets
`RevTurn.compensation`. The model-turn activity then lists in
`ModelTurn.captures` the index of each call whose tool has `captures()`
and does not use the workspace. The workflow reads that recorded list, so
replay never asks a tool. Both fields take `serde(default,
skip_serializing_if)`, so a run that does not opt in writes no new byte.

**The `agent_tool_capture` activity.** It runs on Postgres and on SQLite.
The workflow schedules it after the approval gate and before
`agent_tool_call`, for a listed call only. A workspace call gets no
capture.

- The activity repeats the harness checks first: the opt-in, the mandate,
  the tool name, the capture flag and the second checks. Then it calls
  `Tool::classify` with the edited arguments.
- `capture::check` refuses an `Unknown` class, precondition, before-image
  or fence, a `Remote` image with no expiry and an invalid target.
- `MAX_CAPTURE_BYTES` is 128 KiB. `capture_limit(cap)` keeps a capture
  under the result cap and under the offload threshold of 256 KiB, after
  base64 growth.
- A retryable tool error or a timeout fails the attempt as
  `CaptureFailed`. The activity makes at most three attempts.

**Fail closed (lesson a).** Each of these refuses the call, and the call
runs nothing:

- a capture over the limit (`capture_too_large`);
- a failed capture or a failed activity (`capture_failed`);
- an invalid capture (`capture_invalid`);
- a refused harness check (`capture_refused`);
- an input that does not fit the activity (`capture_too_large`, checked
  in a side effect).

The refusal text names the code only, never tool text.

**Not yet built.** The capture result is recorded and then dropped. Issue
#3037 copies its precondition into the dispatch. No activity sets
`undo_deadline` yet.

No new `WorkflowEvent` variant, no migration and no SQL. An old phase 2
worker refuses a `RevTurn` with `compensation`, so drain phase 2 workers
before a run passes the patch. A history from before the patch replays
strictly (`tests/fixtures/pre_3036_history.json`).

`harvest-verify --strict` proves all 10 workflows of `autoresearch` and
`autumn-harvest-agent`. `Captured` holds its `Classified` inline, because a
box deref is a raw pointer in MIR.

Tests: `tests/agent_reversibility.rs` module `capture`:
`the_capture_is_recorded_before_dispatch_and_survives_a_crash_after_execute`,
`a_failed_capture_runs_nothing`, `a_capture_too_large_runs_nothing`,
`a_workspace_tool_gets_no_capture`, `a_run_that_is_off_schedules_no_capture`,
`the_capture_runs_after_the_approval_gate` and
`a_durable_agent_op_captures_before_the_dispatch`;
`a_history_from_before_the_compensation_patch_replays_strictly`;
`tests/agent_reversibility_postgres.rs`
`a_capture_is_recorded_before_the_dispatch_on_postgres`; the harness
capture tests in `reversibility/capture_tests.rs`, with the size limit at
five result caps and a slow capture that ends inside its deadline.
