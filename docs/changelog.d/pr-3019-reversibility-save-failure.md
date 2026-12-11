## Agent: return the tool output with a not-saved note after a failed workspace save (issue #3019)

Part of epic #2972, phase 2 ("the unknown outcome"), fault path P2 and
risk R4 of `docs/design/DESIGN-2972-2-unknown-outcome.md`. Before this
change, a workspace save that failed after a tool succeeded failed the
activity with a retryable error. The workflow then ran the tool again, up
to three times. A tool with an effect outside the workspace, such as a
`git push`, could land that effect three times.

- A confined tool keeps the re-run. Only a microVM sandbox with no network
  is confined today, and its only effect was the dropped change.
- Any other tool runs once. The call returns its output, led by the new
  `harness::NOT_SAVED_NOTE`, with no head. The result is not an error, and
  the kind is `Effect`.
- A failed open keeps its retryable error and its re-run, because the tool
  never ran. `call_tool` does not change.
- The failed save is a fault path, so its kind is set in every mode (M9). A
  run whose saves succeed records the same bytes as before.

Section 5 of `docs/upgrading/agent-unknown-outcome.md` states the change
for apps.

There is no new `WorkflowEvent` variant, no migration, no SQL and no patch
id. Tests: `tests/agent_workspace.rs` runs a write once after a lost save,
keeps the head, and runs a confined sandbox up to three times. A failed
open still runs the call again, and the tool body runs once. The unit test
`a_not_saved_outcome_fits_the_result_cap_and_keeps_its_note` checks escape-heavy
output at small result caps.
