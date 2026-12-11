## Agent: end a tool timeout inside the activity as an unknown outcome (issue #3018)

Part of epic #2972, phase 2 ("the unknown outcome"), fault path P1 and
risk R5 of `docs/design/DESIGN-2972-2-unknown-outcome.md`. Before this
change, the open, the execute and the save of a tool call each had the
full tool time budget. Together they could pass the 10-minute
`start_to_close` of `agent_tool_call`, and that timeout failed the run.

- The open and the execute end at the deadline of the attempt less the new
  `harness::SAVE_RESERVE`, one minute. The save ends five seconds before
  the deadline. A deadline shorter than four reserves keeps a quarter of
  the time left as the reserve.
- At the end of its budget the call gets its own cancellation, a child of
  the activity token. The tool gets a grace of at most 10 seconds to stop.
  The harness then drops it.
- `ToolContext::deadline` is the end of the execute budget. On SQLite the
  call now has a deadline too, from the `start_to_close` of
  `agent_tool_call`, because SQLite checks that bound after the body ends.
- A timed-out call of a tool that is neither confined nor a trusted read is
  `Unknown` with the cause `timeout`. The model reads `outcome_unknown`,
  which promises no check, because only `Enforce` reconciles the call. A
  confined tool or a trusted read is `NoEffect`, and its head does not move.
- The timeout is a fault path, so its kind is set in every mode (M9). A run
  that meets no timeout records the same bytes as before.

The new public names are `harness::SAVE_RESERVE` and
`reversibility::OUTCOME_UNKNOWN`. Section 4 of
`docs/upgrading/agent-unknown-outcome.md` states the change for apps.
