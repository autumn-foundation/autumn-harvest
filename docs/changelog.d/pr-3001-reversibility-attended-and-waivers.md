## Agent: lower table cells with `attended` and operator waivers (issue #3001)

Part of epic #2972, phase 1 ("Shadow"). The policy table asks before each
`Write` and `External` call, also when a person watches. An opted-in run
now applies the two modifiers of the table: `attended` and the operator
waivers of #2981. Under `Shadow` every decision stays the same, and the
counters stop counting a would-be Ask that a modifier lowers. A run with
no opt-in sends no reversibility input and keeps its bytes.

- **`attended`.** `AgentTask::attended()` marks a run that a person
  watches. A durable op from a message is attended. A follow-up segment, a
  heartbeat tick and a peer segment are not. `attended` lowers an Ask to
  Allow in the `Clean` and `Residue` rows only, so an attended
  `(Write, Irreversible)` call still asks.
- **Waivers.** A live waiver lowers its own exact gated cell from Ask to
  Allow. It is live when its `sources` hold the segment source and
  `expires_at` is null or after the clock of the model-turn activity. The
  workflow never reads a clock for a waiver. The activity records the index
  of each lowered call in `ModelTurn.waived`, and the workflow reads it
  back on replay.
- **Sources.** `drive` keeps the waivers of the segment source once per
  segment. A durable op keeps the profile waivers of its op source, so a
  peer segment gets a waiver only when its sources hold `peer`. A model
  turn sends only the waivers for a tool of the run mandate. An inline
  child inherits the segment waivers. A durable peer gets none. A
  standalone heartbeat tick carries none.
- **Generic starts.** Any client can start `agent_loop`, so the activity
  honours a task waiver only when the harness holds an equal one. The new
  `AgentHarness::waiver` adds an app-level waiver, and a profile of
  `AgentHarness::agent` adds its own. `AgentHarness::waiver` refuses a
  waiver with no source and a waiver of an unknown kind (`WaiverRefused`).
- **Matching.** A `native` waiver matches the exact tool name and gated
  cell of a registered tool. An `mcp` waiver matches nothing until phase 4
  adds imported tools. An `Unknown` class, kind or source matches nothing.
  A waiver never lowers a call that the workflow runs itself.
- **Child tasks.** `child_task` copies `attended` and the waivers only when
  the mode is not `Off`, so a run with no opt-in keeps its child input
  bytes.

The gate keys `waivers`, `attended` and `reversibility` sit beside
`POLICY_KEYS` since #2989. An overlay, an op and a refine input refuse
each one (R22). No new `WorkflowEvent` variant, no new writer of
`harvest_events`, no migration and no SQL.

Tests: unit tests check record row 2 with constructed `HarnessVerified`
classes, waiver expiry, matching and the source filter.
`tests/agent_reversibility.rs` checks the activity under `Enforce` and
`Shadow`, the harness rule for a task waiver, and the refusal of an inert
waiver. A `Shadow` `agent_loop` run and a durable message op on SQLite each
count an attended `(Write, Irreversible)` call as a would-be Ask and a
waived cell as Allow, and replay strictly.
