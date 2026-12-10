## Agent: count class violations and demote the lying tool (issue #3005)

Part of epic #2972, phase 1 ("Shadow"). A tool whose live class is above
the bound of its step lied about its class. The harness now counts each
such violation and demotes the tool until an operator clears it. Under
`Shadow` no decision changes, but the counters show each Ask that the
demotion would cause. An agent with no opt-in records the same bytes as
before.

- **The violation.** The landing fold raises the phase when the live
  outcome class exceeds the bound, by the kernel `exceeds`. A violation
  counts once in the unit and in `AgentState.violations`. An app tool is
  P, so its first violation breaches the unit.
- **The demotion.** A violation adds the tool to `AgentState.demoted`, by
  the tool key of a waiver. The gate reads each later call of the tool at
  the top cell `(External, Irreversible)`. A waiver of a demoted tool
  matches nothing. The map crosses ops, approvals, heartbeats and
  continue-as-new. A demotion only raises a gate: the receiver rule and
  the unclassified Deny still read the class before the demotion, also
  after an `Edit`.
- **The clear.** `tool_demotion:` is the seventh reserved signal prefix.
  The new answer kind `demotion` serves it on
  `POST /workflows/{id}/agent-answers/demotion/{signal_name}` and its
  by-id form, on Postgres and SQLite, under the answer grant. The body is
  a `DemotionClear` that names one entry and its count. The route stamps
  `cleared_by` from the audit actor and writes one `workflow.agent_answer`
  row. It refuses an unknown target kind with `400 undecodable_answer`.
- **The workflow side.** Each op drains `tool_demotion:clear` into
  `AgentState.pending_clears`. An op that is not `Off` applies them at its
  start. A clear applies only when the count matches. It keeps the entry
  and records the cleared count, so the count never goes back and a stale
  clear cannot erase a later demotion. A stale
  count, a missing entry or a bad payload sets `last_error`. It counts
  no failed op, so a completed peer op replies with no error.
  `RevCounters.demotions_cleared` counts each clear that applied. No
  control op, overlay, refine decision or model turn writes the map.
- **The CLI.** `harvest agents demotion clear <id> (--tool <name> | --mcp
  <server> <tool> <digest> | --all) [--reason <text>]` reads the state and
  sends one checked clear for each entry. `harvest agents answer` accepts
  the `demotion` kind. Vantage has a "Clear demotion" button.

No new `WorkflowEvent` variant, no new writer of `harvest_events`, no
migration and no new SQL. The drain claims recorded signals and adds no
command, so it needs no patch. The new state fields are omitted when
empty.

Tests: `agent_reversibility` runs the phase 1 half of record row 7: a class
above the bound demotes the tool, a later call asks at the top cell, the
demotion holds across continue-as-new, a stale clear fails, and a matching
clear ends the demotion and keeps the entry. It also checks a bad clear, a clear sent under
`Off` and every control op, each with a strict replay.
`reserved_signal_namespaces` checks the demotion route on Postgres, and
`sqlite_plugin` checks its parity. `custom_roles` checks that a role of the
approval routes gets `403`. `agents_cli` checks the CLI command.
