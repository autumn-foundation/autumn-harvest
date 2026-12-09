## Agent: the task, profile, state and report wire fields of reversibility (issue #2989)

Part of epic #2972, phase 0 ("agree the types"). This change adds wire
types and fields only. No code sets or reads them yet, and no recorded byte
changes. Each later phase first sets its own fields.

`autumn_harvest_agent::reversibility` now holds the rest of the types of
section 1.3 of `docs/design/DESIGN-2972.md`, as issues #2981, #2982 and
#2983 decided them. Each type derives `Eq`, and the crate root re-exports
each one:

- **`Waiver`**: an operator grant that lowers one cell of the policy table
  from Ask to Allow. It is internally tagged on `kind`, with `native`, `mcp`
  and a catch-all `unknown` that matches nothing. A known variant refuses
  an unknown key, and `expires_at` is a required key (`null` is never).
- **`WaiverSource`**: `run`, `heartbeat`, `followup`, `peer` and a
  catch-all `unknown`. The known names equal the names of `ReportSource`.
- **`RevTurn`**: the mode, vocab, attended flag, waivers and speculative
  flag of an opted-in model turn. Every field is required, and an unknown
  field fails the decode.
- **`SeedPhase`**, **`UnitSeed`** and **`Demotion`**: the follow-up seed
  and the demotion of a tool. `SeedPhase::to_phase` reads an unknown phase,
  a phase outside the vocab or a missing phase as `Breached`.
- **`RevCounters`**, **`BasisCells`**, **`CellCounts`** and
  **`UnknownCounts`**: integer counts, each omitted when zero, so empty
  counters encode as `{}`.

New fields, each `serde(default)` and omitted when unset:

- `ModelTurnRequest.rev`;
- `AgentTask.attended`, `reversibility` and `waivers`;
- `AgentProfile.reversibility` and `waivers`;
- `AgentState.followup_unit`, `demoted`, `violations` and `reversibility`;
- `AgentReport.reversibility`.

`child_task` writes the defaults, so a child of a run with no opt-in
starts with the same input bytes. The new `refine::policy::GATE_KEYS`
(`waivers`, `attended` and `reversibility`) sits beside `POLICY_KEYS`, so
an `AgentOp`, an overlay and a refine input refuse each key.

`AgentState.unresolved` and the phase 3 and 4 fields are not part of this
change. No `AgentStop` variant, no `WorkflowEvent` variant, no migration,
no SQL and no patch id.

Tests: the unit test `old_task_and_state_payloads_decode_and_reencode_unchanged`
decodes each task, report, model-turn request, state and profile of four
recorded histories and encodes it to the same value. The workflow unit
test `child_task_input_bytes_unchanged_without_opt_in` compares a child
input with a pinned fixture. Other unit tests check the waiver decode
rules, the catch-alls, the seed phase map and the size of full counters.
