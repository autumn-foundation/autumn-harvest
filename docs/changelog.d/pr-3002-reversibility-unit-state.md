## Agent: track the unit and its phase under `Shadow` (issue #3002)

Part of epic #2972, phase 1 ("Shadow"). A run had no unit, and nothing
marked the point of no return. An opted-in run now keeps the unit of the
pivot rule in its run tree. Under `Shadow` every decision stays the same,
and the counters record what the pivot rule would add. A run with no
opt-in reads no unit and keeps its bytes.

- **Units.** An `agent_loop` run opens one unit at its start, and each
  durable op opens one at its start. Its follow-up segments stay in that
  unit. Each unit counts in `units`.
- **Inline children.** An inline delegation runs on the unit of its
  parent. So a parent pivot, then a child `External` write, asks.
- **The gate.** Each call takes its bound role from the class that its
  turn recorded, or from the class of a workflow-run tool. The pivot rule
  answers it from the phase of the unit.
- **Would-be Asks.** Under `Shadow` the run treats a pivot-rule Ask as
  approved. The call runs, and the assumed approval opens the next unit.
  The Ask counts in `pivot_asks` only when the table and the app layers
  allow the call. A person's approval of a pivot-rule Ask also opens the
  next unit.
- **The phase.** The phase moves on the landing of the call, by the
  mapping of #2995. A call that did not run, or that asked for an
  authorization, changes nothing. An error, an interrupt and an outcome
  with no class land `Unknown`. So a shared call counts as P, a Local call
  stays Local, and a `HarnessVerified` C keeps C (R11).
- **Violations.** The fold passes the role that the call actually took to
  the kernel check, which V5 needs. A violation raises the phase and adds
  to the observational `violations` count. Issue #3005 demotes the tool
  and keeps the count in the state.
- **App retriable.** An app tool that declares `retriable()` records no
  trusted R, so its call is P. After a pivot it still asks, also when its
  cell is waived.

Under `Enforce`, which the harness still refuses, an approval of a
pivot-rule Ask opens the next unit. A call that runs past that Ask with no
approval breaks its bound. Issue #3003 parks the call instead. The state
is rebuilt from the recorded classes and outcomes on replay. No new
`WorkflowEvent` variant, no new writer of `harvest_events`, no migration
and no SQL.

Tests: unit tests check the landing table, the fold (R11), the phase
machine under `Shadow` and `Enforce`, record rows 4 and 5, and the load
rule of `pivot_asks`. `tests/agent_reversibility.rs` runs record row 6, the
`Shadow` analog of row 3 and row 4 on SQLite, and replays each strictly.
