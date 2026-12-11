## Agent: carry the reversibility counters in the run tree, the report and the state (issue #2998)

Part of epic #2972, phase 1 ("Shadow"). A run whose effective mode is not
`Off` now carries its `RevCounters`. A run with no opt-in reports `None`
and records the same bytes as before. No decision changes.

- **The tree.** `Tree.rev` holds the counters of one run tree. Each
  `agent_loop` run and each durable op starts it empty. An inline child
  counts in the shared tree. `Progress.delegated_rev` holds the counters
  that the reports of fan-out children bring through `merge_child`. An
  inline child passes its own `delegated_rev` up to its parent.
- **`AgentReport.reversibility`.** It is `Tree.rev` plus
  `Progress.delegated_rev`, so it covers the whole run tree, fan-out
  children included. It is `None` when the effective mode is `Off`, so the
  report bytes of a run with no opt-in do not change. A failed run reports
  what it counted before it failed.
- **`AgentState.reversibility`.** `open_op` sets it to `Some` at the first
  op whose effective mode is not `Off`, also when the op later fails.
  `fold_segment` adds the total of each op. The sum crosses ops and
  continue-as-new, and an `Off` op keeps it. It never holds the mode.
- **The calls.** `run_round` counts the recorded `CallClass` of each call
  of the turn in `calls`, at its declared class, its scope and its basis.
  An attended task also counts it in `attended_calls`. A call counts at
  decision time, whether it runs or not, as a would-be gate counts. The
  cell folds as the gate folds it: an `Unknown` class counts as
  `irreversible`, a `ReadOnly` scope above `Clean` counts in the
  `internal` row, an unknown basis counts under `declared`, and an unknown
  tool counts at `external_irreversible` under `declared`. Until issue
  #2999 fills `ModelTurn.classes`, no call counts.
- **New counts.** `RevCounters` gains `receiver_refusals` (issue #2994)
  and `demotions_cleared` (issue #2996). Both are skipped when zero, so an
  older reader drops them and no grant widens. Later phase 1 changes fill
  them.
- `RevCounters::merge` adds every count with `saturating_add`. It names
  each field, so a new count does not compile until it merges.

No metric is emitted (issue #3009 owns the metrics). No gate, kernel
function or mode read takes a `RevCounters`. No new `WorkflowEvent`
variant, no new writer of `harvest_events`, no migration and no SQL. The
counters are rebuilt from history on replay. The only new bytes are the
`reversibility` field of an opted-in report and state.

Tests: `tests/agent_reversibility.rs` runs an `agent_loop` run with a
`Shadow` opt-in: its report and each fan-out child report hold `{}`, and
the history replays strictly. A run with no opt-in has no `reversibility`
key in its report or its child reports. An opted-in durable op leaves
`Some` zero counters in the state, and a plain op leaves `None`. Unit
tests cover the fold of each class to its cell and basis, the declared
key, the attended subset, the saturating merge, the report rule and the
crossing of the state counters over ops and continue-as-new. The #2997
byte-identical cases stay green.
