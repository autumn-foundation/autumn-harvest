## Agent: count unknown outcomes and would-be pending gates under Shadow (issue #3028)

Part of epic #2972, phase 2 ("the unknown outcome"). Hub section 2.1 says
that `Shadow` computes the pending set. R9 and open question 6 of
`docs/design/DESIGN-2972-2-unknown-outcome.md` need that data before an
operator turns on `Enforce`.

- A `Shadow` run that passed the `agent_reversibility_unknown` patch folds
  a shadow pending set with the kernel fold of `Enforce`. The set never
  gates a call, drains no signal, writes no search attribute and is not
  stored. Each run and each durable op starts it empty.
- `RevCounters.pending_gates` counts a call that only the pending gate
  asks for, or would ask for. The table, the run rules and the app layers
  must allow the call. When the pivot rule also asks, the call counts in
  `pending_gates` and not in `pivot_asks`, so the added-load counts stay
  disjoint.
- `RevCounters.unknown` counts each outcome that the unit fold reads as
  `Unknown`, by its cause. Under `Enforce` a call that its reconcile
  resolved counts nothing.
- The counts mean the same under `Enforce`. `Off`, and a run that did not
  pass the patch, count nothing new.
- New metric `harvest.agent.reversibility.unknown_outcomes`, with the
  labels `mode` and `reason`. The events metric gains the kind
  `pending_gate`. The core crate adds
  `METRIC_AGENT_REVERSIBILITY_UNKNOWN_OUTCOMES`,
  `MetricsRecorder::record_agent_reversibility_unknown_outcomes` (a no-op
  by default), `AgentReversibilityMetrics::unknown_outcomes` and the
  metrics-rs bridge. The starter dashboard pack gets a panel.

The counters are not recorded in history. A report holds them, and only a
run that passed the patch counts the new ones, so an old history replays
to the same report. There is no new `WorkflowEvent` variant, no
migration, no SQL and no new patch id. Tests: `tests/agent_reversibility.rs`
(module `shadow_pending`: a `Shadow` timeout counts one `Unknown{Timeout}`
and the next call one would-be gate, with no park and no reconcile; `Off`
adds no counter; `Enforce` counts the same; each run replays strictly and
its metrics sum to its report), and the unit tests of `workflow.rs`,
`reversibility/metrics.rs`, the telemetry names and the metrics-rs bridge.
