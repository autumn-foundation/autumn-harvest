## Agent: emit the reversibility counters as metrics (issue #3009)

Part of epic #2972, phase 1 ("Shadow"). An operator reads the shadow load
across runs before an agent kind moves to `Enforce`. Workflow code replays,
so a metric that it emits could count twice. The counters of an opted-in
run now reach the metrics backend once. A run with no opt-in emits nothing
and reads no replay position.

- **The metrics.** The four counters that issue #2982 decided:
  `harvest.agent.reversibility.calls{mode, scope, class, basis}`,
  `harvest.agent.reversibility.would_ask{mode, scope, class}`,
  `harvest.agent.reversibility.would_deny{mode, scope, class}` and
  `harvest.agent.reversibility.events{mode, kind}`. Each label value comes
  from a closed set, so no label holds a tool name, an agent kind, a tenant
  or a run id. `attended_calls` stays in the reports only. The name
  `harvest.agent.reversibility.unknown_outcomes` and the `pending_gate`
  kind are reserved for #3028.
- **The emit point.** `agent_loop` emits its run tree at each exit of
  `drive`, an error included. A durable op emits its tree before
  `fold_segment`. Each tree starts empty, so each emit is a delta, and a
  fan-out child emits its own tree. A durable op emits its `start` and
  `demotion_cleared` counts when it opens, because they count before its
  tree exists. A strategy op has no tree, so it emits its opaque step
  after its draws.
- **The replay gate.** The new `WorkflowContext::agent_reversibility_metrics`
  handle uses the durable replay check of `publish_durable_progress`. The
  raw check of `ctx.metrics()` counts a signal that waits at the cursor as
  replay, so it would drop the op-end emit of a busy durable agent. With
  telemetry off the handle reads no replay position.
- **`shadow_starts`.** Each run start and durable op start under `Shadow`
  now counts in `RevCounters.shadow_starts`, and `Enforce` in
  `enforce_starts`. So each opted-in report gains a `shadow_starts` count,
  a fan-out child report included.
- **One projection.** `reversibility::metrics::samples` destructures
  `RevCounters`, `BasisCells` and `CellCounts` with no `..`. So a new count
  does not compile until it maps to a metric or names its owner.
- **Core.** New `METRIC_AGENT_REVERSIBILITY_*` names, the label keys
  `METRIC_LABEL_MODE` and `METRIC_LABEL_BASIS`, four `MetricsRecorder`
  methods with no-op defaults, the metrics-rs bridge, a starter-dashboard
  row and the `docs/telemetry.md` rows.
- **SQLite.** New `SqliteRuntime::set_metrics`. `ctx.metrics()` in a
  workflow and the agent counters reach the recorder of the runtime.
  Activities, queries and update replays still record nothing.

No new `WorkflowEvent` variant, no new writer of `harvest_events`, no
migration and no SQL. The emit pushes no command, so a history replays
byte-identically.

Tests: `agent_reversibility` checks that a `Shadow` run, its fan-out
children and a durable op emit series that sum to their reports, and that
a run with no opt-in emits nothing. A second test sends a message to a busy
agent, so the op signal waits while the first op ends. The series still
sum to the state counters across every replayed cycle, and a strict replay
emits nothing. Core unit tests cover the replay gate, the waiting signal
and the metrics-rs bridge. A unit test pins each `kind` and label value.
