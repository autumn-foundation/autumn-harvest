## A tool policy reads that a run is unattended (issue #2929)

`RunInfo` gains `unattended`. The harness sets it from the new
`ModelTurnRequest::unattended`, which the workflow copies from
`AgentTask::unattended`. A heartbeat tick and each woken follow-up segment
are unattended. An app can then narrow such a run beyond the read-only rule,
for example let a tick with `allow_actions` change its workspace and refuse
every other write.

The new request field has `serde(default)` and is skipped when false. A
recorded turn with no field decodes as attended, as it ran. The policy
decision is recorded with the turn, so replay does not change. No
`WorkflowEvent` variant and no migration.

`RunInfo` and `ModelTurnRequest` gain a field, so a struct literal of either
needs `unattended`.

Tests: `a_policy_reads_that_a_tick_is_unattended` and
`a_policy_reads_that_a_followup_segment_is_unattended` in
`crates/autumn-harvest-agent/tests/always_on.rs`.
