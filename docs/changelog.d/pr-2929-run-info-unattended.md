## A tool policy reads that a run is unattended (issue #2929)

`RunInfo` gains `unattended`. The harness sets it from the new
`ModelTurnRequest::unattended`, which the workflow copies from
`AgentTask::unattended`. A heartbeat tick and each woken follow-up segment
are unattended. An app can then narrow such a run beyond the read-only rule,
for example let a tick with `allow_actions` change its workspace and refuse
every other write.

The new request field has `serde(default)` and is skipped when false.
Strict replay compares the raw input of each activity, so the field sits
behind the patch `agent_unattended_turn`. Only an unattended segment asks
the gate, so an attended run records no marker. A history from before the
gate has no marker, so its turns replay without the field, as they ran. No
`WorkflowEvent` variant and no migration.

`RunInfo` and `ModelTurnRequest` gain a field, so a struct literal of either
needs `unattended`.

Tests: `a_policy_reads_that_a_tick_is_unattended`,
`a_policy_reads_that_a_followup_segment_is_unattended`,
`an_unattended_history_from_before_the_field_still_replays` and
`an_attended_run_records_no_unattended_marker` in
`crates/autumn-harvest-agent/tests/always_on.rs`.
