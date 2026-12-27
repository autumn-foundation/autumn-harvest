//! External activities and remote tasks.

use crate::context::WorkflowContext;
use crate::context::command::WorkflowCommand;
use crate::error::{HarvestError, HarvestResult, PayloadKind};
use crate::types::ExternalActivityToken;
use serde_json::Value;
use tokio::sync::oneshot;

impl WorkflowContext {
    // ── External activity completion ───────────────────────────────────

    /// Schedule an activity that completes when an *external* system delivers
    /// a result via the management API task-token endpoint.
    ///
    /// Unlike [`execute_activity_raw`](Self::execute_activity_raw), external
    /// activities do **not** occupy a worker slot — the workflow suspends until
    /// an operator or third-party service posts to
    /// `POST /activities/external/{token}/complete` or `/fail`.
    ///
    /// The scheduling step generates a durable, opaque **task token** (UUID)
    /// embedded in event history. On replay the recorded outcome is returned
    /// without contacting anything external. The first two bytes of the
    /// token encode the shard of the run, as the execution id does.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::NonDeterministic`] if the activity name recorded in
    ///   history does not match `name`.
    /// - [`HarvestError::ActivityFailed`] if the recorded history shows a failure.
    /// - [`HarvestError::Timeout`] if the schedule-to-close deadline expired.
    /// - [`HarvestError::Cancelled`] if the result channel is dropped.
    ///
    /// # Panics
    ///
    /// Panics if the internal matcher or commands mutex is poisoned.
    pub async fn execute_activity_external(
        &self,
        name: &str,
        input: Value,
        queue: &str,
        schedule_to_close_secs: u64,
    ) -> HarvestResult<Value> {
        use crate::replay::HistoryMatch;

        let history_match = self.match_history(|m| m.match_external_activity(name));

        match history_match {
            HistoryMatch::Matched { output } => Ok(output),

            HistoryMatch::Failed {
                error,
                attempt,
                error_type,
                details,
                // Activity failures do not carry the workflow-level non_retryable
                // flag on this path; it is consumed only by child-workflow matches.
                non_retryable: _,
            } => Err(HarvestError::ActivityFailed {
                name: name.to_string(),
                attempt,
                error_type,
                details,
                source: error.into(),
            }),

            HistoryMatch::TimedOut { timeout_type } => Err(HarvestError::Timeout {
                timeout_type,
                task_name: name.to_string(),
            }),

            HistoryMatch::Diverged {
                expected,
                actual,
                event_index,
            } => Err(self.nd_error(
                format!("external activity mismatch: expected {expected}, got {actual}"),
                event_index,
                Some(expected),
                Some(actual),
            )),

            HistoryMatch::AwaitingExternalCompletion { activity_id, token } => {
                // Already recorded — re-emit idempotently so the worker confirms
                // the lookup-table entry is present, then suspend until the
                // external completion triggers a re-run.
                let (tx, rx) = oneshot::channel();
                self.push_command(WorkflowCommand::ScheduleExternalActivity {
                    activity_id,
                    token,
                    name: name.to_string(),
                    input,
                    queue: queue.to_string(),
                    schedule_to_close_secs,
                    result_tx: tx,
                });
                match rx.await {
                    Ok(Ok(output)) => Ok(output),
                    Ok(Err(error)) => Err(HarvestError::activity_failed(name, 1, &error)),
                    Err(_) => Err(HarvestError::Cancelled(format!(
                        "external activity '{name}' cancelled: result channel dropped"
                    ))),
                }
            }

            HistoryMatch::NoMatch => {
                self.check_payload_depth(PayloadKind::ActivityInput, Some(name), &input)?;
                self.check_strict_replay_no_match(&format!("ExternalActivityScheduled({name})"))?;

                // First time — generate a fresh token and schedule. The token
                // names the shard of the run, so a token route finds the run
                // without a scan.
                let activity_id = self.next_activity_id();
                let token = ExternalActivityToken::new_for_shard(self.exec_id.shard());
                let (tx, rx) = oneshot::channel();
                self.push_command(WorkflowCommand::ScheduleExternalActivity {
                    activity_id,
                    token,
                    name: name.to_string(),
                    input,
                    queue: queue.to_string(),
                    schedule_to_close_secs,
                    result_tx: tx,
                });
                match rx.await {
                    Ok(Ok(output)) => Ok(output),
                    Ok(Err(error)) => Err(HarvestError::activity_failed(name, 1, &error)),
                    Err(_) => Err(HarvestError::Cancelled(format!(
                        "external activity '{name}' cancelled: result channel dropped"
                    ))),
                }
            }

            HistoryMatch::ActivityInProgress { .. }
            | HistoryMatch::ChildInProgress { .. }
            | HistoryMatch::LocalActivityInProgress { .. }
            | HistoryMatch::ExternalSignalInProgress { .. }
            | HistoryMatch::ExternalSignalFailed { .. }
            | HistoryMatch::ExternalCancelInProgress { .. }
            | HistoryMatch::ExternalCancelFailed { .. }
            | HistoryMatch::ExternalAwaitInProgress { .. }
            | HistoryMatch::ExternalAwaitFailed { .. }
            | HistoryMatch::DetachedChildSpawned { .. } => {
                unreachable!(
                    "match_external_activity never returns ChildInProgress, \
                     LocalActivityInProgress, or ExternalSignalInProgress"
                )
            }
        }
    }

    /// Call a task on a remote MCP or A2A server and wait for it to end
    /// (issue #2006).
    ///
    /// The start activity records the remote task handle. An external
    /// activity then journals the handle as a task token, and the workflow
    /// suspends with no worker slot. A
    /// [`RemoteTaskPoller`](crate::remote_task::RemoteTaskPoller) or a push
    /// settles the token. Replay reads both steps from history.
    ///
    /// A tool result with `isError: true` returns `Ok` with
    /// [`is_error`](crate::remote_task::RemoteTaskOutcome::is_error) set.
    /// See `docs/remote-tasks.md`.
    ///
    /// # Errors
    ///
    /// - [`HarvestError::ActivityFailed`] when the start fails, or when the
    ///   remote server fails or cancels the task.
    /// - [`HarvestError::Timeout`] when the task does not end within
    ///   [`RemoteTaskCall::timeout`](crate::remote_task::RemoteTaskCall::timeout).
    /// - [`HarvestError::NonDeterministic`] when history does not match.
    /// - [`HarvestError::Serialization`] when a recorded value does not decode.
    pub async fn call_remote_task(
        &self,
        call: &crate::remote_task::RemoteTaskCall,
    ) -> HarvestResult<crate::remote_task::RemoteTaskOutcome> {
        crate::remote_task::call(self, call).await
    }
}
