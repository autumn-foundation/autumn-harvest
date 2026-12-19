//! The write of an activity result back to its workflow.

use super::activity_enqueue::task_writes_result;
use super::activity_start::{claim_of_task, log_lease_lost};
use super::activity_timeout::{
    ScheduleToCloseTimeoutOutcome, owning_execution_is_paused,
    record_schedule_to_close_activity_timeout, schedule_to_close_deadline_exceeded,
};
use super::finalize::{finalize_activity_completion_write, finalize_activity_failure_write};
use super::retry_timing::next_retry_delay;
use super::suspended::fail_execution_on_error;
use crate::error::{HarvestError, HarvestResult};
use crate::models::TaskQueueItem;
use crate::policy::RetryPolicy;
use crate::queue;
use crate::types::{ActivityExecId, ExecutionId};
use diesel_async::AsyncPgConnection;
use std::time::Duration;

/// Writes the result of one activity attempt under its claim.
///
/// A success completes the activity, unless it breaks the result cap or the
/// reserved result key. Those cases fail the activity as non-retryable. A
/// failure requeues the task for a retry while the policy allows one and the
/// `schedule_to_close` deadline holds. Otherwise it fails the activity. A
/// value of `0` for `max_result_bytes` turns the cap off.
///
/// Returns [`queue::ClaimWrite::LeaseLost`] when a later claim holds the task.
/// The write then changes nothing.
///
/// # Errors
///
/// Returns a database error when a write fails. When the retry delay is out
/// of range, it fails the execution through [`fail_execution_on_error`] and
/// returns the error.
#[allow(clippy::too_many_lines)]
#[allow(clippy::too_many_arguments)]
pub(super) async fn handle_activity_result(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    worker_id: &str,
    retry_policy: Option<&crate::policy::RetryPolicy>,
    activity_result: Result<serde_json::Value, String>,
    max_result_bytes: u64,
    activity_name_for_cap: &str,
    offloader: Option<&crate::payload_store::PayloadOffloader>,
    metrics: &dyn crate::telemetry::MetricsRecorder,
    retry_after_ceiling: Duration,
    // Issue #1243: configured codecs, so this write encodes under the
    // same registry replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
    // Issue #1986: whether the row asks for a result writer.
    result_writer: bool,
    // Issue #1986: the result writer's reference, written before the call.
    stored: Option<&crate::fan_out::StoredResult>,
    // Issue #1996: the LLM calls a completion writes with its event.
    llm_calls: &[crate::llm_ledger::LlmCall],
    // Issue #3073: the write ledger entries a completion stores with its
    // event.
    staged_writes: Option<&crate::write_ledger::StagedWrites>,
) -> HarvestResult<queue::ClaimWrite> {
    match activity_result {
        // Issue #1986: a writer row that this worker cannot write records the
        // value inline. A value that carries the reserved key would then read
        // as a reference, so it fails instead (compare issue #1758).
        Ok(output)
            if stored.is_none()
                && result_writer
                && output.get(crate::fan_out::STORED_RESULT_KEY).is_some() =>
        {
            use crate::failure::IntoActivityErrorString as _;
            let error = crate::failure::ActivityFailure::non_retryable(
                "ReservedResultKey",
                format!(
                    "activity '{activity_name_for_cap}' result carries the reserved key \
                     '{}' and this worker has no PayloadStore to write it",
                    crate::fan_out::STORED_RESULT_KEY
                ),
            )
            .into_error_payload();
            finalize_activity_failure_write(conn, task, exec_id, activity_id, &error, codecs).await
        }
        Ok(output) => {
            let observed_bytes = serde_json::to_string(&output).map_or(0, |s| s.len() as u64);
            // Issue #524: the offloader moves an over-threshold result into a
            // small reference envelope, so it does not trip the #252 result cap.
            // Issue #1986: a stored result is already out of line.
            let offload_applies =
                stored.is_some() || offloader.is_some_and(|o| observed_bytes > o.threshold());
            if max_result_bytes > 0 && observed_bytes > max_result_bytes && !offload_applies {
                use crate::failure::IntoActivityErrorString as _;
                let error = crate::failure::ActivityFailure::non_retryable(
                    "PayloadTooLarge",
                    format!(
                        "activity '{activity_name_for_cap}' result exceeds cap: \
                         {observed_bytes} bytes (cap {max_result_bytes} bytes)"
                    ),
                )
                .into_error_payload();
                return finalize_activity_failure_write(
                    conn,
                    task,
                    exec_id,
                    activity_id,
                    &error,
                    codecs,
                )
                .await;
            }
            finalize_activity_completion_write(
                conn,
                task,
                exec_id,
                activity_id,
                output,
                offloader,
                codecs,
                stored,
                llm_calls,
                staged_writes,
            )
            .await
        }
        Err(error) => {
            // The panic counter (issue #782) is not emitted here. The caller
            // emits it once through `record_activity_panic_once`, because the
            // result write can run more than once (issue #1788).
            let delay_result = next_retry_delay(task, &error, retry_policy, retry_after_ceiling);
            let delay =
                fail_execution_on_error(conn, task, worker_id, delay_result, codecs).await?;

            if let Some(delay) = delay {
                // Pre-retry deadline check (issue #378): fail with
                // ScheduleToClose instead of requeuing when the
                // schedule_to_close deadline would pass before the next attempt
                // starts. The exception is a PAUSED owning execution (issue
                // #609, AC5). The pause suspends the deadline clock, so requeue
                // normally and let the resume-time shift push the deadline
                // forward.
                if schedule_to_close_deadline_exceeded(conn, task, delay).await?
                    && !owning_execution_is_paused(conn, exec_id).await?
                {
                    match record_schedule_to_close_activity_timeout(
                        conn,
                        task,
                        exec_id,
                        activity_id,
                        delay,
                        codecs,
                    )
                    .await?
                    {
                        ScheduleToCloseTimeoutOutcome::Handled => {
                            return Ok(queue::ClaimWrite::Applied);
                        }
                        // Issue #1815: the outcome window skips a lost lease,
                        // so a stale attempt is not counted as this worker's.
                        ScheduleToCloseTimeoutOutcome::ClaimLost => {
                            log_lease_lost(task, "activity schedule-to-close timeout");
                            return Ok(queue::ClaimWrite::LeaseLost);
                        }
                        // Stale claim-time snapshot: a concurrent pause/resume
                        // cycle shifted the row's deadline forward (issue
                        // #609). The attempt still has budget, so fall through
                        // to the normal requeue below.
                        // ExecutionPaused is the sibling race: a pause
                        // committed after the non-locking gate above and was
                        // caught under the execution row lock. Pause suspends
                        // the deadline clock, so requeue normally. The claim
                        // gate freezes the PENDING row, and resume shifts its
                        // deadline forward.
                        ScheduleToCloseTimeoutOutcome::DeadlineShifted
                        | ScheduleToCloseTimeoutOutcome::ExecutionPaused => {}
                    }
                }
                // Store the human-readable error for ActivityContext::previous_failure()
                // on the next attempt. Typed payloads are unwrapped to their message.
                let previous_error = crate::failure::parse_error_payload_full(&error).message;
                // AC2 (issue #528): the retry counter fires only after the
                // schedule_to_close deadline check passes. So a deadline-killed
                // attempt is NOT counted as a scheduled retry. It also fires
                // only when the DB requeue actually succeeds, which avoids
                // inflating the counter on transient DB errors or stale task
                // state. A lost lease is a no-op (issue #1789). It must not
                // count as a retry, and it must not requeue a later claim.
                let claim = claim_of_task(task)?;
                let write =
                    queue::requeue_claimed_task_for_retry(conn, &claim, delay, &previous_error)
                        .await?;
                if write == queue::ClaimWrite::Applied {
                    metrics.record_activity_retried(activity_name_for_cap, &task.queue_name);
                } else {
                    log_lease_lost(task, "activity retry requeue");
                }
                return Ok(write);
            }

            finalize_activity_failure_write(conn, task, exec_id, activity_id, &error, codecs).await
        }
    }
}

/// Write one activity attempt's result through the normal finalization.
///
/// Tests use it to check the claim fence (issue #1788). It applies no result
/// size cap, no offloader and no metrics. The execution and activity ids come
/// from `task`. It returns [`queue::ClaimWrite::LeaseLost`] when a peer holds
/// the claim.
///
/// # Errors
///
/// [`HarvestError::Config`] when `task` has no execution or activity id.
/// Otherwise see `handle_activity_result`.
#[doc(hidden)]
pub async fn write_activity_result_for_task(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    retry_policy: Option<&RetryPolicy>,
    result: Result<serde_json::Value, String>,
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<queue::ClaimWrite> {
    let (Some(exec_uuid), Some(activity_uuid)) = (task.workflow_exec_id, task.activity_id) else {
        return Err(HarvestError::Config(format!(
            "task {} has no execution or activity id",
            task.id
        )));
    };
    let exec_id = ExecutionId::from_uuid(exec_uuid);
    let activity_id = ActivityExecId::from_uuid(activity_uuid);
    handle_activity_result(
        conn,
        task,
        exec_id,
        activity_id,
        worker_id,
        retry_policy,
        result,
        0,
        task.activity_name.as_deref().unwrap_or_default(),
        None,
        &crate::telemetry::NoOpMetrics,
        crate::builder::DEFAULT_RETRY_AFTER_CEILING,
        codecs,
        task_writes_result(task, codecs),
        None,
        &[],
        None,
    )
    .await
}
