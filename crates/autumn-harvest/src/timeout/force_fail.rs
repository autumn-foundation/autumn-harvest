//! Operator force-fail of one hung in-flight activity (issue #765).

use super::locks::lock_workflow_execution_row_and_load_history;
use super::locks::named_activity_has_terminal_event;
use super::locks::pending_activity_id_for_task;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::event::WorkflowEvent;
use crate::models::TaskQueueItem;
use crate::queue;
use crate::store;
use crate::types::ExecutionId;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;

// ---------------------------------------------------------------------------
// Operator force-fail for a single hung in-flight activity (issue #765)
// ---------------------------------------------------------------------------

/// Outcome of a [`force_fail_activity`] call (issue #765).
#[derive(Debug, Clone)]
pub struct ForceFailActivityOutcome {
    /// The task-queue row PK that was (or already had been) force-failed.
    pub task_id: uuid::Uuid,
    /// The queue this task belongs to.
    pub queue_name: String,
    /// The registered activity handler name.
    pub activity_name: String,
    /// `true` when this call performed the force-fail.
    pub forced: bool,
    /// `true` when a prior force-fail was detected — idempotent no-op, zero
    /// writes were performed by this call.
    pub already_forced: bool,
}

/// Pure classification of a task row for [`force_fail_activity`] (issue
/// #765). Decides, from the row's `task_type`, `state`, and stored `error`,
/// which of the endpoint's outcomes applies:
///
/// - `NotAnActivityTask` → `409` (only activity tasks are force-failable —
///   a workflow task existing at the id is a conflict, not a 404).
/// - `AlreadyForced` → idempotent no-op success (`FAILED` row whose stored
///   error is the typed `harvest_activity_failure_v1` envelope with
///   `error_type == OperatorForceFailed`).
/// - `NotRunning` → `409` (PENDING backing-off, COMPLETED, CANCELLED, or
///   FAILED with a *genuine* error). A re-force of a genuinely failed task is
///   a conflict, never the idempotent case.
/// - `Forceable` → the RUNNING happy path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ForceFailClassification {
    /// RUNNING activity task — force-failable.
    Forceable,
    /// FAILED with a prior operator force-fail envelope — idempotent no-op.
    AlreadyForced,
    /// Row exists but is not an activity task (`task_type != 'activity'`).
    NotAnActivityTask,
    /// Any other non-RUNNING state (or FAILED with a genuine error).
    NotRunning,
}

/// The `409` returned when a force-fail target's history already carries a
/// terminal event for the activity. Shared by [`force_fail_activity`]'s
/// id-resolved (`Ok(None)`) and legacy name-resolved branches so the two
/// paths cannot drift apart.
fn terminal_history_conflict(activity_name: &str, task_id: uuid::Uuid) -> HarvestError {
    HarvestError::Config(format!(
        "activity '{activity_name}' (task {task_id}) already has a terminal \
         event recorded in history; refusing to append a second terminal event"
    ))
}

pub(super) fn classify_force_fail_target(
    task_type: &str,
    state: &str,
    stored_error: Option<&str>,
) -> ForceFailClassification {
    if task_type != "activity" {
        return ForceFailClassification::NotAnActivityTask;
    }
    match state {
        "RUNNING" => ForceFailClassification::Forceable,
        "FAILED" => {
            let already_forced = stored_error
                .and_then(crate::failure::parse_typed_payload)
                .is_some_and(|f| f.error_type == crate::failure::ERROR_TYPE_OPERATOR_FORCE_FAILED);
            if already_forced {
                ForceFailClassification::AlreadyForced
            } else {
                ForceFailClassification::NotRunning
            }
        }
        _ => ForceFailClassification::NotRunning,
    }
}

/// Force-fail exactly one in-flight (RUNNING) activity task (issue #765).
///
/// Appends an `ActivityFailed` event with the distinct
/// [`crate::failure::ERROR_TYPE_OPERATOR_FORCE_FAILED`] error type. It uses
/// the **existing** recording path, with no new `WorkflowEvent` variant. It
/// marks the task row `FAILED` with the typed wire envelope. It wakes the
/// parked workflow task, so the owning workflow moves to its own
/// failure/compensation path within one worker poll cycle. The workflow is
/// *not* terminated. The forced failure is non-retryable by construction. So
/// every remaining retry attempt is skipped, whatever the retry policy.
///
/// # Semantics
///
/// - Everything runs inside **one transaction**, in the documented lock
///   order for `harvest_task_queue`: execution row FIRST via `FOR UPDATE`,
///   then the task row. [`enforce_activity_timeout`] and the
///   `finalize_activity_*` paths of the worker use the same order. So a
///   concurrent late worker result serializes with this call.
/// - **Late results are ignored.** After this commits, the row is `FAILED`
///   and the activity is not pending. A late `Ok` writes nothing, because its
///   claim is lost (issue #1789). A late retryable `Err` cannot requeue the
///   `FAILED` row. A late non-retryable `Err` no-ops in the terminal-history
///   and row-state guards of `finalize_activity_failure`.
/// - **Idempotent**: a repeat call on an already-forced task returns `Ok`
///   with `already_forced: true` and performs zero writes. That holds even
///   after the owning run has sealed. The woken workflow consumes the forced
///   failure and reaches its own terminal state: the *expected* aftermath of
///   a force-fail. So a lost-response retry must not flip to the terminal 409
///   below.
/// - **Pause is NOT a blocker, on purpose**: in-flight enforcement is
///   pause-blind, like the Heartbeat/StartToClose posture in
///   [`pause_suppresses_timeout_enforcement`]. A hung activity of a paused
///   execution can still be force-failed. The wake is recorded durably, and
///   the PAUSED claim gate defers it until resume.
/// - **No DLQ row** is inserted. `finalize_activity_failure` also inserts no
///   DLQ row for activity failures, on purpose. An activity DLQ entry cannot
///   replay once a terminal `ActivityFailed` event exists.
/// - **Terminal executions are guarded**: the owning execution can already
///   be terminal per [`crate::erase::is_terminal_state`]
///   (`COMPLETED`/`FAILED`/`CANCELLED`/`TIMED_OUT`/`CONTINUED_AS_NEW`/
///   `TERMINATED`). This then returns a `409` conflict and does not touch the
///   task row. The history of a sealed run must never grow another
///   `ActivityFailed` after its terminal event. A plain workflow failure does
///   NOT fail open activity rows. So a stray `RUNNING` activity row on a
///   terminal execution is reachable, and this guard is load-bearing. The
///   idempotent already-forced short-circuit wins over this guard. Take a
///   retried fail-now whose first call succeeded and sealed the run. It still
///   returns the documented no-op success (`already_forced: true`, zero
///   writes). Only a row that is not already forced reports the conflict.
/// - The row can still be `RUNNING` while history already has a terminal
///   event for the activity. [`enforce_activity_timeout`] treats that state as
///   a no-op. This returns a `409` conflict and does not append. The
///   invariant: a second terminal event for one `activity_id` is never
///   appended. Engine paths are believed unable to reach this state, because
///   every terminal-event appender flips the row in the same locked
///   transaction. So the `409` is a defensive invariant guard. The stuck
///   `RUNNING` row reconciles only if the in-flight worker attempt returns.
/// - **Workflow-level retry (issue #523) interaction**: the owning workflow
///   can have a workflow-level retry policy and propagate this error to
///   workflow failure. The run then retries fresh, and the activity is
///   dispatched again. Use cancel/terminate to stop the run.
///
/// # Errors
///
/// - [`HarvestError::NotFound`] (→ 404) — unknown execution, unknown task
///   id, or a task belonging to a different workflow.
/// - [`HarvestError::Config`] (→ 409 via `conflict_from`): the owning
///   execution is already terminal, or the task is a workflow task. It is
///   also returned for any non-RUNNING state other than the idempotent
///   already-forced case.
/// - [`HarvestError::Database`] — Postgres error.
#[allow(clippy::too_many_lines)]
pub async fn force_fail_activity(
    conn: &mut AsyncPgConnection,
    workflow_exec_id: uuid::Uuid,
    task_id: uuid::Uuid,
    reason: Option<&str>,

    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<ForceFailActivityOutcome> {
    use crate::failure::IntoActivityErrorString;
    use crate::schema::harvest_task_queue::dsl;

    let exec_id = ExecutionId::from_uuid(workflow_exec_id);
    let reason = reason.map(str::to_owned);

    // `wake_workflow_task` below raises a dispatch hint (issue #1429). The
    // scope ties its publish to this transaction's commit.
    crate::dispatch::buffered_settled(Box::pin(
        conn.transaction::<ForceFailActivityOutcome, HarvestError, _>(async |conn| {
            // Lock ordering (harvest_task_queue convention, see the comment in
            // `enforce_external_task_timeouts`): execution row FIRST, then the
            // task row.
            let (execution, history) =
                lock_workflow_execution_row_and_load_history(conn, exec_id, codecs).await?;

            let task: Option<TaskQueueItem> = dsl::harvest_task_queue
                .filter(dsl::id.eq(task_id))
                .filter(dsl::workflow_exec_id.eq(Some(workflow_exec_id)))
                .for_update()
                .select(TaskQueueItem::as_select())
                .first(conn)
                .await
                .optional()
                .map_err(crate::error::database_error)?;
            let Some(task) = task else {
                return Err(HarvestError::NotFound(format!(
                    "activity task {task_id} not found for workflow {workflow_exec_id}"
                )));
            };

            let classification =
                classify_force_fail_target(&task.task_type, &task.state, task.error.as_deref());

            // Idempotent short-circuit, checked BEFORE the terminal-execution
            // guard below on purpose. After a force-fail, the woken workflow
            // usually consumes the forced `ActivityFailed` and seals its own
            // run (often FAILED) within one poll cycle. An operator or script
            // retry after a lost response would otherwise flip from the
            // documented idempotent no-op to the terminal 409. Both paths
            // write nothing, so this never grows the history of a sealed run
            // (PR #974).
            if classification == ForceFailClassification::AlreadyForced {
                return Ok(ForceFailActivityOutcome {
                    task_id,
                    queue_name: task.queue_name.clone(),
                    activity_name: task.activity_name.clone().unwrap_or_default(),
                    forced: false,
                    already_forced: true,
                });
            }

            // Terminal-execution guard: the history of a sealed run must never
            // grow another `ActivityFailed` after its terminal event. A plain
            // workflow failure does NOT fail open activity rows, so a stray
            // RUNNING row on a FAILED execution is reachable. This runs after
            // the task-existence check, so an unknown task id reports `404`
            // first. It also runs after the zero-write already-forced
            // short-circuit above. A retried fail-now stays idempotent after
            // the run seals.
            if crate::erase::is_terminal_state(&execution.state) {
                return Err(HarvestError::Config(format!(
                    "workflow execution {workflow_exec_id} is already terminal ({}); \
                 its activities cannot be force-failed",
                    execution.state
                )));
            }

            match classification {
                ForceFailClassification::AlreadyForced => {
                    unreachable!(
                        "AlreadyForced is short-circuited above, before the \
                     terminal-execution guard"
                    );
                }
                ForceFailClassification::NotAnActivityTask => {
                    return Err(HarvestError::Config(format!(
                        "task {task_id} is a '{}' task, not an activity task — only \
                     in-flight activity tasks can be force-failed",
                        task.task_type
                    )));
                }
                ForceFailClassification::NotRunning => {
                    return Err(HarvestError::Config(format!(
                        "activity task {task_id} is in state '{}', not RUNNING — only \
                     in-flight (RUNNING) activity tasks can be force-failed",
                        task.state
                    )));
                }
                ForceFailClassification::Forceable => {}
            }

            let Some(activity_name) = task.activity_name.clone() else {
                return Err(HarvestError::Config(format!(
                    "activity task {task_id} carries no activity_name; its pending \
                 history event cannot be resolved for a force-fail"
                )));
            };

            // A terminal event in history while the row is still RUNNING is
            // believed unreachable from engine paths. Every terminal-event
            // appender flips the row in the same locked transaction. If it
            // ever occurs, for example after manual surgery, an append here
            // could double-terminal the activity. Refuse with a
            // defensive-invariant `409` conflict. `enforce_activity_timeout`
            // treats the same edge as a no-op. The stuck RUNNING row
            // reconciles only if the in-flight worker attempt returns.
            let activity_id =
                match pending_activity_id_for_task(&history.events, &task, &activity_name) {
                    Ok(Some(id)) => id,
                    Ok(None) => {
                        return Err(terminal_history_conflict(&activity_name, task_id));
                    }
                    // Legacy rows (`activity_id = NULL`) resolve through the
                    // name-based fallback, whose `NotFound` cannot distinguish
                    // "never scheduled" from "already terminal". Map the
                    // terminal-in-history case onto the same documented `409` as
                    // the `Ok(None)` branch above instead of letting it
                    // `?`-propagate as a `404`. `pending_activity_id_for_task`
                    // itself is deliberately unchanged — its other callers
                    // (worker finalize, broken-session reclaim) depend on the
                    // current contract.
                    Err(HarvestError::NotFound(_))
                        if task.activity_id.is_none()
                            && named_activity_has_terminal_event(
                                &history.events,
                                &activity_name,
                            ) =>
                    {
                        return Err(terminal_history_conflict(&activity_name, task_id));
                    }
                    Err(e) => return Err(e),
                };

            // Derive both persisted forms from one typed failure: the wire
            // envelope on the task row, and the event fields decoded through
            // `parse_error_payload_full`. `worker::finalize_activity_failure`
            // uses the same decoder, so the two recording paths cannot diverge.
            let envelope =
                crate::failure::ActivityFailure::operator_force_failed(reason.as_deref())
                    .into_error_payload();
            let parsed = crate::failure::parse_error_payload_full(&envelope);
            let failed_event = WorkflowEvent::ActivityFailed {
                activity_id,
                error: parsed.message,
                attempt: crate::worker::task_attempt(&task),
                error_type: parsed.error_type,
                non_retryable: parsed.non_retryable,
                details: parsed.details,
            };
            store::append_events_with_codecs(
                conn,
                exec_id,
                &[failed_event],
                history.next_event_id,
                codecs,
            )
            .await?;
            queue::fail_task(conn, task.id, &envelope).await?;
            queue::wake_workflow_task(conn, exec_id).await?;

            Ok(ForceFailActivityOutcome {
                task_id,
                queue_name: task.queue_name,
                activity_name,
                forced: true,
                already_forced: false,
            })
        }),
    ))
    .await
}
