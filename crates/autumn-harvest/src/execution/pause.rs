//! Pause of a workflow execution.

use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

use super::params::DeferredCancelState;
use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::event::WorkflowEvent;
use crate::models::WorkflowExecution;
use crate::queue;
use crate::schema::harvest_workflow_executions;
use crate::store;
use crate::types::ExecutionId;

/// Maximum length of an operator-supplied pause reason (issue #383).
pub const MAX_PAUSE_REASON_LEN: usize = 500;

/// Result of a workflow pause request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PausedWorkflowExecution {
    /// Paused workflow execution ID.
    pub exec_id: ExecutionId,
    /// Execution state after the request (always `"PAUSED"`).
    pub state: String,
    /// Stored pause reason, if any.
    pub reason: Option<String>,
    /// Actor that requested the pause.
    pub actor: String,
    /// `true` when this request performed the `RUNNING → PAUSED` transition;
    /// `false` when the execution was already paused (idempotent).
    pub newly_paused: bool,
    /// When the pause took effect (issue #609): the timestamp recorded by this
    /// request, or the original pause instant for an idempotent repeat.
    pub paused_at: Option<jiff::Timestamp>,
    /// Workflow type name (for per-workflow metrics without a re-query).
    pub workflow_name: String,
    /// Task queue the execution was dispatched on.
    pub queue_name: String,
}

/// Result of a workflow resume request.
#[derive(Debug, Clone, PartialEq)]
pub struct ResumedWorkflowExecution {
    /// Resumed workflow execution ID.
    pub exec_id: ExecutionId,
    /// Execution state after the request (`"RUNNING"` after a real resume; the
    /// unchanged current state after a no-op resume of a non-paused run).
    pub state: String,
    /// Actor that requested the resume.
    pub actor: String,
    /// Wall-clock seconds the execution spent paused (`0.0` for a no-op).
    pub pause_duration_secs: f64,
    /// `true` when this request performed the `PAUSED → RUNNING` transition;
    /// `false` when the execution was not paused and nothing was mutated
    /// (idempotent no-op, issue #609 AC7).
    pub newly_resumed: bool,
    /// Workflow type name (for per-workflow metrics without a re-query).
    pub workflow_name: String,
    /// Task queue the execution was dispatched on.
    pub queue_name: String,
}

/// Returns `true` when a pause that started at `paused_at` has exceeded the
/// bounded-pause ceiling `max` as of `now` (issue #383).
///
/// Pure helper used by the auto-resume scanner so the expiry decision can be
/// unit-tested without a database. A non-positive `max` is treated as "expire
/// immediately" so a misconfigured zero ceiling does not strand a paused
/// execution forever.
#[must_use]
pub fn pause_timeout_exceeded(
    paused_at: jiff::Timestamp,
    now: jiff::Timestamp,
    max: std::time::Duration,
) -> bool {
    // An overflowing ceiling (absurdly large) effectively never expires → false.
    jiff::SignedDuration::try_from(max).is_ok_and(|max| now - paused_at >= max)
}

/// Reject a pause while a deferred cancel is pending (issue #1984).
///
/// A paused run claims no task, so its open block cannot close. A pending
/// cancel would then wait without end.
fn reject_pause_with_pending_cancel(
    exec_id: ExecutionId,
    events: &[WorkflowEvent],
) -> HarvestResult<()> {
    if DeferredCancelState::of(events).requested.is_some() {
        return Err(HarvestError::Config(format!(
            "workflow execution {exec_id} has a pending cancel; it completes when its \
             non-cancellable block closes, so the run cannot be paused"
        )));
    }
    Ok(())
}

/// Pause a running workflow execution (issue #383).
///
/// Pausing is a durable, **non-terminal** transition: it appends a
/// [`WorkflowEvent::WorkflowExecutionPaused`] event, marks the execution
/// `PAUSED`, and records the pause audit metadata. The executor enforces the
/// pause at the claim layer. A workflow task of a `PAUSED` execution is never
/// claimed, so no new commands are dispatched. In-flight activities
/// continue to completion; their results are recorded normally and remain
/// queued behind the pause until [`resume_workflow_execution`].
///
/// Repeating the request against an already-paused execution is idempotent and
/// does not append a second event.
///
/// # Errors
///
/// - [`HarvestError::NotFound`] when the execution does not exist (→ 404).
/// - [`HarvestError::Config`] when the execution is already terminal (→ 409),
///   or the reason exceeds [`MAX_PAUSE_REASON_LEN`] (→ 400).
/// - [`HarvestError::Database`] for persistence failures.
pub async fn pause_workflow_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    reason: Option<&str>,
    actor: &str,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<PausedWorkflowExecution> {
    let actor = if actor.trim().is_empty() {
        "anonymous".to_string()
    } else {
        actor.trim().to_string()
    };
    let reason = reason.map(str::trim).filter(|r| !r.is_empty());
    if let Some(r) = reason
        && r.chars().count() > MAX_PAUSE_REASON_LEN
    {
        return Err(HarvestError::Config(format!(
            "pause reason exceeds {MAX_PAUSE_REASON_LEN} characters"
        )));
    }
    let reason = reason.map(ToOwned::to_owned);

    let paused_at = Timestamp::now();
    let result = Box::pin(
        conn.transaction::<PausedWorkflowExecution, HarvestError, _>(async |conn| {
            let reason = reason.clone();
            let actor = actor.clone();
            let execution = harvest_workflow_executions::table
                .find(exec_id.as_uuid())
                .select(WorkflowExecution::as_select())
                .for_update()
                .first(conn)
                .await
                .optional()
                .map_err(database_error)?
                .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))?;

            match execution.state.as_str() {
                "RUNNING" => {}
                "PAUSED" => {
                    return Ok(PausedWorkflowExecution {
                        exec_id,
                        state: "PAUSED".to_string(),
                        reason: execution.pause_reason,
                        actor: execution.pause_actor.unwrap_or(actor),
                        newly_paused: false,
                        paused_at: execution.paused_at,
                        workflow_name: execution.workflow_name,
                        queue_name: execution.queue_name,
                    });
                }
                state => {
                    return Err(HarvestError::Config(format!(
                        "workflow execution {exec_id} is already terminal ({state})"
                    )));
                }
            }

            // Undecoded: this reads `next_event_id` and the event types only
            // (see the loader's docs).
            let history = store::load_history_undecoded(conn, exec_id).await?;
            reject_pause_with_pending_cancel(exec_id, &history.events)?;
            store::append_events(
                conn,
                exec_id,
                &[WorkflowEvent::WorkflowExecutionPaused {
                    paused_at,
                    reason: reason.clone(),
                    actor: actor.clone(),
                }],
                history.next_event_id,
            )
            .await?;

            let updated =
                diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
                    .filter(harvest_workflow_executions::state.eq("RUNNING"))
                    .set((
                        harvest_workflow_executions::state.eq("PAUSED"),
                        harvest_workflow_executions::paused_at.eq(Some(paused_at).to_diesel()),
                        harvest_workflow_executions::pause_reason.eq(reason.clone()),
                        harvest_workflow_executions::pause_actor.eq(Some(actor.clone())),
                    ))
                    .execute(conn)
                    .await
                    .map_err(database_error)?;

            if updated == 0 {
                return Err(HarvestError::Config(format!(
                    "workflow execution {exec_id} is no longer running"
                )));
            }

            Ok(PausedWorkflowExecution {
                exec_id,
                state: "PAUSED".to_string(),
                reason,
                actor,
                newly_paused: true,
                paused_at: Some(paused_at),
                workflow_name: execution.workflow_name,
                queue_name: execution.queue_name,
            })
        }),
    )
    .await?;

    crate::telemetry::emit_workflow_paused(
        metrics,
        result.newly_paused,
        &result.workflow_name,
        &result.queue_name,
    );

    Ok(result)
}

/// SQL for [`release_claim_if_workflow_paused`], exposed for shape tests.
///
/// One statement. It takes a fresh `READ COMMITTED` snapshot. It sees any
/// pause committed before it began.
///
/// Restores `attempt`. The task never ran, so a hold must not consume retry
/// budget. The queue-pause and activity-pause siblings do the same.
///
/// Scoped to `task_type = 'workflow'`. A pause holds new workflow dispatch
/// only. An activity task can carry the same `workflow_exec_id`. This
/// statement must never release that activity task. See
/// [`pause_workflow_execution`]'s doc comment: the hold does not block
/// in-flight or pending activities.
#[must_use]
pub const fn release_claim_if_workflow_paused_query() -> &'static str {
    concat!(
        "UPDATE harvest_task_queue \
         SET state = 'PENDING', \
             worker_id = NULL, \
             started_at = NULL, \
             attempt = GREATEST(attempt - 1, 0) \
         WHERE id = $1 AND ",
        crate::row_guard::row_guard_sql!(
            "state = 'RUNNING' AND worker_id = $2 AND task_type = 'workflow'"
        ),
        " AND EXISTS (SELECT 1 FROM harvest_workflow_executions e \
           WHERE e.id = harvest_task_queue.workflow_exec_id \
             AND e.state = 'PAUSED')"
    )
}

/// Releases a just-claimed workflow task back to `PENDING` when its owning
/// execution turns out to be paused (issue #1640).
///
/// # Why a second statement is required
///
/// The claim is a single CTE statement. Under `READ COMMITTED`, its whole
/// body — including the anti-join against `harvest_workflow_executions` —
/// evaluates against **one snapshot taken at statement start**. A
/// [`pause_workflow_execution`] commit landing after that snapshot stays
/// invisible to it. A claim already in flight can then still move its task to
/// `RUNNING`. It hands the task to a worker that dispatches into the pause.
/// Re-checking in a **fresh statement** gets a fresh snapshot. The cost is one
/// indexed probe per *successful workflow claim*. A pause committed before
/// this re-check's statement begins always wins.
///
/// # Residual window (deliberate)
///
/// This re-check's verdict is authoritative as of *its own snapshot*, not
/// through commit. This is the same accepted trade-off as
/// [`crate::activity_pause::release_claim_if_activity_paused`]. A pause can
/// commit in the window between this statement and the claim transaction's
/// `COMMIT`. The operator can see it acknowledged, while one already-claimed
/// task still dispatches.
///
/// Queue pause closes that last window with a shared advisory lock on the
/// queue key (issue #619). This path deliberately does not, for the same
/// reasons that check gave. The two-argument advisory keyspace is single-user
/// for `queue_pause`. The single-argument keyspace is already shared by five
/// subsystems on this same hot claim path. The exposure here is a
/// sub-millisecond window. It is bounded to at most one already-claimed task
/// per racing worker. The leaked task's *next* attempt is held like any
/// other.
///
/// Returns `true` when the claim was released (the caller must behave as if
/// no task was claimed).
///
/// # Errors
///
/// Returns [`crate::error::HarvestError::Database`] on query failure.
pub async fn release_claim_if_workflow_paused(
    conn: &AsyncPgConnection,
    task_id: Uuid,
    worker_id: &str,
) -> HarvestResult<bool> {
    queue::release_claim_via(
        conn,
        release_claim_if_workflow_paused_query(),
        task_id,
        worker_id,
    )
    .await
}

#[cfg(test)]
mod workflow_pause_recheck_tests {
    use super::release_claim_if_workflow_paused_query;

    /// A hold must never consume retry budget: the release restores the
    /// attempt the claim incremented. Scoped to `task_type = 'workflow'` so an
    /// activity row sharing the paused execution's `workflow_exec_id` is never
    /// released by this statement (issue #1640).
    #[test]
    fn release_claim_restores_the_attempt_and_is_scoped_to_workflow_rows() {
        let sql = release_claim_if_workflow_paused_query();
        assert!(sql.contains("attempt = GREATEST(attempt - 1, 0)"));
        assert!(sql.contains("state = 'RUNNING'"));
        assert!(sql.contains("worker_id = $2"));
        assert!(
            sql.contains("task_type = 'workflow'"),
            "the release must never touch an activity row that shares the \
             paused execution's workflow_exec_id; got: {sql}"
        );
        assert!(sql.contains("e.state = 'PAUSED'"));
    }
}
