//! Reactivation of a failed workflow execution.

use crate::schema::harvest_workflow_executions_ext;
use crate::table_split::SetExt;
use diesel::ExpressionMethods;
use diesel::OptionalExtension;
use diesel::QueryDsl;
use diesel::SelectableHelper;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use jiff_diesel::ToDiesel;
use uuid::Uuid;

use crate::error::HarvestError;
use crate::error::HarvestResult;
use crate::error::database_error;
use crate::event::WorkflowEvent;
use crate::models::WorkflowExecution;
use crate::schema::harvest_workflow_executions;
use crate::store;
use crate::types::ExecutionId;

/// Reactivate a `FAILED` workflow execution so a redriven dead-letter task can
/// resume from existing history (issue #510).
///
/// This is what sets redrive apart from replay. Every DLQ write path seals the
/// owning execution `FAILED` at quarantine time and appends a terminal
/// `WorkflowFailed` event. So a redrive must reopen the run before it
/// re-enqueues. It:
///
/// 1. appends a [`WorkflowEvent::WorkflowRedriven`] event **after** the
///    superseded terminal `WorkflowFailed` (append-only — no existing event is
///    rewritten, removed, or reordered), and
/// 2. transitions the execution `FAILED → RUNNING`, clearing the recorded
///    failure (`error`/`output`/`completed_at`).
///
/// The matcher marks the `WorkflowRedriven` event and the superseded
/// `WorkflowFailed` as transparent. So the re-enqueued task replays existing
/// history and re-issues the failed step live (see
/// [`crate::replay::HistoryMatcher`]).
///
/// Runs on the caller's connection so it **joins the caller's transaction**.
/// It writes no task row. The caller must open the closed task rows of the
/// run, or the run stalls in `RUNNING` (issue #3095). The caller should
/// already hold
/// the execution row `FOR UPDATE` and have confirmed `FAILED`. The guards here
/// are defensive and roll the transaction back if the state has changed.
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] if the execution does not exist,
/// [`HarvestError::Config`] if it is not `FAILED`, or [`HarvestError::Database`]
/// on persistence failure.
pub async fn reactivate_failed_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    dead_letter_id: Uuid,
    reason: Option<&str>,
) -> HarvestResult<()> {
    reactivate_failed_execution_at(conn, exec_id, dead_letter_id, reason, None).await
}

/// [`reactivate_failed_execution`] for a task that becomes due at
/// `not_before` (issue #1832).
///
/// A bulk redrive spreads its tasks over a window. The fresh timeout and SLA
/// windows start when the task becomes due, not at the redrive. So a late
/// slot cannot use up the execution timeout before the task runs. `None`
/// starts both windows now.
///
/// A redrive passes the later of the slot's database-clock and host-clock
/// readings. The claim gate and the timeout scanner read `deadline_at` on
/// those two clocks.
///
/// # Errors
///
/// The same as [`reactivate_failed_execution`].
pub async fn reactivate_failed_execution_at(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    dead_letter_id: Uuid,
    reason: Option<&str>,
    not_before: Option<jiff::Timestamp>,
) -> HarvestResult<()> {
    reopen_failed_execution(conn, exec_id, dead_letter_id, reason, not_before, false).await
}

/// [`reactivate_failed_execution_at`], with the `activity_quarantine` mark of
/// the redrive event (issue #3095).
///
/// # Errors
///
/// The same as [`reactivate_failed_execution`].
pub(crate) async fn reopen_failed_execution(
    conn: &mut AsyncPgConnection,
    exec_id: ExecutionId,
    dead_letter_id: Uuid,
    reason: Option<&str>,
    not_before: Option<jiff::Timestamp>,
    activity_quarantine: bool,
) -> HarvestResult<()> {
    let execution = harvest_workflow_executions::table
        .find(exec_id.as_uuid())
        .select(WorkflowExecution::as_select())
        .for_update()
        .first(conn)
        .await
        .optional()
        .map_err(database_error)?
        .ok_or_else(|| HarvestError::NotFound(format!("workflow execution {exec_id}")))?;

    if execution.state != "FAILED" {
        return Err(HarvestError::Config(format!(
            "cannot redrive: workflow execution {exec_id} is {} (only FAILED is reactivatable)",
            execution.state
        )));
    }

    // A redrive replays history and runs the failed step again, live. Erasure
    // is allowed on a FAILED run and replaces its payloads with tombstones. A
    // redrive would then run user code on those tombstones, so refuse it. The
    // check is under the row lock, so it cannot race an erasure.
    if crate::erase::execution_input_is_erased(&execution.input) {
        return Err(HarvestError::Config(format!(
            "cannot redrive: workflow execution {exec_id} has erased payloads"
        )));
    }

    // Re-anchor the hard deadline and soft SLA deadline from now. The timeout
    // and SLA scanners then see a fresh window, not the stale past deadlines
    // from the first start. Without this, `enforce_workflow_execution_timeouts`
    // kills a FAILED execution with a past `deadline_at` again on its next tick.
    // A spread redrive starts both windows at the task's slot (issue #1832).
    let now = Timestamp::now();
    let window_start = not_before.map_or(now, |at| at.max(now));
    // A window past the jiff range saturates inside the `chrono` range, as at
    // the start path. It does not panic.
    let new_deadline_at = execution
        .execution_timeout
        .and_then(|d| crate::time::checked_add_chrono_range(window_start, d));
    let new_sla_deadline_at = execution
        .sla
        .and_then(|d| crate::time::checked_add_chrono_range(window_start, d));

    // Undecoded: this reads `next_event_id` only (see the loader's docs).
    let history = store::load_history_undecoded(conn, exec_id).await?;
    store::append_events(
        conn,
        exec_id,
        &[WorkflowEvent::WorkflowRedriven {
            redriven_at: now,
            dead_letter_id,
            reason: reason.map(str::to_string),
            activity_quarantine,
        }],
        history.next_event_id,
    )
    .await?;

    let updated = diesel::update(harvest_workflow_executions::table.find(exec_id.as_uuid()))
        .filter(harvest_workflow_executions::state.eq("FAILED"))
        .set((
            harvest_workflow_executions::state.eq("RUNNING"),
            harvest_workflow_executions::error.eq(None::<String>),
            harvest_workflow_executions::output.eq(None::<serde_json::Value>),
            harvest_workflow_executions::completed_at.eq(None::<crate::time::sql::SqlTimestamp>),
            harvest_workflow_executions::paused_at.eq(None::<crate::time::sql::SqlTimestamp>),
            harvest_workflow_executions::pause_reason.eq(None::<String>),
            harvest_workflow_executions::pause_actor.eq(None::<String>),
            harvest_workflow_executions::deadline_at.eq(new_deadline_at.to_diesel()),
            SetExt(
                harvest_workflow_executions_ext::sla_deadline_at
                    .eq(new_sla_deadline_at.to_diesel()),
            ),
            SetExt(harvest_workflow_executions_ext::sla_breached.eq(false)),
            SetExt(
                harvest_workflow_executions_ext::sla_breached_at
                    .eq(None::<crate::time::sql::SqlTimestamp>),
            ),
        ))
        .execute(conn)
        .await
        .map_err(database_error)?;

    if updated == 0 {
        // The FOR UPDATE-locked row changed state out from under us — roll the
        // transaction back so the appended WorkflowRedriven event is discarded.
        return Err(HarvestError::Config(format!(
            "workflow execution {exec_id} is no longer FAILED"
        )));
    }

    Ok(())
}
