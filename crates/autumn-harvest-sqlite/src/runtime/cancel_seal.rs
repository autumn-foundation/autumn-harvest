//! Cancel seals and their constants.

use std::collections::HashMap;

use autumn_harvest::context::{
    SESSION_DROP_RELEASE_ACTIVITY_NAME, is_reserved_session_activity_name,
};
use autumn_harvest::{ExecutionId, WorkflowCommand, WorkflowEvent};
use rusqlite::Connection;

use crate::error::{SqliteError, SqliteResult};
use crate::history_cap::CapCheck;
use crate::{composition, queue, store, worker};

use super::completion::Fire;
use super::run_rows::delete_open_rows;
use super::spec::ActivitySpec;

/// The events of the cycle that ends a cancelled run, and the limits they
/// must fit (issue #2021).
pub(super) struct CancelBatch<'a> {
    /// The cycle's signal plan.
    pub(super) ingest: &'a worker::SignalIngest,
    /// The bookkeeping commands of a cycle that returned.
    pub(super) pending: &'a [WorkflowCommand],
    /// The history caps, with the cleanup budget as one more event cap.
    pub(super) caps: &'a CapCheck<'a>,
}

/// The most events that a cleanup can add after a cancel request (issue
/// #2021). A drive that finds more ends the run `CANCELLED` before replay.
/// One activity adds two events, so the cleanup has room for about 500.
pub(super) const CANCEL_CLEANUP_EVENT_BUDGET: usize = 1_000;

/// The `error_type` of the `ActivityFailed` that a cancel seal records for an
/// unregistered activity (issue #2021).
const UNREGISTERED_ACTIVITY_ERROR_TYPE: &str = "UnregisteredActivity";

/// The `error_type` of the `ActivityFailed` that a cancel seal records for a
/// registered activity that it drops (issue #2021).
const CANCEL_SEALED_ERROR_TYPE: &str = "CancelSealed";

/// The failure text of a child that continues as new. It matches the Postgres
/// worker (issue #2026).
pub(super) const CHILD_CONTINUE_AS_NEW_ERROR: &str =
    "continue_as_new is not supported in child workflows in this release";

/// The state a cooperative cancel seals (issue #2021).
pub(super) const CANCELLED_STATE: &str = "CANCELLED";

/// The state `terminate` seals (issue #2021).
pub(super) const TERMINATED_STATE: &str = "TERMINATED";

/// The state an execution timeout seals (issue #2029).
pub(super) const TIMED_OUT_STATE: &str = "TIMED_OUT";

/// The Postgres default reason for a blank cancel reason.
pub(super) const DEFAULT_CANCEL_REASON: &str = "workflow cancellation requested";

/// The Postgres default reason for a blank terminate reason.
pub(super) const DEFAULT_TERMINATE_REASON: &str = "workflow termination requested";

/// `reason` with its outer whitespace trimmed, or `default` when it is blank.
pub(super) fn reason_or(reason: &str, default: &str) -> String {
    let reason = reason.trim();
    if reason.is_empty() { default } else { reason }.to_string()
}

/// Append a non-retryable `ActivityFailed` for each pending task of `exec`,
/// inside the caller's seal transaction (issue #2021). The error type is
/// `UnregisteredActivity` for an unregistered activity, and `CancelSealed`
/// otherwise.
///
/// A reserved session task has no spec, but the runtime runs it, so it
/// counts as registered. So does a row that froze its defaults: the
/// process that froze them registers the activity. A drop release gets no event, because no body
/// awaits it. The seal deletes its row with the other open rows.
pub(super) fn fail_dropped_tasks(
    conn: &Connection,
    exec: ExecutionId,
    activities: &HashMap<String, ActivitySpec>,
) -> SqliteResult<()> {
    for task in queue::pending_tasks(conn, exec)? {
        let queue::PendingTask {
            activity_id,
            name,
            attempt,
            defaults_frozen,
        } = task;
        if name == SESSION_DROP_RELEASE_ACTIVITY_NAME {
            continue;
        }
        // A frozen row is known first, see `frozen_or`. A remote verdict
        // froze it from the registry of the deciding process.
        let known = defaults_frozen
            || super::activity_spec(activities, &name).is_some()
            || is_reserved_session_activity_name(&name);
        let (error, error_type) = if known {
            (
                format!("the cancel seal dropped pending activity: {name}"),
                CANCEL_SEALED_ERROR_TYPE,
            )
        } else {
            (
                SqliteError::unregistered(&name).to_string(),
                UNREGISTERED_ACTIVITY_ERROR_TYPE,
            )
        };
        store::append_event(
            conn,
            exec,
            &WorkflowEvent::ActivityFailed {
                activity_id,
                error,
                attempt: attempt.saturating_add(1),
                error_type: error_type.to_string(),
                non_retryable: true,
                details: None,
            },
        )?;
    }
    Ok(())
}

/// Append `WorkflowCancelled { reason }` and seal `exec` in `state` with
/// `reason` as its error, inside the caller's transaction (issue #2021).
///
/// Both seals record the core `WorkflowCancelled` event, as Postgres does for
/// cancel and terminate. The event is the last one in the history, so a
/// cleanup that ran before it replays. The seal also calls
/// [`delete_open_rows`]. `fire` says which closed runs fire their
/// completion triggers.
pub(super) fn seal_with_cancel_event(
    conn: &Connection,
    exec: ExecutionId,
    state: &str,
    reason: &str,
    now: i64,
    fire: Fire<'_>,
) -> SqliteResult<()> {
    let event = WorkflowEvent::WorkflowCancelled {
        reason: reason.to_string(),
    };
    store::append_event(conn, exec, &event)?;
    store::set_terminal_with_reason(conn, exec, state, reason)?;
    delete_open_rows(conn, exec)?;
    // Settle the parent and the detached children of the closed run (issue
    // #2026).
    composition::close_execution(conn, exec, &event, now, fire)
}
