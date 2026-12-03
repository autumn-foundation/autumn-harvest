//! Cancellation checks and transactional state of an activity.

use crate::context::ActivityContext;
use crate::error::HarvestError;
#[cfg(feature = "db")]
use std::sync::{Arc, Mutex};
#[cfg(feature = "db")]
use std::time::{Duration, Instant};

#[cfg(feature = "db")]
pub(super) type ActivityCancellationPool =
    diesel_async::pooled_connection::deadpool::Pool<diesel_async::AsyncPgConnection>;

#[cfg(feature = "db")]
const DURABLE_CANCELLATION_CHECK_INTERVAL: Duration = Duration::from_secs(1);

pub(super) const NO_HEARTBEAT_FLUSHER_REASON: &str = "heartbeats are not supported for this activity context because no heartbeat flusher is attached";

/// State needed by [`ActivityContext::run_transactional`] to bind user writes
/// to the same Postgres transaction as the `ActivityCompleted` event.
///
/// Attached to a regular (non-local) activity context by the worker before
/// dispatching the activity handler.  `None` on test contexts and local
/// activity contexts; calling `run_transactional` without this state returns
/// a descriptive error.
#[cfg(feature = "db")]
pub struct TransactionalState {
    /// Pool to acquire the transactional connection from.
    pub(crate) pool: ActivityCancellationPool,
    /// Workflow execution that owns this activity invocation.
    pub(crate) exec_id: crate::types::ExecutionId,
    /// Unique ID of this activity invocation attempt.
    pub(crate) activity_id: crate::types::ActivityExecId,
    /// The claim this attempt holds. It fences the lock and the completion
    /// (issue #1789).
    pub(crate) claim: crate::queue::TaskClaim,
    /// Maximum serialized result size in bytes (0 = unlimited).  Checked
    /// inside the transaction so an oversized result is caught before
    /// `ActivityCompleted` is committed.
    pub(crate) max_result_bytes: u64,
    /// The task row asks for the fan-out result writer (issue #1986).
    pub(crate) result_writer: bool,
    /// The worker's offloader, whose store the result writer uses.
    pub(crate) offloader: Option<Arc<crate::payload_store::PayloadOffloader>>,
}

pub(super) const LOCAL_ACTIVITY_HEARTBEAT_REASON: &str =
    "local activities do not support heartbeats; use a regular activity";

#[cfg(feature = "db")]
pub(in crate::context) struct ActivityCancellationCheck {
    pub(super) claim: crate::queue::TaskClaim,
    pub(super) pool: ActivityCancellationPool,
    pub(super) last_checked_at: Mutex<Option<Instant>>,
}

#[cfg(feature = "db")]
pub(in crate::context) fn should_check_durable_cancellation(
    last_checked_at: &Mutex<Option<Instant>>,
    now: Instant,
) -> bool {
    let mut last_checked_at = last_checked_at
        .lock()
        .expect("activity cancellation check lock poisoned");

    if last_checked_at.is_some_and(|last| {
        now.checked_duration_since(last)
            .is_some_and(|elapsed| elapsed < DURABLE_CANCELLATION_CHECK_INTERVAL)
    }) {
        return false;
    }

    *last_checked_at = Some(now);
    true
}

impl ActivityContext {
    /// Check whether the owning workflow has been cancelled.
    ///
    /// It works for both regular and local activities. It checks the worker's
    /// cancellation token first (fast path). Then a throttled durable check
    /// reads the task queue row (db feature only). That check catches a
    /// cancellation that arrived while the activity was not heartbeating.
    ///
    /// Regular activities that perform long-running loops should call this
    /// periodically to exit cleanly when the owning workflow is cancelled.
    /// The call is cheap when the durable-check interval has not elapsed.
    ///
    /// # Local activities
    ///
    /// This method is a **no-op** for local activities.  Local activities are
    /// created with a fresh, disconnected cancellation token and no durable
    /// queue-row check, so both paths always return `Ok(())` regardless of
    /// workflow state.  For local activities, cancellation is surfaced on the
    /// enclosing [`WorkflowContext`]: call [`WorkflowContext::check_cancellation`]
    /// after each local-activity step to detect it.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::ActivityCancelled`] when cancellation has been
    /// requested (regular activities only).  Returns [`Ok(())`] otherwise.
    // The `async` is load-bearing under `db` (it awaits the durable
    // queue-row check below); without `db` the body has no `.await`, so both
    // no-await lints fire. `unused_async_trait_impl` is clippy 1.98's new
    // sibling of `unused_async` and needs its own name here.
    #[cfg_attr(
        not(feature = "db"),
        allow(clippy::unused_async, clippy::unused_async_trait_impl)
    )]
    pub async fn check_cancellation(&self) -> crate::HarvestResult<()> {
        if self.cancel.is_cancelled() {
            return Err(HarvestError::ActivityCancelled(
                "activity cancelled via cancellation token".into(),
            ));
        }
        #[cfg(feature = "db")]
        self.check_durable_cancellation().await?;
        Ok(())
    }

    /// Returns `true` if the cancellation token has been triggered.
    ///
    /// Activities performing long-running loops should check this periodically
    /// and exit cleanly when it returns `true`.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancel.is_cancelled()
    }

    #[cfg(feature = "db")]
    pub(super) async fn check_durable_cancellation(&self) -> crate::HarvestResult<()> {
        let Some(check) = &self.cancellation_check else {
            return Ok(());
        };

        if !should_check_durable_cancellation(&check.last_checked_at, Instant::now()) {
            return Ok(());
        }

        let mut conn = crate::replication::fenced_checkout(&check.pool)
            .await
            .map_err(crate::error::database_error)?;
        let task_id = check.claim.task_id;
        let row = crate::queue::task_status_for_claim(&mut conn, &check.claim).await?;

        match row {
            Some((_, _, true)) => Ok(()),
            // A later claim holds the row (issue #1789). This attempt must
            // stop, so its late writes do not race the live attempt.
            Some((state, _, false)) if state == "RUNNING" => Err(HarvestError::ActivityCancelled(
                format!("activity task {task_id} lease lost: a later claim holds it"),
            )),
            Some((_, Some(error), _)) if error.contains("workflow cancelled") => {
                Err(HarvestError::ActivityCancelled(error))
            }
            Some((state, Some(error), _)) => Err(HarvestError::Cancelled(format!(
                "activity task {task_id} is no longer running ({state}): {error}"
            ))),
            Some((state, None, _)) => Err(HarvestError::Cancelled(format!(
                "activity task {task_id} is no longer running ({state})"
            ))),
            None => Err(HarvestError::Cancelled(format!(
                "activity task {task_id} is no longer present"
            ))),
        }
    }
}
