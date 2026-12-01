//! One activity attempt: cancellation, circuit probes, attempt metrics and the settle of the result.

use super::activity_start::{claim_of_task, log_lease_lost};
use super::config::DbPool;
use super::retry_timing::{retry_stream_seed, task_attempt};
use crate::error::HarvestResult;
use crate::models::TaskQueueItem;
use crate::queue;
use crate::telemetry::ActivityStatus;
use diesel_async::AsyncPgConnection;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// The prefix of the error a drain-released activity carries into its next
/// attempt (issue #1813). `ActivityContext::previous_failure` reports it.
const WORKER_SHUTDOWN_ERROR: &str = "worker shutdown";

/// The handler error of an attempt that the drain cancelled before its
/// first poll (issue #1813).
const DRAIN_BEFORE_START_ERROR: &str = "the handler never started";

/// Requeue an activity whose handler the drain cancelled and joined (issue
/// #1813).
///
/// The retry is due at once. The attempt counts, so an old claim epoch never
/// matches a later claim. The release skips the retry delay and the attempt
/// cap, as orphan reclaim does. A deploy must not fail an activity. A lost
/// claim is a no-op. An applied release counts one enqueued retry in the
/// metrics, as the normal retry path does. With `refund_debit`, the release
/// also refunds the attempt's rate-limit debit: the handler was never
/// polled, and the debit is still out.
///
/// Returns whether the release applied under this claim (issue #1809).
///
/// # Errors
///
/// Returns [`HarvestError::NotFound`] when `task` holds no claim, and a
/// database error when the requeue fails. A failed refund only logs a warning.
///
/// [`HarvestError::NotFound`]: crate::error::HarvestError::NotFound
pub(super) async fn release_drained_activity(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    payload: &str,
    activity_name: &str,
    metrics: &dyn crate::telemetry::MetricsRecorder,
    refund_debit: bool,
) -> HarvestResult<bool> {
    let claim = claim_of_task(task)?;
    let message = crate::failure::parse_error_payload_full(payload).message;
    let error = format!("{WORKER_SHUTDOWN_ERROR}: {message}");
    let write =
        queue::requeue_claimed_task_for_retry(conn, &claim, jiff::SignedDuration::ZERO, &error)
            .await?;
    let applied = write == queue::ClaimWrite::Applied;
    if applied {
        // The release enqueues a retry, as the normal retry path does.
        metrics.record_activity_retried(activity_name, &task.queue_name);
        tracing::info!(
            task_id = %task.id,
            worker_id = %claim.worker_id,
            "drain released a cancelled activity for an immediate retry"
        );
    } else {
        log_lease_lost(task, "drain release");
    }
    // No handler call used the rate-limit token, so give it back. As for an
    // unstarted claim, the refund does not depend on the release.
    if refund_debit
        && let Some(key) = task.rate_limit_key.as_deref()
        && let Err(error) = queue::refund_rate_limit_token(conn, key).await
    {
        tracing::warn!(
            task_id = %task.id,
            rate_limit_key = %key,
            %error,
            "failed to refund the rate-limit token of an attempt that never started"
        );
    }
    Ok(applied)
}

/// How a running activity's handler ended (issue #1813).
pub(super) struct ActivityRun {
    /// The handler result, or the error of a cancel or a drain.
    pub(super) result: Result<serde_json::Value, String>,
    /// The drain cancelled the handler, and the handler then returned.
    pub(super) drained: bool,
    /// The handler was polled. It is `false` when the drain cancel came
    /// before the first poll, so the handler never ran.
    pub(super) started: bool,
}

/// Give a handler whose claim is no longer current its grace period to
/// return, then drop it.
async fn unwind_cancelled_activity(
    activity_name: &str,
    task_id: uuid::Uuid,
    cancellation_grace_period: Duration,
    activity_future: &mut (
             dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + Unpin
         ),
    cancel: &CancellationToken,
) -> Result<serde_json::Value, String> {
    cancel.cancel();
    tracing::info!(
        task_id = %task_id,
        activity = %activity_name,
        grace_period_ms = %cancellation_grace_period.as_millis(),
        "cancellation or lost lease detected for running activity; \
         awaiting cooperative unwind"
    );
    tokio::time::timeout(cancellation_grace_period, activity_future)
        .await
        .unwrap_or_else(|_| {
            tracing::warn!(
                task_id = %task_id,
                activity = %activity_name,
                grace_period_ms = %cancellation_grace_period.as_millis(),
                "activity ignored cancellation; hard-aborting handler"
            );
            Err(format!(
                "workflow cancelled: activity '{activity_name}' exceeded {}ms cancellation grace period",
                cancellation_grace_period.as_millis()
            ))
        })
}

/// Runs one activity handler until it returns, a cancellation arrives, or the
/// drain cancels it.
///
/// A fire of `cancellation_observer` cancels `cancel` and gives the handler
/// `cancellation_grace_period` to unwind. After that, the handler is dropped
/// with a cancellation error. A drain also cancels `cancel`. A drain before
/// the first poll returns [`DRAIN_BEFORE_START_ERROR`] with `started: false`.
/// A drain after it waits for the handler and polls `keep_alive` meanwhile. A later cancellation
/// still unwinds the handler. The whole run is instrumented with `span`.
#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_activity_future_with_cancellation(
    activity_name: &str,
    task_id: uuid::Uuid,
    cancellation_grace_period: Duration,
    activity_future: &mut (
             dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + Unpin
         ),
    mut cancellation_observer: impl std::future::Future<Output = ()> + Send + Unpin,
    cancel: tokio_util::sync::CancellationToken,
    drain_cancel: &CancellationToken,
    keep_alive: impl std::future::Future<Output = std::convert::Infallible> + Send,
    span: tracing::Span,
) -> ActivityRun {
    use tracing::Instrument;
    let unwind = |activity_future| {
        unwind_cancelled_activity(
            activity_name,
            task_id,
            cancellation_grace_period,
            activity_future,
            &cancel,
        )
    };
    // The setup can outlast the join window. The drain arm comes first, so
    // a cancel that is already set wins before the handler's first poll. A
    // handler that was never polled never starts. It then cannot begin a new
    // side effect after the cancel point (issue #1813).
    let polled = std::sync::atomic::AtomicBool::new(false);
    let mut handler = std::future::poll_fn(|cx| {
        polled.store(true, Ordering::Relaxed);
        std::pin::Pin::new(&mut *activity_future).poll(cx)
    });
    async {
        tokio::select! {
            biased;
            () = drain_cancel.cancelled() => {
                cancel.cancel();
                if !std::sync::atomic::AtomicBool::load(&polled, Ordering::Relaxed) {
                    return ActivityRun {
                        result: Err(DRAIN_BEFORE_START_ERROR.to_string()),
                        drained: true,
                        started: false,
                    };
                }
                tracing::info!(
                    task_id = %task_id,
                    activity = %activity_name,
                    "drain deadline near; cancelling running activity"
                );
                // The drain never drops the handler. A handler that ignores
                // the cancel keeps its claim and its task heartbeat (issue
                // #1813).
                let keep_alive = keep_alive;
                tokio::pin!(keep_alive);
                tokio::select! {
                    biased;
                    result = &mut handler => ActivityRun { result, drained: true, started: true },
                    never = &mut keep_alive => match never {},
                    () = &mut cancellation_observer => ActivityRun {
                        result: unwind(&mut handler).await,
                        drained: false,
                        started: true,
                    },
                }
            }
            result = &mut handler => ActivityRun { result, drained: false, started: true },
            () = &mut cancellation_observer => ActivityRun {
                result: unwind(&mut handler).await,
                drained: false,
                started: true,
            },
        }
    }
    .instrument(span)
    .await
}

/// Releases an admitted half-open probe unless the attempt reports its result
/// (issue #1809).
///
/// `on_dispatch` sets `probe_in_flight`. Only `on_result` or `on_cancelled`
/// clears it. An early return that calls neither leaves the breaker half-open
/// for good. Every later dispatch then short-circuits, and in defer mode the
/// work waits forever. The drop calls `on_cancelled`, which re-arms the
/// cooldown. A repeat call after an explicit release is a no-op, because the
/// release bumps the breaker generation.
pub(super) struct CircuitProbeGuard<'a> {
    breakers: &'a crate::circuit_breaker::CircuitBreakerRegistry,
    activity_name: &'a str,
    token: Option<crate::circuit_breaker::DispatchToken>,
    claim: crate::circuit_breaker::ClaimKey,
}

impl<'a> CircuitProbeGuard<'a> {
    /// Creates the guard for the probe of `token`, if any.
    ///
    /// With a token, it also registers the claim as in flight, so the timeout
    /// enforcer can mark it (issue #1809). The drop ends the claim on every
    /// exit.
    pub(super) fn new(
        breakers: &'a crate::circuit_breaker::CircuitBreakerRegistry,
        activity_name: &'a str,
        token: Option<crate::circuit_breaker::DispatchToken>,
        claim: crate::circuit_breaker::ClaimKey,
    ) -> Self {
        if let Some(token) = token {
            breakers.begin_claim(activity_name, claim, token);
        }
        Self {
            breakers,
            activity_name,
            token,
            claim,
        }
    }

    /// The attempt now reports its own outcome to the breaker.
    pub(super) const fn disarm(&mut self) {
        self.token = None;
    }
}

impl Drop for CircuitProbeGuard<'_> {
    fn drop(&mut self) {
        if let Some(token) = self.token.take() {
            self.breakers
                .on_cancelled(self.activity_name, token, std::time::Instant::now());
        }
        // A claim that reported is already gone, so this is then a no-op.
        self.breakers.end_claim(self.activity_name, self.claim);
    }
}

/// The metrics of one activity attempt (issues #528, #1809). They record
/// when this drops, so every exit counts the attempt once. An attempt whose
/// claim a timeout took, or will take, is counted by the timeout enforcer
/// instead (see [`settle_attempt`]).
pub(super) struct AttemptMetrics<'a> {
    pub(super) metrics: &'a dyn crate::telemetry::MetricsRecorder,
    pub(super) activity_name: &'a str,
    pub(super) queue: &'a str,
    /// The `build_id` label of the worker that ran the attempt (issue #1814).
    pub(super) build: &'a str,
    pub(super) duration_secs: f64,
    pub(super) status: ActivityStatus,
    /// The error type and the non-retryable flag of a failed attempt.
    pub(super) failure: Option<(String, bool)>,
    /// The timeout enforcer counts this attempt, so the drop records nothing.
    pub(super) counted_by_enforcer: bool,
}

impl Drop for AttemptMetrics<'_> {
    fn drop(&mut self) {
        if self.counted_by_enforcer {
            return;
        }
        self.metrics.record_activity_completed_for_build(
            self.activity_name,
            self.queue,
            self.build,
            self.duration_secs,
            self.status,
            self.failure
                .as_ref()
                .map(|(error_type, _)| error_type.as_str()),
        );
        // AC1 (issue #528): single-family attempt counter for success-rate
        // SLOs. Fires for both outcomes so `completed / (completed + failed)`
        // is one metric family, the activity-level mirror of
        // harvest.workflow.terminal.
        self.metrics.record_activity_attempt_for_build(
            self.activity_name,
            self.queue,
            self.build,
            self.status,
        );
        if let Some((error_type, non_retryable)) = self.failure.as_ref() {
            // `workflow.type` is empty here: looking it up costs an extra
            // `harvest_workflow_executions` query per failure. The
            // `MetricsRecorder` trait docs allow an empty string when the
            // workflow type is unknown at the call site.
            self.metrics
                .record_activity_failed(self.activity_name, "", error_type, *non_retryable);
        }
    }
}

/// Settle the outcome of a result write against the claim's timeout record
/// (issue #1809).
///
/// `applied` is the answer of the write: `Some(false)` when another path
/// settled the attempt first, and `None` when it failed before ownership was
/// known. Unless the write applied, the record is read and taken. A record
/// means that a timeout took this claim. The enforcer then counted the
/// attempt. Both writes are claim-fenced, so this write did not apply.
///
/// Returns the settled `applied` and whether a timeout took the claim.
async fn settle_result_write(
    pool: &DbPool,
    task: &TaskQueueItem,
    applied: Option<bool>,
) -> (Option<bool>, bool) {
    if applied == Some(true) {
        return (applied, false);
    }
    let lost_to_timeout = claim_lost_to_timeout(pool, task).await;
    let settled = if lost_to_timeout {
        Some(false)
    } else {
        applied
    };
    (settled, lost_to_timeout)
}

/// Test entry point for [`settle_result_write`].
#[doc(hidden)]
pub async fn settle_result_write_for_test(
    pool: &DbPool,
    task: &TaskQueueItem,
    applied: Option<bool>,
) -> (Option<bool>, bool) {
    settle_result_write(pool, task, applied).await
}

/// The settled outcome of one attempt's result write (issue #1809).
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SettledAttempt {
    /// The settled answer of the write, as [`settle_result_write`] gives it.
    pub applied: Option<bool>,
    /// A timeout took the claim. The breaker counts it as a timeout.
    pub lost_to_timeout: bool,
    /// The timeout enforcer counts the attempt metrics, so the worker does
    /// not.
    pub enforcer_counts: bool,
}

/// Settle a result write, and decide who counts the attempt metrics (issue
/// #1809).
///
/// The enforcer counts a timed-out attempt. A write that failed before it
/// knew its outcome can leave the claim held. The enforcer then times that
/// claim out later and counts the attempt. So the worker must not count it
/// too.
///
/// The worker reads whether the claim is held before it reads the timeout
/// record. A claim held at that read either still runs, or a timeout ended it
/// since then and left a record. The enforcer counts both. A claim lost
/// before that read leaves the worker to count, unless the record names it.
///
/// When the worker dies first, an orphan reclaim can end the claim instead.
/// Then no path counts the attempt. That undercounts by one and never counts
/// twice. A failed read counts as a lost claim.
pub(super) async fn settle_attempt(
    pool: &DbPool,
    task: &TaskQueueItem,
    applied: Option<bool>,
) -> SettledAttempt {
    let held = applied.is_none() && claim_still_held(pool, task).await;
    let (applied, lost_to_timeout) = settle_result_write(pool, task, applied).await;
    SettledAttempt {
        applied,
        lost_to_timeout,
        enforcer_counts: lost_to_timeout || held,
    }
}

/// Test entry point for [`settle_attempt`].
#[doc(hidden)]
pub async fn settle_attempt_for_test(
    pool: &DbPool,
    task: &TaskQueueItem,
    applied: Option<bool>,
) -> SettledAttempt {
    settle_attempt(pool, task, applied).await
}

/// Whether the claim of `task` is still current, read once with a bounded
/// acquire (issue #1809). A failed read answers `false`.
async fn claim_still_held(pool: &DbPool, task: &TaskQueueItem) -> bool {
    let Some(claim) = queue::TaskClaim::of(task) else {
        return false;
    };
    let Ok(mut conn) = crate::pool::acquire_within_pool_bound(pool).await else {
        return false;
    };
    queue::claim_is_current(&mut conn, &claim)
        .await
        .unwrap_or(false)
}

/// Whether the claim of `task` was lost to the timeout enforcer (issue
/// #1809). The enforcer records the claim that it timed out. Any other loss
/// is not a timeout.
///
/// The read also removes the record, so call it once per lost claim. Call it
/// even when the activity has no breaker policy. Otherwise the record stays
/// on the row until the row goes.
///
/// A failed write leaves the record, so a retry is safe. Each try takes a new
/// connection, with a bounded acquire (issue #1788). If every try fails, the
/// answer is unknown. The loss then counts as no timeout here, and a warning
/// says so. The enforcing process counted the timeout in its own breaker.
pub(super) async fn claim_lost_to_timeout(pool: &DbPool, task: &TaskQueueItem) -> bool {
    let Some(started_at) = task.started_at else {
        return false;
    };
    let mut error = match take_timed_out_claim_once(pool, task, started_at).await {
        Ok(hit) => return hit,
        Err(error) => error,
    };
    for backoff in [Duration::from_millis(50), Duration::from_millis(250)] {
        tokio::time::sleep(backoff).await;
        match take_timed_out_claim_once(pool, task, started_at).await {
            Ok(hit) => return hit,
            Err(retry_error) => error = retry_error,
        }
    }
    tracing::warn!(
        task_id = %task.id,
        error = %error,
        "could not read the timed-out claim record; the lost claim does not count \
         against the circuit breaker in this process"
    );
    false
}

/// One try for [`claim_lost_to_timeout`], on a new connection.
async fn take_timed_out_claim_once(
    pool: &DbPool,
    task: &TaskQueueItem,
    started_at: jiff::Timestamp,
) -> HarvestResult<bool> {
    let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
    queue::take_timed_out_claim(&mut conn, task.id, task.attempt, started_at).await
}

/// Lower clamp on an open-circuit deferral, so a probe that is due at once
/// cannot spin the claim loop hot (issue #1809).
pub(super) const CIRCUIT_DEFER_MIN: Duration = Duration::from_millis(100);
/// Upper clamp on an open-circuit deferral (issue #1809). A forced-open
/// breaker, or a probe in flight, reports no time until the next probe. The
/// task then checks again at least this often, so it runs soon after a
/// recovery.
pub(super) const CIRCUIT_DEFER_MAX: Duration = Duration::from_secs(30);
/// Lower bound on a deferral when no probe is scheduled (issue #1809). A
/// forced-open breaker, or a probe in flight, reports no probe time. The
/// cooldown then says nothing about when work can run, so a short one must not
/// set a short poll. Without this bound, a large backlog under a forced-open
/// breaker is rewritten about ten times a second.
pub(super) const CIRCUIT_DEFER_UNSCHEDULED: Duration = Duration::from_secs(5);

/// The delay of a task that an open breaker defers (issue #1809).
///
/// The base is the time until the next probe. With no such time, the base is
/// the cooldown, but at least `CIRCUIT_DEFER_UNSCHEDULED`. The base is clamped
/// to `[CIRCUIT_DEFER_MIN, CIRCUIT_DEFER_MAX]`. Jitter adds up to a quarter of
/// the base, so the deferred tasks do not all wake at the same instant.
pub(super) fn circuit_defer_delay(
    retry_after: Option<Duration>,
    cooldown: Duration,
    task: &TaskQueueItem,
) -> jiff::SignedDuration {
    let base = retry_after
        .unwrap_or_else(|| cooldown.max(CIRCUIT_DEFER_UNSCHEDULED))
        .clamp(CIRCUIT_DEFER_MIN, CIRCUIT_DEFER_MAX);
    let jitter = crate::policy::full_jitter(base / 4, retry_stream_seed(task), task_attempt(task));
    jiff::SignedDuration::try_from(base + jitter).unwrap_or(jiff::SignedDuration::from_secs(1))
}

/// Fallback defer delay when a rate-limited circuit-breaker activity has no
/// configured `rate_limit_rps` to derive a one-token refill interval from.
pub(super) const RATE_LIMIT_DEFER_FALLBACK: Duration = Duration::from_millis(250);
/// Lower clamp on the dispatch-time rate-limit defer delay, so a very high RPS
/// cannot spin the reschedule loop hot.
pub(super) const RATE_LIMIT_DEFER_MIN: Duration = Duration::from_millis(50);
/// Upper clamp on the dispatch-time rate-limit defer delay, so a very low RPS
/// still re-evaluates `on_dispatch` (the breaker may have changed) reasonably soon.
pub(super) const RATE_LIMIT_DEFER_MAX: Duration = Duration::from_secs(5);
