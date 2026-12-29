//! Worker sessions: acquire, release and slot accounting.

use super::activity_gates::defer_unstarted_claim;
use super::activity_start::{
    claim_of_task, lock_activity_claim, lock_workflow_execution_and_load_history, log_lease_lost,
};
use super::attempt_support::{FINALIZE_ACQUIRE_ATTEMPTS, retry_until_done};
use super::config::DbPool;
use super::finalize::{finalize_activity_completion_write, finalize_activity_failure};
use super::wake_ingest::{fail_task_and_execution, fail_task_only};
use crate::error::{HarvestError, HarvestResult};
use crate::event::WorkflowEvent;
use crate::models::TaskQueueItem;
use crate::sessions::session_id_of_input;
use crate::types::{ActivityExecId, ExecutionId};
use crate::{queue, store};
use diesel::{OptionalExtension, QueryDsl};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// Fail `task` and its run with `error`, then record the end of the run.
///
/// The write commits first. Then the run records `harvest.workflow.terminal`
/// with the `failed` outcome, and reports its unfinished handlers, as each
/// other close of a run does. A row that is not `FAILED` after the write
/// records nothing: the write did not end it.
async fn fail_run_for_session(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    (worker_id, exec_id): (&str, ExecutionId),
    error: &str,
    codecs: &crate::payload_codec::PayloadCodecs,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<()> {
    fail_task_and_execution(conn, task, worker_id, error, codecs).await?;
    match crate::execution::load_execution(conn, exec_id).await {
        Ok(run) if run.state == "FAILED" => {
            crate::telemetry::emit_workflow_terminal(
                metrics,
                &run.workflow_name,
                &run.queue_name,
                crate::telemetry::WorkflowStatus::Failed,
            );
            super::terminal_persist::check_and_report_unfinished_handlers_for_worker(
                conn,
                exec_id,
                Some(&run.workflow_name),
                Some(metrics),
            )
            .await;
        }
        Ok(_) => {}
        Err(error) => {
            tracing::warn!(execution_id = %exec_id, err = %error, "could not read a run that a session task failed; terminal not recorded");
        }
    }
    Ok(())
}

/// Append `ActivityTimedOut { ScheduleToStart }` and fail a session-acquire
/// task whose `SessionOptions::acquisition_timeout` has elapsed (issue
/// #606). Mirrors the shape of
/// `activity_timeout::record_schedule_to_close_activity_timeout`.
/// Reaches `WorkflowContext::create_session`'s existing
/// `HarvestError::Timeout { timeout_type: ScheduleToStart, .. }` mapping
/// arm, surfacing `HarvestError::SessionAcquireTimeout` to the workflow.
async fn record_session_acquire_schedule_to_start_timeout(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    exec_id: ExecutionId,
    activity_id: ActivityExecId,
    // Issue #1243: the configured payload-codec registry, so this write
    // encodes under the same codecs replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<()> {
    let error = HarvestError::Timeout {
        timeout_type: crate::error::TimeoutType::ScheduleToStart,
        task_name: task
            .activity_name
            .clone()
            .unwrap_or_else(|| task.task_type.clone()),
    }
    .to_string();

    let result = Box::pin(conn.transaction::<(), HarvestError, _>(async |conn| {
        let error = error.clone();
        let history = lock_workflow_execution_and_load_history(conn, exec_id, codecs).await?;
        if lock_activity_claim(conn, task).await? != queue::ClaimLock::Held {
            return Ok(());
        }
        let timeout_event = WorkflowEvent::ActivityTimedOut {
            activity_id,
            timeout_type: crate::error::TimeoutType::ScheduleToStart,
        };
        store::append_events_with_codecs(
            conn,
            exec_id,
            &[timeout_event],
            history.next_event_id,
            codecs,
        )
        .await?;
        queue::fail_claimed_task(conn, &claim_of_task(task)?, &error)
            .await?
            .require_applied(task.id)?;
        queue::wake_workflow_task(conn, exec_id).await
    }))
    .await;

    // Settle the dispatch hints this transaction raised (issue #1312), for the
    // same reason as `finalize_activity_completion`.
    crate::dispatch::settle_scope(result).await
}

/// Handle the internal session-acquire activity (issue #606) -- see the
/// interception in
/// [`process_activity_task`](super::activity_task::process_activity_task).
///
/// On winning the in-process slot race, it writes a `harvest_sessions` `ACTIVE`
/// row. It completes the task with the host worker id as output, which
/// `WorkflowContext::dispatch_session_acquire` decodes into the session's
/// physical binding. On losing the race (this worker is at capacity, or
/// sessions are disabled), it reschedules the task with a randomized backoff. A
/// different worker with a free slot can then claim it, and no retry attempt is
/// consumed.
///
/// Returns `Ok(Some(_))` with the claim write of the completion. Returns
/// `Ok(None)` when the task is deferred, failed or timed out instead.
///
/// # Errors
///
/// Returns an error when no pool connection is free, or when a write fails.
/// An input that is not a session id fails the task and the run, then
/// returns [`HarvestError::Config`]. A failed record of the session returns
/// its error. A transient one first settles the slot from the stored row.
/// Another one first fails the task and the run.
// Issue #1243: the codec registry pushed this function past the pedantic
// argument and line limits. Bundling the existing parameters into a struct is
// a wider refactor than routing codecs warrants.
#[allow(clippy::too_many_arguments)]
#[allow(clippy::too_many_lines)]
pub(super) async fn handle_session_acquire(
    pool: &DbPool,
    task: &TaskQueueItem,
    worker_id: &str,
    exec_id: ExecutionId,
    max_concurrent_sessions: i32,
    session_slots_in_use: &crate::sessions::SessionSlotRegistry,
    // Stops a background slot re-check at worker shutdown (issue #1788).
    shutdown: &CancellationToken,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
    // Issue #1243: configured codecs, so this write encodes under the
    // same registry replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Option<queue::ClaimWrite>> {
    let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;

    let Some(activity_uuid) = task.activity_id else {
        return fail_task_only(
            &mut conn,
            task.id,
            "session-acquire task missing activity_id",
        )
        .await
        .map(|()| None);
    };
    let activity_id = ActivityExecId::from_uuid(activity_uuid);

    let Some(session_id) = session_id_of_input(&task.input, codecs) else {
        let error = crate::sessions::INVALID_ACQUIRE_INPUT.to_string();
        fail_run_for_session(
            &mut conn,
            task,
            (worker_id, exec_id),
            &error,
            codecs,
            metrics,
        )
        .await?;
        return Err(HarvestError::Config(error));
    };

    // Bound total elapsed time against `options.acquisition_timeout` (carried
    // as this task's `schedule_to_start`). Check it *before* any attempt to
    // claim a slot, not only when this worker happens to be full.
    // `queue::claim_task` never filters out schedule-to-start-expired rows. A
    // worker with a free slot can claim this task after the deadline already
    // elapsed. Examples: no session-capable worker was polling for a while, or
    // the timeout scanner has not caught up yet. That worker must still reject
    // the task rather than silently succeed (issue #929). The comparison uses
    // the task's original eligibility anchor: `created_at`, falling back to
    // `scheduled_at` for pre-#501 rows. That keeps the deadline fixed however
    // many times this task has deferred. `defer_rate_limited_task` rewrites
    // `scheduled_at` to `now + backoff` on every call. The generic
    // schedule-to-start timeout scanner computes its deadline as
    // `scheduled_at + schedule_to_start`. So reliance on that scanner would let
    // every defer push the effective deadline forward. `acquisition_timeout`
    // would then be unbounded while every worker on the queue is at session
    // capacity for longer than one backoff interval. The same holds for
    // workers with the default `max_concurrent_sessions = 0`.
    let eligible_since = task.created_at.unwrap_or(task.scheduled_at);
    let acquisition_timeout_exceeded = task.schedule_to_start.is_some_and(|budget| {
        // A due time past the jiff range is never reached.
        eligible_since
            .checked_add(budget)
            .is_ok_and(|due| jiff::Timestamp::now() >= due)
    });
    if acquisition_timeout_exceeded {
        return record_session_acquire_schedule_to_start_timeout(
            &mut conn,
            task,
            exec_id,
            activity_id,
            codecs,
        )
        .await
        .map(|()| None);
    }

    // A re-check of an earlier failed acquire can still release this slot
    // (issue #1788). Defer until it ends, as at full capacity. The hold
    // keeps any later re-check from releasing the slot while this acquire
    // runs.
    let mut acquire_hold = SessionAcquireHold::begin(session_slots_in_use, session_id);
    if acquire_hold.is_none()
        || !crate::sessions::try_acquire_session_slot(
            session_slots_in_use,
            max_concurrent_sessions,
            session_id,
        )
    {
        // Lost the race: this worker is at its advertised session capacity, or
        // sessions are disabled (max_concurrent_sessions <= 0, so every acquire
        // loses). Reschedule with a randomized backoff, so a different,
        // less-loaded worker can claim the task. This is not a failed attempt,
        // so it must not consume the retry budget. The rate-limit defer path
        // has the identical "not a real attempt" contract.
        let backoff = crate::sessions::acquire_retry_backoff(
            rand::random::<f64>(),
            crate::sessions::ACQUIRE_RETRY_BACKOFF_MIN,
            crate::sessions::ACQUIRE_RETRY_BACKOFF_MAX,
        );
        // host-clock-ok: the deferral API takes an absolute time. See issue #1807 follow-ups.
        let scheduled_at = jiff::Timestamp::now()
            + jiff::SignedDuration::try_from(backoff)
                .unwrap_or_else(|_| jiff::SignedDuration::from_millis(200));
        // A lost lease is a no-op (issue #1789).
        if queue::defer_claimed_rate_limited_task(&mut conn, &claim_of_task(task)?, scheduled_at)
            .await?
            == queue::ClaimWrite::LeaseLost
        {
            log_lease_lost(task, "session acquire deferral");
        }
        return Ok(None);
    }

    let expires_at = jiff::Timestamp::now()
        + jiff::SignedDuration::try_from(crate::sessions::SESSION_MEMBER_STICKY_TIMEOUT)
            .unwrap_or_else(|_| jiff::SignedDuration::from_hours(24));
    let actual_host = match crate::sessions::record_session_acquired(
        &mut conn,
        session_id,
        exec_id,
        worker_id,
        &task.queue_name,
        expires_at,
    )
    .await
    {
        Ok(crate::sessions::SessionAcquireRecordOutcome::Active { host_worker_id }) => {
            host_worker_id
        }
        Ok(crate::sessions::SessionAcquireRecordOutcome::NotActive { reason }) => {
            // The session already left ACTIVE (e.g. the broken-session scanner
            // reclaimed it) before this retried acquire resolved. Release the
            // slot just claimed, because it was never actually granted. Fail
            // the *activity*, not the whole workflow, with a typed,
            // non-retryable SessionBroken failure. That reaches the
            // `create_session` error-mapping arm, which maps
            // `ActivityFailed{error_type == ERROR_TYPE_SESSION_BROKEN}` to
            // `HarvestError::SessionBroken`. The workflow author can then
            // re-establish a fresh session. Member activities are not
            // hard-pinned forever to a host already known to be dead/broken.
            crate::sessions::release_session_slot(session_slots_in_use, session_id);
            metrics.record_session_acquisition(
                &task.queue_name,
                crate::telemetry::SessionAcquisitionOutcome::Broken,
            );
            let payload = crate::failure::IntoActivityErrorString::into_error_payload(
                crate::failure::ActivityFailure::non_retryable(
                    crate::failure::ERROR_TYPE_SESSION_BROKEN,
                    format!(
                        "session {session_id} was already broken before acquisition resolved: \
                         {reason}"
                    ),
                ),
            );
            return finalize_activity_failure(
                &mut conn,
                task,
                exec_id,
                activity_id,
                &payload,
                codecs,
            )
            .await
            .map(|()| None);
        }
        Err(error) => {
            // Failed to durably record the session. Release the slot just
            // claimed, so it never leaks. Fail the task, so the workflow
            // observes an ordinary activity failure instead of silently
            // wedging. The periodic reconciler (`reconcile_local_sessions`) is
            // a backstop for this same release. It covers a missed release,
            // e.g. a crash between the DB error and this line.
            // A transient failure (issue #1788) returns as is, and the dispatch
            // error path releases the claim for a retry. The acquire write is
            // idempotent, so a retry is safe. The insert may have committed,
            // so settle the slot from the recorded row.
            if crate::pool::is_transient_db_error(&error) {
                drop(conn);
                // The hold becomes the re-check in one step, so no other
                // acquire can start between them.
                let recheck = acquire_hold.take().map_or_else(
                    || RecheckedSessionSlot::mark(session_slots_in_use, session_id),
                    SessionAcquireHold::into_recheck,
                );
                let row = AttemptedSessionRow {
                    session_id,
                    exec_id,
                    host_worker_id: worker_id.to_owned(),
                    queue_name: task.queue_name.clone(),
                };
                settle_session_slot_with_mark(pool, session_slots_in_use, &row, recheck, shutdown)
                    .await;
                return Err(error);
            }
            crate::sessions::release_session_slot(session_slots_in_use, session_id);
            let msg = error.to_string();
            fail_run_for_session(&mut conn, task, (worker_id, exec_id), &msg, codecs, metrics)
                .await?;
            return Err(error);
        }
    };
    if actual_host != worker_id {
        // Split-brain guard: `record_session_acquired` is idempotent (`ON
        // CONFLICT (id) DO NOTHING`). So a session-acquire task can be
        // (re)claimed and processed more than once for the same `session_id`.
        // For example, the poison-pill reclaimer requeues this task after its
        // earlier host crashed between committing the `harvest_sessions` row
        // and completing the task. When the durably-recorded host is not *this*
        // worker, this attempt never actually won the session. Release the
        // local slot just claimed rather than leak it: it was speculative, not
        // a real grant.
        crate::sessions::release_session_slot(session_slots_in_use, session_id);
    }
    metrics.record_session_acquisition(
        &task.queue_name,
        crate::telemetry::SessionAcquisitionOutcome::Acquired,
    );
    let output = serde_json::json!(actual_host);
    finalize_activity_completion_write(
        &mut conn,
        task,
        exec_id,
        activity_id,
        output,
        None,
        codecs,
        None,
        &[],
        None,
    )
    .await
    .map(Some)
}

/// How long a drop release waits before it checks again for a live member of
/// its session (issue #2193).
const SESSION_DROP_RELEASE_RETRY_DELAY: Duration = Duration::from_secs(5);

/// Handle the internal session-release activity (issue #606), dispatched by
/// [`crate::context::Session::complete`] and hard-pinned to the session's
/// host worker. A dropped [`crate::context::Session`] dispatches the same
/// handler under another name (issue #2193).
///
/// Marks the `harvest_sessions` row `COMPLETED` and frees the in-process
/// slot before completing the task normally.
///
/// A drop release first checks for a member task of the session that is
/// still `PENDING` or `RUNNING`. If one exists, the release goes back to the
/// queue for [`SESSION_DROP_RELEASE_RETRY_DELAY`] and the session keeps its
/// slot (issue #2193). It returns `Ok(None)`, as any deferral does.
///
/// A drop release is best-effort. A permanent error fails its task only and
/// returns `Ok(None)`, so a failed cleanup cannot fail a healthy run.
///
/// # Errors
///
/// Returns an error when no pool connection is free, when a write fails, or
/// when a transient database error stops the release. The dispatch error path then releases
/// the claim for a retry. For a release that `complete()` awaits, an input
/// that is not a session id fails the task and the run, then returns
/// [`HarvestError::Config`]. A permanent failure of the session write fails
/// the task and the run, then returns its error.
pub(super) async fn handle_session_release(
    pool: &DbPool,
    task: &TaskQueueItem,
    worker_id: &str,
    exec_id: ExecutionId,
    session_slots_in_use: &crate::sessions::SessionSlotRegistry,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
    // Issue #1243: configured codecs, so this write encodes under the
    // same registry replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Option<queue::ClaimWrite>> {
    let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;

    let Some(activity_uuid) = task.activity_id else {
        return fail_task_only(
            &mut conn,
            task.id,
            "session-release task missing activity_id",
        )
        .await
        .map(|()| None);
    };
    let activity_id = ActivityExecId::from_uuid(activity_uuid);

    // No body awaits a drop release (issue #2193). A permanent error fails the
    // task only, so a failed cleanup cannot fail a healthy run.
    let best_effort =
        task.activity_name.as_deref() == Some(crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME);

    let Some(session_id) = session_id_of_input(&task.input, codecs) else {
        let error = "session-release task input is not a valid SessionId".to_string();
        if best_effort {
            return fail_task_only(&mut conn, task.id, &error)
                .await
                .map(|()| None);
        }
        fail_run_for_session(
            &mut conn,
            task,
            (worker_id, exec_id),
            &error,
            codecs,
            metrics,
        )
        .await?;
        return Err(HarvestError::Config(error));
    };

    // A dropped owner can leave a member task queued or running (issue #2193).
    // The release must not free the slot while that member can still run, so
    // it goes back to the queue. The release that `complete()` awaits keeps
    // its behavior.
    if best_effort {
        let live = match queue::session_has_other_live_tasks(
            &mut conn,
            exec_id.as_uuid(),
            session_id.as_uuid(),
            task.id,
        )
        .await
        {
            Ok(live) => live,
            Err(error) if crate::pool::is_transient_db_error(&error) => return Err(error),
            Err(error) => {
                return fail_task_only(&mut conn, task.id, &error.to_string())
                    .await
                    .map(|()| None);
            }
        };
        if live {
            defer_unstarted_claim(
                &mut conn,
                task,
                SESSION_DROP_RELEASE_RETRY_DELAY,
                "session drop-release deferral",
            )
            .await?;
            return Ok(None);
        }
    }

    if let Err(error) = crate::sessions::record_session_completed(&mut conn, session_id).await {
        // A transient failure (issue #1788) wrote nothing. Return it, and the
        // dispatch error path releases the claim for a retry.
        if crate::pool::is_transient_db_error(&error) {
            return Err(error);
        }
        let msg = error.to_string();
        if best_effort {
            return fail_task_only(&mut conn, task.id, &msg)
                .await
                .map(|()| None);
        }
        fail_run_for_session(&mut conn, task, (worker_id, exec_id), &msg, codecs, metrics).await?;
        return Err(error);
    }

    // Frees the in-process slot for a future acquire. Idempotent -- removing
    // an id that is not present (e.g. a defensive double-release from a
    // manually-crafted or corrupted history) is a no-op.
    crate::sessions::release_session_slot(session_slots_in_use, session_id);

    let output = serde_json::Value::Null;
    finalize_activity_completion_write(
        &mut conn,
        task,
        exec_id,
        activity_id,
        output,
        None,
        codecs,
        None,
        &[],
        None,
    )
    .await
    .map(Some)
}

/// Settle the local slot of a session acquire that failed on a transient
/// error (issue #1788).
///
/// The insert of the session row can commit before the error. A retry then
/// finds the row and keeps this worker as host, so this worker must still
/// count the slot. Read the row again on a new connection:
///
/// - This worker hosts the `ACTIVE` session: keep the slot.
/// - No row, or another host: release the slot.
/// - No read succeeds: keep the slot for now. A slot too few lets the worker
///   exceed `max_concurrent_sessions`. A background task reads again until
///   the database answers, then settles the slot. The reconciler only
///   handles rows that exist, so it cannot release a slot with no row.
///   `shutdown` stops the reads, the first round included, so they do not
///   outlive the worker.
#[doc(hidden)]
pub async fn settle_session_slot_after_transient_error(
    pool: &DbPool,
    registry: &crate::sessions::SessionSlotRegistry,
    row: &AttemptedSessionRow,
    shutdown: &CancellationToken,
) {
    // Mark before the first read. Those reads can take ten pool bounds, and an
    // orphan reclaim can retry the task on this worker in that time.
    let recheck = RecheckedSessionSlot::mark(registry, row.session_id);
    settle_session_slot_with_mark(pool, registry, row, recheck, shutdown).await;
}

/// The session row that a failed acquire tried to insert (issue #1788).
#[doc(hidden)]
#[derive(Debug, Clone)]
pub struct AttemptedSessionRow {
    /// The session.
    pub session_id: crate::types::SessionId,
    /// The execution that acquires the session.
    pub exec_id: ExecutionId,
    /// The worker that tried to host the session.
    pub host_worker_id: String,
    /// The queue of the acquire task.
    pub queue_name: String,
}

/// [`settle_session_slot_after_transient_error`] with a mark that the caller
/// already holds.
async fn settle_session_slot_with_mark(
    pool: &DbPool,
    registry: &crate::sessions::SessionSlotRegistry,
    row: &AttemptedSessionRow,
    recheck: RecheckedSessionSlot,
    shutdown: &CancellationToken,
) {
    // One round can take ten pool bounds. Shutdown stops it too, so the
    // dispatch cannot outlive the worker's drain deadline. The mark drops
    // with this call.
    let settled = tokio::select! {
        biased;
        () = shutdown.cancelled() => return,
        settled = settle_session_slot_once(pool, registry, row) => settled,
    };
    if settled {
        return;
    }
    tracing::warn!(
        session_id = %row.session_id,
        "could not read a session after a failed acquire; keeping its slot until a read succeeds"
    );
    let pool = pool.clone();
    let registry = std::sync::Arc::clone(registry);
    let row = row.clone();
    let shutdown = shutdown.clone();
    tokio::spawn(async move {
        let spacing = crate::pool::retry_spacing(&pool);
        retry_until_done(spacing, shutdown, || {
            settle_session_slot_once(&pool, &registry, &row)
        })
        .await;
        drop(recheck);
    });
}

/// What runs on one session slot of this worker (issue #1788).
///
/// A re-check reads the session row and can then release the slot. An acquire
/// that runs at the same time can insert the row just after that read. The
/// re-check would then release the slot of a session that this worker hosts.
/// So the two exclude each other here:
///
/// - An acquire does not begin while a re-check runs. It defers instead.
/// - A re-check does not release a slot while an acquire runs. That acquire
///   settles the slot itself.
///
/// Both are counts, because attempts of one session can overlap.
#[derive(Default)]
struct SlotActivity {
    acquires: usize,
    rechecks: usize,
}

/// A slot of one worker: the registry address and the session. Two workers
/// in one process keep separate entries.
type SlotKey = (usize, crate::types::SessionId);

/// The acquires and re-checks in progress, per slot of each worker in the
/// process.
static SESSION_SLOT_ACTIVITY: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<SlotKey, SlotActivity>>,
> = std::sync::LazyLock::new(Default::default);

fn slot_key(
    registry: &crate::sessions::SessionSlotRegistry,
    session_id: crate::types::SessionId,
) -> SlotKey {
    (std::sync::Arc::as_ptr(registry).addr(), session_id)
}

fn slot_activity()
-> std::sync::MutexGuard<'static, std::collections::HashMap<SlotKey, SlotActivity>> {
    SESSION_SLOT_ACTIVITY
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Apply `change` to the activity of `key`, and drop an entry that is idle.
fn update_slot_activity(key: SlotKey, change: impl FnOnce(&mut SlotActivity)) {
    let mut activity = slot_activity();
    let entry = activity.entry(key).or_default();
    change(entry);
    if entry.acquires == 0 && entry.rechecks == 0 {
        activity.remove(&key);
    }
}

/// Whether a re-check of this slot is still in progress.
#[cfg(test)]
pub(super) fn session_slot_rechecked(
    registry: &crate::sessions::SessionSlotRegistry,
    session_id: crate::types::SessionId,
) -> bool {
    slot_activity()
        .get(&slot_key(registry, session_id))
        .is_some_and(|activity| activity.rechecks > 0)
}

/// Release the slot, unless an acquire of it runs. That acquire settles the
/// slot itself.
pub(super) fn release_session_slot_unless_acquiring(
    registry: &crate::sessions::SessionSlotRegistry,
    session_id: crate::types::SessionId,
) {
    let activity = slot_activity();
    let acquiring = activity
        .get(&slot_key(registry, session_id))
        .is_some_and(|slot| slot.acquires > 0);
    if !acquiring {
        crate::sessions::release_session_slot(registry, session_id);
    }
    // Hold the lock until after the release. No acquire can then begin between
    // the check and the release.
    drop(activity);
}

/// An acquire in progress on a slot. The count goes when this value drops.
pub(super) struct SessionAcquireHold(SlotKey);

impl SessionAcquireHold {
    /// Start an acquire. Returns `None` while a re-check of the slot runs.
    pub(super) fn begin(
        registry: &crate::sessions::SessionSlotRegistry,
        session_id: crate::types::SessionId,
    ) -> Option<Self> {
        let key = slot_key(registry, session_id);
        let mut activity = slot_activity();
        let entry = activity.entry(key).or_default();
        let admitted = entry.rechecks == 0;
        if admitted {
            entry.acquires += 1;
        }
        drop(activity);
        admitted.then(|| Self(key))
    }

    /// Turn this acquire into a re-check in one step. No other acquire can
    /// begin between the two.
    pub(super) fn into_recheck(self) -> RecheckedSessionSlot {
        let key = self.0;
        update_slot_activity(key, |activity| {
            activity.acquires -= 1;
            activity.rechecks += 1;
        });
        std::mem::forget(self);
        RecheckedSessionSlot(key)
    }
}

impl Drop for SessionAcquireHold {
    fn drop(&mut self) {
        update_slot_activity(self.0, |activity| activity.acquires -= 1);
    }
}

/// Marks a slot as in re-check. The mark goes when this value drops, also
/// when the runtime cancels the re-check task.
pub(super) struct RecheckedSessionSlot(SlotKey);

impl RecheckedSessionSlot {
    /// Marks the slot of `session_id` in `registry` as in re-check.
    pub(super) fn mark(
        registry: &crate::sessions::SessionSlotRegistry,
        session_id: crate::types::SessionId,
    ) -> Self {
        let key = slot_key(registry, session_id);
        update_slot_activity(key, |activity| activity.rechecks += 1);
        Self(key)
    }
}

impl Drop for RecheckedSessionSlot {
    fn drop(&mut self) {
        update_slot_activity(self.0, |activity| activity.rechecks -= 1);
    }
}

/// Read the host and state of `row`'s session once no insert of it runs
/// (issue #1788).
///
/// A failed acquire can lose its connection while the server still runs its
/// insert. A plain read then sees no row, and the insert commits after it. The
/// slot would go back for a session that this worker hosts. So this function
/// first inserts the same row in a transaction that it always rolls back.
/// Postgres makes that insert wait for any insert of the same key in
/// progress. The read that follows sees the outcome of that insert.
async fn read_session_after_inserts(
    conn: &mut AsyncPgConnection,
    row: &AttemptedSessionRow,
) -> HarvestResult<Option<(String, String)>> {
    use crate::schema::harvest_sessions::dsl;
    use diesel::result::{DatabaseErrorKind, Error as DieselError};
    use diesel_async::AsyncConnection as _;

    let expires_at = jiff::Timestamp::now();
    let waited = conn
        .transaction::<(), DieselError, _>(async |conn| {
            let probe = crate::models::NewHarvestSession {
                id: row.session_id.as_uuid(),
                workflow_exec_id: row.exec_id.as_uuid(),
                host_worker_id: &row.host_worker_id,
                queue_name: &row.queue_name,
                expires_at,
            };
            diesel::insert_into(dsl::harvest_sessions)
                .values(probe)
                .on_conflict(dsl::id)
                .do_nothing()
                .execute(conn)
                .await?;
            Err(DieselError::RollbackTransaction)
        })
        .await;
    match waited {
        // A missing execution means that no session row can exist either.
        Ok(())
        | Err(
            DieselError::RollbackTransaction
            | DieselError::DatabaseError(DatabaseErrorKind::ForeignKeyViolation, _),
        ) => {}
        Err(error) => return Err(crate::error::database_error(error)),
    }
    dsl::harvest_sessions
        .find(row.session_id.as_uuid())
        .select((dsl::host_worker_id, dsl::state))
        .first::<(String, String)>(conn)
        .await
        .optional()
        .map_err(crate::error::database_error)
}

/// One round of [`settle_session_slot_after_transient_error`]: up to
/// `FINALIZE_ACQUIRE_ATTEMPTS` reads, one pool bound apart. Returns whether a
/// read succeeded and the slot is settled.
async fn settle_session_slot_once(
    pool: &DbPool,
    registry: &crate::sessions::SessionSlotRegistry,
    row: &AttemptedSessionRow,
) -> bool {
    let session_id = row.session_id;
    let spacing = crate::pool::retry_spacing(pool);
    for attempt in 1..=FINALIZE_ACQUIRE_ATTEMPTS {
        let started = tokio::time::Instant::now();
        let read = match crate::pool::acquire_within_pool_bound(pool).await {
            Ok(mut conn) => read_session_after_inserts(&mut conn, row).await,
            Err(error) => Err(error),
        };
        match read {
            Ok(found) => {
                let ours = found
                    .is_some_and(|(host, state)| host == row.host_worker_id && state == "ACTIVE");
                if !ours {
                    release_session_slot_unless_acquiring(registry, session_id);
                }
                return true;
            }
            Err(error) => {
                tracing::warn!(
                    session_id = %session_id,
                    attempt,
                    error = %error,
                    "could not read a session after a failed acquire; trying again"
                );
                tokio::time::sleep_until(started + spacing).await;
            }
        }
    }
    false
}

/// Run the internal session-release activity for `task`. Tests use it
/// (issue #1788).
///
/// # Errors
///
/// See `handle_session_release`.
#[doc(hidden)]
pub async fn handle_session_release_for_test(
    pool: &DbPool,
    task: &TaskQueueItem,
    worker_id: &str,
    exec_id: ExecutionId,
) -> HarvestResult<()> {
    handle_session_release(
        pool,
        task,
        worker_id,
        exec_id,
        &crate::sessions::new_session_slot_registry(),
        &crate::telemetry::NoOpMetrics,
        &crate::payload_codec::PayloadCodecs::default(),
    )
    .await
    .map(|_| ())
}

/// Run the internal session-acquire activity for `task` against `registry`.
/// Tests use it (issue #1788).
///
/// # Errors
///
/// See `handle_session_acquire`.
#[doc(hidden)]
pub async fn handle_session_acquire_for_test(
    pool: &DbPool,
    task: &TaskQueueItem,
    worker_id: &str,
    exec_id: ExecutionId,
    max_concurrent_sessions: i32,
    registry: &crate::sessions::SessionSlotRegistry,
) -> HarvestResult<()> {
    handle_session_acquire_recorded_for_test(
        pool,
        task,
        (worker_id, exec_id),
        max_concurrent_sessions,
        registry,
        &crate::telemetry::NoOpMetrics,
    )
    .await
}

/// [`handle_session_acquire_for_test`] with the recorder `metrics`.
///
/// # Errors
///
/// See `handle_session_acquire`.
#[doc(hidden)]
pub async fn handle_session_acquire_recorded_for_test(
    pool: &DbPool,
    task: &TaskQueueItem,
    (worker_id, exec_id): (&str, ExecutionId),
    max_concurrent_sessions: i32,
    registry: &crate::sessions::SessionSlotRegistry,
    metrics: &(dyn crate::telemetry::MetricsRecorder + Send + Sync),
) -> HarvestResult<()> {
    handle_session_acquire(
        pool,
        task,
        worker_id,
        exec_id,
        max_concurrent_sessions,
        registry,
        &CancellationToken::new(),
        metrics,
        &crate::payload_codec::PayloadCodecs::default(),
    )
    .await
    .map(|_| ())
}
