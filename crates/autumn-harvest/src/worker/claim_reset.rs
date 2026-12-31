//! The reset of a failed or timed-out workflow task claim.

use super::config::DbPool;
#[cfg(feature = "chaos")]
use super::registry::HandlerRegistry;
#[cfg(feature = "chaos")]
use super::strikes::DeadlockStrikes;
use super::task_dispatch::ClaimRecovery;
#[cfg(feature = "chaos")]
use super::task_dispatch::CycleFailure;
#[cfg(feature = "chaos")]
use super::workflow_task::process_workflow_task;
use crate::error::HarvestError;
#[cfg(feature = "chaos")]
use crate::error::HarvestResult;
#[cfg(feature = "chaos")]
use crate::models::TaskQueueItem;
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl};
#[cfg(feature = "chaos")]
use diesel_async::AsyncConnection;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
#[cfg(feature = "chaos")]
use std::sync::Arc;
use std::time::Duration;

/// Whether the dispatch error path releases the claim after `error`.
///
/// A workflow task has no deadline column, so its claim is always released.
/// An activity can have every deadline unset. After a pool acquire failure or
/// a session timeout (issue #1788) no scanner would then find it, and the
/// orphan reclaimer skips a live worker. Release it too. The handler may
/// already have run, so the activity can run again. That is the
/// at-least-once contract a crash gives as well. A deadlock or serialization
/// abort is released for the same reason (issue #1822). Postgres rolled the
/// write back, and `fail_execution_on_error` passes the error through. Another
/// database error is not released: it may repeat, and a release would skip
/// the retry policy.
pub(super) fn releases_claim_after_error(task_type: &str, error: &HarvestError) -> bool {
    task_type == "workflow" || (task_type == "activity" && releases_activity_claim(error))
}

/// Whether the dispatch loop releases an activity's claim after `error`: a
/// transient database error, or a transaction conflict whose retries ran out
/// (issues #1822, #1815). The outlier window defers the sample of exactly
/// these failures until the release.
pub(super) fn releases_activity_claim(error: &HarvestError) -> bool {
    crate::pool::is_transient_db_error(error) || crate::tx_retry::classify_conflict(error).is_some()
}

/// Backoff schedule for [`reset_timed_out_workflow_task`]'s pool-connection
/// retries (issue #1459).
///
/// Ten attempts, sleeping 0ms then rising to an 8s cap, sum to about 32
/// seconds of budget. Do not shrink it. A four-attempt, 2.7-second budget
/// exhausts under real contention. A 2026-09-09 CI-health investigation
/// reproduced this. A controlled experiment pinned four concurrent copies
/// to two CPUs. It hit the exhausted-budget signature in five of twelve
/// runs. The orphan reclaimer only rescues a task owned by a dead worker.
/// A row wedged here on a still-live worker has no other backstop.
///
/// The retry only delays reclaiming one already-timed-out row. The caller
/// drops the dispatch concurrency permit before this call runs, so a
/// longer retry window here never blocks another task from being
/// dispatched.
const RESET_POOL_RETRY_BACKOFF_MS: &[u64] =
    &[0, 100, 250, 500, 1_000, 2_000, 4_000, 8_000, 8_000, 8_000];

/// Release a workflow task whose dispatch returned an error, and say how the
/// failure settled (issue #1815).
///
/// The reset gives the claim back. An error path that failed the run itself
/// leaves no running row, so the reset reports a lost claim. That failure is
/// this claim's own, so it settles as applied and the window counts it. Both
/// dispatch arms, with and without a task timeout, release through here.
///
/// The released row waits a bounded, jittered backoff before its next
/// claim, so a repeated error does not retry at poll cadence. A timeout
/// reset ([`reset_timed_out_workflow_task`]) does not wait.
#[cfg(feature = "db")]
pub async fn reset_failed_workflow_task(
    pool: &DbPool,
    task_id: uuid::Uuid,
    worker_id: &str,
    claim_crash_strikes: i32,
    claim_attempt: i32,
) -> ClaimRecovery {
    let fence = ClaimFence {
        task_id,
        worker_id,
        crash_strikes: claim_crash_strikes,
        attempt: claim_attempt,
    };
    let reset = reset_claim(
        pool,
        fence,
        workflow_task_error_backoff(task_id, claim_attempt),
    )
    .await;
    if reset == ClaimRecovery::ClaimLost
        && claim_failed_its_task(pool, task_id, worker_id, claim_crash_strikes, claim_attempt).await
    {
        ClaimRecovery::Applied
    } else {
        reset
    }
}

/// The first wait of a workflow task error reset. Each later error of the
/// same row doubles it, up to [`WORKFLOW_TASK_ERROR_BACKOFF_CAP`].
pub(super) const WORKFLOW_TASK_ERROR_BACKOFF_BASE: Duration = Duration::from_millis(100);

/// The longest wait of a workflow task error reset.
pub(super) const WORKFLOW_TASK_ERROR_BACKOFF_CAP: Duration = Duration::from_secs(5);

/// The wait before a workflow task whose dispatch returned an error can run
/// again.
///
/// Without a wait, a repeated error retries at poll cadence. The wait
/// doubles from [`WORKFLOW_TASK_ERROR_BACKOFF_BASE`] with each claim of the
/// row, up to [`WORKFLOW_TASK_ERROR_BACKOFF_CAP`]. Equal jitter keeps it in
/// `[base/2, base]`, so it is never zero and many rows do not retry at one
/// time. The seed is the task id, so one row gets the same wait on each
/// worker. `claim_attempt` counts every claim of the row.
pub(super) fn workflow_task_error_backoff(task_id: uuid::Uuid, claim_attempt: i32) -> Duration {
    let doublings = u32::try_from(claim_attempt.saturating_sub(1).clamp(0, 16)).unwrap_or(0);
    let base = WORKFLOW_TASK_ERROR_BACKOFF_BASE
        .saturating_mul(1_u32 << doublings)
        .min(WORKFLOW_TASK_ERROR_BACKOFF_CAP);
    let seed = crate::policy::retry_stream_seed_from_ids(Some(task_id), None);
    crate::policy::equal_jitter(base, seed, u32::try_from(claim_attempt).unwrap_or(0))
}

/// The claim that a reset gives back: the row and the fence of the claim.
#[derive(Clone, Copy)]
pub(super) struct ClaimFence<'a> {
    /// The task row.
    pub(super) task_id: uuid::Uuid,
    /// The worker that holds the claim.
    pub(super) worker_id: &'a str,
    /// The `crash_strikes` of the claim.
    pub(super) crash_strikes: i32,
    /// The `attempt` of the claim.
    pub(super) attempt: i32,
}

/// Whether this claim's own write failed its workflow task (issue #1815).
///
/// An early error path can fail the task and its run before it returns the
/// error. The dispatcher's reset then finds no running row and reports a lost
/// claim. A terminal write keeps the row's `worker_id`, `attempt` and
/// `crash_strikes`, so a failed row under this claim's fence is this claim's
/// failure. A peer's claim carries another fence. A failed read answers
/// `false`, so the window never counts a failure it cannot confirm.
#[cfg(feature = "db")]
async fn claim_failed_its_task(
    pool: &DbPool,
    task_id: uuid::Uuid,
    worker_id: &str,
    claim_crash_strikes: i32,
    claim_attempt: i32,
) -> bool {
    use crate::schema::harvest_task_queue::dsl;
    use diesel::BoolExpressionMethods as _;
    let Ok(mut conn) = crate::pool::acquire_within_pool_bound(pool).await else {
        return false;
    };
    dsl::harvest_task_queue
        .find(task_id)
        .filter(crate::row_guard::row_guard(
            dsl::state
                .eq("FAILED")
                .and(dsl::worker_id.eq(worker_id))
                .and(dsl::crash_strikes.eq(claim_crash_strikes))
                .and(dsl::attempt.eq(claim_attempt)),
        ))
        .select(dsl::id)
        .first::<uuid::Uuid>(&mut conn)
        .await
        .optional()
        .is_ok_and(|row| row.is_some())
}

/// Reset a timed-out RUNNING workflow task back to PENDING (issue #494).
///
/// Any worker can then re-claim it on the next poll cycle, without waiting for
/// the orphan-reclaim staleness window.
///
/// The reset applies to any task row. It also releases an activity claim
/// after a pool acquire timeout (issue #1788).
///
/// The write matches `state = 'RUNNING'` and the claim fence: `worker_id`,
/// `crash_strikes` and `attempt`. So it never overwrites a concurrent reclaim
/// or a later claim of the same row.
///
/// Returns [`ClaimRecovery::Applied`] when the row goes back to `PENDING`.
/// Returns [`ClaimRecovery::ClaimLost`] when the guard matches no row, so the
/// caller can leave the attempt out of its outlier window (issue #1815).
/// Returns [`ClaimRecovery::Failed`] when every pool acquire or write retry in
/// `RESET_POOL_RETRY_BACKOFF_MS` fails.
pub async fn reset_timed_out_workflow_task(
    pool: &DbPool,
    task_id: uuid::Uuid,
    worker_id: &str,
    claim_crash_strikes: i32,
    claim_attempt: i32,
) -> ClaimRecovery {
    let fence = ClaimFence {
        task_id,
        worker_id,
        crash_strikes: claim_crash_strikes,
        attempt: claim_attempt,
    };
    reset_claim(pool, fence, Duration::ZERO).await
}

/// Put the claimed `RUNNING` row of `fence` back to `PENDING`.
///
/// A positive `wait` moves `scheduled_at` to `wait` after the write, so no
/// claim takes the row before then. A zero `wait` keeps `scheduled_at`. See
/// [`reset_timed_out_workflow_task`] for the fence and the retries.
pub(super) async fn reset_claim(
    pool: &DbPool,
    fence: ClaimFence<'_>,
    wait: Duration,
) -> ClaimRecovery {
    use crate::schema::harvest_task_queue::dsl;
    use diesel::BoolExpressionMethods as _;
    use diesel::dsl::sql;
    use diesel::sql_types::{Double, Timestamptz};

    let ClaimFence {
        task_id,
        worker_id,
        crash_strikes: claim_crash_strikes,
        attempt: claim_attempt,
    } = fence;
    let wait_secs = wait.as_secs_f64();

    // Retry both the pool acquire and the release write. Without the retry, a
    // short pool saturation leaves the task stuck in RUNNING on a live worker.
    // The orphan reclaimer skips tasks owned by live workers. Any write error
    // retries (issue #1788): a session `lock_timeout`, often the same lock that
    // stopped the activity's own result write, or a dropped connection. The
    // write is one claim-fenced statement, so a repeat is safe.
    let mut last_err = None;
    for &delay_ms in RESET_POOL_RETRY_BACKOFF_MS {
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        let mut conn = match crate::pool::acquire_within_pool_bound(pool).await {
            Ok(conn) => conn,
            Err(e) => {
                tracing::warn!(
                    task_id = %task_id,
                    worker_id = %worker_id,
                    error = %e,
                    "workflow task timeout reset: pool unavailable, retrying"
                );
                last_err = Some(e);
                continue;
            }
        };
        let written = diesel::update(
            dsl::harvest_task_queue
                .find(task_id)
                // Claim-epoch guard (issue #1459). It is the same race
                // `queue::release_task_for_capability_miss` already guards.
                // `poison_pill::requeue_orphan` hands an orphan back as `PENDING`
                // with `crash_strikes + 1`, and the same worker can win it again.
                // A `(state, worker_id)` guard alone then matches that new claim.
                // This reset would re-`PENDING` a row whose replacement handler
                // already runs, and invite a second concurrent dispatch.
                //
                // Two discriminators, not one. `crash_strikes` alone is not
                // enough. `poison_pill::requeue_stuck_task` (issue #1459's
                // stuck-running backstop) also hands a row back to `PENDING` for
                // re-claim. It deliberately leaves `crash_strikes` untouched --
                // being stuck is not a crash. Its re-claim would then still match
                // on `crash_strikes` alone. This reset must also check `attempt`,
                // which `claim_task` bumps on every claim without exception.
                .filter(crate::row_guard::row_guard(
                    dsl::state
                        .eq("RUNNING")
                        .and(dsl::worker_id.eq(worker_id))
                        .and(dsl::crash_strikes.eq(claim_crash_strikes))
                        .and(dsl::attempt.eq(claim_attempt)),
                )),
        )
        .set((
            dsl::state.eq("PENDING"),
            dsl::worker_id.eq(None::<String>),
            dsl::started_at.eq(None::<crate::time::sql::SqlTimestamp>),
            dsl::last_heartbeat_at.eq(None::<crate::time::sql::SqlTimestamp>),
            // Clear sticky affinity so any worker can reclaim the task immediately
            // rather than waiting for the expired lease of the hung worker.
            dsl::sticky_worker_id.eq(None::<String>),
            dsl::sticky_until.eq(None::<crate::time::sql::SqlTimestamp>),
            // An error reset waits before the next claim. A timeout reset
            // keeps `scheduled_at`, so the row keeps its place in the queue.
            dsl::scheduled_at.eq(sql::<Timestamptz>("CASE WHEN ")
                .bind::<Double, _>(wait_secs)
                .sql(" > 0 THEN clock_timestamp() + make_interval(secs => ")
                .bind::<Double, _>(wait_secs)
                .sql(") ELSE scheduled_at END")),
            // `capability_misses` is deliberately NOT reset here (issue #804).
            //
            // It is tempting to: a workflow-task timeout usually means the handler
            // was found and ran long, which would be proof of capability. But that
            // premise does not hold on this path. The timeout is armed around the
            // whole of `process_task`. `pool.get()` and the full history load both
            // sit inside it, strictly *before* the registry lookup that defines a
            // capability miss. Under pool starvation or a slow shard, the budget
            // can expire before the lookup runs. So reaching here proves nothing
            // about the claiming worker.
            //
            // A reset on that false premise is the worse error of the two. A
            // genuinely unregistered type under load would have its
            // consecutive-miss streak zeroed indefinitely and never escalate. The
            // run would never reach the `no_capable_worker:` terminal AC3
            // promises. The operator would see only the ticket-severity
            // sustained-release rule, not the page. It also erases an in-flight
            // miss when the release UPDATE itself is what timed out.
            //
            // Accepted cost: a capable-but-slow worker's timeout leaves a stale
            // streak, so a later genuine miss can escalate before spending the full
            // budget. That direction is fail-safe. It gives a loud, actionable
            // terminal failure, not a silently un-escalating task. And the two
            // `park_workflow_task` queries already cover the dominant
            // proof-of-capability path (the handler ran and suspended).
        ))
        .execute(&mut conn)
        .await
        .map_err(crate::error::database_error);
        match written {
            Err(e) => {
                tracing::warn!(
                    task_id = %task_id,
                    worker_id = %worker_id,
                    error = %e,
                    "workflow task timeout reset: write failed, retrying"
                );
                last_err = Some(e);
            }
            Ok(updated) => {
                log_claim_reset_outcome(&mut conn, task_id, worker_id, updated).await;
                return if updated > 0 {
                    ClaimRecovery::Applied
                } else {
                    ClaimRecovery::ClaimLost
                };
            }
        }
    }
    tracing::error!(
        task_id = %task_id,
        worker_id = %worker_id,
        error = ?last_err,
        "workflow task timeout reset: retries exhausted; \
         task may be stuck RUNNING until worker stops"
    );
    ClaimRecovery::Failed
}

/// Log the result of the claim reset in [`reset_claim`].
async fn log_claim_reset_outcome(
    conn: &mut AsyncPgConnection,
    task_id: uuid::Uuid,
    worker_id: &str,
    updated: usize,
) {
    if updated > 0 {
        // Dispatch hint (issue #1312). The row is `PENDING` again with no
        // owner, so the channel gets a reference to it.
        crate::queue::record_pending_hints(conn, &[task_id]).await;
        tracing::debug!(
            task_id = %task_id,
            worker_id = %worker_id,
            "reset timed-out workflow task to PENDING"
        );
    } else {
        tracing::debug!(
            task_id = %task_id,
            worker_id = %worker_id,
            "timed-out workflow task already reclaimed or transitioned"
        );
    }
}

// Chaos drive helpers (issue #940). They are test-only, behind the `chaos`
// feature.

/// Drive exactly one already-claimed workflow task through the production
/// [`process_workflow_task`] decision cycle on its own dedicated connection.
///
/// The connection is **non-pooled**, and the cycle runs inside a spawned task.
/// So a chaos `Kill` at a wired injection point crashes *this* task, which
/// surfaces as a `JoinError`. It drops the owned connection mid-flight. That
/// rolls back any uncommitted work server-side, as a crashed worker process
/// would. `claim_task` commits the claim (`RUNNING` + `worker_id`) before this
/// runs, so the claim survives the crash. The row stays stranded `RUNNING`
/// with a dead worker: the #367 poison-pill orphan condition (issue #940
/// `AC1a`/AC4).
///
/// Non-`Kill` faults (`Hold`, `Delay`) drive the cycle to completion; the
/// `Ok(HarvestResult<()>)` mirrors what the poll loop would observe.
///
/// The connection is opened fresh from `db_url`, not borrowed from a pool.
/// So its drop closes a real socket. A pooled connection returned on unwind
/// may be recycled, not closed. That would not reproduce the server-side
/// rollback of a crashed process.
///
/// All defaults mirror the poll-loop call site. They are `build_id = ""`,
/// `sticky_timeout = 5s` and `max_local_activity_start_to_close = 60s`. The
/// cache is a fresh 16-slot [`crate::cache::WorkflowCache`], and
/// `dispatched_at = Instant::now()`. The per-run panic-strike map is fresh,
/// with `workflow_panic_max_attempts = 3`. `workflow_task_deadline = None`,
/// and the frontier-reset flag is fresh.
///
/// # Errors
///
/// Returns the [`tokio::task::JoinError`] when the driven cycle panics — the
/// chaos `Kill` path. The inner `HarvestResult<()>` is `process_workflow_task`'s
/// own result on every non-panic path.
///
/// # Panics
///
/// The spawned task panics when the connection to `db_url` fails. The panic
/// comes back as the `JoinError`.
#[cfg(feature = "chaos")]
#[expect(
    clippy::expect_used,
    reason = "chaos test driver, not a production path"
)]
pub async fn chaos_drive_one_workflow_task(
    db_url: &str,
    registry: Arc<HandlerRegistry>,
    task: TaskQueueItem,
    worker_id: String,
) -> Result<HarvestResult<()>, tokio::task::JoinError> {
    let db_url = db_url.to_string();
    tokio::spawn(async move {
        let mut conn = AsyncPgConnection::establish(&db_url)
            .await
            .expect("chaos: establish owned workflow-task connection");
        let workflow_cache = Arc::new(tokio::sync::Mutex::new(crate::cache::WorkflowCache::new(
            16,
        )));
        let workflow_panic_strikes = Arc::new(std::sync::Mutex::new(std::collections::HashMap::<
            uuid::Uuid,
            u32,
        >::new()));
        let workflow_deadlock_strikes = Arc::new(DeadlockStrikes::default());
        let frontier_reset_committed = std::sync::atomic::AtomicBool::new(false);
        let cycle_failure = CycleFailure::default();
        // Boxed for the same reason as the production call site
        // (clippy::large_futures).
        Box::pin(process_workflow_task(
            &mut conn,
            registry.as_ref(),
            &task,
            &worker_id,
            "",
            Duration::from_secs(5),
            Duration::from_secs(60),
            workflow_cache,
            std::time::Instant::now(),
            &workflow_panic_strikes,
            3,
            &workflow_deadlock_strikes,
            None,
            &frontier_reset_committed,
            &cycle_failure,
            crate::types::ShardId::UNENCODED,
            None,
            None,
        ))
        .await
    })
    .await
}

/// Chaos-only (issue #1348): a [`chaos_drive_one_workflow_task`] variant that
/// cancels the cycle deterministically, at a chosen point, instead of
/// letting it run to completion.
///
/// Drops the cycle the instant it reaches `hold`'s rendezvous. Mirrors the
/// drop `task_dispatch::run_under_workflow_body_budget` performs when
/// `workflow_task_timeout` elapses mid-cycle: the cycle future is
/// abandoned while parked on an `.await`, never polled again. A `Hold`
/// rendezvous fires only once its chaos point is reached. So every
/// earlier `.await` the cycle crossed has already resolved -- in
/// particular, the persist transaction's commit.
///
/// Returns `true` when the cycle was cancelled at the hold: the intended
/// race. Returns `false` if the cycle finished on its own first. This is a
/// non-vacuity guard. A `false` result means the workload never reaches
/// the hold's chaos point, so the caller's race assertion would
/// otherwise pass vacuously.
///
/// # Panics
///
/// Panics when the connection to `db_url` fails, or when the drive task
/// panics.
#[cfg(feature = "chaos")]
#[expect(
    clippy::expect_used,
    reason = "chaos test driver, not a production path"
)]
pub async fn chaos_drive_one_workflow_task_cancel_at_hold(
    db_url: &str,
    registry: Arc<HandlerRegistry>,
    task: TaskQueueItem,
    worker_id: String,
    hold: crate::chaos::HoldHandle,
) -> bool {
    let db_url = db_url.to_string();
    tokio::spawn(async move {
        let mut conn = AsyncPgConnection::establish(&db_url)
            .await
            .expect("chaos: establish owned workflow-task connection");
        let workflow_cache = Arc::new(tokio::sync::Mutex::new(crate::cache::WorkflowCache::new(
            16,
        )));
        let workflow_panic_strikes = Arc::new(std::sync::Mutex::new(std::collections::HashMap::<
            uuid::Uuid,
            u32,
        >::new()));
        let workflow_deadlock_strikes = Arc::new(DeadlockStrikes::default());
        let frontier_reset_committed = std::sync::atomic::AtomicBool::new(false);
        let cycle_failure = CycleFailure::default();
        // Boxed for the same reason as `chaos_drive_one_workflow_task`
        // (clippy::large_futures).
        let mut cycle = Box::pin(process_workflow_task(
            &mut conn,
            registry.as_ref(),
            &task,
            &worker_id,
            "",
            Duration::from_secs(5),
            Duration::from_secs(60),
            workflow_cache,
            std::time::Instant::now(),
            &workflow_panic_strikes,
            3,
            &workflow_deadlock_strikes,
            None,
            &frontier_reset_committed,
            &cycle_failure,
            crate::types::ShardId::UNENCODED,
            None,
            None,
        ));
        let cancelled_at_hold = tokio::select! {
            () = hold.reached() => true,
            _ = &mut cycle => false,
        };
        // `cycle`, and its owned connection, drop here -- still parked on the
        // hold's rendezvous on the `true` arm. Exactly what
        // `tokio::time::timeout` does to a timed-out body.
        cancelled_at_hold
    })
    .await
    .expect("chaos: cancel-at-hold drive task must not panic")
}
