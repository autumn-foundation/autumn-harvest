//! The heartbeat tick and the heartbeat task.

use super::drain::read_worker_drain_deadline;
use super::outlier::{OutlierProbe, RetireOnDrop, run_outlier_tick};
use super::registration::{
    WorkerRegistration, heartbeat_worker_status, register_worker_and_clear_stale_miss_evidence,
};
use super::status::{WorkerStatus, transition_active_to_draining};
use crate::error::HarvestResult;
use crate::schema::harvest_workers;
use crate::worker::DbPool;
use diesel::prelude::*;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Remove a worker row whose registration could not be verified (issue #804).
///
/// A row that survives a rolled-back registration is not merely out of date.
/// It is *affirmative false evidence*. The capability-miss fleet read counts a
/// live worker in `capability_miss_workers` as one that already missed the
/// task. So a surviving row keeps a peer's `AllLiveWorkersMissed` conclusion
/// alive for the whole 120 s liveness floor. Meanwhile this worker cannot
/// publish the build it actually runs. An **absent** row is neutral. The
/// worker is simply not part of the fleet read, which is the truth while its
/// registration is unverified.
///
/// It is deliberately a single-table `DELETE`, so it can succeed when the
/// register+invalidate transaction cannot. That failure is usually in the
/// `harvest_task_queue` half. It is best-effort. On failure the caller lets
/// the row age out, and the next heartbeat retries both. `register_worker`
/// re-inserts on the first successful retry.
async fn withdraw_unverified_worker_row(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
) -> HarvestResult<usize> {
    diesel::delete(harvest_workers::table.find(worker_id))
        .execute(conn)
        .await
        .map_err(crate::error::database_error)
}

/// Re-register a worker whose fleet row has vanished at runtime, and leave the
/// claim gate matching the outcome.
///
/// Registration is atomic with the capability-miss invalidation, exactly as
/// startup is (issue #804). Republishing this id without clearing the evidence
/// it may still carry would make it affirmative fleet evidence against itself.
/// This is also the retry that heals a startup registration whose invalidation
/// failed and rolled the pair back.
///
/// The claim gate (issue #804) is why the failure arm is not just a log line.
/// `registration_pending` was first seeded only from the *startup*
/// registration result. So this runtime path left a worker claiming while
/// absent from `harvest_workers`: the fleet row vanished later and the heal
/// failed. That is the exact state that the gate exists to prevent.
///
/// Absent is harmful twice over. The worker is invisible to a peer's fleet
/// evidence, so an incapable claimant can derive
/// [`crate::worker::FleetCapabilityEvidence::AllLiveWorkersMissed`] and
/// terminally fail work this worker can run. And its own claims match
/// `orphaned_running_tasks_query()`: `RUNNING` rows whose `worker_id` has no
/// fresh heartbeat. So `reclaim_orphaned_tasks` burns a `crash_strikes`
/// increment on each until `poison_pill_threshold` quarantines the task. That
/// makes a #367 quarantine out of a capability problem.
///
/// Arming also routes the next tick through the top-of-function retry of
/// [`do_heartbeat_tick`]. That is the same heal with the reused-`worker_id`
/// protections: withdraw the unverified row, and never refresh a row known to
/// be wrong. The success arm clears the flag, because a worker that heals
/// itself must be able to claim again without a restart.
async fn heal_missing_worker_row(
    conn: &mut AsyncPgConnection,
    registration: &WorkerRegistration,
    registration_pending: &AtomicBool,
    registered_codec_key_ids: &[String],
) {
    match register_worker_and_clear_stale_miss_evidence(
        conn,
        registration,
        registered_codec_key_ids,
    )
    .await
    {
        Ok(cleared) => {
            registration_pending.store(false, Ordering::Relaxed);
            tracing::debug!(
                worker_id = %registration.worker_id,
                cleared_capability_miss_evidence = cleared,
                "worker row re-registered"
            );
        }
        Err(error) => {
            registration_pending.store(true, Ordering::Relaxed);
            tracing::warn!(
                worker_id = %registration.worker_id,
                error = %error,
                "worker re-registration failed; pausing task claiming until it commits"
            );
        }
    }
}

/// Retry a startup registration that failed and rolled the atomic pair back,
/// BEFORE [`do_heartbeat_tick`]'s heartbeat call observes a row (issue #804).
///
/// The `Ok(None)` arm in [`do_heartbeat_tick`] heals the absent-row case. A
/// reused `worker_id` leaves the PREVIOUS row alive, though, so the
/// heartbeat succeeds, returns the row's status, and that arm is never reached.
/// This worker is left advertising the old build's `build_id`/queues while
/// its id stays in `capability_miss_workers` as affirmative fleet evidence
/// against itself.
///
/// `register_worker_and_clear_stale_miss_evidence` upserts, so this is
/// correct whether or not a row survives. Only success clears the flag, so
/// the next tick retries a still-failing database. A worker that registered
/// cleanly at startup never enters this branch, and its tick is unchanged.
///
/// Returns `false` when the caller must skip the rest of this tick — the
/// retry itself failed and withdrew the unverified row.
async fn retry_pending_startup_registration(
    conn: &mut AsyncPgConnection,
    registration: &WorkerRegistration,
    registration_pending: &AtomicBool,
    registered_codec_key_ids: &[String],
) -> bool {
    match register_worker_and_clear_stale_miss_evidence(
        conn,
        registration,
        registered_codec_key_ids,
    )
    .await
    {
        Ok(cleared) => {
            registration_pending.store(false, Ordering::Relaxed);
            tracing::info!(
                worker_id = %registration.worker_id,
                cleared_capability_miss_evidence = cleared,
                "startup registration retried successfully on heartbeat"
            );
            true
        }
        Err(error) => {
            // Do NOT fall through to the heartbeat (issue #804). A reused
            // `worker_id` leaves the previous row alive, so `heartbeat_worker`
            // would succeed and refresh a row that is known to be wrong. It
            // would republish the old build's `build_id` and queues as live
            // while this id's stale capability-miss evidence is still
            // uncleared. That is affirmative false fleet
            // evidence, and it is exactly what can produce
            // `AllLiveWorkersMissed` and a terminal failure of a task this
            // worker can run. Publishing nothing is strictly more honest
            // than republishing something known-false. So the unverified
            // row is left to age out of the liveness window until the
            // atomic pair succeeds.
            //
            // Accepted trade-off: a stale row also makes this worker's
            // in-flight rows look orphaned to the poison-pill reclaimer
            // (#367), which re-queues them. That is recoverable, because
            // at-least-once is the documented activity contract. The false
            // `AllLiveWorkersMissed` is a terminal `WorkflowFailed` that
            // needs operator action. Issue #804's own preference settles
            // the ordering: "prefer holding a task over terminally failing
            // an execution". Remote-drain detection is likewise skipped for
            // this tick. A worker that cannot register is already invisible
            // to the fleet.
            //
            // Ageing out is not fast enough on its own (issue #804). The
            // capability-miss fleet window is floored at 120 s. For that whole
            // window the surviving row is still read as a LIVE worker that
            // carries this id's stale miss evidence. So it reads as a worker
            // that has already missed, and that lets a peer derive
            // `AllLiveWorkersMissed`. So withdraw the row now rather than
            // waiting for it to expire.
            //
            // Best-effort and deliberately narrow: a single-table DELETE
            // on `harvest_workers`, which can still succeed when the
            // two-table transaction cannot (its `harvest_task_queue` half
            // is the usual failure). If it too fails, the ageing-out path
            // above is the fallback and the next tick retries both.
            let withdrawn = withdraw_unverified_worker_row(conn, &registration.worker_id).await;
            tracing::warn!(
                worker_id = %registration.worker_id,
                error = %error,
                row_withdrawn = ?withdrawn,
                "startup registration retry failed; withdrew the unverified row so it \
                 cannot be read as live fleet evidence, and will retry on the next tick"
            );
            false
        }
    }
}

/// Execute one heartbeat DB tick: update `last_heartbeat_at`, handle
/// re-registration / drain transitions, and refresh the drain deadline.
///
/// `#[doc(hidden)] pub` so the reused-`worker_id` regression test can drive the
/// real tick against a live database, not a reimplementation of it. The defect
/// it guards lives in this function's arm selection. A test that recreated the
/// arms would prove nothing.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub async fn do_heartbeat_tick(
    conn: &mut AsyncPgConnection,
    registration: &WorkerRegistration,
    in_flight: i32,
    labels_json: &serde_json::Value,
    worker_shutdown: &CancellationToken,
    drain_deadline_max: &Mutex<Option<Timestamp>>,
    remote_drain_deadline: &Mutex<Option<std::time::Instant>>,
    in_use_sessions: i32,
    registration_pending: &AtomicBool,
    registered_codec_key_ids: &[String],
) {
    if registration_pending.load(Ordering::Relaxed)
        && !worker_shutdown.is_cancelled()
        && !retry_pending_startup_registration(
            conn,
            registration,
            registration_pending,
            registered_codec_key_ids,
        )
        .await
    {
        return;
    }
    match heartbeat_worker_status(
        conn,
        &registration.worker_id,
        in_flight,
        labels_json,
        in_use_sessions,
        registered_codec_key_ids,
    )
    .await
    {
        Ok(None) => {
            if worker_shutdown.is_cancelled() {
                // Worker is already draining — do not create a new Active row on
                // a shard that missed the fan-out.  An absent row correctly
                // reflects no live coverage; re-registering as Active would give
                // shard health checks a false positive.
                tracing::debug!(
                    worker_id = %registration.worker_id,
                    "worker draining; skipping re-registration for recovered shard"
                );
            } else {
                tracing::info!(worker_id = %registration.worker_id, "worker row missing; re-registering");
                heal_missing_worker_row(
                    conn,
                    registration,
                    registration_pending,
                    registered_codec_key_ids,
                )
                .await;
            }
        }
        Ok(Some(status)) => {
            if worker_shutdown.is_cancelled() {
                // Already draining — transition this shard's row to Draining if
                // the fan-out missed it (e.g. shard recovered after the drain was
                // issued).  Guarded to Active rows only so it never reverts a row
                // that already reached Draining or Stopped.
                // Also write the current monotonic drain deadline (issue #522).
                // Then the dedup-by-freshest layer does not mask the
                // effective drain window when this row's heartbeat is the most
                // recent one.
                let current_deadline = drain_deadline_max.lock().ok().and_then(|g| *g);
                if let Err(error) =
                    transition_active_to_draining(conn, &registration.worker_id, current_deadline)
                        .await
                {
                    tracing::warn!(
                        worker_id = %registration.worker_id,
                        error = %error,
                        "failed to transition recovered shard row to Draining"
                    );
                }
                // Refresh the stored deadline so an operator-extended window is
                // picked up by drain_in_flight without restarting the worker.
                sync_drain_deadline(
                    conn,
                    &registration.worker_id,
                    drain_deadline_max,
                    remote_drain_deadline,
                )
                .await;
            } else {
                // Heartbeat succeeded; check whether a remote drain has changed
                // this worker's status to Draining.  Cancel the worker's
                // poll-loop token (not the heartbeat token) so the poll loop
                // stops accepting new work while heartbeats continue until
                // fully stopped. The status comes from the heartbeat
                // write itself (issue #1879).
                if status == WorkerStatus::Draining.as_str() {
                    tracing::info!(
                        worker_id = %registration.worker_id,
                        "remote drain detected; triggering graceful shutdown"
                    );
                    sync_drain_deadline(
                        conn,
                        &registration.worker_id,
                        drain_deadline_max,
                        remote_drain_deadline,
                    )
                    .await;
                    worker_shutdown.cancel();
                }
            }
        }
        Err(error) => {
            tracing::warn!(worker_id = %registration.worker_id, error = %error, "worker heartbeat write failed");
        }
    }
}

/// The start times of the worker heartbeat ticks (issue #1879).
///
/// The schedule has a fixed rate. Tick latency does not add to the period.
/// A fixed delay makes the period the interval plus the latency. A slow
/// database then makes a live worker look dead.
///
/// After a tick that takes longer than one interval, the next tick starts
/// at once. The schedule does not send a burst of ticks to catch up.
#[derive(Debug)]
pub struct HeartbeatSchedule {
    ticks: tokio::time::Interval,
}

impl HeartbeatSchedule {
    /// Make a schedule. The first tick comes one `interval` after this call.
    ///
    /// A zero `interval` becomes 1 ms, because a zero period panics.
    pub(crate) fn new(interval: Duration) -> Self {
        let period = interval.max(Duration::from_millis(1));
        let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        Self { ticks }
    }

    /// Wait until the next tick is due. Return `false` when `cancel` fires
    /// first.
    pub(crate) async fn wait(&mut self, cancel: &CancellationToken) -> bool {
        tokio::select! {
            () = cancel.cancelled() => false,
            _ = self.ticks.tick() => true,
        }
    }
}

/// Spawn a background task that upserts worker heartbeats on a regular interval.
///
/// The task reads the current `in_flight_count` from the semaphores, then
/// writes it to the database. If the worker row is missing (0 rows updated —
/// e.g. because startup registration failed transiently), the task re-registers
/// the worker automatically. It stops when `cancel` is triggered.
#[must_use]
#[allow(clippy::too_many_arguments)]
// The shared applied-set uses the worker's own fixed hasher; no need to generalize.
#[allow(clippy::implicit_hasher)]
pub fn spawn_worker_heartbeat(
    pool: DbPool,
    registration: WorkerRegistration,
    wf_semaphore: Arc<Semaphore>,
    wf_max: Arc<AtomicUsize>,
    act_semaphore: Arc<Semaphore>,
    act_max: Arc<AtomicUsize>,
    interval: Duration,
    cancel: CancellationToken,
    worker_shutdown: CancellationToken,
    // Set when a remote drain is detected: the absolute Instant of the
    // operator-supplied drain_deadline_at. Each heartbeat tick refreshes it,
    // so drain_in_flight picks up extended deadlines.
    remote_drain_deadline: Arc<Mutex<Option<std::time::Instant>>>,
    // Maximum `drain_deadline_at` value applied to `remote_drain_deadline` so far,
    // shared across this worker's per-shard heartbeat tasks. The maximum, not a
    // full set, stops a shard with a stale row from reverting the cell. Stale
    // shorter values are rejected. Genuine extensions always advance the cell.
    drain_deadline_max: Arc<Mutex<Option<Timestamp>>>,
    // In-process worker-session registry (issue #606), sampled fresh each tick
    // like `in_flight`. So `harvest_workers.in_use_sessions` reflects the live
    // session count of this worker. It was previously always a literal `0`.
    session_slots_in_use: crate::sessions::SessionSlotRegistry,
    // Set by startup when the atomic register+invalidate pair failed and rolled
    // back (issue #804). The missing-row arm of the tick heals an absent row.
    // A reused `worker_id` is different. A configured stable id, such as a pod
    // name, leaves the PREVIOUS row alive. The heartbeat then updates that
    // row, and the pair is never retried. This worker would then poll
    // indefinitely. The registry would advertise the old build's
    // `build_id`/queues, and its id would stay in `capability_miss_workers`.
    // A peer could then read the live fleet as `AllLiveWorkersMissed` and
    // terminally fail a task this worker can run.
    registration_pending: Arc<AtomicBool>,
    // Read fresh every tick, never cached with `labels_json` below (issue
    // #1244). Keys may be registered on this process at runtime, after this
    // task has already started. A heartbeat must advertise the current
    // registry, not the one at spawn time.
    codecs: crate::payload_codec::PayloadCodecs,
    // The shard this pool serves (issue #1823). While the process holds it,
    // the tick writes nothing: the database may be an unpromoted standby.
    held_gate: Option<crate::types::ShardId>,
    // Issue #1815: publishes task stats and sets the outlier gauge each tick.
    outliers: OutlierProbe,
    // The permits that polls hold across their claims. The tick does not
    // count them as tasks in flight. The default counts none.
    poll_held: crate::slot_tuner::PollHeldPermits,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        // Retires the verdict on every exit, an abort included.
        let _retire = RetireOnDrop::new(outliers.clone(), registration.worker_id.clone());
        let labels_json = serde_json::to_value(&registration.labels).unwrap_or_default();
        let mut schedule = HeartbeatSchedule::new(interval);
        while schedule.wait(&cancel).await {
            // Issue #1823: a process that lost write authority stops beating.
            // Another region owns this row, and may reuse this worker id.
            if crate::replication::FenceRegistry::is_fenced_out() {
                break;
            }
            // Issue #1823: a held shard skips the tick before it takes a connection.
            // It can be an unreachable standby, so a checkout could wait on it.
            if crate::replication::shard_writes_held(held_gate) {
                continue;
            }
            // Loaded fresh each tick (issue #548). The dispatch target of a
            // tuned worker can change between heartbeats. A value captured at
            // spawn time would drift from reality.
            //
            // UFCS is required here: `diesel_async::RunQueryDsl::load` is in
            // scope in this module and its blanket by-value-receiver impl
            // wins method resolution over `AtomicUsize::load(&self, ..)`.
            let in_flight = compute_in_flight(
                &wf_semaphore,
                AtomicUsize::load(&wf_max, Ordering::Relaxed),
                &act_semaphore,
                AtomicUsize::load(&act_max, Ordering::Relaxed),
                &poll_held,
            );
            let in_use_sessions = crate::sessions::session_slot_count(&session_slots_in_use);
            // Selected against `cancel` (issue #1209). A pool may have no
            // deadpool `Timeouts`, so `pool.get()` alone can park this task
            // indefinitely on an exhausted shard pool. The top-of-loop select
            // only guards the sleep between ticks. A tick already parked here
            // would otherwise never observe shutdown, and the join in
            // `run_multi_shard`/`run_with_listener` would wait forever.
            let get_result = tokio::select! {
                () = cancel.cancelled() => break,
                result = pool.get() => result,
            };
            // The fence opens only after the checkout. A tick that waits for a
            // connection holds no barrier, so pool pressure cannot block a bump. The
            // tick runs under the barrier of this shard and each pinned shard
            // colocated with it. A fenced shard skips the tick, and a lost barrier
            // stops it.
            let Some(fence) = crate::replication::begin_shard_tick(&pool, held_gate).await else {
                continue;
            };
            let registered_codec_key_ids = codecs.registered_key_ids();
            match get_result {
                Ok(mut conn) => {
                    // A lost barrier stops the beat. The next tick tries again.
                    let tick = crate::replication::run_fenced_pass(
                        &fence,
                        Box::pin(async {
                            // Issue #1823: the older connection joins the pass.
                            // A lost guard then ends its backend.
                            let _member =
                                crate::replication::join_fenced_pass(&pool, &mut conn).await;
                            do_heartbeat_tick(
                                &mut conn,
                                &registration,
                                in_flight,
                                &labels_json,
                                &worker_shutdown,
                                &drain_deadline_max,
                                &remote_drain_deadline,
                                in_use_sessions,
                                &registration_pending,
                                &registered_codec_key_ids,
                            )
                            .await;
                            // Issue #1823: the task-stats writes run under the
                            // same barrier, so they cannot commit after a bump.
                            run_outlier_tick(
                                &mut conn,
                                &registration.worker_id,
                                &outliers,
                                worker_shutdown.is_cancelled(),
                            )
                            .await
                        }),
                    )
                    .await;
                    match tick {
                        Ok(Ok(_)) => {}
                        Ok(Err(error)) => {
                            tracing::warn!(
                                worker_id = %registration.worker_id,
                                error = %error,
                                "worker task-stats tick failed; outlier gauge cleared"
                            );
                            outliers.clear_gauge(&registration.worker_id);
                        }
                        // The guard already logged the lost session. A tick
                        // with no fresh stats clears its view, as a failed
                        // tick does.
                        Err(_lost) => outliers.clear_gauge(&registration.worker_id),
                    }
                }
                Err(error) => {
                    tracing::warn!(
                        worker_id = %registration.worker_id,
                        error = %error,
                        "worker heartbeat failed to get pool connection"
                    );
                    outliers.clear_gauge(&registration.worker_id);
                }
            }
        }
    })
}

/// Decide whether an observed `drain_deadline_at` should be applied to the
/// shared effective-deadline cell, recording it as applied when so (issue #522).
///
/// Returns `true` when `deadline` is strictly greater than the maximum deadline
/// applied so far, or when none is applied yet. It then advances `max`.
/// Returns `false` for equal or earlier values. They are idempotent
/// re-observations of the current deadline, or stale values from a shard row
/// that missed the operator's last deadline change.
///
/// The strict-max rule stops a lagging shard from reverting the shared
/// drain-deadline cell. Say shard A was unreachable when the operator extended
/// T1 → T2, and only A's row still holds T1. A's heartbeat then rejects T1
/// (T1 < T2 = current max). The in-process cell does not reflect an
/// operator-driven shortening. The local `shutdown_timeout` fallback still
/// bounds the drain, and an operator who needs a hard stop can send SIGTERM.
pub(super) fn classify_drain_deadline(max: &mut Option<Timestamp>, deadline: Timestamp) -> bool {
    if max.is_none_or(|m| deadline > m) {
        *max = Some(deadline);
        true
    } else {
        false
    }
}

/// Fetch `drain_deadline_at` from the DB and write it as an absolute
/// `std::time::Instant` into the shared cell used by `drain_in_flight`.
/// It runs on first drain detection and on every later heartbeat tick while
/// the worker drains. So an operator-extended deadline applies without a
/// restart.
async fn sync_drain_deadline(
    conn: &mut AsyncPgConnection,
    worker_id: &str,
    // Maximum `drain_deadline_at` value applied to `cell` so far, shared across
    // this worker's per-shard heartbeat tasks. A new deadline is applied only
    // when it is strictly greater than the current max (issue #522).
    max_applied: &Mutex<Option<Timestamp>>,
    cell: &Mutex<Option<std::time::Instant>>,
) {
    if let Ok(Some(deadline)) = read_worker_drain_deadline(conn, worker_id).await {
        let Ok(mut max_guard) = max_applied.lock() else {
            return;
        };
        if !classify_drain_deadline(&mut max_guard, deadline) {
            return;
        }
        let remaining = std::time::Duration::try_from(deadline.duration_since(Timestamp::now()))
            .unwrap_or(Duration::ZERO);
        let candidate = std::time::Instant::now() + remaining;
        // Update the cell while still holding `max_guard`. Then two shards that
        // observe distinct new deadlines concurrently cannot reorder their
        // writes. Lock order max_applied→cell is the only place both are held.
        if let Ok(mut guard) = cell.lock() {
            *guard = Some(candidate);
        }
    }
}

/// Compute the number of tasks currently in flight from semaphore permits.
///
/// A poll holds permits across its claim, and no task runs on them.
/// `poll_held` counts those permits, and they are not in flight. See
/// [`crate::slot_tuner::slots_in_use`].
#[must_use]
pub fn compute_in_flight(
    wf_semaphore: &Semaphore,
    wf_max: usize,
    act_semaphore: &Semaphore,
    act_max: usize,
    poll_held: &crate::slot_tuner::PollHeldPermits,
) -> i32 {
    use crate::telemetry::SlotType;
    let (wf_available, wf_held) =
        poll_held.reading(SlotType::Workflow, || wf_semaphore.available_permits());
    let (act_available, act_held) =
        poll_held.reading(SlotType::Activity, || act_semaphore.available_permits());
    let wf_in_flight = crate::slot_tuner::slots_in_use(wf_max, wf_available, wf_held);
    let act_in_flight = crate::slot_tuner::slots_in_use(act_max, act_available, act_held);
    i32::try_from(wf_in_flight + act_in_flight).unwrap_or(i32::MAX)
}

/// Return the local machine hostname, best-effort.
#[must_use]
pub fn local_hostname() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .map(|s| s.trim().to_string())
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_else(|_| "unknown".to_string())
}
