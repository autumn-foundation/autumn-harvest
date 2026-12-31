//! The dispatch of one claimed task, and the record of a failed task.

use super::activity_task::process_activity_task;
use super::commands::ClaimedTaskKind;
use super::config::DbPool;
use super::eager::EagerRole;
use super::escalation::{CapabilityMissPolicy, MissingHandler, handle_capability_miss};
use super::owner_wakes::unload_fenced_partition;
use super::persist_timing::{PERSIST_TIMING, PersistTiming};
use super::registry::HandlerRegistry;
#[cfg(feature = "owner-disk-cache")]
use super::replay_cache::drop_disk_partitions;
use super::strikes::{DeadlockStrikes, clear_panic_strike_on_capability_miss_escalation};
use super::workflow_task::process_workflow_task;
use crate::error::{CapabilityMissPhase, HarvestError, HarvestResult};
use crate::models::TaskQueueItem;
use crate::queue;
use diesel_async::AsyncPgConnection;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// What a dispatch actually did, so the poll loop can tell a task this
/// worker ran from one it handed straight back (issue #804).
///
/// The distinction is load-bearing. The dispatch site treats a plain
/// `Ok(())` as evidence that the execution made progress. It then clears
/// the issue #494 consecutive-workflow-task-timeout strike map for it. A
/// capability-miss release is *usually* not that evidence. But that depends
/// on **where** the miss was detected, so `Released` carries the answer
/// instead of hard-coding one:
///
/// - Detected **before or during** the handler (an unregistered workflow
///   type, or an inline local activity mid-body). This worker observed
///   nothing about whether the body still hangs. So the strike must
///   survive. A clear would let an incapable worker erase the
///   hang-detection streak of a genuinely hung execution. This mirrors the
///   argument that a capability miss must never *increment* `crash_strikes`.
/// - Detected **after** the handler returned (persisting its commands
///   found an unregistered activity or child type). The body *did* finish
///   inside its deadline. So this dispatch is real evidence of health, and
///   the strike must clear. Otherwise a healthy workflow would accumulate
///   strikes from misses it had nothing to do with. One later transient
///   timeout could then tip it into poison-pill quarantine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TaskDispatchOutcome {
    /// The handler ran to a normal conclusion for this dispatch cycle.
    Completed,
    /// A capability miss handed the claim back (or found it already taken).
    Released {
        /// Did the workflow body reach a conclusion before the miss? Only then
        /// may the dispatch site clear the issue #494 timeout strike. Sourced
        /// from [`CapabilityMissPhase::clears_workflow_timeout_strike`].
        clears_timeout_strike: bool,
    },
    /// The issue #494 wall-clock budget elapsed while the workflow decision
    /// cycle was still running, so the cycle was cancelled.
    ///
    /// It is an outcome, not an error, because the dispatch site owns the
    /// recovery: the consecutive-timeout strike, the `harvest.workflow.task_timeout`
    /// metric, and the requeue-or-quarantine decision. It exists because the
    /// budget lives *inside* `process_task`, wrapped around the decision
    /// cycle alone — see [`run_under_workflow_body_budget`]
    /// (issue #804).
    BodyTimedOut,
    /// The cycle failed the workflow task and re-pended it, after a deadlock
    /// or a contained handler panic (issue #1815). The run stays `RUNNING`.
    /// The re-pend already ran, so the dispatch site only counts the failure.
    RequeuedAfterFailure,
    /// The cycle failed the workflow task, but its claim-fenced re-pend found
    /// that a peer owns the claim (issue #1815). The stale attempt wrote
    /// nothing, so the dispatch site does not count it.
    ClaimLostAfterFailure,
    /// A handler panic used up its retry budget, so the cycle failed the run
    /// terminally (issue #1815). The failure is already persisted, so the
    /// dispatch site only counts it.
    FailedTerminally,
    /// The decision commit lost its owner fence (issue #2251). It wrote
    /// nothing, and the task is re-pended under its claim. The worker made
    /// no error, so the dispatch site does not count it.
    Fenced,
}

/// How a workflow cycle that returned `Ok` ended its task (issue #1815).
///
/// A cycle that failed its task and re-pended it still returns `Ok`, because
/// the run stays `RUNNING`. The cycle records that case here, so the dispatch
/// site can tell it apart from a normal conclusion.
#[derive(Debug, Default)]
pub(super) struct CycleFailure(std::sync::atomic::AtomicU8);

impl CycleFailure {
    const REQUEUED: u8 = 1;
    const CLAIM_LOST: u8 = 2;
    const FAILED_TERMINALLY: u8 = 3;

    /// The cycle failed the task and re-pended it under its claim.
    pub(super) fn requeued(&self) {
        self.0
            .store(Self::REQUEUED, std::sync::atomic::Ordering::Relaxed);
    }

    /// The cycle failed the task, but a peer owns the claim.
    pub(super) fn claim_lost(&self) {
        self.0
            .store(Self::CLAIM_LOST, std::sync::atomic::Ordering::Relaxed);
    }

    /// A handler panic used up its budget, so the cycle fails the run.
    pub(super) fn failed_terminally(&self) {
        self.0.store(
            Self::FAILED_TERMINALLY,
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// The cycle discarded its failure, because the task was re-pended
    /// for a late signal (issue #2079).
    pub(super) fn discarded(&self) {
        self.0.store(0, std::sync::atomic::Ordering::Relaxed);
    }

    /// The dispatch outcome of the cycle.
    pub(super) fn outcome(&self) -> TaskDispatchOutcome {
        // Fully qualified, because diesel's `RunQueryDsl::load` is in scope.
        match std::sync::atomic::AtomicU8::load(&self.0, std::sync::atomic::Ordering::Relaxed) {
            Self::REQUEUED => TaskDispatchOutcome::RequeuedAfterFailure,
            Self::CLAIM_LOST => TaskDispatchOutcome::ClaimLostAfterFailure,
            Self::FAILED_TERMINALLY => TaskDispatchOutcome::FailedTerminally,
            _ => TaskDispatchOutcome::Completed,
        }
    }
}

/// An activity failure that waits for the dispatch loop's claim recovery
/// (issue #1815).
///
/// A transient database error goes back to the dispatch loop, which then
/// releases the claim. The release can retry for seconds, or find that a peer
/// owns the claim. The activity path marks the failure here instead of
/// counting it. The loop counts it after the release, with the full elapsed
/// time, unless the claim was lost.
#[derive(Debug, Default)]
pub(super) struct DeferredActivityFailure(std::sync::atomic::AtomicBool);

impl DeferredActivityFailure {
    /// Leave the failed attempt to the dispatch loop.
    pub(super) fn defer(&self) {
        self.0.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether an attempt waits, and clear the mark.
    pub(super) fn take(&self) -> bool {
        self.0.swap(false, std::sync::atomic::Ordering::Relaxed)
    }
}

/// Run the workflow decision cycle under its issue #494 wall-clock budget.
///
/// This is deliberately generic and free of every engine type. The rule
/// worth pinning is the *scoping* rule, not any particular body. Whatever
/// is sequenced **after** this call is outside the budget and can never be
/// cancelled by it. That is load-bearing for issue #804. The
/// capability-miss release/escalation runs after the decision cycle
/// returns. It is DB I/O: a rate-limit refund, a fleet/compatibility read,
/// and the release or escalation statement. Inside the budget, that cleanup
/// could be cancelled mid-flight. That happens to a workflow that returns
/// near its deadline and only then trips the post-handler preflight. The
/// cancel banks an issue #494
/// timeout strike and emits the wrong metric. At `poison_pill_threshold`
/// strikes it terminally fails an execution whose body had in fact completed.
/// The correct outcome was a blameless release.
///
/// `None` means no budget: the activity path was never wrapped in one, and the
/// workflow path opts out when `workflow_task_timeout` is zero.
///
/// Returns `None` when the budget elapsed first, which the caller reports as
/// [`TaskDispatchOutcome::BodyTimedOut`].
pub(super) async fn run_under_workflow_body_budget<F: std::future::Future>(
    budget: Option<Duration>,
    body: F,
) -> Option<F::Output> {
    match budget {
        Some(budget) => tokio::time::timeout(budget, body).await.ok(),
        None => Some(body.await),
    }
}

/// Issue #1182: performs the release for an ambiguous suspended-dispatch
/// claim, if `error` names one. Returns `None` (a no-op) for every other
/// error, so the caller falls through to the capability-miss check unchanged.
///
/// It is called from `process_task` *after*
/// [`run_under_workflow_body_budget`] returns, not from inside the
/// timeout-wrapped decision cycle of `process_workflow_task`. The release
/// is intentionally blocking. The doc comment of
/// `fail_suspended_workflow_if_still_claimed` says why it must wait for the
/// row lock and not skip ownership verification. Inside the budget, the
/// wait alone could consume the remaining issue #494
/// `workflow_task_timeout` and be cancelled. That reports a false
/// [`TaskDispatchOutcome::BodyTimedOut`] and banks a timeout strike against
/// a workflow whose handler had already completed within its budget. Only
/// the *cleanup* waited on unrelated row contention.
async fn handle_ambiguous_suspended_claim(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    error: &HarvestError,
) -> Option<HarvestResult<TaskDispatchOutcome>> {
    let task_id = error.suspended_claim_ambiguous()?;
    let released = match queue::release_suspended_workflow_claim(
        conn,
        task_id,
        worker_id,
        task.crash_strikes,
        task.attempt,
    )
    .await
    {
        Ok(released) => released,
        Err(err) => return Some(Err(err)),
    };
    tracing::info!(
        task_id = %task_id,
        queue = %task.queue_name,
        released,
        "a suspended workflow dispatch made no replay-significant progress; the claim guard \
         could not confirm ownership (a genuine transfer, or a concurrent, unrelated lock \
         holder), so the enclosing transaction was rolled back and no terminal decision was \
         made; the task was released back to the queue if it was still ours"
    );
    // The handler ran to a conclusion. This is the "suspended, empty-handed"
    // persist path, reached only after the workflow body returned. Only the
    // final claim recheck found ambiguity, so this dispatch is genuine
    // evidence of health. Clear the issue #494 timeout strike, like the
    // `AfterHandler` capability-miss rule (doc comment of
    // `TaskDispatchOutcome::Released`).
    Some(Ok(TaskDispatchOutcome::Released {
        clears_timeout_strike: true,
    }))
}

/// Issue #1184: the [`handle_ambiguous_suspended_claim`] counterpart for the
/// ordinary terminal-write guards (complete/fail/pause-park) of this issue.
/// It performs the release for an ambiguous *terminal-write* claim if
/// `error` names one, and returns `None` (a no-op) for every other error.
/// Same call-site placement and the same reason: the release is
/// intentionally blocking, so it must run after
/// [`run_under_workflow_body_budget`] has returned rather than inside it.
async fn handle_ambiguous_terminal_write_claim(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    error: &HarvestError,
) -> Option<HarvestResult<TaskDispatchOutcome>> {
    let task_id = error.terminal_write_claim_ambiguous()?;
    let released = match queue::release_terminal_workflow_claim(
        conn,
        task_id,
        worker_id,
        task.crash_strikes,
        task.attempt,
    )
    .await
    {
        Ok(released) => released,
        Err(err) => return Some(Err(err)),
    };
    tracing::info!(
        task_id = %task_id,
        queue = %task.queue_name,
        released,
        "an ordinary workflow-task terminal write (complete, fail, or pause-park) could not \
         confirm ownership (a genuine transfer, or a concurrent, unrelated lock holder), so \
         the enclosing transaction was rolled back and no terminal decision was made; the \
         task was released back to the queue if it was still ours"
    );
    // The handler ran to a real conclusion this cycle (a completion, a
    // failure, or a pause-park). Only the final claim recheck found
    // ambiguity. So, like the #1182 sibling above, this is genuine evidence
    // of health: clear the issue #494 timeout strike.
    Some(Ok(TaskDispatchOutcome::Released {
        clears_timeout_strike: true,
    }))
}

/// Run one claimed task, and resolve a capability miss or an ambiguous claim
/// that the run raised.
///
/// A workflow task runs its decision cycle under `workflow_body_timeout`.
/// An activity task runs with no connection held. After the run, and outside
/// the budget, this function unloads a fenced partition, releases an
/// ambiguous claim, or releases or escalates a capability miss. The returned
/// outcome tells the dispatch site what to record.
///
/// # Errors
///
/// Returns [`HarvestError::Config`] for an unknown task type, and a pool
/// acquire error. Also returns the run's own error when no interception
/// applies, and the error of a release or an escalation.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) async fn process_task(
    pool: &DbPool,
    registry: Arc<HandlerRegistry>,
    task: TaskQueueItem,
    worker_id: &str,
    build_id: &str,
    cancellation_grace_period: Duration,
    sticky_timeout: Duration,
    max_local_activity_start_to_close: Duration,
    workflow_cache: Arc<tokio::sync::Mutex<crate::cache::WorkflowCache>>,
    dispatched_at: std::time::Instant,
    max_concurrent_sessions: i32,
    session_slots_in_use: &crate::sessions::SessionSlotRegistry,
    // The worker's shutdown token. It stops background slot re-checks
    // (issue #1788).
    shutdown: &CancellationToken,
    // Issue #782: contained-handler-panic strike map + retry budget, consulted
    // only on the workflow path.
    workflow_panic_strikes: Arc<std::sync::Mutex<std::collections::HashMap<uuid::Uuid, u32>>>,
    workflow_panic_max_attempts: u32,
    // Issue #1797: deadlock strike map, consulted only on the workflow path.
    workflow_deadlock_strikes: Arc<DeadlockStrikes>,
    // Issue #783: absolute cut-off of the enclosing workflow-task dispatch
    // (issue #494); `None` when that timeout is disabled. Workflow path only —
    // an activity task is not wrapped in it.
    workflow_task_deadline: Option<jiff::Timestamp>,
    // Issue #804: the redelivery budget and the fleet-liveness window that
    // gates it.
    capability_miss_policy: CapabilityMissPolicy,
    // Issue #804: the issue #494 wall-clock budget. It applies HERE around the
    // workflow decision cycle alone, not at the dispatch site around this
    // whole function. So it can never cancel the capability-miss cleanup below.
    // `None` on the activity path (never bounded by it) and when
    // `workflow_task_timeout` is zero.
    workflow_body_timeout: Option<Duration>,
    // Issue #1815: the activity path records each attempt here.
    task_outcomes: &crate::worker_outlier::TaskOutcomeWindow,
    // Issue #1815: an activity failure that waits for the claim release.
    deferred_failure: &DeferredActivityFailure,
    // Issue #1815: the `shard` labels of `pool`.
    pool_labels: &Arc<[u16]>,
    // Issue #1813: the drain's cancel for running activities.
    drain_cancel: &CancellationToken,
    // Issue #2251: the shard of the pool that this task came from. It keys
    // the owner tenure, because it names the database of the owner row.
    owner_shard: crate::types::ShardId,
    // The part of this task in an eager activity start.
    eager: EagerRole,
) -> HarvestResult<TaskDispatchOutcome> {
    let (eager_cycle, born_started) = match eager {
        EagerRole::None => (None, None),
        EagerRole::Decision(cycle) => (Some(cycle), None),
        EagerRole::Started(born) => (None, Some(born)),
    };
    // Issue #804: the workflow path sets this when a
    // frontier reset commits, so the capability-miss interception below knows
    // the persisted counters without re-reading them. Activity tasks never
    // resolve a frontier inline, so it stays clear on that path and their
    // claim-time snapshot is trivially current.
    let frontier_reset_committed = std::sync::atomic::AtomicBool::new(false);
    // Issue #1815: the workflow path sets this when a deadlock or a contained
    // panic fails its task.
    let cycle_failure = CycleFailure::default();

    let (mut conn, outcome) = match ClaimedTaskKind::from_db(&task.task_type)? {
        ClaimedTaskKind::Workflow => {
            // The connection is acquired *inside* the budget. So a pool stall still
            // counts against the decision cycle.
            // Boxed so `process_task`'s own future does not grow by the whole
            // decision cycle's state (clippy::large_futures).
            // The cycle owns the eager starts, so a cancelled cycle drops
            // them at once.
            let cycle = Box::pin(async {
                let eager_cycle = eager_cycle;
                let mut conn = crate::pool::acquire_within_pool_bound(pool).await?;
                // Boxed for the same reason as the enclosing `cycle`
                // (clippy::large_futures). The state of `process_workflow_task` alone is
                // large enough that inlining it here grows every future that awaits
                // this one.
                // Issue #1815: every outcome persist of the cycle is timed
                // under the pool's labels. See `PersistTiming`.
                let timing = PersistTiming::new(&registry.telemetry().metrics, pool_labels);
                // Issue #2251: the dispatch site opened the decision scope.
                // The cycle pins its tenure there.
                let outcome = Box::pin(PERSIST_TIMING.scope(
                    timing,
                    process_workflow_task(
                        &mut conn,
                        registry.as_ref(),
                        &task,
                        worker_id,
                        build_id,
                        sticky_timeout,
                        max_local_activity_start_to_close,
                        Arc::clone(&workflow_cache),
                        dispatched_at,
                        &workflow_panic_strikes,
                        workflow_panic_max_attempts,
                        &workflow_deadlock_strikes,
                        workflow_task_deadline,
                        &frontier_reset_committed,
                        &cycle_failure,
                        owner_shard,
                        Some(pool),
                        eager_cycle.as_ref(),
                    ),
                ))
                .await;
                Ok::<_, HarvestError>((conn, outcome))
            });
            let Some(finished) = run_under_workflow_body_budget(workflow_body_timeout, cycle).await
            else {
                // Dropping `cycle` already returned the connection to the pool.
                // Never reuse it: the cancelled cycle may have left a
                // transaction open on it.
                return Ok(TaskDispatchOutcome::BodyTimedOut);
            };
            finished?
        }
        ClaimedTaskKind::Activity => {
            // No connection is held while the handler runs. run_transactional
            // acquires a pool slot inside the handler. A slot held here would
            // deadlock when concurrent activity tasks claim all max_size connections.
            let result = process_activity_task(
                pool,
                registry.as_ref(),
                &task,
                worker_id,
                build_id,
                cancellation_grace_period,
                dispatched_at,
                max_concurrent_sessions,
                session_slots_in_use,
                task_outcomes,
                deferred_failure,
                pool_labels,
                shutdown,
                drain_cancel,
                born_started,
            )
            .await;
            // Acquire only when the dispatch must act on a capability miss or
            // an ambiguous terminal-write claim (issue #1184). This shared
            // activity dispatch path can reach
            // `fail_task_and_execution_with_history`'s #1184 guard too. Two
            // examples are a session-acquire/session-release failure and
            // `finalize_activity_failure`. Without this check its
            // `TerminalWriteClaimAmbiguous` would return immediately below.
            // It would never reach the common interception code that releases
            // the claim. The task would then wedge `RUNNING` under a worker
            // that no longer owns it, instead of being released for redispatch.
            if result.as_ref().err().is_some_and(|e| {
                e.handler_not_registered().is_some() || e.terminal_write_claim_ambiguous().is_some()
            }) {
                let conn = crate::pool::acquire_within_pool_bound(pool).await?;
                (conn, result)
            } else {
                return result.map(|()| TaskDispatchOutcome::Completed);
            }
        }
    };

    // Issue #804: single interception point for every capability miss. Four
    // sites raise one: the workflow-handler lookup, the activity-handler
    // lookup, the local-activity inline dispatch, and the schedule-activity
    // enqueue. `fail_execution_on_error` passes the typed variant through
    // un-failed precisely so it lands here.
    let Err(error) = &outcome else {
        return Ok(cycle_failure.outcome());
    };
    // Issue #2251: a fenced decision wrote nothing. Unload the partition and
    // give the task back. Never retry at the stale epoch.
    if let Some((partition, pinned)) = error.ownership_lost() {
        let key = crate::decision_owner::OwnerKey {
            shard: owner_shard,
            partition,
        };
        return unload_fenced_partition(&mut conn, &registry, &workflow_cache, &task, key, pinned)
            .await;
    }
    // Issue #1182: an ambiguous suspended-dispatch
    // claim is intercepted HERE -- after `run_under_workflow_body_budget`
    // has already returned -- rather than inside `process_workflow_task`.
    // See `handle_ambiguous_suspended_claim`'s doc comment for why.
    if let Some(result) = handle_ambiguous_suspended_claim(&mut conn, &task, worker_id, error).await
    {
        return result;
    }
    // Issue #1184: same interception point and the same reason, for the
    // broader set of ordinary terminal-write guards (complete/fail/
    // pause-park) this issue adds. A disjoint error variant from the #1182
    // check above, so at most one of the two ever matches.
    if let Some(result) =
        handle_ambiguous_terminal_write_claim(&mut conn, &task, worker_id, error).await
    {
        return result;
    }
    let Some((kind, name)) = error.handler_not_registered() else {
        return outcome.map(|()| TaskDispatchOutcome::Completed);
    };
    // Both accessors read the same variant, so the phase is always present here.
    // Defaulting is unreachable; `BeforeHandler` is the conservative choice
    // (preserve the strike) if a future variant ever separates them.
    let phase = error
        .capability_miss_phase()
        .unwrap_or(CapabilityMissPhase::BeforeHandler);
    let resolved = handle_capability_miss(
        &mut conn,
        &task,
        worker_id,
        registry.telemetry().metrics.as_ref(),
        MissingHandler { kind, name, phase },
        capability_miss_policy,
        // Fully qualified: diesel's blanket `RunQueryDsl` puts a `load` in scope
        // for every type, which otherwise wins method resolution here.
        std::sync::atomic::AtomicBool::load(
            &frontier_reset_committed,
            std::sync::atomic::Ordering::Relaxed,
        ),
        registry.payload_codecs(),
    )
    .await;
    // An escalation terminally failed the execution, so its #782 strike entry
    // has nothing left to measure and must not outlive it.
    // A release leaves the execution running and keeps the entry — see
    // `clear_panic_strike_on_capability_miss_escalation` for why the re-raised
    // typed error is the exact discriminator.
    clear_panic_strike_on_capability_miss_escalation(
        &workflow_panic_strikes,
        task.workflow_exec_id,
        &resolved,
    );
    resolved
}

/// Drop a fenced tenure and the cache entries of its partition (issue #2251).
///
/// The worker drops its tenure when the tenure still pins `pinned`. It drops
/// every cache entry of the partition unless a newer tenure holds it. A new
/// tenure then starts cold. Returns `true` when this call dropped the tenure.
pub(super) async fn drop_fenced_tenure(
    owned: &crate::decision_owner::OwnedPartitions,
    workflow_cache: &tokio::sync::Mutex<crate::cache::WorkflowCache>,
    metrics: &dyn crate::telemetry::MetricsRecorder,
    key: crate::decision_owner::OwnerKey,
    pinned: crate::decision_owner::OwnerEpoch,
) -> bool {
    // The decision is over. Later writes of this dispatch fence nothing.
    let _ = crate::decision_owner::pin_decision(None);
    let unloaded = owned.unload(key, pinned);
    // Keep the entries of a newer tenure. Drop them in every other case, so
    // a later tenure starts cold.
    if unloaded || owned.tenure_for(key).is_none() {
        // Drop the parked futures outside the cache lock.
        let evicted = workflow_cache.lock().await.evict_partition(key);
        drop(evicted);
        // Issue #2258: delete the disk file of the partition too.
        #[cfg(feature = "owner-disk-cache")]
        drop_disk_partitions(workflow_cache, &[key]).await;
    }
    metrics.record_decision_owner_fenced(&key.shard.as_i32().to_string());
    unloaded
}

/// The module host's policy, for the worker's cohort key (issue #1815).
///
/// The loaded modules stay out. Each execution names its own build, and a
/// missing module is a capability miss, which the window does not count.
#[cfg(feature = "hot-code-swap")]
pub(super) fn module_host_policy(host: &crate::hot_swap::ModuleHost) -> serde_json::Value {
    serde_json::json!({
        "allow_clock": host.capabilities.allow_clock,
        "allow_random": host.capabilities.allow_random,
        "allow_env": host.capabilities.allow_env,
        "memory_bytes": host.limits.memory_bytes,
        "fuel": host.limits.fuel,
        "max_wall_clock": crate::workers::duration_key(host.limits.max_wall_clock),
        "allowed_activities": host.allowed_activities,
        "allow_queue_override": host.allow_queue_override,
    })
}

/// What a claim-fenced recovery write did (issue #1815).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimRecovery {
    /// The write applied under this worker's claim.
    Applied,
    /// The claim fence matched no row. A peer or a reclaim owns the task now.
    ClaimLost,
    /// The write did not reach the database. This worker may still hold the
    /// claim.
    Failed,
}

/// Whether one workflow-task outcome is a failure, for the task window
/// (issue #1815).
///
/// A completion is a success. An error, a body timeout, a re-pended failure
/// and a terminal handler panic are failures. A release is neither, because
/// the task did not run to a decision here. A failure whose claim a peer took
/// is neither too, because a peer owns it. A fenced decision is neither, as
/// another owner decides now (issue #2251).
pub(super) const fn workflow_task_failed(
    outcome: &HarvestResult<TaskDispatchOutcome>,
) -> Option<bool> {
    match outcome {
        Ok(TaskDispatchOutcome::Completed) => Some(false),
        Ok(
            TaskDispatchOutcome::BodyTimedOut
            | TaskDispatchOutcome::RequeuedAfterFailure
            | TaskDispatchOutcome::FailedTerminally,
        )
        | Err(_) => Some(true),
        Ok(
            TaskDispatchOutcome::Released { .. }
            | TaskDispatchOutcome::ClaimLostAfterFailure
            | TaskDispatchOutcome::Fenced,
        ) => None,
    }
}

/// Record a failed task once its claim recovery has run (issue #1815).
///
/// A workflow task and an activity with a deferred failure both count here.
///
/// A lost claim means a peer owns the task. The stale attempt then stays out
/// of the window, as in the activity finalization path. A recovery that did
/// not reach the database still counts, because this worker may still hold
/// the claim. `elapsed` is taken after the recovery, because the task is not
/// done until its claim is released or quarantined.
pub(super) fn record_failed_task(
    window: &crate::worker_outlier::TaskOutcomeWindow,
    recovery: ClaimRecovery,
    elapsed: Duration,
) {
    if recovery != ClaimRecovery::ClaimLost {
        window.record(true, elapsed);
    }
}
