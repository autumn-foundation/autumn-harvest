//! The worker type and its construction.

use super::activity_gates::ineligible_activities;
use super::attempt_support::{
    capture_shard_dispatch, dispatch_allowed_for_span, late_install_binding,
};
#[cfg(feature = "owner-disk-cache")]
use super::config::DbPool;
use super::config::WorkerRuntimeConfig;
use super::dispatch_loop::{Dispatched, build_dispatch_semaphore};
use super::eager::{EagerParts, EagerStarts};
use super::owner_loop::AbortOnDrop;
#[cfg(feature = "testing")]
use super::owner_wakes::OWNER_HINTS_MAX;
use super::owner_wakes::{OwnerHints, OwnerWakes};
use super::poll::GateRefused;
use super::registry::HandlerRegistry;
#[cfg(feature = "owner-disk-cache")]
use super::replay_cache::CancelOnDrop;
use super::strikes::DeadlockStrikes;
use crate::error::{HarvestError, HarvestResult};
#[cfg(feature = "testing")]
use crate::queue;
use crate::types::ExecutionId;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

/// The worker runtime that polls the task queue and dispatches work.
#[derive(Debug)]
pub struct Worker {
    /// Validated runtime configuration.
    pub config: WorkerRuntimeConfig,
    /// Shared handler registry.
    pub registry: Arc<HandlerRegistry>,
    /// The activities that this worker cannot run, because these worker labels
    /// do not meet their requirements (issue #382).
    pub ineligible_activities: Vec<String>,
    /// Bounds concurrent workflow task executions.
    pub(super) workflow_semaphore: Arc<Semaphore>,
    /// Bounds concurrent activity task executions.
    pub(super) activity_semaphore: Arc<Semaphore>,
    /// Total permits behind `workflow_semaphore` (issue #548): the static
    /// `max_concurrent_workflows` when no slot tuner is configured, or the
    /// tuner's `max_slots` when one is. `drain_in_flight` uses this instead
    /// of `config.max_concurrent_workflows` so it waits for the *actual*
    /// permit count, which is unchanged (and therefore byte-identical) when
    /// no tuner is configured.
    pub(super) workflow_permit_total: usize,
    /// Total permits behind `activity_semaphore` (issue #548). See
    /// `workflow_permit_total`.
    pub(super) activity_permit_total: usize,
    /// Longest dispatch wait observed since the slot tuner's last tick, in
    /// microseconds (issue #548). See `SlotObservations::max_permit_wait`
    /// for what a dispatch wait includes (issue #1787). `None` when no tuner is
    /// configured, so the hot dispatch path performs no extra work in the
    /// default (untuned) case. Reset to 0 by the tuner loop each tick
    /// (`AtomicU64::swap`).
    ///
    /// Deliberately **not** paired with a `TunedSlotRuntime`/live-target
    /// field on `Worker` itself. That type holds `OwnedSemaphorePermit`s
    /// (clippy treats it as significant-drop). So every long-lived `Worker`
    /// binding in the test suite would be flagged. Instead,
    /// `spawn_monitoring_tasks` builds the `TunedSlotRuntime` (and its paired
    /// live-target cell) locally. It hands it directly to the spawned
    /// tuner-loop task in the same call, before any task can be dispatched.
    /// See the comment there.
    pub(super) workflow_permit_wait_micros: Option<Arc<AtomicU64>>,
    /// Longest dispatch wait for the activity semaphore (issue #548). See
    /// `workflow_permit_wait_micros`.
    pub(super) activity_permit_wait_micros: Option<Arc<AtomicU64>>,
    /// Workflow tasks claimed through the dispatch channel that do not hold
    /// their permit yet (issue #1312). See [`DispatchReservation`].
    ///
    /// [`DispatchReservation`]: super::dispatch_loop::DispatchReservation
    pub(super) dispatch_reserved_workflow: Arc<AtomicUsize>,
    /// Activity tasks claimed through the dispatch channel that do not hold
    /// their permit yet (issue #1312). See [`DispatchReservation`].
    ///
    /// [`DispatchReservation`]: super::dispatch_loop::DispatchReservation
    pub(super) dispatch_reserved_activity: Arc<AtomicUsize>,
    /// The permits that polls hold across their claims (issue #1787). The
    /// slot gauges, the slot tuner and the heartbeat take them off the slots
    /// in use. See [`PollPermits`].
    ///
    /// [`PollPermits`]: super::poll::PollPermits
    pub(super) poll_held: crate::slot_tuner::PollHeldPermits,
    /// Wakes a saturated poll loop when a task releases its permit (issue
    /// #1787). See [`CapacityPermit`].
    ///
    /// [`CapacityPermit`]: super::poll::CapacityPermit
    pub(super) capacity_freed: Arc<tokio::sync::Notify>,
    /// The eager starts of the decisions of this worker.
    pub(super) eager: Arc<EagerStarts>,
    /// Wakes every idle wait when a task deferred at its adaptive limit is
    /// due (issue #1836). Unlike `capacity_freed`, no gate holds it back.
    pub(super) deferral_due: Arc<tokio::sync::Notify>,
    /// Wakes every idle wait when a foreign write wakes this owner (issue
    /// #2253). See [`OwnerWakes`].
    pub(super) owner_woken: Arc<tokio::sync::Notify>,
    /// The execution ids that owner wakes name, per owner shard (issue
    /// #2255). The owner decider of that shard takes their workflow tasks.
    pub(super) owner_hints: Arc<OwnerHints>,
    /// Wakes the owner deciders when a workflow permit frees (issue #2255).
    pub(super) decider_capacity: Arc<tokio::sync::Notify>,
    /// Wakes the leader's idle wait when a workflow task of this worker ends
    /// (issue #2418). Its commit is visible, so the wake does not settle.
    /// It also cuts a running settle short. See [`Worker::settle`]. A
    /// follower that stops with rows left uses it too. See
    /// [`Worker::hand_over_to_leader`].
    pub(super) decision_done: Arc<tokio::sync::Notify>,
    /// The end of a settle that `decision_done` cut short (issue #2418).
    /// The leader owes one poll at that instant.
    pub(super) owed_poll: std::sync::Mutex<Option<tokio::time::Instant>>,
    /// The settle that the leader owes after a NOTIFY and an empty poll
    /// (issue #2422). See [`Worker::settle_if_pending`].
    pub(super) settle_state: std::sync::Mutex<crate::notify::SettleState<tokio::time::Instant>>,
    /// The claim targets of the running claim loops (issue #2255). The run
    /// path sets them.
    pub(super) claim_targets: std::sync::RwLock<Vec<Option<crate::types::ShardId>>>,
    /// The owner shards with an owner wake task (issue #2255). A decider
    /// runs only on these.
    pub(super) owner_wake_shards: std::sync::RwLock<HashSet<crate::types::ShardId>>,
    /// The partitions that the owner wake tasks listen on (issue #2253).
    owner_listening:
        Arc<std::sync::Mutex<std::collections::BTreeSet<crate::decision_owner::OwnerKey>>>,
    /// The executions that an owner decider has ranked by a key (issue
    /// #2308). Tests wait for a rank before they free a permit.
    #[cfg(feature = "testing")]
    owner_ranked: std::sync::Mutex<HashSet<uuid::Uuid>>,
    /// Kinds the poll gate refused since the last claim of that kind (issue
    /// #1787). The slot tuner counts a claimed task's queue wait only when
    /// the gate held its kind back. Otherwise a NOTIFY delay reads as a
    /// backlog.
    pub(super) gate_refused: Arc<GateRefused>,
    /// A claim skipped a type at its adaptive limit since the last idle
    /// wait (issue #1836). The next idle wait then also wakes on
    /// `capacity_freed`, even when the slot freed before the wait began. A
    /// wake on `capacity_freed` also clears it.
    pub(super) limit_refused: AtomicBool,
    /// The poll gate refused a kind, and no idle wait has woken on
    /// `capacity_freed` since (issue #1787). An idle wait then also wakes on
    /// `capacity_freed`, even when the permit freed during the claim. A read
    /// does not clear the flag, so a refusal of another claim loop stays
    /// armed. Only the wake clears it, because the next poll then sees the
    /// gate again.
    pub(super) pool_refused: AtomicBool,
    /// Arms an unbound idle wait when a refusal follows its snapshot (issue
    /// #1787). `record_gate_refusal` and `claim_exclusions` fire it when
    /// their flag turns on. `notify_waiters` stores no wake, so a refusal
    /// never arms a wait that starts after it.
    pub(super) refusal_recorded: tokio::sync::Notify,
    /// Set the first time `spawn_monitoring_tasks` runs to completion (issue
    /// #548). It guards against a second invocation, for example from a
    /// future caller that wraps `run`/`run_with_listener` in a retry loop.
    /// That call would build a second `TunedSlotRuntime` over the same
    /// semaphore. It would race the first tuner-loop task over the same
    /// withheld permits. It would corrupt both the effective concurrency band
    /// and the `slot_target` gauges. No production call site does this today
    /// (see the doc comment on `spawn_monitoring_tasks`). But the guard is
    /// cheap (a single `AtomicBool`, trivial `Drop`). It turns a silent state
    /// race into a loud, diagnosable error.
    pub(super) monitoring_started: std::sync::atomic::AtomicBool,
    /// Cancellation token for graceful shutdown.
    pub(super) shutdown: CancellationToken,
    /// Fired by the drain one join window before its deadline (issue
    /// #1813). Each running activity then sees its context cancelled.
    pub(super) drain_cancel: CancellationToken,
    /// Every dispatch body and its claim (issue #1813).
    pub(super) dispatched: Dispatched,
    /// Set, and refreshed on every heartbeat, by the heartbeat task while the
    /// worker is draining. Holds the absolute deadline from the
    /// `drain_deadline_at` of the operator, so that `drain_in_flight` can
    /// honour an extended window after it has started waiting.
    pub(super) remote_drain_deadline: Arc<Mutex<Option<std::time::Instant>>>,
    /// Maximum `drain_deadline_at` value applied to `remote_drain_deadline` so far,
    /// shared across the per-shard heartbeat tasks (issue #522). A
    /// multi-shard worker runs one heartbeat per assigned shard, and all share
    /// this value. `sync_drain_deadline` rejects any observed deadline that is
    /// not strictly greater than this maximum. So a lagging shard cannot revert
    /// the cell to a stale shorter value.
    pub(super) drain_deadline_max: Arc<Mutex<Option<jiff::Timestamp>>>,
    /// Per-worker in-process LRU cache for suspended workflow event histories.
    ///
    /// Filled after each suspension. The start of each workflow task reads it
    /// to choose between a delta load and a full history load. The
    /// `Arc<tokio::sync::Mutex<_>>` shares it across concurrent task handler
    /// futures without a clone of the events.
    pub(super) workflow_cache: Arc<tokio::sync::Mutex<crate::cache::WorkflowCache>>,
    /// The estimated heap bytes that [`Self::workflow_cache`] holds. The slot
    /// sampler reads it without the cache lock.
    pub(super) workflow_cache_bytes: Arc<AtomicU64>,
    /// The shard that keys the owner tenures of each claim target (issue
    /// #2252). Colocated shards share one database, so they share one key.
    /// A target with no entry keys by itself.
    pub(super) owner_shards:
        std::sync::RwLock<std::collections::HashMap<crate::types::ShardId, crate::types::ShardId>>,
    /// The owner tenures of this worker (issue #2252). The first worker on a
    /// registry takes the registry's set. Another worker takes its own, so
    /// two workers never share a holder token.
    pub(super) decision_owner: Arc<crate::decision_owner::OwnedPartitions>,
    /// In-process consecutive-timeout strike counter per workflow execution
    /// (issue #494).
    ///
    /// Each time a workflow-task dispatch exceeds `workflow_task_timeout` the
    /// counter for that execution ID is incremented. Once it reaches
    /// `poison_pill_threshold` the task is quarantined to the DLQ rather than
    /// re-queued. The counter is cleared when a dispatch completes (either
    /// successfully or with an error) so only **consecutive** timeouts count.
    ///
    /// Keyed by `workflow_exec_id` (not `task.id`) so re-queued tasks from
    /// the same execution accumulate toward the same threshold.
    pub(super) workflow_task_timeout_strikes:
        Arc<std::sync::Mutex<std::collections::HashMap<uuid::Uuid, i32>>>,
    /// In-process consecutive-panic strike counter per workflow execution
    /// (issue #782).
    ///
    /// Each contained workflow-handler panic increments the counter for that
    /// execution ID; once it reaches `workflow_panic_max_attempts` the run is
    /// failed terminally rather than re-dispatched. Two events clear the
    /// counter, so a strike entry never outlives its execution:
    ///
    /// - **any completed non-panic decision cycle** for that execution:
    ///   completed, suspended, continued-as-new, author-Err failed or
    ///   ND-blocked.
    /// - an **early terminal-fail** inside the drive loop. This is a transient
    ///   error that takes the execution terminal FAILED before it reaches the
    ///   panic gate. See `fail_workflow_execution_clearing_strikes`.
    ///
    /// Only the panic **re-dispatch** path deliberately leaves the
    /// just-incremented strike in place. It returns `Ok(())` and never routes
    /// through the clear. A clear there would reset the budget on every panic
    /// and hot-loop forever.
    ///
    /// Keyed by `workflow_exec_id` (not `task.id`) so re-dispatched tasks from
    /// the same execution accumulate toward the same budget. It is in-process
    /// and per worker instance. It resets on worker restart. That deliberately
    /// grants a fresh budget to a hotfix redeploy, while it still bounds churn
    /// on a single long-lived worker. An out-of-band cancel/terminate/reset can
    /// take the execution terminal without re-entering
    /// `process_workflow_task`. It may then leak one bounded entry until worker
    /// restart. `workflow_task_timeout_strikes` (issue #494) has the same
    /// precedent.
    pub(super) workflow_panic_strikes:
        Arc<std::sync::Mutex<std::collections::HashMap<uuid::Uuid, u32>>>,
    /// Consecutive deadlocked workflow tasks per execution (issue #1797).
    pub(super) workflow_deadlock_strikes: Arc<DeadlockStrikes>,
    /// In-process registry of worker sessions currently hosted by this
    /// worker (issue #606), bounded against `config.max_concurrent_sessions`
    /// via [`crate::sessions::try_acquire_session_slot`].
    ///
    /// `0` (the default `max_concurrent_sessions`) means sessions are
    /// disabled. Then the session-acquire interception in
    /// `process_activity_task` always loses the race and reschedules. Nothing
    /// else changes. That reschedule loop fires only for a workflow that calls
    /// `create_session` against a worker that never opted in.
    ///
    /// It tracks identity (`SessionId`), not just a count. So a periodic
    /// reconciler (see [`crate::sessions::reconcile_local_sessions`]) can
    /// detect and release a specific slot. The local view of this worker
    /// believes that slot is still held, but its `harvest_sessions` row has
    /// since left `ACTIVE`. For example, the broken-session scanner reclaimed
    /// it, or a prior release attempt failed after it freed the slot
    /// in-memory. A `HashSet<SessionId>` rather than a
    /// `tokio::sync::Semaphore`/`OwnedSemaphorePermit` map -- see
    /// [`crate::sessions::SessionSlotRegistry`]'s doc comment for why.
    pub(super) session_slots_in_use: crate::sessions::SessionSlotRegistry,
    /// This worker's rolling task outcomes (issue #1815). The liveness
    /// heartbeat publishes a snapshot for outlier detection.
    pub(super) task_outcomes: Arc<crate::worker_outlier::TaskOutcomeWindow>,
    /// The peer rows that this worker's shard heartbeats read (issue #1815).
    pub(super) outlier_peers: Arc<crate::workers::ShardPeerViews>,
    /// The per-shard dispatch channel of each assigned shard, captured once at
    /// construction (issue #1429 follow-up). See the capture site in
    /// [`Worker::new_with_expected_shard_generations`] for why construction
    /// decides it, and `run` does not.
    pub(super) shard_dispatch:
        std::collections::HashMap<crate::types::ShardId, crate::dispatch::InstalledDispatch>,
    /// The single-shard global dispatch channel, bound once (issue #1429
    /// follow-up). See the capture site in
    /// [`Worker::new_with_expected_shard_generations`] and the
    /// read site in [`Worker::run_poll_loop`] for why this is captured
    /// rather than read live, mirroring `shard_dispatch` above.
    ///
    /// Empty until the run boundary if `Worker::new` saw no channel (issue
    /// #1431). Read it through [`Worker::global_dispatch_binding`].
    pub(super) global_dispatch: std::sync::OnceLock<Option<crate::dispatch::InstalledDispatch>>,
}

/// The handles of the background monitoring tasks of one run.
///
/// `spawn_monitoring_tasks` builds it, and the shutdown path stops each task.
pub(super) struct WorkerMonitoringHandles {
    pub(super) queue_depth_sampler: tokio::task::JoinHandle<()>,
    pub(super) concurrency_sampler: tokio::task::JoinHandle<()>,
    pub(super) rate_limit_sampler: tokio::task::JoinHandle<()>,
    pub(super) dlq_depth_samplers: Vec<tokio::task::JoinHandle<()>>,
    pub(super) timeout_checkers: Vec<tokio::task::JoinHandle<()>>,
    pub(super) poison_pill_reclaimers: Vec<tokio::task::JoinHandle<()>>,
    pub(super) pause_auto_resumers: Vec<tokio::task::JoinHandle<()>>,
    /// Rebalance-resume scanners (issue #1839). One per assigned shard when a
    /// `ShardedDbPool` is configured. Empty otherwise.
    pub(super) rebalance_resumers: Vec<tokio::task::JoinHandle<()>>,
    /// Dedicated per-shard audit-export tasks (issue #1269). One per assigned
    /// shard, mirroring `timeout_checkers`.
    pub(super) audit_export_checkers: Vec<tokio::task::JoinHandle<()>>,
    /// `scanner_liveness` registrations for a shard skipped because
    /// `ShardedDbPool` had no exact pool entry for it (PR #1520). No
    /// task owns these. There is nothing to join, but each must still be
    /// deregistered at shutdown. Otherwise it outlives this worker, reporting
    /// a configuration failure that no longer exists.
    pub(super) orphaned_audit_export_scanners: Vec<crate::scanner_health::ScannerOwner>,
    /// Worker-session local-registry reconcilers (issue #606). Empty when
    /// `db` is disabled.
    pub(super) session_slot_reconcilers: Vec<tokio::task::JoinHandle<()>>,
    /// `quota_key` backfill reconcilers (issue #1226). Empty when `db` is
    /// disabled.
    pub(super) quota_key_reconcilers: Vec<tokio::task::JoinHandle<()>>,
    pub(super) history_oversized_sampler: tokio::task::JoinHandle<()>,
    /// Active-workflow population gauge sampler (issue #770). The task does
    /// nothing when metrics are disabled.
    pub(super) workflow_active_sampler: tokio::task::JoinHandle<()>,
    pub(super) worker_slot_sampler: Option<tokio::task::JoinHandle<()>>,
    /// DB-pool gauge sampler (issue #1815). Started only with metrics on.
    /// Dropping the handles aborts it, so an owner abort cannot detach it.
    pub(super) db_pool_sampler: Option<AbortOnDrop>,
    pub(super) stranded_work_sampler: Option<tokio::task::JoinHandle<()>>,
    /// Cross-region DR sampler (issue #954): replication watermark beat,
    /// measured-RPO gauges, and this worker's periodic self-fence check.
    /// `Some` only when this worker is fenced (issue #1823).
    pub(super) replication_sampler: Option<tokio::task::JoinHandle<()>>,
    /// Overdue-schedule gauge sampler (issue #696). `Some` under `db` (the task
    /// itself no-ops when metrics are disabled); `None` without `db`.
    pub(super) schedule_overdue_sampler: Option<tokio::task::JoinHandle<()>>,
    /// Paused-queue gauge sampler (issue #619). `None` without the `db` feature.
    pub(super) queue_pause_sampler: Option<tokio::task::JoinHandle<()>>,
    /// Dispatch dropped-hints gauge sampler (issue #1429). Reads no database,
    /// so it runs on every build regardless of the `db` feature.
    pub(super) dispatch_metrics_sampler: tokio::task::JoinHandle<()>,
    /// Adaptive slot-tuner control loops (issue #548). Empty when no tuner
    /// is configured.
    pub(super) slot_tuners: Vec<tokio::task::JoinHandle<()>>,
    /// The live dispatch-slot target for each semaphore (issue #548).
    /// With a tuner, it is the current resize target of the tuner. Otherwise it
    /// is a fixed atomic that holds the configured max. It goes into
    /// `spawn_heartbeat_task`, so fleet in-flight accounting tracks the
    /// *actual* current capacity of the worker. The static `max_concurrent_*`
    /// config value would silently diverge from reality once the tuner resizes
    /// away from its initial target.
    pub(super) workflow_slot_target: Arc<AtomicUsize>,
    /// The live activity dispatch-slot target. See `workflow_slot_target`.
    pub(super) activity_slot_target: Arc<AtomicUsize>,
}

/// How the leader's settle ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SettleEnd {
    /// No settle was owed.
    Skipped,
    /// The settle of the given plan slept to its end.
    Slept(crate::notify::SettlePlan<tokio::time::Instant>),
    /// A NOTIFY, an owner wake or a local decision end cut the settle.
    Cut,
}

/// A source of NOTIFY wakes for the single-pool leader.
///
/// The future is `Send` by contract, so a spawned worker stays `Send`.
pub(super) trait NotifyWait {
    /// Wait up to `wait` for a NOTIFY. Returns `true` on one.
    fn wait(&mut self, wait: Duration) -> impl std::future::Future<Output = bool> + Send;

    /// Take each NOTIFY that is queued now, with no wait. Returns `true` when
    /// at least one was queued.
    fn take_queued(&mut self) -> bool;
}

/// The LISTEN connection of the single-pool leader. With no listener, a
/// wait sleeps.
pub(super) struct LeaderListener<'a> {
    /// The worker that owns the listener.
    pub(super) worker: &'a Worker,
    /// The listener, if the connection is up.
    pub(super) listener: Option<&'a mut crate::notify::QueueListener>,
}

impl NotifyWait for LeaderListener<'_> {
    async fn wait(&mut self, wait: Duration) -> bool {
        if let Some(listener) = self.listener.as_mut() {
            match listener.wait_for_notification(wait).await {
                Ok(Some(_)) => return true,
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(
                        worker_id = %self.worker.config.worker_id,
                        error = %error,
                        "LISTEN/NOTIFY wait failed; sleeping before retry"
                    );
                    tokio::time::sleep(wait).await;
                }
            }
        } else {
            tokio::time::sleep(wait).await;
        }
        false
    }

    fn take_queued(&mut self) -> bool {
        self.listener
            .as_mut()
            .is_some_and(|listener| listener.take_queued())
    }
}

impl Worker {
    /// Create a new worker from validated config and a handler registry.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`Worker::new_with_expected_shard_generations`],
    /// which this calls with no expected generations.
    pub fn new(config: WorkerRuntimeConfig, registry: Arc<HandlerRegistry>) -> HarvestResult<Self> {
        Self::new_with_expected_shard_generations(config, registry, None)
    }

    /// As [`Worker::new`], but verifies each of `expected_shard_generations`'
    /// shards against the generation its own install call stamped. This
    /// happens before this construction captures it (issue #1429 follow-up).
    ///
    /// `HarvestRunner::start` installs this runtime's own per-shard dispatch
    /// topology, then does further fallible work — at least one `.await` —
    /// before it ever reaches `Worker::new`. A second, overlapping `start`
    /// call can install its own topology into that gap. Plain `Worker::new`
    /// re-reads the global slot at construction time, synchronously with
    /// its own coverage check. But it cannot distinguish two channels. One
    /// was installed a moment ago, by this runtime's own call. The other
    /// is a stranger's, that landed in the gap before this call ran.
    ///
    /// Pass the generations `dispatch::install_shards`/`install_for_shard`
    /// returned to that install call here instead. See
    /// [`capture_shard_dispatch`] for what a mismatch means and how it is
    /// handled.
    ///
    /// Most callers, including every test in this crate, are a direct
    /// embedder with no separate install call to compare against. They
    /// have nothing to pass here. They call [`Worker::new`], which is
    /// exactly this with `expected_shard_generations: None`.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Config`] if the config fails validation. Also
    /// returns it if a dispatch channel is installed but a multi-shard span
    /// it needs does not have full per-shard coverage. That includes a
    /// shard whose channel a racing install has since replaced.
    ///
    /// Also returns [`HarvestError::Config`] in these cases:
    ///
    /// - `max_workflow_history_events` is not above the continue-as-new
    ///   threshold of the registry.
    /// - An activity rate-limit declaration is invalid.
    /// - An installed channel cannot address a configured queue name.
    /// - An activity requirement is invalid.
    /// - An owner disk cache directory is set on a build without the
    ///   `owner-disk-cache` feature.
    /// - The owner entity SQL projection is on with no disk cache directory.
    ///
    /// The open of the owner disk cache can also fail.
    #[allow(clippy::too_many_lines)]
    pub fn new_with_expected_shard_generations(
        config: WorkerRuntimeConfig,
        registry: Arc<HandlerRegistry>,
        expected_shard_generations: Option<&[(crate::types::ShardId, u64)]>,
    ) -> HarvestResult<Self> {
        // Resolve auto (empty) shard assignments against the pool that is now
        // final (issue #961, AC1). `From<WorkerConfig>` does NOT run this, on
        // purpose. A runner assigns `sharded_pool` onto the runtime config
        // *after* that conversion. Resolving there would permanently collapse
        // the "auto" sentinel to `[ShardId(0)]`. This pass is idempotent. A
        // caller that already resolved (e.g. `HarvestRunner`) is unaffected. A
        // direct `Worker::new` caller that skipped the runner is still widened
        // here. A non-empty list, operator-configured or auto-resolved, is left
        // untouched.
        let mut config = config;
        config.resolve_shard_assignments();
        config.validate()?;

        // HarvestBuilder already checks the history ceiling against the soft
        // threshold. WorkerConfig can set the ceiling without the builder. So
        // re-check here, where the registry gives the actual threshold.
        if let Some(ceiling) = config.max_workflow_history_events {
            let threshold = registry.history_policy().continue_as_new_threshold();
            if ceiling <= threshold {
                return Err(HarvestError::Config(format!(
                    "max_workflow_history_events ({ceiling}) must be strictly greater than \
                     continue_as_new_threshold ({threshold})"
                )));
            }
        }

        // Comprehensive rate-limit validation (issue #699).
        // A `HandlerRegistry` built directly (not via `HarvestBuilder::try_build`)
        // bypasses ALL builder validation. An invalid rate-limit config would
        // then slip past, and schedule time would catch it piecemeal or not at
        // all. Examples: a dynamic `rate_limit(key = …)` on a local activity, a
        // dynamic key without an rps, or two activities that share a normalized
        // key-expression with conflicting rps/burst. So run the builder's shared
        // validator here, at the fallible worker-startup boundary. The whole
        // class then fails loud ONCE, before the poll loop and first enqueue.
        // The schedule-time guards in
        // `persist_scheduled_activities`/`register_rate_limit_buckets` remain as
        // defense-in-depth. This startup gate is the primary check.
        crate::builder::validate_activity_rate_limits(registry.activities.values())
            .map_err(|err| HarvestError::Config(err.to_string()))?;

        // A worker that spans several shards cannot tell, from a task id
        // alone, which shard's database holds the named row. A
        // single-channel read on one shard would then be claimed against
        // another shard's database and always miss. `Worker::new` therefore
        // requires either a single-shard span with the single-shard channel
        // installed (`dispatch::install`). Or it requires a per-shard
        // channel installed for every one of this worker's
        // `shard_assignments` (`dispatch::install_for_shard`, issue #1429).
        // The multi-shard poll loop reads and claims each shard against its
        // own matching pair.
        //
        // Capture happens in the same pass as the coverage check below, not
        // a separate one after it (issue #1429 follow-up). A
        // racing install landing between two separate reads could make the
        // check see one set of channels and the capture see another. That
        // would silently start this worker on an incomplete
        // `shard_dispatch` it never actually validated. See
        // `capture_shard_dispatch`'s own doc comment for the
        // `expected_shard_generations` half of this.
        let (shard_dispatch, shard_dispatch_covered) =
            capture_shard_dispatch(&config.shard_assignments, expected_shard_generations);

        // Captured once here, alongside `shard_dispatch` above, rather than
        // read live in `run_poll_loop` (issue #1429 follow-up).
        // A live `dispatch::installed()` read in that loop could pick up a
        // *later*, unrelated install -- a replacement runner's own global
        // slot. That could land well after this worker was constructed.
        // This worker's own database pool was never validated against
        // that channel. `shard_dispatch` above is captured rather than
        // read live for exactly the same reason.
        //
        // With no channel installed, the binding stays empty here. The run
        // boundary then resolves it once (issue #1431). See
        // `global_dispatch_binding`.
        let global_dispatch = std::sync::OnceLock::new();

        if crate::dispatch::is_installed() {
            let shard_count = config.shard_assignments.len();
            #[cfg(feature = "db")]
            let pool_shards = config
                .sharded_pool
                .as_ref()
                .map_or(0, crate::shard::ShardedDbPool::len);
            #[cfg(not(feature = "db"))]
            let pool_shards = 0;
            // A direct embedder may install both the global slot and a
            // complete set of per-shard channels (issue #1429).
            // `install_for_shard`'s own doc comment says the
            // global slot stays untouched, so that combination is a
            // supported state, not stale runner state. The multi-shard
            // poll loop only ever reads the per-shard pair regardless. A
            // wide span is covered whenever either condition holds on its
            // own, not only when the global slot's span is one.
            let captured = crate::dispatch::installed();
            let single_shard_channel = captured.is_some();
            let covered = (single_shard_channel
                && dispatch_allowed_for_span(shard_count, pool_shards))
                || shard_dispatch_covered;
            if !covered {
                return Err(HarvestError::Config(format!(
                    "a dispatch channel is installed and this worker spans \
                     {shard_count} shard assignments and {pool_shards} sharded pool \
                     entries; a wide span needs either a single-shard channel and \
                     a span of one, or a per-shard channel installed for every \
                     assigned shard (issue #1429)"
                )));
            }

            // A queue name the channel key space cannot carry (issue #1312).
            // The channel rejects such a name on every call. This worker would
            // live on the Postgres fallback for all of its queues, and say
            // nothing about it. Fail at startup instead.
            for queue in &config.queues {
                crate::dispatch::validate_queue_name(queue).map_err(|reason| {
                    HarvestError::Config(format!(
                        "a dispatch channel is installed and this worker serves a queue it \
                         cannot address: {reason}"
                    ))
                })?;
            }
            // No other reader exists yet, so this `set` cannot fail.
            let _ = global_dispatch.set(captured);
        }

        let ineligible_activities = ineligible_activities(&registry, &config.labels)?;
        // The limit registry fires this wake when a limit slot frees (issue
        // #1836). That happens before the attempt writes its result.
        let capacity_freed = registry.adaptive_limits.slot_freed_notify();
        let deferral_due = registry.adaptive_limits.deferral_due_notify();

        let workflow_parts =
            build_dispatch_semaphore(config.max_concurrent_workflows, config.slot_tuner.as_ref());
        let activity_parts =
            build_dispatch_semaphore(config.max_concurrent_activities, config.slot_tuner.as_ref());
        let workflow_cache = crate::cache::WorkflowCache::new(config.workflow_cache_size)
            .with_resident(config.resident_workflows)
            .with_byte_budget(config.workflow_cache_bytes);
        // Issue #2258: the owner-local disk tier. The open wipes its directory.
        #[cfg(feature = "owner-disk-cache")]
        let workflow_cache =
            workflow_cache.with_disk(registry.open_owner_disk_cache()?.map(|disk| {
                crate::owner_disk_cache::DiskTier::new(
                    disk,
                    registry.payload_codecs().clone(),
                    registry.owner_disk_cache_min_events,
                )
                .with_entity_sql(registry.owner_entity_sql)
            }));
        #[cfg(not(feature = "owner-disk-cache"))]
        if let Some(dir) = registry.owner_disk_cache_dir() {
            return Err(HarvestError::Config(format!(
                "an owner disk cache directory is set ({}), but this build lacks the \
                 `owner-disk-cache` feature (issue #2258)",
                dir.display()
            )));
        }
        // Issue #2260: the entity projection lives in the disk cache files.
        if registry.owner_entity_sql && registry.owner_disk_cache_dir().is_none() {
            return Err(HarvestError::Config(
                "the owner entity SQL projection needs an owner disk cache directory \
                 (issue #2260)"
                    .to_string(),
            ));
        }
        let workflow_cache_bytes = workflow_cache.bytes_gauge();
        let workflow_cache = Arc::new(tokio::sync::Mutex::new(workflow_cache));
        // The window keeps each outcome until a heartbeat can publish it.
        let task_outcomes = crate::worker_outlier::TaskOutcomeWindow::for_heartbeat(
            config.worker_heartbeat_interval,
        );
        // Issue #2252: the first worker on a registry takes its tenures. A
        // second worker on the same registry takes a set of its own.
        let decision_owner = {
            let shared = registry.decision_owner();
            if shared.try_claim() {
                shared
            } else {
                let own = Arc::new(crate::decision_owner::OwnedPartitions::default());
                let _ = own.try_claim();
                own
            }
        };
        let shutdown = CancellationToken::new();
        let dispatched = Dispatched::default();
        let eager = Arc::new(EagerStarts::new(EagerParts {
            worker_id: config.worker_id.clone(),
            build_id: config.build_id.clone(),
            queues: config.queues.clone(),
            permits: Arc::clone(&activity_parts.semaphore),
            permit_total: activity_parts.permit_total,
            heartbeat_interval: config.worker_heartbeat_interval,
            capacity_freed: Arc::clone(&capacity_freed),
            claims: Arc::clone(&dispatched.live),
            tracker: dispatched.tracker.clone(),
            shutdown: shutdown.clone(),
            metrics: Arc::clone(&registry.telemetry().metrics),
        }));
        Ok(Self {
            config,
            registry,
            ineligible_activities,
            workflow_semaphore: workflow_parts.semaphore,
            activity_semaphore: activity_parts.semaphore,
            workflow_permit_total: workflow_parts.permit_total,
            activity_permit_total: activity_parts.permit_total,
            workflow_permit_wait_micros: workflow_parts.permit_wait_micros,
            activity_permit_wait_micros: activity_parts.permit_wait_micros,
            dispatch_reserved_workflow: Arc::new(AtomicUsize::new(0)),
            dispatch_reserved_activity: Arc::new(AtomicUsize::new(0)),
            poll_held: crate::slot_tuner::PollHeldPermits::default(),
            capacity_freed,
            eager,
            deferral_due,
            owner_woken: Arc::new(tokio::sync::Notify::new()),
            owner_hints: Arc::default(),
            decider_capacity: Arc::new(tokio::sync::Notify::new()),
            decision_done: Arc::new(tokio::sync::Notify::new()),
            owed_poll: std::sync::Mutex::new(None),
            settle_state: std::sync::Mutex::new(crate::notify::SettleState::Clear),
            claim_targets: std::sync::RwLock::default(),
            owner_wake_shards: std::sync::RwLock::default(),
            owner_listening: Arc::default(),
            #[cfg(feature = "testing")]
            owner_ranked: std::sync::Mutex::default(),
            gate_refused: Arc::new(GateRefused::default()),
            limit_refused: AtomicBool::new(false),
            pool_refused: AtomicBool::new(false),
            refusal_recorded: tokio::sync::Notify::new(),
            monitoring_started: std::sync::atomic::AtomicBool::new(false),
            shutdown,
            drain_cancel: CancellationToken::new(),
            dispatched,
            remote_drain_deadline: Arc::new(Mutex::new(None)),
            drain_deadline_max: Arc::new(Mutex::new(None)),
            workflow_cache,
            workflow_cache_bytes,
            owner_shards: std::sync::RwLock::default(),
            decision_owner,
            workflow_task_timeout_strikes: Arc::default(),
            workflow_panic_strikes: Arc::default(),
            workflow_deadlock_strikes: Arc::default(),
            session_slots_in_use: crate::sessions::new_session_slot_registry(),
            task_outcomes: Arc::new(task_outcomes),
            outlier_peers: Arc::default(),
            shard_dispatch,
            global_dispatch,
        })
    }

    /// Start the owner wake task of the pool of `shard` on `url` (issue
    /// #2253). The task ends at shutdown or when the guard drops.
    pub(super) fn spawn_owner_wakes(
        &self,
        url: &str,
        shard: Option<crate::types::ShardId>,
    ) -> AbortOnDrop {
        // Issue #2252: the tenures are per worker, keyed by the canonical
        // shard of the database. The owner loops record that key first.
        let owner_shard = self.owner_shard_of(shard);
        self.owner_wake_shards
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(owner_shard);
        let wakes = OwnerWakes {
            url: url.to_string(),
            shard: owner_shard,
            owned: Arc::clone(&self.decision_owner),
            workflow_cache: Arc::clone(&self.workflow_cache),
            woken: Arc::clone(&self.owner_woken),
            hints: Arc::clone(&self.owner_hints),
            deciders: self.deciders_enabled(),
            metrics: Arc::clone(&self.registry.telemetry().metrics),
            shutdown: self.shutdown.clone(),
            listening: Arc::clone(&self.owner_listening),
        };
        AbortOnDrop::new(tokio::spawn(wakes.run()))
    }

    /// Whether an owner wake task listens on a channel of `shard` (issue
    /// #2255). The decider then scans at the safety gap only.
    pub(super) fn owner_wakes_live(&self, shard: crate::types::ShardId) -> bool {
        self.owner_listening
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .any(|key| key.shard == shard)
    }

    /// Whether an owner wake task listens on the channel of `key` (issue
    /// #2253). Tests wait for it before a foreign write.
    #[doc(hidden)]
    #[must_use]
    pub fn owner_wake_listening(&self, key: crate::decision_owner::OwnerKey) -> bool {
        self.owner_listening
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(&key)
    }

    /// Whether an owner decider has ranked `exec_id` by its claim key (issue
    /// #2308). A wake alone does not rank a run. Tests wait for the rank
    /// before they free a permit, so the take order is the rank order.
    #[cfg(feature = "testing")]
    #[doc(hidden)]
    #[must_use]
    pub fn owner_ranked(&self, exec_id: ExecutionId) -> bool {
        self.owner_ranked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(&exec_id.as_uuid())
    }

    /// Record the rows that a decider ranked. The set stops at
    /// [`OWNER_HINTS_MAX`], so it stays bounded.
    #[cfg(feature = "testing")]
    pub(super) fn note_owner_ranked(&self, rows: &[queue::OwnerRow]) {
        let mut ranked = self
            .owner_ranked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for row in rows {
            if ranked.len() >= OWNER_HINTS_MAX {
                break;
            }
            ranked.insert(row.exec_id);
        }
    }

    /// Whether the workflow cache holds an entry for `exec_id` (issue
    /// #2253). Tests use it to see an owner eviction.
    #[doc(hidden)]
    pub async fn has_cached_execution(&self, exec_id: ExecutionId) -> bool {
        self.workflow_cache
            .lock()
            .await
            .contains(&exec_id.as_uuid())
    }

    /// Whether the owner disk cache holds an entry for `exec_id` (issue
    /// #2258). Tests use it.
    #[cfg(feature = "owner-disk-cache")]
    #[doc(hidden)]
    pub async fn has_disk_cached_execution(&self, exec_id: ExecutionId) -> bool {
        self.workflow_cache
            .lock()
            .await
            .disk()
            .is_some_and(|disk| disk.cache().contains(exec_id.as_uuid()))
    }

    /// Whether the owner disk cache holds an entity projection row for
    /// `exec_id` (issue #2260). Tests use it.
    #[cfg(feature = "owner-disk-cache")]
    #[doc(hidden)]
    pub async fn has_entity_projection(&self, exec_id: ExecutionId) -> bool {
        self.workflow_cache
            .lock()
            .await
            .disk()
            .is_some_and(|disk| disk.cache().contains_entity(exec_id.as_uuid()))
    }

    /// The event id of the entity projection row of `exec_id`, if any
    /// (issue #2260). Tests use it to see the apply after a commit.
    #[cfg(feature = "owner-disk-cache")]
    #[doc(hidden)]
    pub async fn entity_projection_event(&self, exec_id: ExecutionId) -> Option<i32> {
        self.workflow_cache
            .lock()
            .await
            .disk()
            .and_then(|disk| disk.cache().entity_event_id(exec_id.as_uuid()))
    }

    /// Run read-only SQL over the state of one keyed entity (issue #2260).
    ///
    /// The query reads the last state snapshot of the entity
    /// `(workflow_name, workflow_id)`. On the owner of its partition, with
    /// [`WorkerConfig::with_owner_entity_sql`] on, it reads the sealed row
    /// of the projection file. Otherwise, or on a miss, it reads the
    /// snapshot event from history in `pool`. An owner then seals that
    /// snapshot into the file. `params` bind to `?1`, `?2` and so on.
    ///
    /// [`crate::entity_sql`] describes the table and the rules.
    ///
    /// [`WorkerConfig::with_owner_entity_sql`]: crate::builder::WorkerConfig::with_owner_entity_sql
    ///
    /// # Errors
    ///
    /// Returns an [`EntitySqlError`](crate::entity_sql::EntitySqlError).
    #[cfg(feature = "owner-disk-cache")]
    pub async fn query_entity_sql(
        &self,
        pool: &DbPool,
        workflow_name: &str,
        workflow_id: &str,
        sql: &str,
        params: &[serde_json::Value],
    ) -> Result<crate::entity_sql::EntitySqlRows, crate::entity_sql::EntitySqlError> {
        // A permit bounds the queries of this process, the snapshot load
        // included. It moves into the query thread, so it lives until the
        // query stops.
        let permit = crate::entity_sql::QUERY_SLOTS
            .acquire()
            .await
            .map_err(|e| crate::entity_sql::EntitySqlError::Sql(e.to_string()))?;
        let mut conn = pool
            .get()
            .await
            .map_err(|e| HarvestError::Database(e.to_string()))?;
        // Clone the tier first. The cache lock must not span the disk work.
        let disk = self.workflow_cache.lock().await.disk();
        let (record, source) = crate::owner_disk_cache::entity_record(
            disk.as_ref(),
            &mut conn,
            self.entity_sql_owner_shard(),
            // The tenures of this worker. Workers that share a registry each
            // hold their own set.
            Arc::clone(&self.decision_owner),
            self.registry.payload_codecs(),
            self.registry.payload_offloader(),
            workflow_name,
            workflow_id,
        )
        .await?;
        drop(conn);
        // A dropped caller cancels the query at its next progress check.
        let cancel = CancelOnDrop::default();
        let flag = Arc::clone(&cancel.0);
        let sql = sql.to_string();
        let params = params.to_vec();
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            crate::entity_sql::run_cancellable(&record, &sql, &params, source, &flag)
        })
        .await
        .map_err(|e| crate::entity_sql::EntitySqlError::Sql(format!("the query task died: {e}")))?;
        drop(cancel);
        result
    }

    /// The owner shard of the database that an entity query reads (issue
    /// #2260).
    ///
    /// A worker with one claim target knows it. A worker with several
    /// cannot tell which one a pool serves, so it returns `None`. A query
    /// then reads history and writes no file.
    #[cfg(feature = "owner-disk-cache")]
    fn entity_sql_owner_shard(&self) -> Option<crate::types::ShardId> {
        let targets = self
            .claim_targets
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        match targets.as_slice() {
            [] => Some(self.owner_shard_of(None)),
            [only] => Some(self.owner_shard_of(*only)),
            _ => None,
        }
    }

    /// Drop the memory entry of `exec_id` and keep its disk entry (issue
    /// #2258). Tests use it to force a disk read.
    #[cfg(feature = "owner-disk-cache")]
    #[doc(hidden)]
    pub async fn forget_cached_execution(&self, exec_id: ExecutionId) {
        let taken = self.workflow_cache.lock().await.take(&exec_id.as_uuid());
        drop(taken);
    }

    /// Run one reconcile pass of the owner disk cache on `pool`, for every
    /// shard (issue #2258). Returns the number of runs purged. Tests use it.
    ///
    /// # Errors
    ///
    /// Returns a pool or database error.
    #[cfg(feature = "owner-disk-cache")]
    #[doc(hidden)]
    pub async fn reconcile_owner_disk_cache(&self, pool: &DbPool) -> HarvestResult<usize> {
        let Some(disk) = self.workflow_cache.lock().await.disk() else {
            return Ok(0);
        };
        let mut conn = pool
            .get()
            .await
            .map_err(|e| HarvestError::Database(e.to_string()))?;
        disk.reconcile(&mut conn, None).await
    }

    /// The global channel this worker is bound to (issue #1431).
    ///
    /// `Worker::new` sets the binding when any channel is installed. Otherwise
    /// the first call resolves a late install through [`late_install_binding`].
    /// `run`, `run_with_listener` or `bind_dispatch` makes that first call.
    /// The binding never changes after that.
    pub(super) fn global_dispatch_binding(&self) -> Option<&crate::dispatch::InstalledDispatch> {
        self.global_dispatch
            .get_or_init(|| {
                match late_install_binding(
                    crate::dispatch::installed(),
                    self.dispatch_span_allowed(),
                    &self.config.queues,
                ) {
                    Ok(bound) => {
                        if bound.is_some() {
                            tracing::info!(
                                worker_id = %self.config.worker_id,
                                "this worker uses a dispatch channel it did not see at \
                                 construction (issue #1431)"
                            );
                        }
                        bound
                    }
                    Err(reason) => {
                        tracing::error!(
                            worker_id = %self.config.worker_id,
                            reason = %reason,
                            "a dispatch channel is installed that this worker did not see \
                             at construction, and this worker cannot use it. It claims \
                             through Postgres (issue #1431)"
                        );
                        None
                    }
                }
            })
            .as_ref()
    }

    /// Fix this worker's dispatch binding now (issue #1431).
    ///
    /// Without this call, a worker that saw no channel at construction binds
    /// at the run boundary. It then adopts a channel installed in between,
    /// after the span and queue-name checks. A runner that starts without
    /// dispatch calls this while it still holds its start lock. Another
    /// runtime's later install then never reaches this worker. A second call
    /// does nothing.
    pub fn bind_dispatch(&self) {
        self.global_dispatch_binding();
    }

    /// The channel of this worker's binding, for a bound scope.
    pub(super) fn bound_channel(&self) -> Option<Arc<dyn crate::dispatch::TaskDispatch>> {
        self.global_dispatch_binding()
            .map(|installed| Arc::clone(&installed.channel))
    }

    /// The shards whose claims a dispatch channel serves, for the cohort key
    /// (issue #1815).
    ///
    /// The poll loop uses a per-shard channel on its own shard. It uses the
    /// global binding when the span allows it, for the one assigned shard or
    /// shard 0. The run boundary has bound the global channel before the
    /// heartbeat asks.
    pub(super) fn dispatch_channel_shards(&self) -> Vec<i32> {
        let mut shards: Vec<i32> = self
            .shard_dispatch
            .keys()
            .map(|shard| shard.as_i32())
            .collect();
        if self.global_dispatch_binding().is_some() && self.dispatch_span_allowed() {
            // UFCS: diesel's `first` shadows the slice method here.
            shards.push(
                <[crate::types::ShardId]>::first(&self.config.shard_assignments)
                    .map_or(0, |shard| shard.as_i32()),
            );
        }
        shards
    }

    /// Whether this worker's span allows the single-shard channel.
    pub(super) fn dispatch_span_allowed(&self) -> bool {
        #[cfg(feature = "db")]
        let pool_shards = self
            .config
            .sharded_pool
            .as_ref()
            .map_or(0, crate::shard::ShardedDbPool::len);
        #[cfg(not(feature = "db"))]
        let pool_shards = 0;
        dispatch_allowed_for_span(self.config.shard_assignments.len(), pool_shards)
    }

    /// Return the assigned shards that have no exact pool entry in the
    /// configured `sharded_pool`.
    ///
    /// A non-empty result is a `ShardedDbPool` misconfiguration. The worker
    /// would advertise coverage, in its fleet row and shard-health view, for
    /// shards it cannot poll or heartbeat. Their work would then silently stay
    /// unclaimed. So a caller treats a non-empty result as a startup error. It
    /// refuses to run, rather than serve part of the configured set (issue
    /// #522).
    ///
    /// Always empty when there is no `sharded_pool`. Those paths map every
    /// assignment to the default pool, so nothing is missing.
    #[cfg(feature = "db")]
    #[must_use]
    pub fn missing_assigned_shard_pools(&self) -> Vec<i32> {
        self.config
            .sharded_pool
            .as_ref()
            .map_or_else(Vec::new, |sharded| {
                self.config
                    .shard_assignments
                    .iter()
                    .filter(|shard| sharded.exact_pool_for(**shard).is_none())
                    .map(|shard| shard.as_i32())
                    .collect()
            })
    }
}
