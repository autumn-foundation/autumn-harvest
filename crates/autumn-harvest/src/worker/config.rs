//! Worker runtime configuration and its defaults.

use crate::builder::WorkerConfig;
use crate::error::{HarvestError, HarvestResult};
use std::time::Duration;

/// How long a stopping worker waits for each notify sender to drain
/// (issue #1796).
pub(super) const NOTIFY_FLUSH_TIMEOUT: Duration = Duration::from_secs(2);

/// The deadpool pool of async Diesel Postgres connections.
pub type DbPool = deadpool::managed::Pool<
    diesel_async::pooled_connection::AsyncDieselConnectionManager<diesel_async::AsyncPgConnection>,
>;

/// Default interval between queue poll attempts when a worker is idle.
///
/// This is the single source of truth for the runtime poll interval. The
/// `From<WorkerConfig>` conversion sets `poll_interval` from it. Side-effect-free
/// callers, such as the effective-config snapshot (issue #695), read it directly.
/// They must not construct a [`WorkerRuntimeConfig`]: its conversion writes the
/// write-once `GLOBAL_DEFAULT_WORKFLOW_QUEUE`.
pub const DEFAULT_WORKER_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Ceiling for the overdue-schedule gauge's adaptive sampling interval (issue
/// #696).
///
/// For a slow or Manual-only fleet, the overdue signal changes on a minute-scale
/// grace. Sampling it at the sub-second `poll_interval` is waste: each sample runs
/// an unindexed RUNNING/PAUSED count per schedule × shards × workers. So the
/// sampler stays at this 30s ceiling. When a fast (sub-30s) schedule is
/// present, the sampler adapts down toward its cadence, never below the
/// `poll_interval` floor. Then `schedule_overdue` is detected within its
/// grace window. See [`next_overdue_sample_interval`].
pub const SCHEDULE_OVERDUE_SAMPLE_MAX: Duration = Duration::from_secs(30);

/// Compute the overdue sampler's next sleep interval (issue #696).
///
/// Adapts to the fleet's fastest active cadence. The `harvest.schedule.overdue`
/// gauge then refreshes within the detection grace window, even for sub-30s
/// schedules. An all-slow or no-cadence fleet stays at the
/// [`SCHEDULE_OVERDUE_SAMPLE_MAX`] ceiling. This common case keeps the
/// coarse-sampling performance win. The result is clamped to
/// `[poll_interval, SCHEDULE_OVERDUE_SAMPLE_MAX]`, so it never busy-spins below
/// the worker poll interval. `min_cadence_step == None` (no active cadence-bearing
/// schedule) gives the ceiling.
///
/// The floor is `poll_interval.min(ceiling)`. So a `poll_interval` over 30s
/// cannot invert the clamp. It pins the interval at the 30s ceiling.
#[must_use]
pub fn next_overdue_sample_interval(
    min_cadence_step: Option<Duration>,
    poll_interval: Duration,
) -> Duration {
    let ceiling = SCHEDULE_OVERDUE_SAMPLE_MAX;
    let floor = poll_interval.min(ceiling);
    min_cadence_step.map_or(ceiling, |step| step.clamp(floor, ceiling))
}

/// A `harvest.schedule.overdue` gauge series label: `(kind, name)`.
pub(super) type ScheduleGaugeKey = (String, String);

/// Gauge labels to reset to `0` after an overdue sampling pass (issue #696).
///
/// When a schedule is deleted or renamed, later passes stop emitting its
/// `(kind, name)` gauge series. The built-in scrape recorder and metrics-rs both
/// retain the last value. So `harvest.schedule.overdue` stays at `1` for a gone
/// schedule, and the alert keeps firing until the worker restarts. This returns
/// the previously emitted labels absent from the current pass, so the caller can
/// zero them.
///
/// **Safety gate:** returns empty when `pass_complete == false` (some shard
/// errored). A partial pass omits every label on the failed shard. Zeroing
/// "disappeared" labels then would clear a genuinely overdue schedule on that
/// unreachable shard.
#[must_use]
pub fn labels_to_clear<S: std::hash::BuildHasher>(
    previous: &std::collections::HashSet<ScheduleGaugeKey, S>,
    current: &std::collections::HashSet<ScheduleGaugeKey, S>,
    pass_complete: bool,
) -> Vec<ScheduleGaugeKey> {
    if !pass_complete {
        return Vec::new();
    }
    previous.difference(current).cloned().collect()
}

/// The longest cancellation grace a worker accepts (issue #1809).
///
/// A timed-out owner takes its timeout record after the grace ends. The
/// terminal-task janitor keeps a row with an untaken record for at least 7
/// days. A grace within this bound always ends first.
pub const MAX_CANCELLATION_GRACE_PERIOD: Duration = Duration::from_hours(24);

/// Validated, runtime-ready worker configuration.
///
/// Built from [`WorkerConfig`] (the user-facing builder) via `From`, which
/// auto-generates a unique worker ID.
#[derive(Debug, Clone)]
#[allow(clippy::struct_excessive_bools)] // Each flag is one setting.
pub struct WorkerRuntimeConfig {
    /// Unique identifier for this worker instance.
    pub worker_id: String,
    /// Queue names this worker polls.
    pub queues: Vec<String>,
    /// Optional per-queue dispatch weights (issue #515). A queue absent from
    /// the map has weight 1, so an empty map weights every queue equally.
    pub queue_weights: std::collections::HashMap<String, u32>,
    /// Rotate claims across fairness keys (issue #1976). `false` keeps the
    /// claim statement that ignores fairness keys.
    pub fairness_keys: bool,
    /// Optional Postgres URL for LISTEN/NOTIFY wakeups.
    pub notification_database_url: Option<String>,
    /// Optional per-shard LISTEN/NOTIFY database URLs for multi-shard workers
    /// (issue #522). Shards absent from this list fall back to polling.
    pub shard_notification_database_urls: Vec<(crate::types::ShardId, String)>,
    /// Maximum concurrent workflow task executions.
    pub max_concurrent_workflows: usize,
    /// Maximum concurrent activity task executions.
    pub max_concurrent_activities: usize,
    /// The most claims this worker runs at once. `1` is one serial claim
    /// loop. Must be at least 1. See
    /// [`crate::builder::WorkerConfig::max_concurrent_claims`].
    pub max_concurrent_claims: usize,
    /// The most claims that run at once on one shard, across the fleet.
    /// `None` takes no slot. See
    /// [`crate::builder::WorkerConfig::with_claim_slots_per_shard`].
    pub claim_slots_per_shard: Option<std::num::NonZeroU16>,
    /// The most rows that one claim statement takes. `None` takes one. The
    /// conversion from [`crate::builder::WorkerConfig`] carries its value,
    /// which is [`DEFAULT_CLAIM_BATCH_MAX`](crate::builder::DEFAULT_CLAIM_BATCH_MAX)
    /// by default. A struct literal
    /// names its own value. See
    /// [`crate::builder::WorkerConfig::with_claim_batch_max`].
    pub claim_batch_max: Option<std::num::NonZeroU8>,
    /// Whether a claim of one row sends the lean claim statement first. A
    /// batch claim sends no lean statement. See
    /// [`crate::builder::WorkerConfig::with_claim_lean`].
    pub claim_lean: bool,
    /// Whether a decision starts its activities at once on this worker. See
    /// [`crate::builder::WorkerConfig::with_eager_activity_start`].
    pub eager_activity_start: bool,
    /// Interval between queue poll attempts when idle.
    pub poll_interval: Duration,
    /// Interval of the database gauge samplers (issue #2668). The value
    /// must not be zero. See [`crate::builder::WorkerConfig::gauge_sample_interval`].
    pub gauge_sample_interval: Duration,
    /// Maximum time to wait for in-flight tasks during shutdown.
    pub shutdown_timeout: Duration,
    /// Grace period for an activity handler to unwind cooperatively after
    /// its workflow is cancelled before the worker hard-aborts it.
    pub cancellation_grace_period: Duration,
    /// Grace period during which subsequent tasks for a workflow are offered
    /// preferentially to this worker so its in-process LRU cache stays warm.
    /// Zero disables sticky routing entirely.
    pub sticky_timeout: Duration,
    /// Hard cap applied to each local activity attempt. If the activity does
    /// not complete within this window it is treated as a failure and retried
    /// (or the workflow fails if retries are exhausted).
    pub max_local_activity_start_to_close: Duration,
    /// Shard IDs this worker polls. Recorded in `harvest_workers` for fleet
    /// observability. Defaults to `[0]` for single-shard deployments.
    pub shard_assignments: Vec<crate::types::ShardId>,
    /// Heartbeat interval for worker liveness records in `harvest_workers`.
    /// Defaults to 5 seconds. Stale threshold is `2 × heartbeat_interval`.
    pub worker_heartbeat_interval: Duration,
    /// Immutable build identifier for this worker (issue #171).
    pub build_id: String,
    /// Optional deployment name for operator observability (issue #171).
    pub deployment_name: Option<String>,
    /// Maximum number of entries in the per-worker in-process LRU workflow
    /// state cache (issue #235). Defaults to 1000.
    pub workflow_cache_size: usize,
    /// The byte budget of the workflow cache. The cache evicts the least
    /// recently used entry when its estimated bytes pass this budget. Zero
    /// keeps no entry. Defaults to
    /// [`DEFAULT_WORKFLOW_CACHE_BYTES`](crate::builder::DEFAULT_WORKFLOW_CACHE_BYTES).
    pub workflow_cache_bytes: u64,
    /// Whether cache entries keep the suspended workflow resident (issue
    /// #1798). Defaults to `true`. It has no effect when sticky routing is off.
    pub resident_workflows: bool,
    /// Anti-starvation aging period (issue #249). Passed to `claim_task` so
    /// the claim SQL can boost effective priority for long-waiting tasks.
    /// `None` disables aging.
    pub priority_aging_secs: Option<u32>,
    /// Grace window before cross-workflow signaling fails for unknown target (issue #330).
    pub unknown_target_grace_window: Duration,
    /// Consecutive worker crashes a task may cause before quarantine (issue #367).
    /// `0` disables quarantine (reclaimed poison pills are re-queued forever).
    pub poison_pill_threshold: i32,
    /// Consecutive claims by workers with no handler for a task's workflow or
    /// activity type (issue #804). Past it, the task takes the ordinary
    /// terminal-failure path with a `no_capable_worker:` reason.
    /// Writes no dead-letter row. `0` escalates on the first miss (pre-#804
    /// fail-fast behaviour).
    pub capability_miss_max_redeliveries: u32,
    /// Maximum wall-clock time a single workflow-task dispatch may run before
    /// the worker reclaims the concurrency slot (issue #494).
    /// `Duration::ZERO` disables the timeout (unbounded dispatch time).
    pub workflow_task_timeout: Duration,
    /// Maximum panic re-dispatches before a panicking-workflow run fails
    /// terminally (issue #782). `0` fails terminally on the first panic.
    pub workflow_panic_max_attempts: u32,
    /// Bounded-pause ceiling before the auto-resume scanner force-resumes a
    /// paused execution (issue #383). Default 24 hours.
    pub max_workflow_pause_duration: Duration,
    /// Capability labels for hardware-aware and regional routing (issue #382).
    pub labels: std::collections::HashMap<String, String>,
    #[cfg(feature = "db")]
    /// Optional sharded database pool for exact shard routing.
    pub sharded_pool: Option<crate::shard::ShardedDbPool>,
    /// Hard ceiling on durable event count per execution (issue #493). `None` = no ceiling.
    pub max_workflow_history_events: Option<u64>,
    /// Opt-in adaptive dispatch-slot tuner (issue #548). `None` keeps the
    /// fixed-concurrency dispatch semaphores.
    pub slot_tuner: Option<crate::slot_tuner::SlotTunerConfig>,
    /// Advertised worker-session capacity (issue #606). `0` (the default)
    /// means sessions are disabled on this worker.
    pub max_concurrent_sessions: i32,
    /// Per-shard, per-tick batch size for the lazy payload-codec re-encryption
    /// sweep (issue #948). `0` disables it.
    pub codec_rotation_batch_size: i64,
    /// Per-shard scanner election, cadence, and batch size (issue #1795).
    /// See [`crate::builder::WorkerConfig::scanner`].
    pub scanner: crate::scanner_lease::ScannerConfig,
    /// This worker's cross-region DR configuration (issue #954). See
    /// [`crate::builder::WorkerConfig::dr_fencing`] and its sibling knobs.
    ///
    /// **On the struct, not only on the process-global [`DrConfig`] beside
    /// it, and that asymmetry is deliberate.** A runtime config can be built
    /// and *stored* long before `Worker::new` consumes it. The plugin's
    /// `PreparedHarvestRuntime` does exactly that. So any unrelated
    /// `WorkerConfig::default()` conversion in between would overwrite a
    /// last-writer-wins global, and this worker would snapshot the wrong
    /// values. It would be silently unfenced while `effective_config`
    /// still reported DR enabled. Or it would sample the wrong slot prefix
    /// while `effective_config` still advertised the configured one.
    ///
    /// So the whole [`DrConfig`], not only `fencing`, travels with the
    /// conversion that produced it. Do not carry only `fencing` here on the
    /// theory that a race on the other fields "only changes sampler timing".
    /// `slot_prefix` decides which walsenders count as the DR replication of
    /// this deployment. So a race on it can silently change *what* is sampled,
    /// not merely *when*.
    ///
    /// [`DrConfig`]: crate::replication::DrConfig
    pub dr: crate::replication::DrConfig,
}

impl WorkerRuntimeConfig {
    /// Resolve an **empty** (auto) [`shard_assignments`] into the concrete set
    /// of shards this worker will poll (issue #961, AC1).
    ///
    /// Empty means *auto*: cover every shard that the configured
    /// [`sharded_pool`](Self::sharded_pool) exposes. An operator who adds a
    /// shard without editing `shard_assignments` still gets it drained, so no
    /// workflow routed there is stranded. With **no** sharded pool the list
    /// stays **empty**: there is no shard identity to resolve. Fabricating
    /// `[ShardId::new(0)]` would assert a shard number this process never
    /// established (issue #961). Empty is also the shape every read-side
    /// consumer already normalises as "covers whatever shard the row was read
    /// from". See `shard_fanout::worker_covers_shard` and issue #1150.
    ///
    /// **Idempotent by construction**: a non-empty list is left untouched,
    /// whether configured or already auto-resolved. So
    /// [`Worker::new`](crate::worker::Worker::new) and `runner.rs` can both
    /// call it without drift or double application.
    ///
    /// `From<WorkerConfig>` must **not** call it. A runner
    /// assigns [`sharded_pool`](Self::sharded_pool) onto the runtime config
    /// *after* the conversion. Resolving during the conversion would see no
    /// pool and do nothing. Resolve only where the pool is final: in
    /// `Worker::new` and in the runner, which both run after assignment.
    ///
    /// [`shard_assignments`]: Self::shard_assignments
    #[cfg(feature = "db")]
    pub fn resolve_shard_assignments(&mut self) {
        let pool_shards: Vec<crate::types::ShardId> = self
            .sharded_pool
            .as_ref()
            .map(crate::shard::ShardedDbPool::shard_ids)
            .unwrap_or_default();
        self.shard_assignments = crate::builder::resolve_shard_assignments(
            std::mem::take(&mut self.shard_assignments),
            &pool_shards,
        );
    }

    /// Non-`db` builds have no sharded pool, so an auto (empty) list stays
    /// empty and an explicit list is deduplicated.
    #[cfg(not(feature = "db"))]
    pub fn resolve_shard_assignments(&mut self) {
        self.shard_assignments = crate::builder::resolve_shard_assignments(
            std::mem::take(&mut self.shard_assignments),
            &[],
        );
    }

    /// Validate this configuration.
    ///
    /// # Errors
    ///
    /// Returns [`HarvestError::Config`] if `queues` is empty, if
    /// `max_concurrent_claims` is 0, if `claim_slots_per_shard` exceeds
    /// [`crate::builder::MAX_CLAIM_SLOTS_PER_SHARD`], if
    /// `gauge_sample_interval` is zero, or if `cancellation_grace_period`
    /// exceeds [`MAX_CANCELLATION_GRACE_PERIOD`]. A `slot_tuner` with
    /// `max_slots` or `min_slots` of 0 gives the same error. With
    /// `fairness_keys` on, it also rejects a queue name that the weight API
    /// does not accept.
    ///
    /// Some other mistakes only log a warning. One is a `queue_weights` key for
    /// a queue that the worker does not poll. Another is `fairness_keys` with
    /// priority ageing. The last is a slot-tuner band with `min_slots` over
    /// `max_slots`, or one that excludes a concurrency limit.
    pub fn validate(&self) -> HarvestResult<()> {
        if self.queues.is_empty() {
            return Err(HarvestError::Config(
                "worker must poll at least one queue".into(),
            ));
        }
        if self.max_concurrent_claims == 0 {
            return Err(HarvestError::Config(
                "max_concurrent_claims is 0; a worker needs at least one claim loop".into(),
            ));
        }
        if let Some(slots) = self.claim_slots_per_shard
            && slots.get() > crate::builder::MAX_CLAIM_SLOTS_PER_SHARD
        {
            return Err(HarvestError::Config(format!(
                "claim_slots_per_shard of {slots} exceeds the maximum of {}",
                crate::builder::MAX_CLAIM_SLOTS_PER_SHARD
            )));
        }
        if self.gauge_sample_interval.is_zero() {
            return Err(HarvestError::Config(
                "gauge_sample_interval is 0; the gauge samplers would spin".into(),
            ));
        }
        if self.cancellation_grace_period > MAX_CANCELLATION_GRACE_PERIOD {
            return Err(HarvestError::Config(format!(
                "cancellation_grace_period of {}s exceeds the maximum of {}s",
                self.cancellation_grace_period.as_secs(),
                MAX_CANCELLATION_GRACE_PERIOD.as_secs()
            )));
        }
        // Warn when queue_weights contains keys that are not in the queues list.
        // Those entries are silently ignored by effective_queue_weights, which
        // only iterates over self.queues, so misconfigured keys are invisible
        // at runtime.
        if !self.queue_weights.is_empty() {
            let queue_set: std::collections::HashSet<&str> =
                self.queues.iter().map(String::as_str).collect();
            for name in self.queue_weights.keys() {
                if !queue_set.contains(name.as_str()) {
                    tracing::warn!(
                        queue = %name,
                        "queue_weights entry has no matching bound queue and will be ignored"
                    );
                }
            }
        }
        // Priority ageing sorts before the fairness lag (issue #1976). An old
        // flood's rows then carry the largest ageing boost, so they can
        // outrank a newer key until its rows age too. Warn, as the two do not
        // combine well in a shared queue.
        if self.fairness_keys && self.priority_aging_secs.is_some_and(|k| k > 0) {
            tracing::warn!(
                "fairness_keys and priority_aging_secs are both on: ageing sorts \
                 before the fairness lag, so an old flood can outrank a newer key; \
                 see docs/fairness-keys.md"
            );
        }
        // A fair worker's queues must be names that the weight API accepts
        // (issue #1976). Otherwise no operator could set a weight for their
        // keys. The weight routes put the queue in a URL path segment. URL
        // parsing removes `.` and `..` there, so those names are refused too.
        if self.fairness_keys {
            for queue in &self.queues {
                crate::queue_fairness::validate_fairness_queue_name(queue)?;
            }
        }
        // A degenerate band (min_slots > max_slots, or a configured value
        // outside the band) never fails worker startup. It degrades to an
        // inert, harmless tuner, as `queue_weights` does above. `max_slots == 0`
        // differs in kind, not only in degree. It makes the dispatch semaphore
        // permanently empty. The worker would then register as healthy and
        // heartbeat normally, but it could not dispatch a single task. That
        // is a silent, hard-to-diagnose outage, so this rejects it.
        if let Some(tuner) = &self.slot_tuner {
            if tuner.max_slots == 0 {
                return Err(HarvestError::Config(
                    "slot_tuner max_slots is 0; the dispatch semaphore would have zero permits \
                     and this worker could never dispatch a task"
                        .into(),
                ));
            }
            // `min_slots == 0` is a liveness hazard, not just a degenerate
            // band. The grow signal of the default controller needs a
            // dispatch wait. A dispatch wait needs a dispatched task. If pool
            // pressure ever shrinks the target to 0, no task can dispatch. No
            // permit wait is then recorded, and the worker stays at zero
            // capacity. That is the same silent outage as `max_slots == 0`.
            if tuner.min_slots == 0 {
                return Err(HarvestError::Config(
                    "slot_tuner min_slots is 0; the tuner could shrink to 0 slots and become \
                     permanently stuck there, since no task could dispatch to ever trigger a \
                     grow decision"
                        .into(),
                ));
            }
            for warning in crate::slot_tuner::validate_band(
                tuner.min_slots,
                tuner.max_slots,
                self.max_concurrent_workflows,
            ) {
                tracing::warn!(slot_type = "workflow", "{warning}");
            }
            for warning in crate::slot_tuner::validate_band(
                tuner.min_slots,
                tuner.max_slots,
                self.max_concurrent_activities,
            ) {
                tracing::warn!(slot_type = "activity", "{warning}");
            }
        }
        Ok(())
    }
}

impl From<WorkerConfig> for WorkerRuntimeConfig {
    fn from(cfg: WorkerConfig) -> Self {
        // Publish the configured mutex lease TTL to the process-global static
        // that the acquire and renewal paths read (issue #691). This mirrors
        // `start_idempotency::set_purge_window_secs`, which threads a duration
        // knob without a new field on every call site.
        crate::mutex::set_mutex_lease_ttl(cfg.mutex_lease_ttl);
        // Publish the DR config to the process-global `DrConfig` too. The
        // persist-assert and admin-introspection paths read it (issue #954).
        // `Self.dr` below carries the SAME value directly. `Worker::new` must
        // not read it back from this global. A `WorkerRuntimeConfig` can be
        // built and stored long before `Worker::new` consumes it. An
        // unrelated conversion in between would overwrite the
        // last-writer-wins global underneath it.
        let dr = crate::replication::DrConfig {
            fencing: cfg.dr_fencing,
            sample_interval: cfg.replication_sample_interval,
            watermark_retain: cfg.replication_watermark_retain,
            slot_prefix: cfg.replication_slot_prefix.clone(),
        };
        crate::replication::set_dr_config(dr.clone());
        if let Some(first_queue) = cfg.queues.as_slice().first()
            && let Ok(mut lock) = crate::completion_trigger::GLOBAL_DEFAULT_WORKFLOW_QUEUE.write()
            && lock.is_none()
        {
            *lock = Some(first_queue.clone());
        }
        Self {
            worker_id: uuid::Uuid::new_v4().to_string(),
            queues: cfg.queues,
            queue_weights: cfg.queue_weights,
            fairness_keys: cfg.fairness_keys,
            notification_database_url: cfg.notification_database_url,
            shard_notification_database_urls: cfg.shard_notification_database_urls,
            max_concurrent_workflows: cfg.max_concurrent_workflows,
            max_concurrent_activities: cfg.max_concurrent_activities,
            max_concurrent_claims: cfg.max_concurrent_claims,
            claim_slots_per_shard: cfg.claim_slots_per_shard,
            claim_batch_max: cfg.claim_batch_max,
            claim_lean: cfg.claim_lean,
            eager_activity_start: cfg.eager_activity_start,
            poll_interval: DEFAULT_WORKER_POLL_INTERVAL,
            gauge_sample_interval: cfg.gauge_sample_interval,
            shutdown_timeout: cfg.shutdown_timeout,
            cancellation_grace_period: cfg.cancellation_grace_period,
            sticky_timeout: cfg.sticky_timeout,
            max_local_activity_start_to_close: cfg.max_local_activity_start_to_close,
            // Deduplicated here, not only in `with_shard_assignments`, because
            // `shard_assignments` is a `pub` field an embedder can set
            // directly. This `From` is the single choke point every worker's
            // config passes through on its way to the per-shard monitor
            // fan-out (issue #797).
            //
            // An **empty** list means "auto: cover every pool shard" (issue
            // #961) and stays EMPTY here. Resolving at this point would be
            // wrong. A runner assigns `sharded_pool` onto the *runtime* config
            // **after** this conversion. An early resolution would see `None`
            // and collapse the "auto" sentinel to `[ShardId::new(0)]`.
            // Resolution is idempotent on a non-empty list, so that would pin
            // a multi-shard worker to shard 0 for good. Resolution therefore
            // happens only where the pool is final: in `Worker::new` and in
            // `runner.rs`. The runner resolves first, so its coverage warning
            // sees the effective set.
            shard_assignments: crate::builder::dedup_shard_assignments(cfg.shard_assignments),
            worker_heartbeat_interval: cfg.worker_heartbeat_interval,
            build_id: cfg.build_id,
            deployment_name: cfg.deployment_name,
            workflow_cache_size: cfg.workflow_cache_size,
            workflow_cache_bytes: cfg.workflow_cache_bytes,
            resident_workflows: cfg.resident_workflows,
            priority_aging_secs: cfg.priority_aging_secs,
            dr,
            unknown_target_grace_window: cfg.unknown_target_grace_window,
            poison_pill_threshold: cfg.poison_pill_threshold,
            capability_miss_max_redeliveries: cfg.capability_miss_max_redeliveries,
            workflow_task_timeout: cfg.workflow_task_timeout,
            workflow_panic_max_attempts: cfg.workflow_panic_max_attempts,
            max_workflow_pause_duration: cfg.max_workflow_pause_duration,
            labels: cfg.labels,
            #[cfg(feature = "db")]
            sharded_pool: cfg.sharded_pool,
            max_workflow_history_events: cfg.max_workflow_history_events,
            slot_tuner: cfg.slot_tuner,
            max_concurrent_sessions: cfg.max_concurrent_sessions,
            codec_rotation_batch_size: cfg.codec_rotation_batch_size,
            scanner: cfg.scanner,
        }
    }
}
