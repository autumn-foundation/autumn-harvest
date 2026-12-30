//! `WorkerConfig` setters for claims, timeouts, caches and retries.

use std::time::Duration;

use super::worker_config::{StickyRoutingConfig, WorkerConfig};

impl WorkerConfig {
    /// Enable priority aging to prevent low-priority task starvation (issue #249).
    ///
    /// When set to `K` seconds, a task's effective priority is boosted by `+1`
    /// for every `K` seconds it has been waiting in `PENDING` state. This
    /// bounds the maximum starvation time for `Low` priority tasks even under
    /// sustained high-priority load.
    ///
    /// A value of `0` is treated as "no aging" and normalised to `None`.
    /// Defaults to `None` (aging disabled) — existing deployments are
    /// unaffected.
    ///
    /// ## Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// // Low-priority tasks gain +1 effective priority every 5 minutes of waiting.
    /// let config = WorkerConfig::default().with_priority_aging_secs(300);
    /// assert_eq!(config.priority_aging_secs, Some(300));
    /// ```
    #[must_use]
    pub const fn with_priority_aging_secs(mut self, secs: u32) -> Self {
        self.priority_aging_secs = if secs == 0 { None } else { Some(secs) };
        self
    }

    /// Set the poison-pill quarantine threshold (issue #367).
    ///
    /// A task that crashes `threshold` workers in a row is quarantined to the
    /// dead-letter queue instead of being re-dispatched. Set to `0` to disable
    /// quarantine (reclaimed poison pills are re-queued indefinitely).
    ///
    /// ## Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// let config = WorkerConfig::default().with_poison_pill_threshold(5);
    /// assert_eq!(config.poison_pill_threshold, 5);
    /// ```
    #[must_use]
    pub const fn with_poison_pill_threshold(mut self, threshold: i32) -> Self {
        self.poison_pill_threshold = threshold;
        self
    }

    /// Override the capability-miss redelivery budget (default 5, issue #804).
    ///
    /// A worker with no handler for a task's workflow/activity type releases
    /// the task back to `PENDING` for a capable peer, with capped exponential
    /// backoff. A budget of `N` grants exactly `N` releases. The `N + 1`th
    /// claim escalates to the ordinary terminal-failure path with a
    /// `no_capable_worker:` reason on the execution row. (That path writes no
    /// dead-letter entry.)
    ///
    /// Raise this if your rollouts legitimately take longer than the default
    /// dwell window. The five default backoffs sum to ~31 s
    /// (1 + 2 + 4 + 8 + 16) on a single worker. On a wide fleet the wall-clock
    /// time is shorter, because incapable peers consume releases in parallel.
    /// A higher budget detects later but escalates spuriously less often.
    ///
    /// `0` escalates on the **first** miss — the pre-#804 fail-fast behaviour.
    /// It is not an "off" switch for the feature. There is deliberately no
    /// unlimited-release mode. It would let a genuinely unregistered workflow
    /// type bounce around the fleet forever.
    ///
    /// ## Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// let config = WorkerConfig::default().with_capability_miss_max_redeliveries(10);
    /// assert_eq!(config.capability_miss_max_redeliveries, 10);
    /// ```
    #[must_use]
    pub const fn with_capability_miss_max_redeliveries(mut self, budget: u32) -> Self {
        self.capability_miss_max_redeliveries = budget;
        self
    }

    /// Override the per-workflow-task dispatch timeout (default 10 s, issue #494).
    ///
    /// A workflow-task dispatch that does not complete or suspend within this
    /// budget has its concurrency permit reclaimed immediately, allowing other
    /// tasks to proceed. The hung future is cancelled and the task row is reset
    /// to `PENDING` so any worker can re-claim it on the next poll.
    ///
    /// After `poison_pill_threshold` consecutive timeouts for the same
    /// execution the task is escalated to the DLQ rather than re-queued
    /// indefinitely (see [`with_poison_pill_threshold`]).
    ///
    /// Set to [`Duration::ZERO`] to disable (no wall-clock budget on workflow
    /// tasks — the behaviour before this setting was added).
    ///
    /// [`with_poison_pill_threshold`]: Self::with_poison_pill_threshold
    ///
    /// ## Example
    ///
    /// ```rust
    /// use std::time::Duration;
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// // Tighten to 5 s for a latency-sensitive deployment.
    /// let config = WorkerConfig::default().with_workflow_task_timeout(Duration::from_secs(5));
    /// assert_eq!(config.workflow_task_timeout, Duration::from_secs(5));
    ///
    /// // Disable the guard entirely.
    /// let config = WorkerConfig::default().with_workflow_task_timeout(Duration::ZERO);
    /// assert!(config.workflow_task_timeout.is_zero());
    /// ```
    #[must_use]
    pub const fn with_workflow_task_timeout(mut self, timeout: Duration) -> Self {
        self.workflow_task_timeout = timeout;
        self
    }

    /// Override the maximum number of panic re-dispatches before a
    /// panicking-workflow run fails terminally (issue #782).
    ///
    /// See [`workflow_panic_max_attempts`](Self::workflow_panic_max_attempts).
    /// Defaults to **3**; `0` fails terminally on the first panic.
    ///
    /// ## Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// let config = WorkerConfig::default().with_workflow_panic_max_attempts(5);
    /// assert_eq!(config.workflow_panic_max_attempts, 5);
    ///
    /// // Fail terminally on the first panic.
    /// let config = WorkerConfig::default().with_workflow_panic_max_attempts(0);
    /// assert_eq!(config.workflow_panic_max_attempts, 0);
    /// ```
    #[must_use]
    pub const fn with_workflow_panic_max_attempts(mut self, attempts: u32) -> Self {
        self.workflow_panic_max_attempts = attempts;
        self
    }

    /// Override the maximum start delay for a workflow (issue #322).
    ///
    /// Default: 365 days.
    #[must_use]
    pub const fn with_max_workflow_start_delay(mut self, delay: Duration) -> Self {
        self.max_workflow_start_delay = delay;
        self
    }

    /// Override the unknown target grace window for cross-workflow signaling (issue #330).
    ///
    /// Default: 5 seconds.
    #[must_use]
    pub const fn with_unknown_target_grace_window(mut self, window: Duration) -> Self {
        self.unknown_target_grace_window = window;
        self
    }

    /// Override the bounded-pause ceiling before auto-resume (issue #383).
    ///
    /// A workflow paused longer than this is force-resumed by the auto-resume
    /// scanner with `actor = "auto-resume(timeout)"`. Default: 24 hours.
    #[must_use]
    pub const fn with_max_workflow_pause_duration(mut self, max: Duration) -> Self {
        self.max_workflow_pause_duration = max;
        self
    }

    /// Configure sticky cross-worker routing (issue #235).
    ///
    /// Sticky routing is **on by default** with a [`DEFAULT_STICKY_TIMEOUT`]
    /// lease (issue #1798). Each time a workflow suspends, the task queue
    /// records a lease that points at the current worker. Until the lease
    /// expires, only the owning worker can claim the next task for that
    /// execution. Its in-process LRU cache stays warm, so the worker loads
    /// only new events from Postgres.
    ///
    /// When the lease expires (after `config.lease_ttl`), any eligible worker
    /// can claim the task, so sticky routing never blocks progress. A graceful
    /// shutdown releases the leases of the worker when the drain starts. A
    /// crash or an unhealthy status does **not** release them. Only the TTL
    /// does.
    /// A zero `lease_ttl` disables sticky routing.
    ///
    /// See `docs/sticky-routing.md` for the full operator guide including
    /// the lease-TTL trade-off and interaction with shard assignments and
    /// build-id routing.
    ///
    /// # Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::{StickyRoutingConfig, WorkerConfig};
    /// use std::time::Duration;
    ///
    /// let config = WorkerConfig::default()
    ///     .with_sticky_routing(StickyRoutingConfig {
    ///         lease_ttl: Duration::from_secs(10),
    ///     });
    /// ```
    #[must_use]
    pub const fn with_sticky_routing(mut self, config: StickyRoutingConfig) -> Self {
        self.sticky_timeout = config.lease_ttl;
        self
    }

    /// Turn resident workflow state on or off (issue #1798).
    ///
    /// Resident state is **on by default**. A warm cache entry then keeps the
    /// suspended workflow itself, not only its events. The next decision on
    /// this worker sends the new result to the parked future. It does not
    /// replay history, so its cost does not grow with history length.
    ///
    /// A resident entry also holds the parked future and its context, which
    /// keeps a second copy of the history. Turn this off to save that memory.
    ///
    /// Only some suspensions stay resident, and any other delta falls back to
    /// a cold replay. See `docs/sticky-routing.md`. Turn it off to replay
    /// every decision while the event cache stays warm. It has no effect
    /// when sticky routing is off.
    ///
    /// # Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// let config = WorkerConfig::default().with_resident_workflows(false);
    /// assert!(!config.resident_workflows);
    /// ```
    #[must_use]
    pub const fn with_resident_workflows(mut self, enabled: bool) -> Self {
        self.resident_workflows = enabled;
        self
    }

    /// Keep the decided history of each owned run in `dir` (issue #2258).
    ///
    /// A cold decision then reads a local file and the Postgres delta. The
    /// cache acts only in owner mode, on the partitions that this worker
    /// owns. Each row is sealed under a key that lives in memory only. The
    /// worker deletes every cache file in `dir` at start. A lost tenure
    /// deletes the file of its partition. Give each process its own private
    /// directory.
    ///
    /// The worker fails to start when the crate lacks the
    /// `owner-disk-cache` feature. See `docs/adr/0012-owner-disk-cache.md`.
    ///
    /// # Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// let config = WorkerConfig::default().with_owner_disk_cache("/var/cache/harvest");
    /// assert!(config.owner_disk_cache.is_some());
    /// ```
    #[must_use]
    pub fn with_owner_disk_cache(mut self, dir: impl Into<std::path::PathBuf>) -> Self {
        self.owner_disk_cache = Some(dir.into());
        self
    }

    /// Set the fewest events that a run needs before the owner disk cache
    /// keeps it (issue #2258).
    ///
    /// The bench in `docs/rnd/2026-10-23-owner-disk-cache.md` finds the
    /// disk faster from about 100 events. Below that, one Postgres read
    /// wins.
    ///
    /// # Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// let config = WorkerConfig::default().with_owner_disk_cache_min_events(500);
    /// assert_eq!(config.owner_disk_cache_min_events, 500);
    /// ```
    #[must_use]
    pub const fn with_owner_disk_cache_min_events(mut self, events: usize) -> Self {
        self.owner_disk_cache_min_events = events;
        self
    }

    /// Set the estimated heap bytes that the workflow cache can hold.
    ///
    /// An entry costs an estimate of its parsed history. A parked workflow
    /// adds an allowance. The cache evicts the least recently used entry
    /// until it is within this limit and the entry limit. It does not keep
    /// an entry that is larger than the whole limit. `0` keeps no entry.
    ///
    /// # Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// let config = WorkerConfig::default().with_workflow_cache_bytes(64 << 20);
    /// assert_eq!(config.workflow_cache_bytes, 64 << 20);
    /// ```
    #[must_use]
    pub const fn with_workflow_cache_bytes(mut self, bytes: u64) -> Self {
        self.workflow_cache_bytes = bytes;
        self
    }

    /// Keep an entity projection in the owner disk cache (issue #2260).
    ///
    /// After each committed suspension, the owner seals the last state
    /// snapshot of an entity run into its partition file.
    /// `Worker::query_entity_sql` reads that row, or history on a miss. The
    /// row follows every rule of the disk cache. It needs
    /// [`Self::with_owner_disk_cache`] and owner mode. See
    /// `docs/adr/0012-owner-disk-cache.md`.
    ///
    /// # Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// let config = WorkerConfig::default()
    ///     .with_owner_disk_cache("/var/cache/harvest")
    ///     .with_owner_entity_sql(true);
    /// assert!(config.owner_entity_sql);
    /// ```
    #[must_use]
    pub const fn with_owner_entity_sql(mut self, on: bool) -> Self {
        self.owner_entity_sql = on;
        self
    }

    /// Set the most claims this worker runs at once.
    ///
    /// One claim loop runs one claim at a time. Assay #14 measured that loop
    /// busy 94% of the time, so it capped throughput. Extra loops claim only
    /// after a claim returns work, and stop at the first empty claim. An idle
    /// worker therefore polls at the rate of one loop.
    ///
    /// A worker that claims in batches needs fewer loops. An extra loop then
    /// runs only while half a batch of slots is free.
    ///
    /// Each claim in flight holds one pool connection. Size the pool for
    /// this value plus the running tasks. `1` restores one serial claim
    /// loop. `0` fails worker validation.
    ///
    /// A worker that claims through a dispatch channel gains nothing. Extra
    /// loops claim only through Postgres.
    ///
    /// # Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// let config = WorkerConfig::default().with_max_concurrent_claims(4);
    /// assert_eq!(config.max_concurrent_claims, 4);
    /// ```
    #[must_use]
    pub const fn with_max_concurrent_claims(mut self, n: usize) -> Self {
        self.max_concurrent_claims = n;
        self
    }

    /// Let one claim statement take up to `rows` rows.
    ///
    /// The batch claim is on by default, with a cap of
    /// [`DEFAULT_CLAIM_BATCH_MAX`] rows. One claim takes the free slots
    /// of the worker in one statement: 2, 4 or 8 rows. A value above 8
    /// claims 8 rows at most. Queue weights, fairness keys, priority ageing
    /// and an owned workflow claim keep one row per claim. So do an adaptive
    /// limit, a cost hold and a dispatch channel.
    ///
    /// `with_claim_batch_max(4)` keeps the earlier cap of 4 rows. It bounds
    /// the rows that one claim locks and the burst that one worker takes.
    /// `with_claim_batch_max(1)` turns the batch claim off. `0` and `1` set
    /// `None`, one row per claim. Use it to compare the two, or to rule the
    /// batch claim out of a problem.
    ///
    /// # Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::{DEFAULT_CLAIM_BATCH_MAX, WorkerConfig};
    ///
    /// let rows = |config: WorkerConfig| config.claim_batch_max.map(std::num::NonZeroU8::get);
    /// assert_eq!(rows(WorkerConfig::default()), Some(DEFAULT_CLAIM_BATCH_MAX));
    /// assert_eq!(rows(WorkerConfig::default()), Some(8));
    /// assert_eq!(rows(WorkerConfig::default().with_claim_batch_max(4)), Some(4));
    /// assert_eq!(rows(WorkerConfig::default().with_claim_batch_max(1)), None);
    /// ```
    #[must_use]
    pub const fn with_claim_batch_max(mut self, rows: u8) -> Self {
        self.claim_batch_max = if rows < 2 {
            None
        } else {
            std::num::NonZeroU8::new(rows)
        };
        self
    }

    /// Turn the lean claim statement on or off. It is on by default.
    ///
    /// Only a claim of one row sends the lean statement. A batch claim sends
    /// none, and the batch claim is on by default. See
    /// [`Self::with_claim_batch_max`].
    ///
    /// The lean statement is a smaller form of the default claim. It reads
    /// the rows at the head of the polled queues. It is exact when none of
    /// them has a concurrency key, a rate-limit key, a build pin or a
    /// capability requirement. When its window holds a row and it locks
    /// none, it claims no row and changes no row. The causes are a row with
    /// one of those features, a parked row of a paused or expired run, and
    /// rows that peer claims hold. The claim then sends the usual statement
    /// in the same transaction. Each claim loop then sends the usual
    /// statement first for its next claims. Each such lean statement adds 4
    /// claims to that skip, up to 64. Each lean statement that takes a row
    /// takes 1 claim off the next skip.
    ///
    /// Both statements take the same row, so the switch changes cost only.
    /// With `false`, each claim sends the usual statement first. Use `false`
    /// to compare the two, or to rule the lean statement out of a problem.
    /// A claim with priority ageing, fairness keys or a batch sends no lean
    /// statement with either value.
    ///
    /// # Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// assert!(WorkerConfig::default().claim_lean);
    /// let config = WorkerConfig::default().with_claim_lean(false);
    /// assert!(!config.claim_lean);
    /// ```
    #[must_use]
    pub const fn with_claim_lean(mut self, on: bool) -> Self {
        self.claim_lean = on;
        self
    }

    /// Turn the eager activity start on or off. It is on by default.
    ///
    /// With it, a decision that schedules an activity also starts it. The
    /// transaction of the decision writes the activity row as claimed and
    /// started by this worker, and the body runs right after the commit. The
    /// activity then costs no claim and no start transaction.
    ///
    /// An activity that needs a gate of the claim goes to the queue as before.
    /// Examples are a rate limit, a concurrency key and a session. It also
    /// goes there when the queue or the activity type is paused, and when too
    /// few activity slots are free. On Postgres, queue weights, fairness
    /// keys, priority ageing, an adaptive limit, a cost hold and a dispatch
    /// channel turn the eager start off. So do owner mode, a DR fence and a
    /// payload store.
    ///
    /// An eager activity can start before an older queued activity, or one
    /// with a higher priority. The worker always keeps at least one activity
    /// slot for each database that it claims from. No eager start takes that
    /// slot, so queued rows still start in queue order. Use `false` for a
    /// strict order. See `docs/operations/claim-order.md`.
    ///
    /// # Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// assert!(WorkerConfig::default().eager_activity_start);
    /// let config = WorkerConfig::default().with_eager_activity_start(false);
    /// assert!(!config.eager_activity_start);
    /// ```
    #[must_use]
    pub const fn with_eager_activity_start(mut self, on: bool) -> Self {
        self.eager_activity_start = on;
        self
    }

    /// Cap the claims that run at once on one shard, across the fleet.
    ///
    /// Each claim first takes one of `slots` advisory locks of its shard. A
    /// claim that gets no slot sends no claim statement. The claim loop then
    /// tries its next shard. The lock lives for the claim transaction only.
    ///
    /// The slots belong to the `harvest_task_queue` table of the shard.
    /// Shards that share one database share that table, so they share the
    /// slots too.
    ///
    /// The cap applies to the claim that scans the backlog. A claim by id
    /// from a dispatch channel reads one known row. So does an owner take.
    /// Neither takes a slot.
    ///
    /// `0` turns the cap off, which is the default. A value above
    /// [`MAX_CLAIM_SLOTS_PER_SHARD`] fails worker validation. Set one value
    /// on every worker of a fleet. A worker with no cap takes no slot.
    ///
    /// # Example
    ///
    /// ```rust
    /// use autumn_harvest::builder::WorkerConfig;
    ///
    /// let config = WorkerConfig::default().with_claim_slots_per_shard(8);
    /// assert_eq!(config.claim_slots_per_shard.map(|n| n.get()), Some(8));
    /// let off = config.with_claim_slots_per_shard(0);
    /// assert_eq!(off.claim_slots_per_shard, None);
    /// ```
    #[must_use]
    pub const fn with_claim_slots_per_shard(mut self, slots: u16) -> Self {
        self.claim_slots_per_shard = std::num::NonZeroU16::new(slots);
        self
    }

    /// Attach a key-value capability label (issue #382).
    #[must_use]
    pub fn with_label(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.labels.insert(key.into(), value.into());
        self
    }

    /// Attach a map or list of key-value capability labels (issue #382).
    #[must_use]
    pub fn with_labels(mut self, labels: impl IntoIterator<Item = (String, String)>) -> Self {
        self.labels.extend(labels);
        self
    }

    /// Set the hard ceiling on workflow history events (issue #493).
    ///
    /// Pass `None` to disable (the default). When set, any `RUNNING` execution
    /// that accumulates `n` or more events is terminated with
    /// `history_ceiling_exceeded`. Must be strictly greater than
    /// `continue_as_new_threshold` (checked at worker startup, not here).
    #[must_use]
    pub const fn with_max_workflow_history_events(mut self, ceiling: Option<u64>) -> Self {
        self.max_workflow_history_events = ceiling;
        self
    }

    /// Override the default max-wait cap applied to debounced workflow starts
    /// when `DebouncePolicy.max_wait` is `None` (issue #499).
    ///
    /// Prevents a continuously-retriggered workflow from being deferred
    /// indefinitely. Defaults to **1 hour**.
    #[must_use]
    pub const fn with_default_debounce_max_wait(mut self, max_wait: Duration) -> Self {
        self.default_debounce_max_wait = max_wait;
        self
    }

    /// Override the lease TTL for held durable mutexes (`ctx.mutex`, issue #691).
    ///
    /// It must exceed the worst-case wall-clock time inside one held critical
    /// section, the interval between the decision cycles that renew the lease.
    /// A shorter TTL lets the scanner reclaim a lock while its holder is still
    /// inside the critical section. Defaults to **60 seconds**.
    #[must_use]
    pub const fn with_mutex_lease_ttl(mut self, ttl: Duration) -> Self {
        self.mutex_lease_ttl = ttl;
        self
    }

    /// Install an adaptive dispatch-slot tuner (issue #548).
    ///
    /// Both dispatch semaphores are auto-resized within
    /// `[cfg.min_slots, cfg.max_slots]`. When this method is never called
    /// (`slot_tuner` stays `None`), the worker's fixed-concurrency semaphore
    /// behaviour is byte-for-byte identical to today.
    ///
    /// See [`crate::slot_tuner`] for the default controller's signals
    /// (slot utilization, worker DB-pool pressure, dispatch wait) and
    /// `docs/operations/adaptive-slot-tuner.md` for the operator
    /// guide.
    #[must_use]
    pub fn with_slot_tuner(mut self, cfg: crate::slot_tuner::SlotTunerConfig) -> Self {
        self.slot_tuner = Some(cfg);
        self
    }

    #[cfg(feature = "db")]
    /// Set the sharded database pool for exact shard routing.
    #[must_use]
    pub fn with_sharded_pool(mut self, pool: crate::shard::ShardedDbPool) -> Self {
        self.sharded_pool = Some(pool);
        self
    }

    /// Advertise worker-session capacity (issue #606).
    ///
    /// Enables `ctx.create_session(...)` to acquire this worker: up to `n`
    /// sessions may be `ACTIVE` on it at once. Defaults to `0` (sessions
    /// disabled) — the single builder call adopting this feature costs the
    /// author, per the issue's success metric.
    #[must_use]
    pub const fn with_max_concurrent_sessions(mut self, n: i32) -> Self {
        self.max_concurrent_sessions = n;
        self
    }

    /// Set the lazy payload-codec re-encryption sweep's per-shard batch size
    /// (issue #948).
    ///
    /// `0` disables the sweep. See
    /// [`WorkerConfig::codec_rotation_batch_size`].
    #[must_use]
    pub const fn with_codec_rotation_batch_size(mut self, rows: i64) -> Self {
        self.codec_rotation_batch_size = rows;
        self
    }

    /// Set the per-shard scanner election, cadence, and batch size (issue
    /// #1795). See [`WorkerConfig::scanner`].
    #[must_use]
    pub const fn with_scanner_config(
        mut self,
        scanner: crate::scanner_lease::ScannerConfig,
    ) -> Self {
        self.scanner = scanner;
        self
    }

    /// Set the builder-level default activity retry policy (issue #620).
    ///
    /// Resolved at schedule time as the lowest-priority fallback: a call-site
    /// override or an activity's own `#[activity(retry = …)]` default both win
    /// over this floor. Unset (the default) leaves today's behaviour
    /// byte-for-byte unchanged.
    #[must_use]
    pub fn with_default_activity_retry_policy(
        mut self,
        policy: crate::policy::RetryPolicy,
    ) -> Self {
        self.default_activity_retry_policy = Some(policy);
        self
    }

    /// Set the builder-level default activity `start_to_close` timeout (issue #620).
    ///
    /// Same precedence as [`WorkerConfig::with_default_activity_retry_policy`].
    /// The value replaces [`DEFAULT_ACTIVITY_START_TO_CLOSE`] (issue #1808).
    /// It skips an activity with a `schedule_to_close` or a `heartbeat_timeout`.
    /// For *local* activities the resolved value is still clamped by
    /// [`WorkerConfig::max_local_activity_start_to_close`].
    #[must_use]
    pub const fn with_default_activity_start_to_close(mut self, timeout: Duration) -> Self {
        self.default_activity_start_to_close = Some(timeout);
        self
    }

    /// Remove the default activity `start_to_close` timeout (issue #1808).
    ///
    /// An activity with no timeout of its own can then run forever and hold a
    /// worker slot. `try_build` logs a warning that names each such type.
    #[must_use]
    pub const fn without_default_activity_start_to_close(mut self) -> Self {
        self.default_activity_start_to_close = None;
        self
    }

    /// Set the ceiling on an author-supplied `Retry-After` delay hint (issue
    /// #744). See [`WorkerConfig::retry_after_ceiling`] for the full
    /// semantics. Default: [`DEFAULT_RETRY_AFTER_CEILING`] (15 minutes).
    #[must_use]
    pub const fn with_retry_after_ceiling(mut self, ceiling: Duration) -> Self {
        self.retry_after_ceiling = ceiling;
        self
    }

    /// Set the per-activity-type retry budgets (issue #1793). See
    /// [`WorkerConfig::retry_budget`].
    #[must_use]
    pub fn with_retry_budget(mut self, config: crate::retry_budget::RetryBudgetConfig) -> Self {
        self.retry_budget = config;
        self
    }

    /// Set the per-activity-type adaptive concurrency limits (issue #1836).
    /// See [`WorkerConfig::adaptive_limit`].
    #[must_use]
    pub fn with_adaptive_limit(
        mut self,
        config: crate::adaptive_limit::AdaptiveLimitConfig,
    ) -> Self {
        self.adaptive_limit = config;
        self
    }

    /// Hold deferrable activity types while a cost signal is high
    /// (autumn#1720). See [`WorkerConfig::cost_hold`].
    #[must_use]
    pub fn with_cost_hold(mut self, hold: crate::cost_hold::CostHold) -> Self {
        self.cost_hold = Some(hold);
        self
    }
}
