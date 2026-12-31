//! `WorkerConfig`, its defaults and the shard assignment helpers.

use std::time::Duration;

use crate::types::ShardId;

use super::defaults::{
    DEFAULT_ACTIVITY_START_TO_CLOSE, DEFAULT_CLAIM_BATCH_MAX, DEFAULT_DEBOUNCE_MAX_WAIT,
    DEFAULT_GAUGE_SAMPLE_INTERVAL, DEFAULT_MAX_CONCURRENT_CLAIMS,
    DEFAULT_MAX_WORKFLOW_PAUSE_DURATION, DEFAULT_MAX_WORKFLOW_START_DELAY,
    DEFAULT_RETRY_AFTER_CEILING, DEFAULT_SHUTDOWN_TIMEOUT, DEFAULT_STICKY_TIMEOUT,
};

/// Configuration for sticky cross-worker routing (issue #235).
///
/// Sticky routing keeps follow-up tasks of an execution on the worker that
/// holds its event history in an in-process LRU cache. That reduces cold
/// event-history reloads from Postgres.
///
/// Sticky routing is **on by default** with a [`DEFAULT_STICKY_TIMEOUT`]
/// window (issue #1798). Change the window with
/// [`WorkerConfig::with_sticky_routing`]. A zero `lease_ttl` disables it.
///
/// ## Trade-offs
///
/// | Parameter | Short TTL | Long TTL |
/// |-----------|-----------|----------|
/// | Cache hit rate | Lower (sticky window may expire before follow-up arrives) | Higher |
/// | Failover latency | Fast (expired window → any eligible worker claims) | Slower |
/// | Load distribution | Better (sticky windows expire quickly) | Skewed toward hot workers |
///
/// Keep `lease_ttl` short. After a crash, each pinned execution waits up to
/// one window. See `docs/sticky-routing.md` for the full operator guide.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StickyRoutingConfig {
    /// How long to prefer the owning worker for follow-up tasks after a
    /// workflow suspends.
    ///
    /// While a workflow has an unexpired sticky lease, the task queue offers
    /// its tasks to the owning worker first. Once the window elapses, any
    /// eligible worker can claim the task (safe failover).
    pub lease_ttl: Duration,
}

/// The default of [`WorkerConfig::owner_disk_cache_min_events`] (issue
/// #2258).
pub const DEFAULT_OWNER_DISK_CACHE_MIN_EVENTS: usize = 100;

/// The default of [`WorkerConfig::workflow_cache_bytes`]: 256 MiB.
///
/// `docs/rnd/2026-12-13-workflow-cache-entry-bytes.md` measures the entry
/// size. A full default cache of 1000 bench runs of 200 events charges
/// about 90 MiB, so this budget acts only on long histories.
pub const DEFAULT_WORKFLOW_CACHE_BYTES: u64 = 256 * 1024 * 1024;

/// Worker concurrency and queue configuration.
///
/// Each boolean is an independent switch of one feature. The switches are
/// not the states of one machine, so the excessive-bools lint does not
/// apply.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// Queues this worker polls. Defaults to `["default"]`.
    pub queues: Vec<String>,
    /// Optional per-queue dispatch weights for multi-queue worker fairness (issue #515).
    ///
    /// When non-empty, the worker uses weighted-random queue ordering on each
    /// poll iteration so that dispatch share tracks the configured weights under
    /// saturation. A queue absent from this map defaults to weight **1**
    /// (equal share with other un-weighted queues).
    ///
    /// A weight of **0** places the queue last (fallthrough-only): it is only
    /// drained when every positive-weight queue has no available work.
    ///
    /// **Default: empty** — the existing single `ANY($2)` claim query runs
    /// unchanged, preserving today's byte-for-byte behaviour for all workers
    /// that do not configure weights.
    pub queue_weights: std::collections::HashMap<String, u32>,
    /// Rotate claims across the fairness keys of each queue (issue #1976).
    ///
    /// When `true`, the claim serves the keys of a queue in weighted round
    /// robin and charges the key it claims. One tenant's flood then cannot
    /// hold another tenant's tasks in the same queue. See
    /// [`crate::queue_fairness::FairClock`].
    ///
    /// **Default: `false`.** The claim statement is then the unchanged one.
    /// Turn it on for every worker of a queue. A worker with it off ignores
    /// keys and does not charge them.
    pub fairness_keys: bool,
    /// Optional Postgres URL for LISTEN/NOTIFY wakeups.
    pub notification_database_url: Option<String>,
    /// Optional per-shard LISTEN/NOTIFY database URLs for multi-shard workers
    /// (issue #522).
    ///
    /// Each assigned shard can have its own notification URL. The worker then
    /// uses LISTEN/NOTIFY for that shard's task queue instead of polling. A
    /// shard absent from this map falls back to polling.
    ///
    /// **Default: empty** — all assigned shards use polling.
    pub shard_notification_database_urls: Vec<(crate::types::ShardId, String)>,
    /// Maximum concurrent workflow executions on this worker.
    pub max_concurrent_workflows: usize,
    /// Maximum concurrent activity executions on this worker.
    pub max_concurrent_activities: usize,
    /// The most claims this worker runs at once.
    ///
    /// Default: [`DEFAULT_MAX_CONCURRENT_CLAIMS`] (2). `1` is
    /// one serial claim loop. Must be at least 1. See
    /// [`Self::with_max_concurrent_claims`].
    pub max_concurrent_claims: usize,
    /// The most claims that run at once on one shard, across the fleet.
    ///
    /// Default: `None`, no cap. See [`Self::with_claim_slots_per_shard`].
    pub claim_slots_per_shard: Option<std::num::NonZeroU16>,
    /// The most rows that one claim statement takes.
    ///
    /// Default: [`DEFAULT_CLAIM_BATCH_MAX`] (8). `None` takes one row per
    /// claim. See [`Self::with_claim_batch_max`].
    pub claim_batch_max: Option<std::num::NonZeroU8>,
    /// Whether a claim of one row sends the lean claim statement first. A
    /// batch claim sends no lean statement.
    ///
    /// Default: `true`. See [`Self::with_claim_lean`].
    pub claim_lean: bool,
    /// Whether a decision starts its activities at once on this worker, with
    /// no queued row and no claim.
    ///
    /// Default: `true`. See [`Self::with_eager_activity_start`].
    pub eager_activity_start: bool,
    /// The drain budget on shutdown or on a remote drain without a deadline.
    ///
    /// Default: [`DEFAULT_SHUTDOWN_TIMEOUT`] (25 s). Keep it at least 5 s
    /// below the platform grace period, for example Kubernetes
    /// `terminationGracePeriodSeconds`. The drain cancels running activities
    /// one join window before it ends. The join window is
    /// [`Self::cancellation_grace_period`], capped at half the drain. See
    /// `docs/getting-started/10-operations.md`.
    pub shutdown_timeout: Duration,
    /// Maximum cached in-memory workflow states (LRU eviction).
    pub workflow_cache_size: usize,
    /// The estimated heap bytes that the workflow cache can hold.
    ///
    /// Default: [`DEFAULT_WORKFLOW_CACHE_BYTES`]. The cache evicts the least
    /// recently used entry when it passes this limit or
    /// [`Self::workflow_cache_size`]. See [`Self::with_workflow_cache_bytes`].
    pub workflow_cache_bytes: u64,
    /// Whether a cache entry keeps the suspended workflow resident, so a warm
    /// decision skips replay (issue #1798).
    ///
    /// Default: `true`. It has no effect when sticky routing is off. See
    /// [`Self::with_resident_workflows`].
    pub resident_workflows: bool,
    /// The directory of the owner-local disk cache (issue #2258).
    ///
    /// Default: `None`, no disk cache. It needs the `owner-disk-cache`
    /// feature and owner mode. See [`Self::with_owner_disk_cache`].
    pub owner_disk_cache: Option<std::path::PathBuf>,
    /// The fewest events that a run needs before the owner disk cache keeps
    /// it (issue #2258).
    ///
    /// Default: [`DEFAULT_OWNER_DISK_CACHE_MIN_EVENTS`]. A shorter history
    /// loads faster from Postgres than from the disk and the anchor check.
    pub owner_disk_cache_min_events: usize,
    /// Whether the owner disk cache keeps an entity projection for SQL
    /// (issue #2260).
    ///
    /// Default: `false`. It needs [`Self::owner_disk_cache`]. See
    /// [`Self::with_owner_entity_sql`].
    pub owner_entity_sql: bool,
    /// How long to offer sticky tasks to the sticky worker before fallback.
    ///
    /// Default: [`DEFAULT_STICKY_TIMEOUT`] (5 s). Zero disables sticky
    /// routing and the warm workflow cache.
    pub sticky_timeout: Duration,
    /// Grace period for an activity to finish cooperatively after its workflow
    /// is cancelled before the worker hard-aborts the handler task. Cancellation
    /// is cooperative -- activities should poll [`crate::context::ActivityContext::is_cancelled`]
    /// or call [`crate::context::ActivityContext::heartbeat`], but an uncooperative handler must
    /// not block a worker slot indefinitely.
    ///
    /// It is also the drain's join window (issue #1813). A drain never aborts
    /// the handler. See [`Self::shutdown_timeout`].
    pub cancellation_grace_period: Duration,
    /// Shards this worker is responsible for polling.
    ///
    /// Defaults to **empty**, which means *auto*: the worker covers every
    /// shard this process has a pool for (issue #961, AC1). With **no** sharded
    /// pool it stays empty, because there is no shard identity to resolve.
    /// Every read-side consumer reads the empty array as "covers whatever
    /// shard this row was read from" (see
    /// [`crate::workers::shard_assignments_cover`] and issue #1150). Do **not**
    /// rely on a pool-less worker advertising shard `0`: it advertises no shard
    /// at all. Set an explicit list to narrow a worker to a subset — typically
    /// the one-worker-process-per-shard shape,
    /// `shard_assignments = vec![that_shard]`. See
    /// [`resolve_shard_assignments`] for the resolution rules; the effective
    /// (resolved) list is what `GET /admin/config` reports.
    pub shard_assignments: Vec<ShardId>,
    /// Hard cap on `start_to_close` for local activities.
    ///
    /// Local activities run inline on the workflow worker task. An unbounded
    /// timeout would block the worker indefinitely. Defaults to **60 seconds**.
    /// Any local activity registered with `start_to_close > cap` is rejected
    /// at builder `try_build()` time.
    pub max_local_activity_start_to_close: Duration,
    /// Builder-level default activity retry policy (issue #620).
    ///
    /// Applied at schedule time as the lowest-priority fallback in the
    /// precedence chain: call-site override → activity `#[activity(retry = …)]`
    /// default → this builder default → implicit fallback. `None` (the default)
    /// is opt-in — an unset floor leaves today's behaviour byte-for-byte
    /// unchanged. Set via [`WorkerConfig::with_default_activity_retry_policy`].
    pub default_activity_retry_policy: Option<crate::policy::RetryPolicy>,
    /// Builder-level default activity `start_to_close` timeout (issue #620).
    ///
    /// Same precedence as [`WorkerConfig::default_activity_retry_policy`]:
    /// call-site override → activity default → this builder default → no
    /// timeout. The default is [`DEFAULT_ACTIVITY_START_TO_CLOSE`] (issue #1808).
    /// A hung activity then cannot hold a worker slot forever. The default
    /// skips an activity that declares a `schedule_to_close` or a heartbeat
    /// timeout. `None` removes the default. For *local* activities the
    /// resolved value is still clamped by
    /// [`WorkerConfig::max_local_activity_start_to_close`]. Set via
    /// [`WorkerConfig::with_default_activity_start_to_close`].
    pub default_activity_start_to_close: Option<Duration>,
    /// Ceiling on an author-supplied `Retry-After` delay hint (issue #744).
    ///
    /// `ActivityFailure::retry_after` lets an activity author override the
    /// policy-computed backoff for a single attempt (e.g. to honor a
    /// downstream's `Retry-After` response header). This ceiling bounds that
    /// hint, so a misbehaving downstream cannot park a task forever. An
    /// over-ceiling hint is clamped down, never rejected. This ceiling always
    /// applies. It has no `None` form.
    /// The default is [`DEFAULT_RETRY_AFTER_CEILING`]. Set via
    /// [`WorkerConfig::with_retry_after_ceiling`].
    pub retry_after_ceiling: Duration,
    /// How often the worker upserts its liveness row in `harvest_workers`.
    /// Defaults to **5 seconds**. The API classifies a worker as stale after
    /// `2 × worker_heartbeat_interval` without a heartbeat.
    ///
    /// Not every subsystem derives the same window from this knob. The
    /// poison-pill reclaimer (#367) and the broken-session scanner (#606) use
    /// the bare `2 ×` value. The capability-miss fleet lookup (#804) floors it
    /// at 120 s, because it judges *peers* whose cadence it cannot read (see
    /// [`Self::capability_miss_max_redeliveries`]). So a lower interval speeds
    /// the first two up. It leaves the third unchanged at or under 60 s.
    pub worker_heartbeat_interval: Duration,
    /// Immutable build identifier for this worker binary (issue #171).
    ///
    /// Set to a stable per-build token (Git SHA, semver tag, CI job ID, etc.)
    /// to enable build-aware task routing. Empty string = no build identity:
    /// the worker cannot claim a task with a `required_build_id` (issue #1805).
    pub build_id: String,
    /// Optional human-readable deployment name for operator observability
    /// (issue #171), e.g. `"prod-blue"` or `"canary"`.
    pub deployment_name: Option<String>,
    /// Per-query execution timeout (issue #234).
    ///
    /// When a query handler takes longer than this to complete, the engine
    /// terminates the handler and returns [`HarvestError::QueryTimedOut`] to
    /// the caller. Defaults to **5 seconds**.
    pub query_timeout: Duration,
    /// Anti-starvation aging period for the priority claim query (issue #249).
    ///
    /// When `Some(K)`, a task's effective priority is boosted by `+1` for
    /// every `K` seconds it has been waiting in `PENDING` state. This ensures
    /// that low-priority tasks are not indefinitely starved under sustained
    /// high-priority load.
    ///
    /// A value of `0` is normalized to `None` (no aging). `None` is the
    /// default — existing deployments are unaffected.
    pub priority_aging_secs: Option<u32>,
    /// How this worker decides whether to fence its writes for cross-region
    /// DR (issues #954, #1823).
    ///
    /// **[`DrFencing::Auto`] by default.** At startup the worker probes each
    /// shard database for a DR marker: a `harvest_shard_generation` row, a DR
    /// replication slot or a DR subscription. With a marker it fences. With
    /// none it runs the byte-for-byte pre-#954 claim and persist paths, and
    /// spawns no replication sampler. [`DrFencing::Disabled`] on a database
    /// with a marker refuses to start.
    ///
    /// [`DrFencing::Auto`]: crate::replication::DrFencing::Auto
    /// [`DrFencing::Disabled`]: crate::replication::DrFencing::Disabled
    ///
    /// When fenced, at startup the worker provisions and *pins* each assigned
    /// shard's `harvest_shard_generation` epoch. From then on it can only claim
    /// tasks and append events while the database still reports that epoch. If
    /// an operator bumps it — the failover fence — this worker stops with
    /// [`crate::error::HarvestError::ShardFenced`] rather than writing into a
    /// database another region now owns.
    ///
    /// The pin is never refreshed. A fenced worker is recovered by restarting
    /// it, never by adopting the new epoch: adopting is precisely the
    /// split-brain the epoch exists to prevent. See
    /// `docs/runbooks/cross-region-failover.md`.
    pub dr_fencing: crate::replication::DrFencing,
    /// How often the DR sampler writes a replication watermark, reads the
    /// replication views, and re-checks this worker's fence (issue #954).
    ///
    /// Also the **resolution floor of the reported RPO**: a healthy deployment
    /// reports between zero and one interval. It also bounds how long a fenced
    /// worker runs before it notices. Only used when the worker is fenced; see
    /// [`Self::dr_fencing`]. Default: 15 seconds.
    pub replication_sample_interval: Duration,
    /// How much trailing watermark history the DR sampler keeps
    /// (issue #954).
    ///
    /// The ceiling on the lag that can be *measured*. A standby further behind
    /// than the oldest retained watermark reports an unknown RPO. A floor value
    /// would understate the loss. Only used when the worker is fenced; see
    /// [`Self::dr_fencing`]. Default: 1 hour.
    pub replication_watermark_retain: Duration,
    /// How often the database gauge samplers run (issue #2668).
    ///
    /// Each sampler reads the database on every worker, and most read every
    /// shard. They feed the queue depth and age, concurrency, rate-limit, DLQ,
    /// queue-pause, stranded-work, history-oversized and active-workflow
    /// gauges. On the poll interval they used most of the buffers of a large
    /// deployment.
    ///
    /// A lower value gives a fresher gauge at a higher database cost. The
    /// first sample comes one interval after the worker starts. The
    /// schedule-overdue and replication samplers keep their own cadence.
    /// Samplers that read no table keep the poll interval. The value must
    /// not be zero. Default: 15 seconds ([`DEFAULT_GAUGE_SAMPLE_INTERVAL`]).
    pub gauge_sample_interval: Duration,
    /// Slot-name prefix identifying this shard's DR replication (issue #954).
    ///
    /// Defaults to `harvest_dr`, matching the setup SQL in
    /// `docs/cross-region-dr.md`. Without a prefix filter, every walsender for
    /// the shard's database counts as a DR standby. That includes an unrelated
    /// logical-decoding consumer such as a CDC pipeline. Then a shard whose
    /// real cross-region subscriber disconnected reports itself protected. The
    /// startup DR-marker probe uses it too (issue #1823).
    pub replication_slot_prefix: String,
    /// Maximum allowed start delay for a workflow (issue #322).
    /// Default: 365 days.
    pub max_workflow_start_delay: Duration,
    /// Grace window before cross-workflow signaling fails for unknown target (issue #330).
    /// Default: 5 seconds.
    pub unknown_target_grace_window: Duration,
    /// Consecutive worker crashes a task may cause before it is quarantined to
    /// the dead-letter queue instead of re-queued (issue #367).
    ///
    /// When the orphan-reclaim scanner reclaims a task from a dead worker, it
    /// increments the task's `crash_strikes`. At this threshold the task moves
    /// to the DLQ and its owning workflow fails terminally. It is not
    /// re-dispatched to crash another worker.
    ///
    /// The last strike waits until the reclaimer confirms the death of the
    /// worker (issue #1879). Two sweeps in a row must see the orphan, and the
    /// worker must write no heartbeat for two stale windows. Until then the
    /// task stays `RUNNING`. A late worker that heartbeats again keeps its
    /// task.
    ///
    /// Defaults to **3**. Set to `0` to disable quarantine entirely (reclaimed
    /// poison pills are re-queued indefinitely — the legacy retry-loop
    /// behaviour).
    pub poison_pill_threshold: i32,
    /// Maximum number of **distinct workers** that may release a task back to
    /// `PENDING` for lack of a handler for its workflow/activity type (issue
    /// #804). After that, the task escalates to the ordinary terminal-failure
    /// path with a `no_capable_worker:` reason.
    ///
    /// **No dead-letter row is written.** The escalation routes through
    /// `fail_task_and_execution_with_history`. It fails the task and the
    /// execution without inserting into `harvest_dead_letters`. The reason
    /// lives on the failed execution row. So an operator who diagnoses an
    /// exhausted budget queries failed workflows, not the DLQ. A DLQ entry here
    /// would also look like a poison-pill quarantine
    /// ([`poison_pill_threshold`]), and a capability miss is deliberately not
    /// one.
    ///
    /// Any worker that polls a queue can claim any task on it. The queue's
    /// non-blocking claim query has no capability filter, and cannot have one.
    /// A worker can list the handlers it *has* registered, never the ones it
    /// has not. So an incapable worker releases its claim for a capable peer.
    /// It does not fail the execution terminally. That makes the routine
    /// mid-rolling-deploy window blameless.
    ///
    /// Each release defers the task by a capped exponential backoff (1 s
    /// doubling to 30 s). So the budget buys a dwell window well longer than a
    /// pod flip.
    ///
    /// # The budget is per distinct worker
    ///
    /// The backoff makes a released task eligible to *every* worker again,
    /// including the one that released it. Suppose the budget counted total
    /// releases. One incapable worker could then win the claim race `N + 1`
    /// times in a row. It would fail a run while a capable peer sat idle. That
    /// is the very outage this setting exists to prevent. So the task records
    /// the **set** of workers that have missed it (`capability_miss_workers`).
    /// A repeat miss by a worker already in that set is free. It still backs
    /// off, but consumes no budget.
    ///
    /// # The budget is gated on the live fleet
    ///
    /// A distinct count still says nothing about how many workers are up. A
    /// rollout with `N + 1` old pods and one new capable pod can hand `N + 1`
    /// distinct incapable ids to the budget. The capable pod is live and
    /// polling all the while. So this budget may only terminate a task when
    /// the recorded miss set **covers the live fleet for the task's queue**.
    /// That fleet is the `harvest_workers` rows with a fresh heartbeat that
    /// advertise the queue. That liveness window is **not** the poison-pill
    /// one: it is
    /// [`crate::worker::capability_miss_fleet_stale_secs`], which is
    /// `2 × worker_heartbeat_interval` **floored at 120 s**
    /// ([`crate::worker::CAPABILITY_MISS_MIN_FLEET_STALE_SECS`]). The reclaimer
    /// and the broken-session scanner judge rows they own, with a window they
    /// chose. This query judges *peers*, and nothing in `harvest_workers`
    /// records their cadence. So a fast-heartbeating claimant must not declare
    /// a healthy peer on a slower cadence dead. At the default 5 s cadence the
    /// two windows are 120 s and 10 s.
    ///
    /// The timing consequence: after a pod dies, its row holds the evidence at
    /// "a capable peer may exist" for up to 120 s. In that interval **both**
    /// evidence-derived bounds are withheld: this fleet-covering one *and* the
    /// distinct-worker one. The absolute release ceiling (`10 ×` the budget)
    /// still fires, so AC3 holds. But a task whose fleet cannot be shown
    /// covered waits on that ceiling, not on `max_redeliveries`. The delay
    /// costs redeliveries, never the run. Tuning `worker_heartbeat_interval`
    /// *below* 60 s does not shorten it. While any live worker there has never
    /// missed the task, this bound is withheld.
    ///
    /// Two consequences follow. First, the effective bound is
    /// `max(N, live fleet size)` redeliveries. "No worker here has the
    /// handler" cannot be proven in fewer redeliveries than there are workers
    /// to ask. Second, a fleet whose workers are not registered at all falls
    /// back to bounding on `N` alone. Heartbeats can be disabled, or the
    /// workers can advertise a different queue name. The escalation reason
    /// then says so and claims no fleet conclusion.
    ///
    /// A *second* bound on **total** releases keeps `N` a real maximum for the
    /// common small deployment. Once the registry confirms every live worker on
    /// the queue has missed the task, the distinct set cannot grow. With a
    /// fleet smaller than the budget, the distinct bound is then unreachable.
    /// One incapable worker pins `distinct_after` at 1 forever. So this bound
    /// escalates at `N` total releases, but only on that same fleet-covering
    /// evidence. Without that evidence, a single worker could exhaust the
    /// budget by winning the claim race repeatedly. The distinct count exists
    /// to prevent exactly that.
    ///
    /// Only a third, **ungated** absolute ceiling of `10 ×` this value remains.
    /// It covers the cases that neither gated bound can reach. One is a fleet
    /// the registry cannot describe at all. The other is a live worker that
    /// never claims, which keeps the evidence at "a capable peer may exist".
    /// That withholds *both* gated bounds. The ceiling reports the counts it
    /// observed, not a fleet-wide conclusion. The sustained-release alert
    /// fires long before it.
    ///
    /// Every path that proves the claiming worker *was* capable resets both the
    /// set and the total. So they measure **consecutive** misses, the same
    /// semantics [`poison_pill_threshold`] has for crashes.
    ///
    /// Defaults to **5**. Set to `0` to escalate on the **first** miss (the
    /// pre-#804 fail-fast behaviour). This is *not* an "unlimited releases"
    /// switch. Releasing forever would let a genuinely unregistered type
    /// bounce indefinitely, which is exactly what the budget bounds.
    ///
    /// [`poison_pill_threshold`]: Self::poison_pill_threshold
    pub capability_miss_max_redeliveries: u32,
    /// Maximum wall-clock time a single workflow-task dispatch may run before
    /// the worker reclaims the concurrency slot (issue #494).
    ///
    /// A `#[workflow]` body that neither suspends nor completes within this
    /// budget has its dispatch abandoned. Its semaphore permit is released for
    /// other tasks, and the task row resets to `PENDING` for a later attempt.
    /// Deterministic replay lets a transient slow dispatch recover safely on
    /// retry.
    ///
    /// After `poison_pill_threshold` consecutive timeouts for one execution,
    /// the task escalates to the dead-letter queue instead of a re-queue. So a
    /// permanently stuck workflow body never loops forever.
    ///
    /// Defaults to **10 seconds**. Set to [`Duration::ZERO`] to disable
    /// (workflow tasks run without a wall-clock budget — the behaviour before
    /// this field was added). Protection is **on by default**.
    pub workflow_task_timeout: Duration,
    /// Maximum re-dispatches, with backoff, of a workflow whose handler
    /// **panics** (unwinds) (issue #782). After that, the run fails terminally
    /// with a typed `HandlerPanic` error.
    ///
    /// A caught workflow-body panic is recoverable and non-terminal for the
    /// first `workflow_panic_max_attempts` strikes. So a bad deploy can be
    /// hotfixed and redeployed before in-flight runs fail. Once the budget is
    /// exhausted (a permanent panic bug), the run fails terminally. That bounds
    /// the re-dispatch churn.
    ///
    /// The strike counter is **in-process and per-worker-instance**, so it
    /// resets on worker restart/redeploy. This is intentional. A redeploy of
    /// fixed code gets a fresh budget, which is the "buy time to hotfix" goal.
    /// A single long-lived worker still terminates a permanently panicking run
    /// after this many consecutive strikes.
    ///
    /// Defaults to **3**. Set to `0` to fail terminally on the **first** panic
    /// (no panic-retry).
    pub workflow_panic_max_attempts: u32,
    /// Maximum wall-clock time a workflow execution may stay paused before the
    /// bounded-pause auto-resume scanner force-resumes it with
    /// `actor = "auto-resume(timeout)"` (issue #383).
    ///
    /// This prevents orphaned-pause backlogs when an operator pauses a workflow
    /// during an incident and never resumes it. Defaults to **24 hours**.
    pub max_workflow_pause_duration: Duration,
    /// Capability labels for hardware-aware and regional routing (issue #382).
    pub labels: std::collections::HashMap<String, String>,
    /// Hard ceiling on the number of history events a workflow may accumulate
    /// before the server terminates it (issue #493).
    ///
    /// When `Some(n)`, any `RUNNING` execution whose recorded event count
    /// reaches `n` is failed with a machine-readable `WorkflowFailed` event
    /// (`"history_ceiling_exceeded: event count {n} >= ceiling {n}"`).
    /// This is a server-side safety net for workflows that do not cooperate
    /// with `ctx.should_continue_as_new()`.
    ///
    /// Defaults to `None` (disabled).
    pub max_workflow_history_events: Option<u64>,
    /// Default maximum wait before a debounced workflow start is forced to fire,
    /// even if the burst has not settled (issue #499).
    ///
    /// Applied when a `DebouncePolicy.max_wait` is `None`. Prevents a
    /// continuously-retriggered workflow from being deferred indefinitely.
    ///
    /// Defaults to **1 hour**. Override via `with_default_debounce_max_wait`.
    pub default_debounce_max_wait: Duration,
    /// Lease TTL for a held durable mutex (`ctx.mutex`, issue #691).
    ///
    /// The lease scanner reclaims a lock whose lease has elapsed. The holder's
    /// own decision cycles renew it forward. It must exceed the worst-case
    /// wall-clock time inside one held critical section. That is the interval
    /// between the decision cycles that renew the lease. See the `mutex`
    /// module's lease contract.
    ///
    /// Defaults to **60 seconds**. Override via `with_mutex_lease_ttl`.
    pub mutex_lease_ttl: Duration,
    /// Opt-in adaptive dispatch-slot tuner (issue #548).
    ///
    /// When `Some`, both dispatch semaphores (`max_concurrent_workflows` /
    /// `max_concurrent_activities`) are auto-resized within
    /// `[SlotTunerConfig::min_slots, SlotTunerConfig::max_slots]`, driven by
    /// in-process slot utilization, worker DB-pool pressure, and recent
    /// dispatch-wait latency. The controller never resizes below `min_slots`
    /// (liveness floor) or above `max_slots` (hard safety cap). A shrink only
    /// withholds *new* permits. It never cancels or reclaims a dispatched
    /// task, so graceful shutdown and draining are unaffected.
    ///
    /// **Defaults to `None`: byte-for-byte identical fixed-concurrency
    /// behaviour** — the worker uses `max_concurrent_workflows` /
    /// `max_concurrent_activities` exactly as it does today. Set via
    /// `with_slot_tuner`.
    pub slot_tuner: Option<crate::slot_tuner::SlotTunerConfig>,
    #[cfg(feature = "db")]
    /// Optional sharded database pool for exact shard routing.
    pub sharded_pool: Option<crate::shard::ShardedDbPool>,
    /// Advertised worker-session capacity (issue #606): the maximum number
    /// of `ctx.create_session(...)` sessions this worker will host
    /// concurrently. Opening a session consumes one slot; ending it
    /// (`Session::complete()`) or the broken-session scanner reclaiming a
    /// dead/expired session releases it.
    ///
    /// **Defaults to `0`: sessions disabled, zero behavior change** for
    /// existing deployments. Set via `with_max_concurrent_sessions`.
    pub max_concurrent_sessions: i32,
    /// Rows examined per shard, per scanner tick, by the lazy payload-codec
    /// re-encryption sweep (issue #948).
    ///
    /// This is the sweep's **rate limiter**. Raise it to convert stored history
    /// faster. Lower it to reduce the load of a rotation on the scanner
    /// connection. Set it to `0` to stop the sweep without a redeploy. Without
    /// a keyed codec, the sweep issues no statement at all. So this costs
    /// nothing on a deployment without key rotation. Set via
    /// `with_codec_rotation_batch_size`.
    pub codec_rotation_batch_size: i64,
    /// Per-shard scanner election, cadence, and batch size (issue #1795).
    ///
    /// By default one replica per shard runs the timeout checker. The others
    /// stand by and take over within the lease TTL. Set via
    /// `with_scanner_config`.
    pub scanner: crate::scanner_lease::ScannerConfig,
    /// Per-activity-type retry budgets (issue #1793).
    ///
    /// **On by default.** Every activity type gets the default
    /// [`RetryBudgetPolicy`](crate::policy::RetryBudgetPolicy). The default
    /// has a 10 % ratio, 10 tokens of capacity and 1 refill token each second.
    /// An empty budget defers a retry and never drops it. Use
    /// [`RetryBudgetConfig::disabled`](crate::retry_budget::RetryBudgetConfig::disabled)
    /// to turn it off. Set via `with_retry_budget`.
    ///
    /// The Postgres worker enforces the budget. Local activities and the
    /// `autumn-harvest-sqlite` backend do not use it.
    pub retry_budget: crate::retry_budget::RetryBudgetConfig,
    /// Per-activity-type adaptive concurrency limits (issue #1836).
    ///
    /// **Off by default.** A limited type has a cap on its in-flight
    /// attempts on this worker. The cap follows the handler latency and the
    /// retryable failures. At the cap, the worker claims no more tasks of
    /// that type. Set via `with_adaptive_limit`.
    ///
    /// The Postgres worker enforces the limit. Local activities and the
    /// `autumn-harvest-sqlite` backend do not use it.
    pub adaptive_limit: crate::adaptive_limit::AdaptiveLimitConfig,
    /// Holds deferrable activity types while a cost signal is high
    /// (autumn#1720).
    ///
    /// **Off by default.** While the signal is high, the worker claims no
    /// task of a held type. The task stays `PENDING` and uses no attempt.
    /// Set via `with_cost_hold`. See [`crate::cost_hold`].
    ///
    /// The Postgres worker enforces the hold. Local activities and the
    /// `autumn-harvest-sqlite` backend do not use it.
    pub cost_hold: Option<crate::cost_hold::CostHold>,
}

/// Drop duplicate shard ids, preserving first-occurrence order (issue #797).
///
/// A duplicate entry in [`WorkerConfig::shard_assignments`] is never useful
/// and is actively harmful. The worker fans its per-shard control loops out
/// over the assignment list one-to-one. So `[0, 0]` spawns **two** timeout
/// checkers, **two** poison-pill reclaimers, and **two** pause auto-resumers
/// against the *same* database. Each pair scans identical rows. That doubles
/// enforcement passes, connection pressure, and DB load for no added coverage.
///
/// The duplicates also share one `harvest.scanner.tick` series, because they
/// share the `scanner` and `shard` label values. So a healthy duplicate keeps
/// `rate(...) > 0` and masks its wedged twin from the
/// `harvest_scanner_stalled` alert. Deduplication at the config boundary fixes
/// the root cause. An owner-id metric label would only hide the symptom, and
/// it is unbounded. The registry's owner ids are monotonic and never reused.
/// So a label of them violates the ADR-0001 §7 bounded-label rule in any
/// process that restarts a runtime.
///
/// First-occurrence order is preserved rather than sorting, so a deliberate
/// polling order stays intact.
#[must_use]
pub fn dedup_shard_assignments(shards: Vec<ShardId>) -> Vec<ShardId> {
    let mut seen = std::collections::BTreeSet::new();
    shards
        .into_iter()
        .filter(|shard| seen.insert(*shard))
        .collect()
}

/// Resolve a worker's **effective** shard assignments (issue #961, AC1).
///
/// An **empty** [`WorkerConfig::shard_assignments`] means *auto*: cover every
/// shard this process actually has a pool for. Before issue #961 the default
/// was a literal `[ShardId::new(0)]`. A multi-shard deployment that never
/// called [`WorkerConfig::with_shard_assignments`] then drained only shard 0.
/// Workflows routed to every other shard sat permanently undispatched. That
/// is the silent failure #961 closes.
///
/// Resolution rules:
/// - **Non-empty explicit** → [`dedup_shard_assignments`] of the operator's
///   list, verbatim order. An explicit assignment is a deliberate decision (the
///   one-worker-process-per-shard shape) and is never widened.
/// - **Empty + a sharded pool** → every shard id in the pool, ascending, so the
///   round-robin poll order is deterministic across restarts.
/// - **Empty + no pool** → **empty**, preserved verbatim. There is no shard
///   identity to resolve. A fabricated `[ShardId::new(0)]` would assert a
///   shard number this process never established. That is the write-side
///   twin of issue #1150. Its read-side consumers all normalize the empty
///   array as "covers whatever shard the row was read from".
///   [`crate::shard::ShardRouter`] also accepts an arbitrary default shard,
///   so `0` is not a safe stand-in even for a single-shard deployment.
///   Single-shard stays byte-for-byte unchanged (AC7) because the poll loop's
///   shard is an `Option` and `harvest.shard.dispatched` is emitted only when
///   the worker has a shard identity.
///
/// Deriving from the **pool**, not the router's writable set, is deliberate.
/// The pool is what this process can physically reach. So an auto-resolved
/// assignment can never trip `worker::missing_assigned_shard_pools`.
/// `runner.rs`'s `missing_router_shards` check refuses startup when a router
/// shard has no pool. So in any startable deployment the pool is a superset
/// of the writable set. The pool also covers *draining*
/// (readable-but-not-writable) shards, which still hold in-flight work.
#[must_use]
pub fn resolve_shard_assignments(explicit: Vec<ShardId>, pool_shards: &[ShardId]) -> Vec<ShardId> {
    let explicit = dedup_shard_assignments(explicit);
    if !explicit.is_empty() {
        return explicit;
    }
    if pool_shards.is_empty() {
        // No pool => no shard identity to resolve. PRESERVE the empty list
        // rather than fabricating `[ShardId::new(0)]` (issue #961).
        //
        // A plain `DbPool` carries no shard number, so a worker here genuinely
        // does not know which logical shard its database is. Registering `[0]`
        // would *claim* shard 0 specifically, which is false whenever the
        // deployment's single/default shard is numbered anything else --
        // `ShardRouter::new` accepts an arbitrary `default_shard`. Shard health
        // and queue coverage would then report no worker for the shard this
        // process is actually draining. That is the write-side twin of the
        // read-side bug issue #1150 fixed. `shard_fanout::worker_covers_shard`
        // normalizes an empty registration as "covers whatever shard this
        // database is", so this case reads correctly.
        //
        // Empty is also the shape the rest of the worker expects for a legacy
        // single-shard worker. It yields an empty `shard_targets`. Its
        // `[] => pool` arms resolve to the caller's default pool in the claim
        // path, the listener path and the WASM seed path (issue #965).
        return Vec::new();
    }
    let mut auto: Vec<ShardId> = pool_shards.to_vec();
    auto.sort_unstable();
    auto.dedup();
    auto
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            queues: vec!["default".to_string()],
            queue_weights: std::collections::HashMap::new(),
            fairness_keys: false,
            notification_database_url: None,
            shard_notification_database_urls: Vec::new(),
            max_concurrent_workflows: 20,
            max_concurrent_activities: 50,
            max_concurrent_claims: DEFAULT_MAX_CONCURRENT_CLAIMS,
            claim_slots_per_shard: None,
            claim_batch_max: std::num::NonZeroU8::new(DEFAULT_CLAIM_BATCH_MAX),
            claim_lean: true,
            eager_activity_start: true,
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            workflow_cache_size: 1000,
            workflow_cache_bytes: DEFAULT_WORKFLOW_CACHE_BYTES,
            resident_workflows: true,
            owner_disk_cache: None,
            owner_disk_cache_min_events: DEFAULT_OWNER_DISK_CACHE_MIN_EVENTS,
            owner_entity_sql: false,
            sticky_timeout: DEFAULT_STICKY_TIMEOUT,
            cancellation_grace_period: Duration::from_secs(5),
            shard_assignments: Vec::new(),
            max_local_activity_start_to_close: Duration::from_secs(60),
            default_activity_retry_policy: None,
            default_activity_start_to_close: Some(DEFAULT_ACTIVITY_START_TO_CLOSE),
            retry_after_ceiling: DEFAULT_RETRY_AFTER_CEILING,
            worker_heartbeat_interval: Duration::from_secs(5),
            build_id: String::new(),
            deployment_name: None,
            query_timeout: Duration::from_secs(5),
            priority_aging_secs: None,
            dr_fencing: crate::replication::DrFencing::Auto,
            replication_sample_interval: Duration::from_secs(15),
            replication_watermark_retain: Duration::from_secs(3600),
            gauge_sample_interval: DEFAULT_GAUGE_SAMPLE_INTERVAL,
            replication_slot_prefix: crate::replication::DEFAULT_DR_SLOT_PREFIX.to_string(),
            max_workflow_start_delay: DEFAULT_MAX_WORKFLOW_START_DELAY,
            unknown_target_grace_window: Duration::from_secs(5),
            poison_pill_threshold: crate::workflow_task_timeout::DEFAULT_POISON_PILL_THRESHOLD,
            capability_miss_max_redeliveries: 5,
            workflow_task_timeout: crate::workflow_task_timeout::DEFAULT_WORKFLOW_TASK_TIMEOUT,
            workflow_panic_max_attempts: 3,
            max_workflow_pause_duration: DEFAULT_MAX_WORKFLOW_PAUSE_DURATION,
            labels: std::collections::HashMap::new(),
            max_workflow_history_events: None,
            default_debounce_max_wait: DEFAULT_DEBOUNCE_MAX_WAIT,
            mutex_lease_ttl: crate::mutex::DEFAULT_MUTEX_LEASE_TTL,
            slot_tuner: None,
            #[cfg(feature = "db")]
            sharded_pool: None,
            max_concurrent_sessions: 0,
            codec_rotation_batch_size: crate::codec_rotation::CODEC_ROTATION_DEFAULT_BATCH,
            scanner: crate::scanner_lease::ScannerConfig::default(),
            retry_budget: crate::retry_budget::RetryBudgetConfig::default(),
            adaptive_limit: crate::adaptive_limit::AdaptiveLimitConfig::disabled(),
            cost_hold: None,
        }
    }
}
