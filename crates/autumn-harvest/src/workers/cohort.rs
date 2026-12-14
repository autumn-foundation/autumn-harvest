//! The worker cohort key and the policies that it covers.

/// The cohort key of a worker (issue #1815): a JSON object of everything that
/// decides which tasks the worker can claim, and in which mix.
///
/// - `queues`: without weights, the sorted queue list. Such a worker claims
///   from all its queues in one query. With weights, the sorted
///   `[queue, weight]` pairs with a positive weight, duplicates kept, and the
///   zero-weight queues in their configured order. Such a worker tries its
///   queues in a weighted order, so its task mix follows the weights. A
///   listed-twice queue is drawn more often. Zero-weight queues are tried
///   last, in that order. A queue missing from the map has weight 1, as
///   [`effective_queue_weights`](crate::queue_fairness::effective_queue_weights)
///   gives. An entry for a queue the worker does not poll is ignored.
/// - `build_id`: the claim predicate routes a task with `required_build_id`
///   only to a matching build.
/// - `labels`: the claim predicate matches `required_capabilities` against
///   these labels, sorted by key.
/// - `sessions`: the worker's session capacity. Session member activities are
///   pinned to the session's host, so only a worker with capacity gets them.
/// - `priority_aging_secs`, `fairness_keys` and `ineligible_activities`: the
///   claim query orders and filters tasks by them.
/// - `slots`: the worker's [`SlotPolicy`]. A worker with no slot for one kind
///   claims only the other. Under load, the claim gate gives each worker a
///   task mix that follows its slots, so two sizes are two cohorts.
/// - `circuit_breakers`: each activity with a breaker policy, with that
///   policy. Such an activity skips the claim-time rate-limit gate, and its
///   breaker fails it fast while open. The open state stays out of the key.
/// - `dispatch_channel`: the shards whose claims a dispatch channel serves.
///   A channel orders delivery by priority and ignores `queue_weights`. The
///   Postgres claim applies the weights. A multi-shard worker can use a
///   channel on some shards only. So each route set gives its own task mix.
/// - `retry_budgets`: the retry-budget policy of each registered activity. A
///   tighter budget defers more retries, so the worker runs fewer of them.
/// - `adaptive_limits`: the adaptive-limit policy of each registered activity.
///   A type at its limit is left out of the claim, so the limit shapes the
///   task mix.
/// - `outcome_window_ms` and `peer_stale_secs`: both follow the heartbeat
///   interval. Workers with two windows compare two time ranges, and workers
///   with two freshness limits can disagree on the live peer set.
/// - `execution`: the workflow cache, the task budgets, the panic limit and
///   the cancellation grace period. See [`ExecutionPolicy`].
/// - `payload`: the payload caps, the history policy, the offloader, the codec
///   keys and the interceptors. See [`PayloadPolicy`].
///
/// So workers on two builds are not compared during a rolling deployment. A
/// build that fails everywhere is a fleet alert, not a gray failure.
pub fn worker_cohort(policy: &CohortPolicy<'_>) -> String {
    let CohortPolicy {
        queues,
        queue_weights: weights,
        build_id,
        labels,
        slots,
        session_slots,
        priority_aging_secs,
        fairness_keys,
        ineligible_activities,
        shard_assignments,
        registered_workflows,
        registered_activities,
        circuit_breakers,
        dispatch_channel,
        retry_budgets,
        adaptive_limits,
        outcome_window,
        peer_stale_secs,
        execution,
        payload,
    } = policy;
    let routing = if weights.is_empty() {
        let mut names: Vec<&str> = queues.iter().map(String::as_str).collect();
        names.sort_unstable();
        names.dedup();
        serde_json::json!(names)
    } else {
        // The weighted draw keeps every entry, so a listed-twice queue is
        // drawn more often and keeps its multiplicity here. Zero-weight queues
        // are tried last in their configured order, so that order stays too.
        let pairs = crate::queue_fairness::effective_queue_weights(queues, weights);
        let (fallback, mut drawn): (Vec<_>, Vec<_>) =
            pairs.into_iter().partition(|(_, weight)| *weight == 0);
        drawn.sort_unstable();
        let fallback: Vec<&str> = fallback.into_iter().map(|(queue, _)| queue).collect();
        serde_json::json!({ "drawn": drawn, "fallback": fallback })
    };
    let labels: std::collections::BTreeMap<&str, &str> = labels
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let mut shards: Vec<i32> = shard_assignments
        .iter()
        .map(|shard| shard.as_i32())
        .collect();
    shards.sort_unstable();
    shards.dedup();
    let budgets = budget_policies(retry_budgets, registered_activities);
    serde_json::json!({
        "queues": routing,
        "build_id": build_id,
        "labels": labels,
        "slots": slots.key(),
        "sessions": (*session_slots).max(0),
        "priority_aging_secs": priority_aging_secs,
        "fairness_keys": fairness_keys,
        "ineligible_activities": sorted_names(ineligible_activities),
        "shards": shards,
        "workflows": sorted_names(registered_workflows),
        "activities": sorted_names(registered_activities),
        "circuit_breakers": breaker_policies(circuit_breakers),
        "dispatch_channel": sorted_shards(dispatch_channel),
        "retry_budgets": budgets,
        "adaptive_limits": limit_policies(adaptive_limits, registered_activities),
        "outcome_window": duration_key(*outcome_window),
        "peer_stale_secs": peer_stale_secs,
        "execution": execution.key(),
        "payload": payload.key(),
    })
    .to_string()
}

/// The retry-budget policy of each registered activity, sorted by name, for a
/// cohort key. An activity without a budget has `null`.
fn budget_policies(
    config: &crate::retry_budget::RetryBudgetConfig,
    activities: &[String],
) -> Vec<serde_json::Value> {
    sorted_names(activities)
        .into_iter()
        .map(|name| {
            let policy = config.policy_for(name).map(|policy| {
                serde_json::json!([policy.ratio, policy.max_tokens, policy.min_retries_per_sec])
            });
            serde_json::json!([name, policy])
        })
        .collect()
}

/// The adaptive-limit policy of each registered activity, sorted by name, for
/// a cohort key (issue #1815). An activity without a limit has `null`.
fn limit_policies(
    config: &crate::adaptive_limit::AdaptiveLimitConfig,
    activities: &[String],
) -> Vec<serde_json::Value> {
    sorted_names(activities)
        .into_iter()
        .map(|name| serde_json::json!([name, config.policy_for(name)]))
        .collect()
}

/// Each activity with a circuit-breaker policy and that policy, sorted by
/// name, for a cohort key. The open mode is part of the policy, because it
/// decides whether an open breaker defers or fails an attempt (issue #1809).
fn breaker_policies(
    registry: &crate::circuit_breaker::CircuitBreakerRegistry,
) -> Vec<serde_json::Value> {
    registry
        .tracked_activity_names()
        .iter()
        .filter_map(|name| {
            registry.policy(name).map(|policy| {
                serde_json::json!([
                    name,
                    policy.failure_threshold,
                    duration_key(policy.window),
                    duration_key(policy.cooldown),
                    policy.open_mode,
                ])
            })
        })
        .collect()
}

/// `duration` for a cohort key, as `[secs, subsec_nanos]` (issue #1815).
///
/// A deadline decides an outcome to the nanosecond, so the key keeps the full
/// duration. The pair cannot overflow, unlike a single nanosecond count.
pub fn duration_key(duration: std::time::Duration) -> serde_json::Value {
    serde_json::json!([duration.as_secs(), duration.subsec_nanos()])
}

/// `shards`, sorted and deduplicated, for a cohort key.
fn sorted_shards(shards: &[i32]) -> Vec<i32> {
    let mut shards = shards.to_vec();
    shards.sort_unstable();
    shards.dedup();
    shards
}

/// `names`, sorted and deduplicated, for a cohort key.
fn sorted_names(names: &[String]) -> Vec<&str> {
    let mut names: Vec<&str> = names.iter().map(String::as_str).collect();
    names.sort_unstable();
    names.dedup();
    names
}

/// The settings that decide which tasks a worker can claim, and in which mix
/// (issue #1815). [`worker_cohort`] keys a worker's cohort on all of them.
///
/// The fields mirror the inputs of
/// [`queue::claim_task_of_kind_on_shard`](crate::queue::claim_task_of_kind_on_shard)
/// and of the poll loop around it. Two inputs stay out on purpose. The worker
/// id is unique to each worker. The state of its circuit breakers is the
/// worker's own health, which the comparison measures. Their policies are
/// configuration, so they are in. A new claim input belongs here.
#[derive(Debug, Clone)]
pub struct CohortPolicy<'a> {
    /// The queues the worker polls.
    pub queues: &'a [String],
    /// The worker's `queue_weights`.
    pub queue_weights: &'a std::collections::HashMap<String, u32>,
    /// The worker's build id.
    pub build_id: &'a str,
    /// The worker's capability labels.
    pub labels: &'a std::collections::HashMap<String, String>,
    /// The worker's slots per task kind.
    pub slots: SlotPolicy,
    /// The worker's session capacity.
    pub session_slots: i32,
    /// The worker's priority aging, which orders a mixed-priority backlog.
    pub priority_aging_secs: Option<u32>,
    /// Whether the worker claims with fairness keys (issue #1976). A fair claim
    /// orders a shared queue by tenant, so it takes a different task mix.
    pub fairness_keys: bool,
    /// Activities the worker does not claim, because its labels do not meet
    /// their requirements.
    pub ineligible_activities: &'a [String],
    /// The shards the worker claims from. Each shard holds its own tasks.
    pub shard_assignments: &'a [crate::types::ShardId],
    /// The workflows the worker has handlers for. A task without a handler is
    /// released, so it never counts.
    pub registered_workflows: &'a [String],
    /// The activities the worker has handlers for.
    pub registered_activities: &'a [String],
    /// The worker's circuit breakers. Only their policies enter the key.
    pub circuit_breakers: &'a crate::circuit_breaker::CircuitBreakerRegistry,
    /// The shards on which the worker reads task references from a dispatch
    /// channel. The Postgres claim serves every other shard.
    pub dispatch_channel: &'a [i32],
    /// The worker's retry budgets. The key holds the policy of each
    /// registered activity.
    pub retry_budgets: &'a crate::retry_budget::RetryBudgetConfig,
    /// The worker's adaptive concurrency limits. The key holds the policy of
    /// each registered activity. The live limit is the worker's own health,
    /// so it stays out.
    pub adaptive_limits: &'a crate::adaptive_limit::AdaptiveLimitConfig,
    /// How long the worker keeps task outcomes: see
    /// [`crate::worker_outlier::window_max_age`].
    pub outcome_window: std::time::Duration,
    /// How old a peer row may be and still count, in seconds.
    pub peer_stale_secs: i64,
    /// The worker settings that decide how a claimed task runs.
    pub execution: ExecutionPolicy,
    /// The registry settings that decide whether a task's payloads pass.
    pub payload: PayloadPolicy,
}

/// The registry settings that decide whether a task's payloads pass, and so
/// its outcome and its latency (issue #1815).
///
/// The worker enforces each cap itself. An oversized activity result fails
/// the attempt, and an oversized input or signal fails the workflow task that
/// sends it. The history policy decides when a workflow continues as new or
/// fails on its hard cap. An offloader moves a large payload out instead of
/// failing it. An interceptor can change any outcome.
///
/// The registered codec key ids are not here: they can change at runtime, so
/// [`OutlierProbe::cohort_key`](crate::workers::OutlierProbe::cohort_key) reads them on every tick.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PayloadPolicy {
    /// `max_activity_input_bytes`.
    pub max_activity_input_bytes: u64,
    /// `max_workflow_input_bytes`.
    pub max_workflow_input_bytes: u64,
    /// `max_activity_result_bytes`.
    pub max_activity_result_bytes: u64,
    /// `max_signal_payload_bytes`.
    pub max_signal_payload_bytes: u64,
    /// `max_current_details_bytes`.
    pub max_current_details_bytes: usize,
    /// The history policy's continue-as-new event threshold.
    pub continue_as_new_threshold: u64,
    /// The history policy's event hard cap.
    pub event_hard_cap: Option<u64>,
    /// The history policy's byte hard cap.
    pub byte_hard_cap: Option<u64>,
    /// The history policy's history-bloat warning fraction.
    pub history_bloat_warn_fraction: f64,
    /// Whether the history policy records decision boundaries (issue
    /// #1833). Each persist then appends one more event, so tasks write more
    /// and the history reaches its caps sooner.
    pub decision_boundaries: bool,
    /// The fleet-wide workflow execution timeout ceiling. It caps a run's
    /// dispatch deadline and a continue-as-new successor's timeout.
    pub max_workflow_execution_timeout: Option<std::time::Duration>,
    /// The history policy's continue-as-new deadline fraction.
    pub continue_as_new_deadline_fraction: f64,
    /// The payload offloader's threshold. `None` without an offloader.
    pub offload_threshold: Option<u64>,
    /// The payload offloader's store id. `None` without an offloader. Replay
    /// rejects an envelope that another store wrote.
    pub offload_store_id: Option<String>,
    /// The `policy()` of each activity interceptor, in chain order.
    pub activity_interceptors: Vec<String>,
    /// The execution policy of each registered activity, sorted by name. It
    /// holds the effective payload caps and whether the activity runs locally.
    /// It also holds the rate limit, the concurrency limit and any WASM
    /// binding.
    pub activities: Vec<(String, serde_json::Value)>,
    /// The registry defaults a local activity runs with: its retry policy, its
    /// start-to-close timeout and the retry-after ceiling. A local activity has
    /// no task row, so the worker applies its own defaults.
    pub local_activity_defaults: serde_json::Value,
    /// The module host's policy with the `hot-code-swap` feature: capabilities,
    /// limits, activity allowlist and queue-override permission. A refusal or
    /// an exhausted limit fails the workflow.
    pub module_host: serde_json::Value,
    /// The policy of each registered workflow, sorted by name: its effective
    /// input cap and whether it is a unified DAG. The worker enforces the cap,
    /// and a continue-as-new into a DAG is refused.
    pub workflows: Vec<(String, serde_json::Value)>,
    /// Each declarative query and update handler, sorted. The task context
    /// carries the handlers of its workflow, and a worker without a handler
    /// fails a request that a peer runs.
    pub declarative_handlers: Vec<serde_json::Value>,
    /// The workflow log policy as `[max_lines, max_message_bytes]`. `Null`
    /// when workflow logs are off. A worker with logs on persists each line
    /// inside the task.
    pub workflow_log_policy: serde_json::Value,
}

impl PayloadPolicy {
    fn key(&self) -> serde_json::Value {
        serde_json::json!({
            "max_activity_input_bytes": self.max_activity_input_bytes,
            "max_workflow_input_bytes": self.max_workflow_input_bytes,
            "max_activity_result_bytes": self.max_activity_result_bytes,
            "max_signal_payload_bytes": self.max_signal_payload_bytes,
            "max_current_details_bytes": self.max_current_details_bytes,
            "continue_as_new_threshold": self.continue_as_new_threshold,
            "event_hard_cap": self.event_hard_cap,
            "byte_hard_cap": self.byte_hard_cap,
            "history_bloat_warn_fraction": self.history_bloat_warn_fraction,
            "decision_boundaries": self.decision_boundaries,
            "max_workflow_execution_timeout": self.max_workflow_execution_timeout.map(duration_key),
            "continue_as_new_deadline_fraction": self.continue_as_new_deadline_fraction,
            "offload_threshold": self.offload_threshold,
            "offload_store_id": self.offload_store_id,
            "activity_interceptors": self.activity_interceptors,
            "activities": self.activities,
            "local_activity_defaults": self.local_activity_defaults,
            "module_host": self.module_host,
            "workflows": self.workflows,
            "declarative_handlers": self.declarative_handlers,
            "workflow_log_policy": self.workflow_log_policy,
        })
    }
}

/// The worker settings that decide how a claimed task runs, and so its
/// outcome and its latency (issue #1815).
///
/// Each one changes what the outcome window records for the same task. The
/// workflow cache decides whether a task replays its full history. The two
/// budgets decide whether a task times out, and a timeout is a failure. The
/// panic limit and the poison-pill threshold decide how many failing attempts
/// run before quarantine. The cancellation grace period bounds how long a
/// cancelled activity unwinds before its outcome is recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionPolicy {
    /// `sticky_timeout`. Zero turns the workflow cache off.
    pub sticky_timeout: std::time::Duration,
    /// `workflow_cache_size`.
    pub workflow_cache_size: usize,
    /// `workflow_cache_bytes`. A small budget evicts long histories, so
    /// their tasks replay cold.
    pub workflow_cache_bytes: u64,
    /// `resident_workflows`.
    pub resident_workflows: bool,
    /// `workflow_task_timeout`.
    pub workflow_task_timeout: std::time::Duration,
    /// `max_local_activity_start_to_close`.
    pub max_local_activity_start_to_close: std::time::Duration,
    /// `workflow_panic_max_attempts`.
    pub workflow_panic_max_attempts: u32,
    /// `poison_pill_threshold`. The worker's timeout path quarantines a
    /// workflow task that times out this many times in a row.
    pub poison_pill_threshold: i32,
    /// `cancellation_grace_period`. A timed-out activity that ignores its
    /// cancellation runs this long before the timeout is recorded. So the
    /// period adds to the latency that the window records.
    pub cancellation_grace_period: std::time::Duration,
    /// `dr_fencing`. A fenced worker checks its shard generation in each
    /// claim query and before each history persist. That check adds to the
    /// latency that the window records.
    pub dr_fencing: bool,
    /// `max_concurrent_claims`. More claim loops fill the slots faster
    /// under a backlog, so tasks run under more load.
    pub claim_loops: usize,
}

impl Default for ExecutionPolicy {
    /// Test defaults. A worker passes its own settings.
    fn default() -> Self {
        Self {
            sticky_timeout: std::time::Duration::from_secs(10),
            workflow_cache_size: 1000,
            workflow_cache_bytes: crate::builder::DEFAULT_WORKFLOW_CACHE_BYTES,
            resident_workflows: false,
            workflow_task_timeout: std::time::Duration::from_secs(10),
            max_local_activity_start_to_close: std::time::Duration::from_secs(10),
            workflow_panic_max_attempts: 3,
            poison_pill_threshold: 3,
            cancellation_grace_period: std::time::Duration::from_secs(5),
            dr_fencing: false,
            claim_loops: crate::builder::DEFAULT_MAX_CONCURRENT_CLAIMS,
        }
    }
}

impl ExecutionPolicy {
    fn key(self) -> serde_json::Value {
        serde_json::json!({
            "sticky_timeout": duration_key(self.sticky_timeout),
            "workflow_cache_size": self.workflow_cache_size,
            "workflow_cache_bytes": self.workflow_cache_bytes,
            "resident_workflows": self.resident_workflows,
            "workflow_task_timeout": duration_key(self.workflow_task_timeout),
            "max_local_activity": duration_key(self.max_local_activity_start_to_close),
            "workflow_panic_max_attempts": self.workflow_panic_max_attempts,
            // Every threshold at or below 0 turns quarantine off, so they are
            // one setting.
            "poison_pill_threshold": self.poison_pill_threshold.max(0),
            "cancellation_grace_period": duration_key(self.cancellation_grace_period),
            "dr_fencing": self.dr_fencing,
            "claim_loops": self.claim_loops,
        })
    }
}

/// How a worker sizes its slots per task kind, as its cohort key records it
/// (issue #1815).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotPolicy {
    /// Fixed slots per kind. A kind with 0 slots is not claimed.
    Fixed {
        /// `max_concurrent_workflows`.
        workflow: usize,
        /// `max_concurrent_activities`.
        activity: usize,
    },
    /// A slot tuner sizes both kinds within one band, so the worker claims
    /// both kinds. Each kind starts at its configured maximum, clamped into
    /// the band, and the tuner resizes it from there.
    Tuned {
        /// The band floor, after normalization.
        min: usize,
        /// The band cap, after normalization.
        max: usize,
        /// The initial workflow target.
        workflow: usize,
        /// The initial activity target.
        activity: usize,
        /// The tuner's policy: see [`crate::slot_tuner::SlotTuner::policy`].
        tuner: String,
    },
}

impl SlotPolicy {
    /// The policy of a worker with these slot settings.
    ///
    /// A tuner clamps each configured maximum into its band and resizes it
    /// later, so the configured maximums do not describe a tuned worker.
    #[must_use]
    pub fn of(
        workflow_max: usize,
        activity_max: usize,
        tuner: Option<&crate::slot_tuner::SlotTunerConfig>,
    ) -> Self {
        tuner.map_or(
            Self::Fixed {
                workflow: workflow_max,
                activity: activity_max,
            },
            |config| {
                let (min, max) =
                    crate::slot_tuner::effective_band(config.min_slots, config.max_slots);
                Self::Tuned {
                    min,
                    max,
                    workflow: crate::slot_tuner::initial_target(workflow_max, min, max),
                    activity: crate::slot_tuner::initial_target(activity_max, min, max),
                    tuner: config.tuner.policy(),
                }
            },
        )
    }

    fn key(&self) -> serde_json::Value {
        match self {
            Self::Fixed { workflow, activity } => {
                serde_json::json!({ "workflow": workflow, "activity": activity })
            }
            Self::Tuned {
                min,
                max,
                workflow,
                activity,
                tuner,
            } => serde_json::json!({
                "tuned": {
                    "min": min,
                    "max": max,
                    "workflow": workflow,
                    "activity": activity,
                    "tuner": tuner,
                }
            }),
        }
    }
}
