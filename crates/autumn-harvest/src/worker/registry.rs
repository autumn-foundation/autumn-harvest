//! The handler registry of a worker.

#[cfg(test)]
use super::child_workflows::resolve_child_workflow_defaults;
use super::continue_as_new::resolve_cross_type_max_input_bytes;
#[cfg(feature = "hot-code-swap")]
use super::task_dispatch::module_host_policy;
#[cfg(test)]
use super::terminal_persist::{carried_concurrency_cap, resolve_workflow_concurrency};
use crate::context::{ActivityContext, SharedState, WorkflowHistoryPolicy, empty_shared_state};
#[cfg(feature = "owner-disk-cache")]
use crate::error::HarvestResult;
use crate::info::{ActivityInfo, QueryHandlerInfo, UpdateHandlerInfo, WorkflowInfo};
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// Stub dispatch fn for the internal worker-session acquire/release
/// activities (issue #606). `process_activity_task` always intercepts these
/// reserved names before it reads `registry.activities`. So this body is
/// unreachable in practice. It fails loudly if a future change breaks that
/// invariant.
pub(super) fn session_internal_stub_handler(
    _ctx: &ActivityContext,
    _input: serde_json::Value,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + '_>,
> {
    Box::pin(async move {
        Err(
            "internal session activity dispatched through the normal handler path; \
             this indicates an engine bug (process_activity_task should have \
             intercepted this reserved name first)"
                .to_string(),
        )
    })
}

/// Build the `ActivityInfo` registered for a reserved worker-session
/// activity name (issue #606) -- see [`session_internal_stub_handler`].
fn session_internal_activity_info(name: &'static str) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "autumn_harvest::sessions",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        default_schedule_to_close: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: None,
        handler: session_internal_stub_handler,
        input_schema: None,
        output_schema: None,
    }
}

/// Fast name-to-handler lookup for workflows and activities.
///
/// Built once at startup from the vectors produced by the `workflows![]` and
/// `activities![]` macros, then shared via `Arc` across all poll iterations.
pub struct HandlerRegistry {
    /// Workflow handlers indexed by name.
    pub workflows: crate::workflow_table::WorkflowTable<WorkflowInfo>,
    /// Activity handlers indexed by name.
    pub activities: HashMap<String, ActivityInfo>,
    /// Declarative query handlers (issue #346), indexed by `(workflow, name)`.
    pub query_handlers: Vec<QueryHandlerInfo>,
    /// Declarative update handlers (issue #346), indexed by `(workflow, name)`.
    pub update_handlers: Vec<UpdateHandlerInfo>,
    /// Declarative signal handler metadata (issue #610), indexed by
    /// `(workflow, name)`. Published for interface discovery; runtime push
    /// handlers register inside the workflow body.
    pub signal_handlers: Vec<crate::info::SignalHandlerInfo>,
    /// Shared typed state visible to workflow and activity handlers.
    state: SharedState,
    /// Telemetry bundle (trace-context propagator + metrics recorder) applied
    /// around every dispatch.
    telemetry: Arc<crate::telemetry::TelemetryConfig>,
    /// History-size thresholds visible to workflow contexts.
    history_policy: WorkflowHistoryPolicy,
    /// Maximum allowed bytes for a single activity input payload (enforced at schedule time).
    pub max_activity_input_bytes: u64,
    /// Maximum allowed bytes for a child workflow input payload (enforced at schedule time).
    pub max_workflow_input_bytes: u64,
    /// Maximum allowed bytes for a single activity result payload (enforced at completion time).
    pub max_activity_result_bytes: u64,
    /// Maximum allowed bytes for a signal payload (enforced at signal-send time).
    pub max_signal_payload_bytes: u64,
    /// Per-activity circuit breakers (issue #369), shared with the management
    /// API so both the worker dispatch path and operators observe the same
    /// in-process state. Built from the registered activities' declared
    /// [`CircuitBreakerPolicy`](crate::policy::CircuitBreakerPolicy)s.
    circuit_breakers: Arc<crate::circuit_breaker::CircuitBreakerRegistry>,
    /// Per-activity-type retry budgets (issue #1793). On by default.
    retry_budgets: Arc<crate::retry_budget::RetryBudgetRegistry>,
    /// Per-activity-type adaptive concurrency limits (issue #1836). Off by
    /// default.
    pub(super) adaptive_limits: Arc<crate::adaptive_limit::AdaptiveLimitRegistry>,
    /// Holds the deferrable activity types while a cost signal is high
    /// (autumn#1720). `None` holds nothing.
    cost_hold: Option<crate::cost_hold::CostHold>,
    /// The owner tenures of this worker, one per decision partition (issue
    /// #2251). Empty until the acquisition loop of issue #2252 fills it. A
    /// decision of a held partition fences its commit with the tenure.
    decision_owner: Arc<crate::decision_owner::OwnedPartitions>,
    /// The directory of the owner-local disk cache (issue #2258). `None`
    /// turns the cache off.
    owner_disk_cache_dir: Option<std::path::PathBuf>,
    /// The fewest events that a run needs before the disk cache keeps it.
    pub(super) owner_disk_cache_min_events: usize,
    /// Whether the disk cache keeps an entity projection (issue #2260).
    pub(super) owner_entity_sql: bool,
    /// The open disk cache. The workers of this registry share it, because
    /// a process can lock a directory only once.
    #[cfg(feature = "owner-disk-cache")]
    owner_disk_cache: std::sync::Mutex<Option<Arc<crate::owner_disk_cache::OwnerDiskCache>>>,
    /// Maximum byte length for `current_details` strings passed to the
    /// workflow context (issue #473). Default: 1 KiB.
    pub max_current_details_bytes: usize,
    /// Opt-in durable workflow-log sink policy (issue #790). `None` (the
    /// default) disables the sink: `ctx.logger()` stays tracing-only, no
    /// `RecordLog` command is ever pushed, and the worker performs no log write.
    pub workflow_log_policy: Option<crate::context::WorkflowLogPolicy>,
    /// Server-side ceiling on `workflow_attempt` (issue #523). `None` = no
    /// ceiling. Applied to scheduler-fired starts so automated fires respect
    /// the same operator-configured cap as API/manual starts.
    pub max_workflow_attempts_ceiling: Option<u32>,
    /// Server-side ceiling on the chain-scoped lifetime cap. It doubles as a
    /// fleet-wide chain default (issue #617). The HTTP paths resolve it per
    /// request from `api_state`. The scheduler tick is a core-crate component
    /// with no `api_state`, so it reads the value here. It then applies the
    /// fleet-wide chain default to scheduled runs. `None` = no chain cap
    /// applied fleet-wide.
    ///
    /// This differs on purpose from the per-run `execution_timeout` ceiling.
    /// The chain ceiling is a fleet-wide DEFAULT that must reach every start
    /// (AC4). The per-run ceiling also reaches the scheduler (issue #743),
    /// but it only caps a specified value.
    pub max_workflow_chain_timeout: Option<std::time::Duration>,
    /// Server-side ceiling on the per-run `execution_timeout` (issue #243).
    /// The HTTP start paths resolve it per request from `api_state`. The
    /// scheduler tick, buffered-drain and manual DAG trigger paths are
    /// core-crate components with no `api_state`, so they read it here. They
    /// then apply to scheduler-initiated starts the SAME fleet-wide ceiling
    /// that manual HTTP starts apply (issue #743). `None` = no ceiling
    /// applied fleet-wide.
    ///
    /// Unlike [`Self::max_workflow_chain_timeout`], this only CAPS a specified
    /// value. It is not a fleet-wide default when the workflow or DAG declares
    /// no `execution_timeout`. This mirrors the `(other, _) => other` clamp
    /// rule of the HTTP start paths in `execution.rs`.
    pub max_workflow_execution_timeout: Option<std::time::Duration>,
    /// Large-payload offloader (issue #524). `None` = no `PayloadStore`
    /// registered; all event writes/reads use the plain inline path unchanged.
    payload_offloader: Option<Arc<crate::payload_store::PayloadOffloader>>,
    /// Payload-codec registry (ADR-0003, issue #1243).
    ///
    /// Rides on the registry for the same reason as the offloader. Every event
    /// write and every history read must reach it. The registry is the one
    /// handle already threaded through all of them.
    /// Defaults to the identity registry, so a deployment that configures no
    /// codec stores exactly the bytes it did before.
    ///
    /// Write and read must share this value. Encoding on write while replay
    /// decodes with a different registry hands ciphertext envelopes to
    /// workflow code — which is precisely the bug #1243 records.
    payload_codecs: crate::payload_codec::PayloadCodecs,
    /// The write ledger switch (issue #3073). `None`, the default, keeps the
    /// ledger off, so no attempt stages an entry.
    write_ledger: Option<Arc<crate::write_ledger::WriteLedgerConfig>>,
    /// Ordered activity execution interceptor chain (issue #680). Index 0 is
    /// the OUTERMOST wrapper. Empty (the default) = no interceptors, and the
    /// dispatch path takes a zero-overhead direct handler call.
    activity_interceptors: Vec<Arc<dyn crate::interceptor::ActivityInterceptor>>,
    /// Sandbox policy per WASM-backed activity (issue #965), keyed by activity
    /// name. The worker dispatch seam consults this before it runs a native
    /// handler. When a binding is present, the seam resolves the active module
    /// of the activity and runs its guest instead. Empty = no WASM activities.
    #[cfg(feature = "wasm-activities")]
    wasm_activities: HashMap<String, crate::wasm_store::WasmBinding>,
    /// The module-hosting policy for this worker (issue #967). `None` (the
    /// default) means no module hosting is configured, and the workflow
    /// dispatch path binds no host.
    ///
    /// A whole [`ModuleHost`](crate::hot_swap::ModuleHost), not only the
    /// registry, because the host carries the guest *policy*. That policy is
    /// the activity allowlist, the queue-override switch, the capability grant
    /// and the decide budget. Dispatch must apply the operator policy, not a
    /// default one. A fresh `ModuleHost::new` per task, built from the registry
    /// alone, discards every restriction configured through
    /// `allowing_activities`. Production guests could then schedule any
    /// activity the worker knows.
    /// Dispatch clones this prototype and stamps the execution's build id and
    /// resolved module onto the clone.
    #[cfg(feature = "hot-code-swap")]
    module_host: Option<crate::hot_swap::ModuleHost>,
    /// Shared engine + compiled-module cache for WASM activities (issue #965).
    /// One per worker, created lazily by the builder. `None` = no WASM
    /// activities registered.
    #[cfg(feature = "wasm-activities")]
    wasm_store: Option<Arc<crate::wasm_activities::WasmModuleStore>>,
    /// `(activity_name, module_bytes)` pairs published to the shard database of
    /// the worker at startup (issue #965). So an embedder that only calls
    /// `HarvestBuilder::wasm_activity(...)` gets a working WASM activity with no
    /// manual publish step.
    #[cfg(feature = "wasm-activities")]
    wasm_module_registrations: Vec<(String, Vec<u8>, Option<String>)>,
    /// Builder-level default activity retry policy (issue #620). `None` = no
    /// floor configured; the schedule-time resolution is then a pure no-op.
    default_activity_retry_policy: Option<crate::policy::RetryPolicy>,
    /// Builder-level default activity `start_to_close` (issue #620). `None` = no
    /// floor configured. `WorkerConfig` sets 10 minutes (issue #1808).
    default_activity_start_to_close: Option<Duration>,
    /// Ceiling on an author-supplied `Retry-After` delay hint (issue #744).
    /// Not opt-in — always applied. Mirrored from
    /// [`crate::builder::WorkerConfig::retry_after_ceiling`]; default
    /// [`crate::builder::DEFAULT_RETRY_AFTER_CEILING`] (15 minutes).
    pub retry_after_ceiling: Duration,
    /// Names of unified DAGs auto-registered as shadow workflows by
    /// `HarvestBuilder::dags()` (issue #256).
    ///
    /// Those names live in [`Self::workflows`] like any other type. Without
    /// this set, a core-crate component cannot tell a DAG from a plain
    /// workflow, because the plugin's `is_registered_dag` is unavailable here.
    /// Threaded for the same reason as [`Self::max_workflow_execution_timeout`]:
    /// so a core path can enforce a rule the HTTP layer already enforces.
    /// Empty (the default) = no DAGs registered.
    pub(super) dag_workflow_names: std::collections::HashSet<String>,
    /// Operator overrides of per-type `sla` and `execution_timeout`
    /// (issue #2387). Shared so that a refresh loop and the start paths read
    /// one snapshot.
    run_defaults: Arc<crate::run_defaults::RunDefaultsCache>,
    /// The results of local bodies whose attempt did not commit. The next
    /// inline run of the attempt appends the kept result and runs no body.
    kept_local_attempts: Arc<super::kept_local::KeptLocalAttempts>,
}

impl HandlerRegistry {
    /// Create a new registry, indexing handlers by their `name` field.
    #[must_use]
    pub fn new(workflows: Vec<WorkflowInfo>, activities: Vec<ActivityInfo>) -> Self {
        Self::with_state(workflows, activities, empty_shared_state())
    }

    /// Build a map of `activity_name` → `required_capabilities` JSON for every
    /// registered activity that declares `requires`.
    ///
    /// Mirrors the per-row `required_capabilities` snapshot. The stranded-work
    /// sampler and the shard-health coverage gate
    /// ([`crate::queue::apply_activity_requirements`]) use it. It resolves
    /// eligibility for activity rows whose queue row left
    /// `required_capabilities` NULL although the activity has requirements.
    /// `claim_task` applies the same fallback through its ineligible-activities
    /// gate. Unparseable requirement strings are skipped.
    #[must_use]
    pub fn activity_requirements_json(&self) -> HashMap<String, serde_json::Value> {
        let mut map = HashMap::new();
        for activity in self.activities.values() {
            let Some(requires) = activity.requires else {
                continue;
            };
            let Ok(reqs) = crate::eligibility::parse_requirements(requires) else {
                continue;
            };
            if let Ok(value) = serde_json::to_value(&reqs) {
                map.insert(activity.name.to_string(), value);
            }
        }
        map
    }

    /// Create a new registry with shared typed state.
    #[must_use]
    pub fn with_state(
        workflows: Vec<WorkflowInfo>,
        activities: Vec<ActivityInfo>,
        state: SharedState,
    ) -> Self {
        Self::with_state_and_telemetry(
            workflows,
            activities,
            state,
            Arc::new(crate::telemetry::TelemetryConfig::default()),
        )
    }

    /// Create a new registry with shared typed state and a telemetry bundle.
    ///
    /// Used by [`crate::builder::BuiltHarvest::into_worker_parts`] so worker
    /// instrumentation inherits whatever the application configured. Callers
    /// that do not care about telemetry should prefer [`Self::with_state`],
    /// which installs safe no-op defaults.
    ///
    /// Side effect: it rewrites the process-global mirrors in
    /// `crate::completion_trigger` that the completion-trigger path reads. It
    /// sets the workflow metadata and the run-default cache, and resets the
    /// fleet ceilings to `None`. The ceiling setters then write the real
    /// values.
    // too_many_lines: the struct literal sets every registry field, one per
    // line. Splitting it would hide a missed field from the compiler.
    #[allow(clippy::too_many_lines)]
    #[must_use]
    pub fn with_state_and_telemetry(
        workflows: Vec<WorkflowInfo>,
        activities: Vec<ActivityInfo>,
        state: SharedState,
        telemetry: Arc<crate::telemetry::TelemetryConfig>,
    ) -> Self {
        let workflows: HashMap<String, WorkflowInfo> = workflows
            .into_iter()
            .map(|w| (w.name.to_string(), w))
            .collect();
        if let Ok(mut lock) = crate::completion_trigger::GLOBAL_WORKFLOW_METADATA.write() {
            let metadata = workflows
                .iter()
                .map(|(name, w)| {
                    (
                        name.clone(),
                        crate::completion_trigger::WorkflowMetadata {
                            concurrency: w.concurrency,
                            max_input_bytes: w.max_input_bytes,
                            owner: w.owner.map(String::from),
                            runbook_url: w.runbook_url.map(String::from),
                            severity: w.severity.map(String::from),
                            input_schema: w.input_schema,
                            execution_timeout: w.execution_timeout,
                            chain_execution_timeout: w.chain_execution_timeout,
                            sla: w.sla,
                            retry_policy: w.retry_policy.clone(),
                            quota: w.quota,
                        },
                    )
                })
                .collect();
            *lock = Some(metadata);
        }
        // Issue #2387: the completion-trigger path has no registry, so it
        // reads the run-default overrides through a global, as it reads the
        // metadata above.
        let run_defaults: Arc<crate::run_defaults::RunDefaultsCache> = Arc::default();
        if let Ok(mut lock) = crate::completion_trigger::GLOBAL_RUN_DEFAULTS.write() {
            *lock = Some(Arc::clone(&run_defaults));
        }
        // The fleet ceilings reset with the other mirrors, so a registry built
        // without the setters never inherits the ceilings of an earlier one.
        // The setters run after the constructor and write the real values.
        if let Ok(mut lock) =
            crate::completion_trigger::GLOBAL_MAX_WORKFLOW_EXECUTION_TIMEOUT.write()
        {
            *lock = None;
        }
        if let Ok(mut lock) = crate::completion_trigger::GLOBAL_MAX_WORKFLOW_CHAIN_TIMEOUT.write() {
            *lock = None;
        }
        // The failure path clamps a retry override to this ceiling (issue
        // #2409), so it resets with the other ceilings.
        if let Ok(mut lock) =
            crate::completion_trigger::GLOBAL_MAX_WORKFLOW_ATTEMPTS_CEILING.write()
        {
            *lock = None;
        }
        let mut activities: HashMap<String, ActivityInfo> = activities
            .into_iter()
            .map(|a| (a.name.to_string(), a))
            .collect();
        // Worker sessions (issue #606): the internal acquire/release
        // activities have no author-registered handler. `process_activity_task`
        // intercepts them by reserved name before it reads this map for
        // dispatch. They still need an `ActivityInfo` entry, so that the
        // `registry.activities.get(name)` lookup of `persist_scheduled_activities`
        // succeeds at enqueue time. The stub handler below never runs. The
        // insert comes after the user activities and is unconditional, so a
        // reserved name always resolves to the engine entry.
        for name in [
            crate::context::SESSION_ACQUIRE_ACTIVITY_NAME,
            crate::context::SESSION_RELEASE_ACTIVITY_NAME,
            crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME,
        ] {
            activities.insert(name.to_string(), session_internal_activity_info(name));
        }
        // Circuit breakers apply on the task-dispatch path
        // (`process_activity_task`), which local activities bypass by running
        // inline. The `#[activity]` macro rejects `circuit_breaker` on local
        // activities at compile time. This filter does the same for hand-built
        // `ActivityInfo`s. So a local activity never registers a breaker that
        // the admin API shows as configured but that never trips.
        let circuit_policies: HashMap<String, crate::policy::CircuitBreakerPolicy> = activities
            .iter()
            .filter(|(_, info)| !info.is_local)
            .filter_map(|(name, info)| info.circuit_breaker.map(|p| (name.clone(), p)))
            .collect();
        let retry_budgets = Arc::new(
            crate::retry_budget::RetryBudgetRegistry::default()
                .with_metrics(Arc::clone(&telemetry.metrics)),
        );
        let adaptive_limits = Arc::new(
            crate::adaptive_limit::AdaptiveLimitRegistry::default()
                .with_metrics(Arc::clone(&telemetry.metrics)),
        );
        Self {
            workflows: workflows.into(),
            activities,
            query_handlers: Vec::new(),
            update_handlers: Vec::new(),
            signal_handlers: Vec::new(),
            state,
            telemetry,
            history_policy: WorkflowHistoryPolicy::default(),
            max_activity_input_bytes: crate::builder::DEFAULT_MAX_ACTIVITY_INPUT_BYTES,
            max_workflow_input_bytes: crate::builder::DEFAULT_MAX_WORKFLOW_INPUT_BYTES,
            max_activity_result_bytes: crate::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES,
            max_signal_payload_bytes: crate::builder::DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES,
            max_current_details_bytes: crate::context::DEFAULT_CURRENT_DETAILS_CAP_BYTES,
            workflow_log_policy: None,
            circuit_breakers: Arc::new(crate::circuit_breaker::CircuitBreakerRegistry::new(
                circuit_policies,
            )),
            retry_budgets,
            adaptive_limits,
            cost_hold: None,
            decision_owner: Arc::default(),
            owner_disk_cache_dir: None,
            owner_disk_cache_min_events: crate::builder::DEFAULT_OWNER_DISK_CACHE_MIN_EVENTS,
            owner_entity_sql: false,
            #[cfg(feature = "owner-disk-cache")]
            owner_disk_cache: std::sync::Mutex::new(None),
            max_workflow_attempts_ceiling: None,
            max_workflow_chain_timeout: None,
            max_workflow_execution_timeout: None,
            dag_workflow_names: std::collections::HashSet::new(),
            run_defaults,
            kept_local_attempts: Arc::default(),
            payload_offloader: None,
            payload_codecs: crate::payload_codec::PayloadCodecs::default(),
            write_ledger: None,
            activity_interceptors: Vec::new(),
            #[cfg(feature = "wasm-activities")]
            wasm_activities: HashMap::new(),
            #[cfg(feature = "hot-code-swap")]
            module_host: None,
            #[cfg(feature = "wasm-activities")]
            wasm_store: None,
            #[cfg(feature = "wasm-activities")]
            wasm_module_registrations: Vec::new(),
            default_activity_retry_policy: None,
            default_activity_start_to_close: None,
            retry_after_ceiling: crate::builder::DEFAULT_RETRY_AFTER_CEILING,
        }
    }

    /// Set declarative query, update, and signal handler metadata
    /// (issues #346, #610).
    #[must_use]
    pub fn with_handler_infos(
        mut self,
        query_handlers: Vec<QueryHandlerInfo>,
        update_handlers: Vec<UpdateHandlerInfo>,
        signal_handlers: Vec<crate::info::SignalHandlerInfo>,
    ) -> Self {
        self.query_handlers = query_handlers;
        self.update_handlers = update_handlers;
        self.signal_handlers = signal_handlers;
        self
    }

    /// Create a new registry with shared state, telemetry, and history guardrails.
    #[must_use]
    pub fn with_state_telemetry_and_history_policy(
        workflows: Vec<WorkflowInfo>,
        activities: Vec<ActivityInfo>,
        state: SharedState,
        telemetry: Arc<crate::telemetry::TelemetryConfig>,
        history_policy: WorkflowHistoryPolicy,
    ) -> Self {
        Self::with_state_and_telemetry(workflows, activities, state, telemetry)
            .with_history_policy(history_policy)
    }

    /// Override the history guardrails carried by this registry.
    #[must_use]
    pub const fn with_history_policy(mut self, history_policy: WorkflowHistoryPolicy) -> Self {
        self.history_policy = history_policy;
        self
    }

    /// Set the payload size caps propagated from [`crate::builder::BuiltHarvest`].
    ///
    /// It also writes the workflow input cap to the process-global mirror that
    /// the completion-trigger path reads.
    #[must_use]
    pub fn with_payload_caps(
        mut self,
        max_activity_input_bytes: u64,
        max_workflow_input_bytes: u64,
        max_activity_result_bytes: u64,
        max_signal_payload_bytes: u64,
    ) -> Self {
        self.max_activity_input_bytes = max_activity_input_bytes;
        self.max_workflow_input_bytes = max_workflow_input_bytes;
        self.max_activity_result_bytes = max_activity_result_bytes;
        self.max_signal_payload_bytes = max_signal_payload_bytes;
        if let Ok(mut lock) = crate::completion_trigger::GLOBAL_MAX_WORKFLOW_INPUT_BYTES.write() {
            *lock = max_workflow_input_bytes;
        }
        self
    }

    /// Set the max byte length for `current_details` strings (issue #473).
    #[must_use]
    pub const fn with_current_details_cap(mut self, cap_bytes: usize) -> Self {
        self.max_current_details_bytes = cap_bytes;
        self
    }

    /// Install the opt-in durable workflow-log sink policy (issue #790).
    ///
    /// `None` (the default) disables the sink entirely: no `RecordLog` command
    /// is pushed by the context and the worker performs no log write.
    #[must_use]
    pub const fn with_workflow_log_policy(
        mut self,
        policy: Option<crate::context::WorkflowLogPolicy>,
    ) -> Self {
        self.workflow_log_policy = policy;
        self
    }

    /// Set the server-side ceiling on `workflow_attempt` (issue #523).
    ///
    /// The setter also writes the mirror that the completion-trigger path
    /// reads (issue #2409).
    #[must_use]
    pub fn with_max_workflow_attempts_ceiling(mut self, ceiling: Option<u32>) -> Self {
        self.max_workflow_attempts_ceiling = ceiling;
        #[cfg(feature = "db")]
        if let Ok(mut lock) =
            crate::completion_trigger::GLOBAL_MAX_WORKFLOW_ATTEMPTS_CEILING.write()
        {
            *lock = ceiling;
        }
        self
    }

    /// Set the server-side ceiling on the chain-scoped lifetime cap / fleet-wide
    /// chain default (issue #617). Applied to scheduler-fired starts so a whole
    /// scheduled continue-as-new chain is capped even when a workflow
    /// under-specifies (AC4).
    ///
    /// The setter also writes the mirror that the completion-trigger path
    /// reads (issue #2511).
    #[must_use]
    pub fn with_max_workflow_chain_timeout(mut self, ceiling: Option<std::time::Duration>) -> Self {
        self.max_workflow_chain_timeout = ceiling;
        #[cfg(feature = "db")]
        if let Ok(mut lock) = crate::completion_trigger::GLOBAL_MAX_WORKFLOW_CHAIN_TIMEOUT.write() {
            *lock = ceiling;
        }
        self
    }

    /// Set the server-side ceiling on the per-run `execution_timeout`
    /// (issue #743). Applied to scheduler-tick, buffered-drain, and
    /// manual DAG trigger starts so a fleet-wide cap configured via
    /// `HarvestBuilder::max_workflow_execution_timeout` reaches
    /// scheduler-initiated starts identically to manual/HTTP starts.
    ///
    /// The setter also writes the mirror that the completion-trigger path
    /// reads (issue #2511).
    #[must_use]
    pub fn with_max_workflow_execution_timeout(
        mut self,
        ceiling: Option<std::time::Duration>,
    ) -> Self {
        self.max_workflow_execution_timeout = ceiling;
        #[cfg(feature = "db")]
        if let Ok(mut lock) =
            crate::completion_trigger::GLOBAL_MAX_WORKFLOW_EXECUTION_TIMEOUT.write()
        {
            *lock = ceiling;
        }
        self
    }

    /// Record which registered workflow names are auto-registered unified DAGs
    /// (issue #256). Core paths can then enforce DAG-specific rules that the
    /// plugin's `is_registered_dag` guards at the HTTP layer. Today that is the
    /// issue #803 rejection of a cross-type continue-as-new into a DAG.
    #[must_use]
    pub fn with_dag_workflow_names<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.dag_workflow_names = names.into_iter().map(Into::into).collect();
        self
    }

    /// The results of local bodies that this process ran and did not
    /// commit. See [`super::kept_local`].
    pub(super) fn kept_local_attempts(&self) -> &super::kept_local::KeptLocalAttempts {
        &self.kept_local_attempts
    }

    /// The run-default override cache of this registry (issue #2387).
    #[must_use]
    pub const fn run_defaults(&self) -> &Arc<crate::run_defaults::RunDefaultsCache> {
        &self.run_defaults
    }

    /// The effective `(execution_timeout, sla)` of a workflow type
    /// (issue #2387).
    ///
    /// `execution_timeout` and `sla` are the declared values. An operator
    /// override in the cache wins over each one. A start path applies its
    /// usual clamps to the result. The call reads memory only.
    #[must_use]
    pub fn apply_run_defaults(
        &self,
        workflow_name: &str,
        execution_timeout: Option<std::time::Duration>,
        sla: Option<std::time::Duration>,
    ) -> (Option<std::time::Duration>, Option<std::time::Duration>) {
        self.run_defaults
            .apply(workflow_name, execution_timeout, sla)
    }

    /// The effective chain cap of a registered workflow type (issue #2406).
    ///
    /// An operator override wins over the declared value. Every start of a
    /// new chain resolves its chain cap here, or through
    /// [`Self::apply_chain_run_default`]. The start then applies the fleet
    /// chain ceiling. The call reads memory only.
    #[must_use]
    pub fn chain_execution_timeout(&self, workflow_name: &str) -> Option<std::time::Duration> {
        let declared = self
            .workflows
            .get(workflow_name)
            .and_then(|info| info.chain_execution_timeout);
        self.apply_chain_run_default(workflow_name, declared)
    }

    /// Apply the chain cap override to a declared value (issue #2406).
    ///
    /// A start path that already holds the declared value calls this.
    #[must_use]
    pub fn apply_chain_run_default(
        &self,
        workflow_name: &str,
        declared: Option<std::time::Duration>,
    ) -> Option<std::time::Duration> {
        self.run_defaults.apply_chain(workflow_name, declared)
    }

    /// The effective concurrency policy of a registered workflow type
    /// (issue #2407).
    ///
    /// An operator override of the limit wins over the declared limit. The
    /// key and `on_conflict` stay as declared. A start path that holds the
    /// registry resolves its policy here, or through
    /// [`Self::apply_concurrency_run_default`]. The call reads memory only.
    #[must_use]
    pub fn concurrency_policy(
        &self,
        workflow_name: &str,
    ) -> Option<crate::concurrency::ConcurrencyPolicy> {
        self.apply_concurrency_run_default(
            workflow_name,
            self.workflows
                .get(workflow_name)
                .and_then(|info| info.concurrency),
        )
    }

    /// The concurrency key, limit and `on_conflict` of a new run (issue #2969).
    ///
    /// Each path that admits a fresh run resolves its triple here: a scheduler
    /// fire, an API start, a trigger-now and a with-start route. The limit
    /// comes from [`Self::concurrency_policy`], so an operator override wins.
    /// The key comes from the input. A type with no policy gets no key, no
    /// limit and `Defer`.
    ///
    /// A worker-side continuation resolves only the key and the limit, in
    /// `terminal_persist::resolve_workflow_concurrency`. Latest-wins is an
    /// admission decision, so a continuation takes no `on_conflict` (issue
    /// #811).
    #[must_use]
    pub fn start_concurrency(
        &self,
        workflow_name: &str,
        input: &serde_json::Value,
    ) -> (
        Option<String>,
        Option<u32>,
        crate::concurrency::ConcurrencyOnConflict,
    ) {
        self.concurrency_policy(workflow_name).map_or(
            (None, None, crate::concurrency::ConcurrencyOnConflict::Defer),
            |policy| {
                let key = crate::concurrency::resolve_concurrency_key(policy.key_expr, input);
                (key, Some(policy.limit), policy.on_conflict)
            },
        )
    }

    /// The registered activity for a dispatched name.
    ///
    /// A name of the form `<activity>@<node>` (issue #3235) resolves to
    /// `<activity>` when no activity has the whole name. A stored DAG uses
    /// that form to run one activity in many nodes.
    #[must_use]
    pub fn activity(&self, name: &str) -> Option<&ActivityInfo> {
        self.activities.get(name).or_else(|| {
            let base = crate::dag::base_activity_name(name);
            if base.len() == name.len() {
                None
            } else {
                self.activities.get(base)
            }
        })
    }

    /// The concurrency key and the effective cap of a registered activity.
    ///
    /// The key is the declared `concurrency_key`, or the activity name when
    /// code declares only a cap. An operator override of the cap wins over
    /// the declared cap, and it applies only over a declared cap. An engine
    /// activity takes no override. An activity that shares its key with
    /// another registered activity takes no override either, so one key never
    /// holds two caps. Each path that enqueues an activity task resolves its
    /// key and cap here. The call reads memory only.
    #[must_use]
    pub fn activity_concurrency(&self, activity_name: &str) -> (Option<String>, Option<u32>) {
        let Some(info) = self.activity(activity_name) else {
            return (None, None);
        };
        let key = info
            .concurrency_key
            .or_else(|| info.max_concurrent.map(|_| info.name))
            .map(str::to_string);
        // The sharer scan runs only when an override exists. A DAG node name
        // `<activity>@<id>` takes the override of its activity (issue #3235).
        let cap = self
            .run_defaults
            .effective_activity_cap(info.name, info.max_concurrent, || {
                crate::activity_defaults::key_sharer(self.activities.values(), info.name).is_some()
            });
        (key, cap)
    }

    /// Apply the concurrency limit override to a declared policy
    /// (issue #2407).
    ///
    /// A start path that already holds the declared policy calls this.
    #[must_use]
    pub fn apply_concurrency_run_default(
        &self,
        workflow_name: &str,
        declared: Option<crate::concurrency::ConcurrencyPolicy>,
    ) -> Option<crate::concurrency::ConcurrencyPolicy> {
        self.run_defaults.apply_concurrency(workflow_name, declared)
    }

    /// Attach the large-payload offloader (issue #524).
    #[must_use]
    pub fn with_payload_offloader(
        mut self,
        offloader: Option<Arc<crate::payload_store::PayloadOffloader>>,
    ) -> Self {
        self.payload_offloader = offloader;
        self
    }

    /// Borrow the configured large-payload offloader, if any (issue #524).
    #[must_use]
    pub fn payload_offloader(&self) -> Option<&crate::payload_store::PayloadOffloader> {
        self.payload_offloader.as_deref()
    }

    /// Clone the configured large-payload offloader handle for use in a
    /// `'static` background task (e.g. the retention sweep). Issue #524.
    #[must_use]
    pub fn payload_offloader_arc(&self) -> Option<Arc<crate::payload_store::PayloadOffloader>> {
        self.payload_offloader.clone()
    }

    /// Attach the payload-codec registry (ADR-0003, issue #1243).
    #[must_use]
    pub fn with_payload_codecs(mut self, codecs: crate::payload_codec::PayloadCodecs) -> Self {
        self.payload_codecs = codecs;
        self
    }

    /// Borrow the configured payload-codec registry (issue #1243).
    ///
    /// Every event write and every history read in the worker resolves its
    /// codecs through here, so the two can never disagree.
    #[must_use]
    pub const fn payload_codecs(&self) -> &crate::payload_codec::PayloadCodecs {
        &self.payload_codecs
    }

    /// Turn the write ledger on with `config`, or keep it off with `None`
    /// (issue #3073).
    #[must_use]
    pub fn with_write_ledger(
        mut self,
        config: Option<Arc<crate::write_ledger::WriteLedgerConfig>>,
    ) -> Self {
        self.write_ledger = config;
        self
    }

    /// The write ledger switch, or `None` when it is off (issue #3073).
    #[must_use]
    pub fn write_ledger(&self) -> Option<Arc<crate::write_ledger::WriteLedgerConfig>> {
        self.write_ledger.clone()
    }

    /// Install the ordered activity execution interceptor chain (issue #680).
    ///
    /// Index 0 is the OUTERMOST wrapper; the activity handler is innermost.
    /// Applies to every activity execution on the worker — regular and local.
    #[must_use]
    pub fn with_activity_interceptors(
        mut self,
        interceptors: Vec<Arc<dyn crate::interceptor::ActivityInterceptor>>,
    ) -> Self {
        self.activity_interceptors = interceptors;
        self
    }

    /// Borrow the configured activity interceptor chain (issue #680). Empty when
    /// none are registered.
    #[must_use]
    pub fn activity_interceptors(&self) -> &[Arc<dyn crate::interceptor::ActivityInterceptor>] {
        &self.activity_interceptors
    }

    /// Install the WASM activity sandbox policies, shared module store, and the
    /// startup-publish module registrations (issue #965).
    #[cfg(feature = "wasm-activities")]
    #[must_use]
    pub fn with_wasm_activities(
        mut self,
        store: Arc<crate::wasm_activities::WasmModuleStore>,
        bindings: HashMap<String, crate::wasm_store::WasmBinding>,
        registrations: Vec<(String, Vec<u8>, Option<String>)>,
    ) -> Self {
        self.wasm_store = Some(store);
        self.wasm_activities = bindings;
        self.wasm_module_registrations = registrations;
        self
    }

    /// Borrow the WASM sandbox policy for `activity_name`, if it is WASM-backed
    /// (issue #965). A DAG node name `<activity>@<id>` reads the binding of
    /// its activity (issue #3235).
    #[cfg(feature = "wasm-activities")]
    #[must_use]
    pub fn wasm_binding(&self, activity_name: &str) -> Option<&crate::wasm_store::WasmBinding> {
        // Resolve the registration first, so an exact native registration
        // never takes the binding of another activity.
        let registered = self
            .activity(activity_name)
            .map_or(activity_name, |a| a.name);
        self.wasm_activities.get(registered)
    }

    /// Attach the loaded workflow-module registry of the process (issue #967).
    /// It uses the default guest policy: deny-all capabilities, the default
    /// decide budget, **no** activity allowlist and no queue override.
    ///
    /// Present = this worker hosts module-backed workflows, and the workflow
    /// dispatch path binds a [`ModuleHost`](crate::hot_swap::ModuleHost) around
    /// each handler drive. Absent (the default) = the dispatch path binds no
    /// host.
    ///
    /// Use [`with_module_host`](Self::with_module_host) to restrict what the
    /// guest may do: "no allowlist" means a guest may schedule **any** activity
    /// this worker has registered.
    #[cfg(feature = "hot-code-swap")]
    #[must_use]
    pub fn with_module_registry(self, registry: Arc<crate::hot_swap::ModuleRegistry>) -> Self {
        self.with_module_host(crate::hot_swap::ModuleHost::new(registry))
    }

    /// Attach a fully configured module-hosting policy (issue #967).
    ///
    /// Every module-hosted workflow on this worker runs under the activity
    /// allowlist, queue-override switch, capability grant and decide budget of
    /// the prototype. Dispatch clones it per task. It stamps on the assigned
    /// build id and the pre-resolved module of the execution. So its `build_id`
    /// and `pinned_module` are ignored here: they are per-execution facts, not
    /// worker configuration.
    #[cfg(feature = "hot-code-swap")]
    #[must_use]
    pub fn with_module_host(mut self, host: crate::hot_swap::ModuleHost) -> Self {
        self.module_host = Some(host);
        self
    }

    /// The loaded workflow-module registry, if module hosting is configured
    /// (issue #967).
    #[cfg(feature = "hot-code-swap")]
    #[must_use]
    pub fn module_registry(&self) -> Option<&Arc<crate::hot_swap::ModuleRegistry>> {
        self.module_host.as_ref().map(|host| &host.registry)
    }

    /// The worker's module-hosting policy prototype, if configured (issue #967).
    #[cfg(feature = "hot-code-swap")]
    #[must_use]
    pub const fn module_host(&self) -> Option<&crate::hot_swap::ModuleHost> {
        self.module_host.as_ref()
    }

    /// Borrow the shared WASM module store, if any WASM activity is registered
    /// (issue #965).
    #[cfg(feature = "wasm-activities")]
    #[must_use]
    pub const fn wasm_store(&self) -> Option<&Arc<crate::wasm_activities::WasmModuleStore>> {
        self.wasm_store.as_ref()
    }

    /// The `(activity_name, module_bytes)` registrations to publish at worker
    /// startup (issue #965).
    #[cfg(feature = "wasm-activities")]
    #[must_use]
    pub fn wasm_module_registrations(&self) -> &[(String, Vec<u8>, Option<String>)] {
        &self.wasm_module_registrations
    }

    /// Install the builder-level default activity retry/timeout floor (issue #620).
    ///
    /// Both are `None` on a bare registry. `WorkerConfig::default()` passes a
    /// 10-minute `start_to_close` (issue #1808). Resolved at schedule time as
    /// the lowest-priority fallback: a call-site override or an activity's own
    /// `#[activity(retry = …/start_to_close = …)]` default both win. The
    /// `start_to_close` floor skips an activity with a `schedule_to_close` or
    /// a `heartbeat_timeout`.
    #[must_use]
    pub fn with_activity_defaults(
        mut self,
        retry: Option<crate::policy::RetryPolicy>,
        start_to_close: Option<Duration>,
    ) -> Self {
        self.default_activity_retry_policy = retry;
        self.default_activity_start_to_close = start_to_close;
        self
    }

    /// Borrow the builder-level default activity retry policy (issue #620).
    #[must_use]
    pub fn default_activity_retry_policy(&self) -> Option<crate::policy::RetryPolicy> {
        self.default_activity_retry_policy.clone()
    }

    /// The builder-level default activity `start_to_close` (issue #620).
    #[must_use]
    pub const fn default_activity_start_to_close(&self) -> Option<Duration> {
        self.default_activity_start_to_close
    }

    /// Set the ceiling on an author-supplied `Retry-After` delay hint (issue
    /// #744). Mirrors [`crate::builder::WorkerConfig::with_retry_after_ceiling`];
    /// installed here so the ceiling is reachable at the worker dispatch call
    /// site without threading a separate parameter through every caller.
    #[must_use]
    pub const fn with_retry_after_ceiling(mut self, ceiling: Duration) -> Self {
        self.retry_after_ceiling = ceiling;
        self
    }

    /// Clone the shared state reference for runtime contexts.
    #[must_use]
    pub fn shared_state(&self) -> SharedState {
        Arc::clone(&self.state)
    }

    /// Access typed shared state for tests and diagnostics.
    #[must_use]
    pub fn state<T: Any + Send + Sync>(&self) -> Option<&T> {
        self.state.get(&TypeId::of::<T>())?.downcast_ref::<T>()
    }

    /// Access the telemetry bundle shared across worker dispatches.
    #[must_use]
    pub const fn telemetry(&self) -> &Arc<crate::telemetry::TelemetryConfig> {
        &self.telemetry
    }

    /// Access the per-activity circuit-breaker registry (issue #369).
    ///
    /// Shared (behind an `Arc`) with the management API so operators observe
    /// and force the same in-process breaker state the worker enforces.
    #[must_use]
    pub fn circuit_breakers(&self) -> Arc<crate::circuit_breaker::CircuitBreakerRegistry> {
        Arc::clone(&self.circuit_breakers)
    }

    /// Replace the per-activity-type retry budgets (issue #1793).
    ///
    /// Mirrors [`crate::builder::WorkerConfig::with_retry_budget`]. The default
    /// gives every activity type the default
    /// [`RetryBudgetPolicy`](crate::policy::RetryBudgetPolicy).
    ///
    /// An override for a name that this registry does not register has no
    /// effect. The call logs a warning for each such name.
    #[must_use]
    pub fn with_retry_budget(mut self, config: crate::retry_budget::RetryBudgetConfig) -> Self {
        for name in config.overrides().keys() {
            if !self.activities.contains_key(name) {
                tracing::warn!(
                    activity_name = %name,
                    "retry budget override names an activity that is not registered; it has no effect"
                );
            }
        }
        self.retry_budgets = Arc::new(
            crate::retry_budget::RetryBudgetRegistry::new(config)
                .with_metrics(Arc::clone(&self.telemetry.metrics)),
        );
        self
    }

    /// Access the per-activity-type retry budgets (issue #1793).
    #[must_use]
    pub fn retry_budgets(&self) -> Arc<crate::retry_budget::RetryBudgetRegistry> {
        Arc::clone(&self.retry_budgets)
    }

    /// The settings of this registry that decide whether a task's payloads
    /// pass, for the worker's cohort key (issue #1815).
    ///
    /// Some registry settings stay out, because they do not change how this
    /// worker runs a task:
    ///
    /// - The workflow attempt and chain ceilings shape a retry, a child or a
    ///   successor run when it starts, as a start-time policy does. The
    ///   execution ceiling is in: it caps this run's dispatch deadline, and it
    ///   decides whether a cross-type continue-as-new fails the run.
    /// - The signal handler metadata serves discovery only.
    /// - A WASM activity runs the module that the database marks active, so
    ///   every worker runs the same bytes. The binding's sandbox policy is in.
    /// - The telemetry sinks and the shared application state do not decide
    ///   an outcome.
    #[must_use]
    pub fn payload_policy(&self) -> crate::workers::PayloadPolicy {
        crate::workers::PayloadPolicy {
            max_activity_input_bytes: self.max_activity_input_bytes,
            max_workflow_input_bytes: self.max_workflow_input_bytes,
            max_activity_result_bytes: self.max_activity_result_bytes,
            max_signal_payload_bytes: self.max_signal_payload_bytes,
            max_current_details_bytes: self.max_current_details_bytes,
            continue_as_new_threshold: self.history_policy.continue_as_new_threshold(),
            event_hard_cap: self.history_policy.event_hard_cap(),
            byte_hard_cap: self.history_policy.byte_hard_cap(),
            history_bloat_warn_fraction: self.history_policy.history_bloat_warn_fraction(),
            decision_boundaries: self.history_policy.decision_boundaries(),
            max_workflow_execution_timeout: self.max_workflow_execution_timeout,
            continue_as_new_deadline_fraction: self
                .history_policy
                .continue_as_new_deadline_fraction(),
            offload_threshold: self
                .payload_offloader
                .as_ref()
                .map(|offloader| offloader.threshold()),
            offload_store_id: self
                .payload_offloader
                .as_ref()
                .map(|offloader| offloader.store_id().to_owned()),
            activity_interceptors: self
                .activity_interceptors
                .iter()
                .map(|interceptor| interceptor.policy())
                .collect(),
            activities: self.activity_policies(),
            local_activity_defaults: serde_json::json!({
                "retry_policy": self.default_activity_retry_policy,
                "start_to_close": self
                    .default_activity_start_to_close
                    .map(crate::workers::duration_key),
                "retry_after_ceiling": crate::workers::duration_key(self.retry_after_ceiling),
            }),
            #[cfg(feature = "hot-code-swap")]
            module_host: self
                .module_host
                .as_ref()
                .map_or(serde_json::Value::Null, module_host_policy),
            #[cfg(not(feature = "hot-code-swap"))]
            module_host: serde_json::Value::Null,
            workflows: self.workflow_policies(),
            declarative_handlers: self.declarative_handler_policies(),
            workflow_log_policy: self
                .workflow_log_policy
                .map_or(serde_json::Value::Null, |logs| {
                    serde_json::json!([logs.max_lines(), logs.max_message_bytes()])
                }),
        }
    }

    /// Each declarative query and update handler, sorted, for the worker's
    /// cohort key (issue #1815).
    ///
    /// The worker puts the handlers of a workflow into its task context. An
    /// entry names the handler and its code, and whether an update validates.
    fn declarative_handler_policies(&self) -> Vec<serde_json::Value> {
        let queries = self
            .query_handlers
            .iter()
            .map(|h| serde_json::json!(["query", h.workflow, h.name, h.module, false]));
        let updates = self
            .update_handlers
            .iter()
            .map(|h| serde_json::json!(["update", h.workflow, h.name, h.module, h.has_validator]));
        let mut policies: Vec<serde_json::Value> = queries.chain(updates).collect();
        policies.sort_by_key(std::string::ToString::to_string);
        policies
    }

    /// The policy of each registered workflow, sorted by name, for the
    /// worker's cohort key (issue #1815).
    ///
    /// Each entry holds the effective input cap, which the worker applies when
    /// it builds a task context and resolves a continue-as-new input. It also
    /// holds whether the workflow is a unified DAG. A continue-as-new into a
    /// DAG is refused. It also holds the quota, which a detached child start
    /// and a continue-as-new enforce inside the task. It also holds the
    /// declared execution timeout. That timeout sets the run's dispatch
    /// deadline, and it decides whether a cross-type continue-as-new can form
    /// a deadline. Other start-time policies stay out: they shape a later run,
    /// not the task that this worker runs.
    fn workflow_policies(&self) -> Vec<(String, serde_json::Value)> {
        let mut policies: Vec<(String, serde_json::Value)> = self
            .workflows
            .iter()
            .map(|(name, info)| {
                let policy = serde_json::json!({
                    "input_cap": resolve_cross_type_max_input_bytes(
                        info,
                        self.max_workflow_input_bytes,
                    ),
                    "dag": self.dag_workflow_names.contains(name),
                    // A detached child start and a continue-as-new enforce
                    // the quota inside the task. An LLM step enforces the LLM
                    // caps inside its activity task (issue #1997).
                    "quota": info.quota.map(|quota| serde_json::json!([
                        quota.key_expr,
                        quota.max_active_executions,
                        quota.max_history_bytes,
                        quota.max_dead_letters,
                        quota.max_run_llm_tokens,
                        quota.max_run_llm_cost_usd_micros,
                        quota.max_tenant_llm_tokens,
                        quota.max_tenant_llm_cost_usd_micros,
                        quota.tenant_llm_window_secs,
                    ])),
                    "execution_timeout": info
                        .execution_timeout
                        .map(crate::workers::duration_key),
                });
                (name.clone(), policy)
            })
            .collect();
        policies.sort_by(|a, b| a.0.cmp(&b.0));
        policies
    }

    /// The execution policy of each registered activity, sorted by name, for
    /// the worker's cohort key (issue #1815).
    ///
    /// Each entry holds what the executing worker reads for the activity. That
    /// is its effective result and input caps and whether it runs locally. It
    /// is also its rate limit, its concurrency limit and its WASM binding. A
    /// WASM-bound activity runs a sandboxed guest instead of the native
    /// handler. For a remote activity, the defaults for retries, timeouts and
    /// the queue stay out. They are stored on the task row at scheduling, so
    /// every worker shares them. A local activity has no row, so its defaults
    /// are in.
    fn activity_policies(&self) -> Vec<(String, serde_json::Value)> {
        let mut policies: Vec<(String, serde_json::Value)> = self
            .activities
            .iter()
            .map(|(name, info)| {
                #[cfg(feature = "wasm-activities")]
                let wasm = self.wasm_activities.get(name).map(|binding| {
                    serde_json::json!({
                        "allow_clock": binding.capabilities.allow_clock,
                        "allow_random": binding.capabilities.allow_random,
                        "allow_env": binding.capabilities.allow_env,
                        "memory_bytes": binding.limits.memory_bytes,
                        "fuel": binding.limits.fuel,
                        "max_wall_clock": crate::workers::duration_key(
                            binding.limits.max_wall_clock
                        ),
                    })
                });
                #[cfg(not(feature = "wasm-activities"))]
                let wasm: Option<serde_json::Value> = None;
                let policy = serde_json::json!({
                    "result_cap": self.activity_result_cap(name),
                    "input_cap": self.activity_input_cap(name),
                    "local": info.is_local,
                    "rate_limit": [
                        info.rate_limit_rps,
                        info.rate_limit_burst,
                        info.rate_limit_key,
                        info.rate_limit_key_expr,
                    ],
                    "max_concurrent": info.max_concurrent,
                    "concurrency_key": info.concurrency_key,
                    "wasm": wasm,
                });
                // A local activity has no task row, so its own defaults apply
                // on this worker. The local batch rejects a schedule-to-close
                // at run time, so the key holds that field too.
                let mut policy = policy;
                if info.is_local {
                    policy["retry_policy"] = serde_json::json!(info.default_retry_policy);
                    policy["start_to_close"] = serde_json::json!(
                        info.default_start_to_close
                            .map(crate::workers::duration_key)
                    );
                    policy["schedule_to_close"] = serde_json::json!(
                        info.default_schedule_to_close
                            .map(crate::workers::duration_key)
                    );
                }
                (name.clone(), policy)
            })
            .collect();
        policies.sort_by(|a, b| a.0.cmp(&b.0));
        policies
    }

    /// Set the per-activity-type adaptive concurrency limits (issue #1836).
    ///
    /// Mirrors [`crate::builder::WorkerConfig::with_adaptive_limit`]. The
    /// default limits no type.
    ///
    /// An override for a name that this registry does not register has no
    /// effect. The call logs a warning for each such name.
    #[must_use]
    pub fn with_adaptive_limit(
        mut self,
        config: crate::adaptive_limit::AdaptiveLimitConfig,
    ) -> Self {
        for name in config.overrides().keys() {
            if !self.activities.contains_key(name) {
                tracing::warn!(
                    activity_name = %name,
                    "adaptive limit override names an activity that is not registered; it has no effect"
                );
            }
        }
        self.adaptive_limits = Arc::new(
            crate::adaptive_limit::AdaptiveLimitRegistry::new(config)
                .with_metrics(Arc::clone(&self.telemetry.metrics)),
        );
        self
    }

    /// Hold the deferrable activity types while a cost signal is high
    /// (autumn#1720).
    ///
    /// Mirrors [`crate::builder::WorkerConfig::with_cost_hold`]. `None`
    /// holds nothing. The hold reports its changes to this registry's
    /// metrics recorder.
    #[must_use]
    pub fn with_cost_hold(mut self, hold: Option<crate::cost_hold::CostHold>) -> Self {
        self.cost_hold = hold.map(|hold| hold.with_metrics(Arc::clone(&self.telemetry.metrics)));
        self
    }

    /// The cost hold of this registry, if one is set (autumn#1720).
    #[must_use]
    pub const fn cost_hold(&self) -> Option<&crate::cost_hold::CostHold> {
        self.cost_hold.as_ref()
    }

    /// Set the directory of the owner-local disk cache, and the fewest
    /// events that a run needs before the cache keeps it (issue #2258).
    #[must_use]
    pub fn with_owner_disk_cache(
        mut self,
        dir: Option<std::path::PathBuf>,
        min_events: usize,
    ) -> Self {
        self.owner_disk_cache_dir = dir;
        self.owner_disk_cache_min_events = min_events;
        self
    }

    /// Keep an entity projection in the owner disk cache (issue #2260).
    #[must_use]
    pub const fn with_owner_entity_sql(mut self, on: bool) -> Self {
        self.owner_entity_sql = on;
        self
    }

    /// The directory of the owner-local disk cache, if set (issue #2258).
    #[must_use]
    pub fn owner_disk_cache_dir(&self) -> Option<&std::path::Path> {
        self.owner_disk_cache_dir.as_deref()
    }

    /// Open the owner-local disk cache once, and share it (issue #2258).
    ///
    /// The open wipes the directory. A second worker on this registry gets
    /// the same cache. Returns `None` when no directory is set.
    ///
    /// # Errors
    ///
    /// Returns the error of [`crate::owner_disk_cache::OwnerDiskCache::open`]
    /// when the first open fails.
    #[cfg(feature = "owner-disk-cache")]
    pub(super) fn open_owner_disk_cache(
        &self,
    ) -> HarvestResult<Option<Arc<crate::owner_disk_cache::OwnerDiskCache>>> {
        let Some(dir) = self.owner_disk_cache_dir.as_deref() else {
            return Ok(None);
        };
        let mut slot = self
            .owner_disk_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(open) = slot.as_ref() {
            return Ok(Some(Arc::clone(open)));
        }
        let open = Arc::new(crate::owner_disk_cache::OwnerDiskCache::open(dir)?);
        *slot = Some(Arc::clone(&open));
        drop(slot);
        Ok(Some(open))
    }

    /// Access the per-activity-type adaptive concurrency limits (issue
    /// #1836).
    #[must_use]
    pub fn adaptive_limits(&self) -> Arc<crate::adaptive_limit::AdaptiveLimitRegistry> {
        Arc::clone(&self.adaptive_limits)
    }

    /// The owner tenures of this worker (issue #2251).
    ///
    /// The worker reads a tenure at the start of each decision and drops it
    /// when a commit is fenced.
    #[must_use]
    pub fn decision_owner(&self) -> Arc<crate::decision_owner::OwnedPartitions> {
        // Issue #2252: inside a decision, the tenures of the worker that runs
        // it. Two workers can share this registry.
        crate::decision_owner::current_owned().unwrap_or_else(|| Arc::clone(&self.decision_owner))
    }

    /// History-size guardrails applied to workflow contexts run by this registry.
    #[must_use]
    pub const fn history_policy(&self) -> WorkflowHistoryPolicy {
        self.history_policy
    }

    /// Effective result-payload byte cap for the named activity (issue #252).
    ///
    /// Returns the per-activity `max_result_bytes` override raised against the
    /// global `max_activity_result_bytes` ceiling (`override.max(global)`),
    /// mirroring the worker's `effective_result_cap` resolution. Unknown
    /// activities fall back to the global cap. Read-only.
    ///
    /// The management stack endpoint (issue #503) uses it. A heartbeat
    /// checkpoint is then judged against the same effective cap as the result
    /// of the activity, not only against the global default.
    #[must_use]
    pub fn activity_result_cap(&self, name: &str) -> u64 {
        crate::builder::raised_payload_cap(
            self.activity(name).and_then(|a| a.max_result_bytes),
            self.max_activity_result_bytes,
        )
    }

    /// Effective input-payload byte cap for the named activity (issue #252).
    ///
    /// Returns the per-activity `max_input_bytes` override raised against the
    /// global `max_activity_input_bytes` ceiling (`override.max(global)`),
    /// mirroring [`Self::activity_result_cap`]. Unknown activities fall back
    /// to the global cap. Read-only.
    ///
    /// The management stack endpoint (issue #608) uses it. A decoded
    /// pending-activity input is then judged against the same effective cap
    /// that admitted it, not only against the global default.
    #[must_use]
    pub fn activity_input_cap(&self, name: &str) -> u64 {
        crate::builder::raised_payload_cap(
            self.activity(name).and_then(|a| a.max_input_bytes),
            self.max_activity_input_bytes,
        )
    }

    /// The declared `max_input_bytes` of each activity that sets one.
    ///
    /// The decision context applies each one as an input cap override, so a
    /// raised cap admits a larger input to `ctx.execute_activity`.
    pub fn declared_activity_input_caps(&self) -> impl Iterator<Item = (&str, u64)> {
        self.activities
            .iter()
            .filter_map(|(name, info)| info.max_input_bytes.map(|bytes| (name.as_str(), bytes)))
    }

    /// Resolve the declared `execution_timeout`/`sla`/ceiling for a
    /// scheduler-initiated start of `name` (issue #1412).
    ///
    /// `name` is a registered workflow's own name. `name` can also be a
    /// DAG's shadow `WorkflowInfo` name (`DagInfo::as_workflow_info`
    /// registers a DAG under its own name). One lookup covers both kinds.
    ///
    /// Returns the declared values, after any operator override of the run
    /// defaults (issue #2387). This function clamps nothing. A caller
    /// applies the ceiling to `execution_timeout` itself. A caller also
    /// clamps `sla` to `execution_timeout` itself, when needed. This
    /// function centralizes the lookup only, not the downstream policy.
    ///
    /// Every field is `None` when `name` is not registered and the
    /// registry declares no fleet-wide ceiling.
    #[must_use]
    pub fn resolve_dispatch_deadline(&self, name: &str) -> DispatchDeadline {
        let info = self.workflows.get(name);
        // Issue #2387: an operator override wins over the declared value.
        let (execution_timeout, sla) = self.apply_run_defaults(
            name,
            info.and_then(|info| info.execution_timeout),
            info.and_then(|info| info.sla),
        );
        let execution_timeout =
            execution_timeout.and_then(|d| jiff::SignedDuration::try_from(d).ok());
        let sla = sla.and_then(|d| jiff::SignedDuration::try_from(d).ok());
        let max_execution_timeout_ceiling = self
            .max_workflow_execution_timeout
            .and_then(|d| jiff::SignedDuration::try_from(d).ok());
        DispatchDeadline {
            execution_timeout,
            sla,
            max_execution_timeout_ceiling,
        }
    }
}

/// Return type of [`HandlerRegistry::resolve_dispatch_deadline`] (issue #1412).
///
/// A named struct, not a same-typed tuple. A caller cannot silently
/// transpose `execution_timeout`/`sla`/the ceiling at a new call site — a
/// mismatched field name fails to compile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DispatchDeadline {
    /// The declared or overridden per-run timeout, not clamped.
    pub execution_timeout: Option<jiff::SignedDuration>,
    /// The declared or overridden SLA, not clamped.
    pub sla: Option<jiff::SignedDuration>,
    /// The fleet-wide `execution_timeout` ceiling of the registry.
    pub max_execution_timeout_ceiling: Option<jiff::SignedDuration>,
}

impl std::fmt::Debug for HandlerRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut d = f.debug_struct("HandlerRegistry");
        d.field("workflows", &self.workflows.keys())
            .field("activities", &self.activities.keys())
            .field("dag_workflow_names", &self.dag_workflow_names)
            .field("query_handler_count", &self.query_handlers.len())
            .field("update_handler_count", &self.update_handlers.len())
            .field("signal_handler_count", &self.signal_handlers.len())
            .field("state_count", &self.state.len())
            .field("telemetry", &self.telemetry)
            .field("history_policy", &self.history_policy)
            .field("max_activity_input_bytes", &self.max_activity_input_bytes)
            .field("max_workflow_input_bytes", &self.max_workflow_input_bytes)
            .field("max_activity_result_bytes", &self.max_activity_result_bytes)
            .field("max_signal_payload_bytes", &self.max_signal_payload_bytes)
            .field("max_current_details_bytes", &self.max_current_details_bytes)
            .field("workflow_log_policy", &self.workflow_log_policy)
            .field("circuit_breakers", &self.circuit_breakers)
            .field("retry_budgets", &self.retry_budgets)
            .field("adaptive_limits", &self.adaptive_limits)
            .field("cost_hold", &self.cost_hold)
            .field("decision_owner", &self.decision_owner)
            .field(
                "max_workflow_attempts_ceiling",
                &self.max_workflow_attempts_ceiling,
            )
            .field(
                "max_workflow_chain_timeout",
                &self.max_workflow_chain_timeout,
            )
            .field(
                "max_workflow_execution_timeout",
                &self.max_workflow_execution_timeout,
            )
            .field("payload_offloader", &self.payload_offloader.is_some())
            .field("payload_codecs", &"configured")
            .field("write_ledger", &self.write_ledger.is_some())
            .field(
                "activity_interceptor_count",
                &self.activity_interceptors.len(),
            )
            .field(
                "default_activity_retry_policy",
                &self.default_activity_retry_policy,
            )
            .field(
                "default_activity_start_to_close",
                &self.default_activity_start_to_close,
            )
            .field("retry_after_ceiling", &self.retry_after_ceiling);
        #[cfg(feature = "wasm-activities")]
        d.field("wasm_activity_count", &self.wasm_activities.len())
            .field("wasm_store_configured", &self.wasm_store.is_some())
            .field(
                "wasm_module_registration_count",
                &self.wasm_module_registrations.len(),
            );
        // Issue #967: print whether module hosting is configured, not the
        // registry itself. Its `Debug` walks every binding and reads the
        // compiled-module cache, which is far more than a registry dump wants.
        #[cfg(feature = "hot-code-swap")]
        d.field("workflow_module_hosting", &self.module_host.is_some());
        // Issue #2258: the directory, and whether a worker opened the cache.
        d.field("owner_disk_cache_dir", &self.owner_disk_cache_dir);
        d.field(
            "owner_disk_cache_min_events",
            &self.owner_disk_cache_min_events,
        );
        d.field("owner_entity_sql", &self.owner_entity_sql);
        d.field("run_defaults", &self.run_defaults);
        d.field("kept_local_attempts", &self.kept_local_attempts);
        #[cfg(feature = "owner-disk-cache")]
        d.field(
            "owner_disk_cache_open",
            &self
                .owner_disk_cache
                .try_lock()
                .map_or(true, |open| open.is_some()),
        );
        d.finish()
    }
}

#[cfg(test)]
mod resolve_dispatch_deadline_tests {
    use super::*;

    /// Build a bare `WorkflowInfo` with only the deadline fields set.
    fn deadline_info_fixture(
        name: &'static str,
        execution_timeout: Option<std::time::Duration>,
        sla: Option<std::time::Duration>,
    ) -> WorkflowInfo {
        WorkflowInfo {
            mcp_hints: crate::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name,
            module: "tests",
            handler: |_ctx, input| Box::pin(async move { Ok(input) }),
            execution_timeout,
            chain_execution_timeout: None,
            concurrency: None,
            debounce: None,
            batch: None,
            throttle: None,
            max_input_bytes: None,
            sla,
            owner: None,
            runbook_url: None,
            severity: None,
            description: None,
            input_schema: None,
            output_schema: None,
            error_schema: None,
            retry_policy: None,
        }
    }

    #[test]
    fn unregistered_name_resolves_to_none() {
        let registry = HandlerRegistry::new(vec![], vec![]);
        assert_eq!(
            registry.resolve_dispatch_deadline("no_such_workflow"),
            DispatchDeadline {
                execution_timeout: None,
                sla: None,
                max_execution_timeout_ceiling: None,
            }
        );
    }

    #[test]
    fn declared_values_are_propagated_raw() {
        let registry = HandlerRegistry::new(
            vec![deadline_info_fixture(
                "wf",
                Some(std::time::Duration::from_secs(60)),
                Some(std::time::Duration::from_secs(30)),
            )],
            vec![],
        );
        assert_eq!(
            registry.resolve_dispatch_deadline("wf"),
            DispatchDeadline {
                execution_timeout: Some(jiff::SignedDuration::from_secs(60)),
                sla: Some(jiff::SignedDuration::from_secs(30)),
                max_execution_timeout_ceiling: None,
            }
        );
    }

    #[test]
    fn undeclared_values_resolve_to_none() {
        let registry = HandlerRegistry::new(vec![deadline_info_fixture("wf", None, None)], vec![]);
        assert_eq!(
            registry.resolve_dispatch_deadline("wf"),
            DispatchDeadline {
                execution_timeout: None,
                sla: None,
                max_execution_timeout_ceiling: None,
            }
        );
    }

    #[test]
    fn ceiling_is_read_from_the_registry_regardless_of_name() {
        let registry = HandlerRegistry::new(vec![], vec![])
            .with_max_workflow_execution_timeout(Some(std::time::Duration::from_secs(3600)));
        assert_eq!(
            registry.resolve_dispatch_deadline("no_such_workflow"),
            DispatchDeadline {
                execution_timeout: None,
                sla: None,
                max_execution_timeout_ceiling: Some(jiff::SignedDuration::from_secs(3600)),
            }
        );
    }

    #[test]
    fn ceiling_is_never_applied_to_the_declared_value_here() {
        // resolve_dispatch_deadline returns raw declared values; clamping
        // against the ceiling is each call site's own concern (issue #1412).
        let registry = HandlerRegistry::new(
            vec![deadline_info_fixture(
                "wf",
                Some(std::time::Duration::from_secs(7200)),
                None,
            )],
            vec![],
        )
        .with_max_workflow_execution_timeout(Some(std::time::Duration::from_secs(3600)));
        assert_eq!(
            registry.resolve_dispatch_deadline("wf"),
            DispatchDeadline {
                execution_timeout: Some(jiff::SignedDuration::from_secs(7200)),
                sla: None,
                max_execution_timeout_ceiling: Some(jiff::SignedDuration::from_secs(3600)),
            }
        );
    }

    /// Issue #2406: the operator override of the chain cap wins over the
    /// declared value. A field that the override does not set inherits it.
    #[test]
    fn the_chain_override_wins_over_the_declared_value() {
        let hour = std::time::Duration::from_hours(1);
        let mut declared = deadline_info_fixture("wf", None, None);
        declared.chain_execution_timeout = Some(hour);
        let registry = HandlerRegistry::new(vec![declared], vec![]);
        assert_eq!(registry.chain_execution_timeout("wf"), Some(hour));

        registry.run_defaults().write_through(
            "wf",
            crate::run_defaults::RunDefaultFields {
                chain_execution_timeout: Some(2 * hour),
                ..crate::run_defaults::RunDefaultFields::default()
            },
        );
        assert_eq!(registry.chain_execution_timeout("wf"), Some(2 * hour));
        assert_eq!(registry.apply_chain_run_default("wf", None), Some(2 * hour));
        assert_eq!(registry.chain_execution_timeout("unregistered"), None);

        // A child is a new chain, so it takes the override too.
        let child = resolve_child_workflow_defaults(&registry, "wf");
        assert_eq!(
            child.chain_execution_timeout,
            jiff::SignedDuration::try_from(2 * hour).ok()
        );

        registry
            .run_defaults()
            .write_through("wf", crate::run_defaults::RunDefaultFields::default());
        assert_eq!(registry.chain_execution_timeout("wf"), Some(hour));
    }

    /// Issue #2407: the operator override of the concurrency limit reaches a
    /// worker-side enqueue, such as a child spawn. The key stays declared.
    #[test]
    fn the_concurrency_override_reaches_a_worker_enqueue() {
        let mut declared = deadline_info_fixture("wf", None, None);
        declared.concurrency = Some(crate::concurrency::ConcurrencyPolicy::new(
            "input.tenant",
            2,
        ));
        let registry = HandlerRegistry::new(
            vec![declared, deadline_info_fixture("plain", None, None)],
            vec![],
        );
        let input = serde_json::json!({ "tenant": "acme" });
        assert_eq!(
            resolve_workflow_concurrency(&registry, "wf", &input),
            (Some("acme".to_string()), Some(2))
        );

        let fields = crate::run_defaults::RunDefaultFields {
            concurrency_limit: Some(7),
            ..crate::run_defaults::RunDefaultFields::default()
        };
        registry.run_defaults().write_through("wf", fields);
        registry.run_defaults().write_through("plain", fields);
        assert_eq!(
            resolve_workflow_concurrency(&registry, "wf", &input),
            (Some("acme".to_string()), Some(7))
        );
        assert_eq!(registry.concurrency_policy("wf").map(|p| p.limit), Some(7));
        assert_eq!(
            resolve_workflow_concurrency(&registry, "plain", &input),
            (None, None),
            "an override needs a declared policy"
        );
        assert_eq!(registry.concurrency_policy("unregistered"), None);
    }

    /// Issue #2969: a start resolves the key from its input, the effective
    /// limit and the declared `on_conflict`. A type with no policy, a key
    /// that does not resolve and an unknown type each get the defaults.
    #[test]
    fn a_start_resolves_its_concurrency_triple() {
        use crate::concurrency::{ConcurrencyOnConflict, ConcurrencyPolicy};
        let mut declared = deadline_info_fixture("wf", None, None);
        declared.concurrency = Some(ConcurrencyPolicy::new("input.tenant", 2));
        let mut latest = deadline_info_fixture("latest", None, None);
        latest.concurrency = Some(ConcurrencyPolicy {
            on_conflict: ConcurrencyOnConflict::CancelRunning,
            ..ConcurrencyPolicy::new("input.tenant", 1)
        });
        let registry = HandlerRegistry::new(
            vec![declared, latest, deadline_info_fixture("plain", None, None)],
            vec![],
        );
        let input = serde_json::json!({ "tenant": "acme" });
        assert_eq!(
            registry.start_concurrency("wf", &input),
            (
                Some("acme".to_string()),
                Some(2),
                ConcurrencyOnConflict::Defer
            )
        );
        assert_eq!(
            registry.start_concurrency("latest", &input),
            (
                Some("acme".to_string()),
                Some(1),
                ConcurrencyOnConflict::CancelRunning
            )
        );
        assert_eq!(
            registry.start_concurrency("wf", &serde_json::json!({ "other": 1 })),
            (None, Some(2), ConcurrencyOnConflict::Defer),
            "a key that does not resolve keeps the limit"
        );
        let none = (None, None, ConcurrencyOnConflict::Defer);
        assert_eq!(registry.start_concurrency("plain", &input), none);
        assert_eq!(registry.start_concurrency("unregistered", &input), none);

        registry.run_defaults().write_through(
            "wf",
            crate::run_defaults::RunDefaultFields {
                concurrency_limit: Some(7),
                ..crate::run_defaults::RunDefaultFields::default()
            },
        );
        assert_eq!(
            registry.start_concurrency("wf", &input),
            (
                Some("acme".to_string()),
                Some(7),
                ConcurrencyOnConflict::Defer
            ),
            "the operator override wins"
        );
    }

    /// Issue #2407: a same-type successor or a retry keeps its stored cap,
    /// and takes a raise, never a drop.
    #[test]
    fn a_carried_cap_takes_a_raise_and_never_a_drop() {
        let policy = |limit| Some(crate::concurrency::ConcurrencyPolicy::new("input.k", limit));
        assert_eq!(carried_concurrency_cap(Some(2), policy(5)), Some(5));
        assert_eq!(carried_concurrency_cap(Some(5), policy(2)), Some(5));
        assert_eq!(carried_concurrency_cap(Some(3), None), Some(3));
        assert_eq!(carried_concurrency_cap(None, policy(5)), None);
        assert_eq!(carried_concurrency_cap(Some(-1), policy(5)), None);
    }

    /// Issue #2406 AC2: the fleet chain ceiling caps the chain cap of a child,
    /// override included. A child type with no cap stays uncapped.
    #[test]
    fn the_fleet_chain_ceiling_caps_a_child_override() {
        let hour = std::time::Duration::from_hours(1);
        let registry = HandlerRegistry::new(
            vec![
                deadline_info_fixture("wf", None, None),
                deadline_info_fixture("uncapped", None, None),
            ],
            vec![],
        )
        .with_max_workflow_chain_timeout(Some(2 * hour));
        registry.run_defaults().write_through(
            "wf",
            crate::run_defaults::RunDefaultFields {
                chain_execution_timeout: Some(10 * hour),
                ..crate::run_defaults::RunDefaultFields::default()
            },
        );
        let child = resolve_child_workflow_defaults(&registry, "wf");
        assert_eq!(
            child.chain_execution_timeout,
            Some(jiff::SignedDuration::from_hours(2))
        );
        let deadline = child.chain_deadline_at.expect("a chain deadline");
        assert!(deadline <= jiff::Timestamp::now() + jiff::SignedDuration::from_hours(2));
        let uncapped = resolve_child_workflow_defaults(&registry, "uncapped");
        assert_eq!(uncapped.chain_execution_timeout, None);
    }

    /// A DAG's shadow `WorkflowInfo` resolves through the exact same code
    /// path as a plain `#[workflow]` (issue #1412). `DagInfo::as_workflow_info`
    /// propagates `execution_timeout`/`sla` verbatim onto that shadow entry,
    /// and `HandlerRegistry::new` indexes it into `self.workflows` under the
    /// DAG's own name like any other `WorkflowInfo`.
    #[test]
    fn dag_shadow_workflow_info_resolves_like_a_plain_workflow() {
        let dag = crate::info::DagInfo {
            name: "my_dag",
            module: "tests",
            schedule: None,
            catchup: false,
            max_active_runs: 1,
            default_queue: None,
            builder: |_| {},
            workflow_handler: Some(|_ctx, input| Box::pin(async move { Ok(input) })),
            jitter: std::time::Duration::ZERO,
            overlap_policy: crate::policy::OverlapPolicy::Skip,
            buffer_all_max: 100,
            owner: None,
            runbook_url: None,
            severity: None,
            mcp: false,
            execution_timeout: Some(std::time::Duration::from_secs(120)),
            sla: Some(std::time::Duration::from_secs(90)),
        };
        let shadow_workflow_info = dag
            .as_workflow_info()
            .expect("workflow_handler is Some, so as_workflow_info must be Some");
        let registry = HandlerRegistry::new(vec![shadow_workflow_info], vec![]);
        assert_eq!(
            registry.resolve_dispatch_deadline("my_dag"),
            DispatchDeadline {
                execution_timeout: Some(jiff::SignedDuration::from_secs(120)),
                sla: Some(jiff::SignedDuration::from_secs(90)),
                max_execution_timeout_ceiling: None,
            }
        );
    }
}
