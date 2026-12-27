//! Fluent API for registering workflows, activities, and configuring the worker.

mod build;
mod built;
mod callbacks;
mod default;
mod defaults;
mod error;
mod limits;
mod payload;
mod registration;
#[cfg(test)]
mod tests;
mod validate_activities;
mod validate_dags;
mod validate_workflows;
mod worker_config;
mod worker_queues;
mod worker_tuning;

pub use defaults::{
    DEFAULT_ACTIVITY_START_TO_CLOSE, DEFAULT_CLAIM_BATCH_MAX, DEFAULT_DEBOUNCE_MAX_WAIT,
    DEFAULT_GAUGE_SAMPLE_INTERVAL, DEFAULT_MAX_ACTIVITY_INPUT_BYTES,
    DEFAULT_MAX_ACTIVITY_RESULT_BYTES, DEFAULT_MAX_CONCURRENT_CLAIMS,
    DEFAULT_MAX_SIGNAL_PAYLOAD_BYTES, DEFAULT_MAX_WORKFLOW_INPUT_BYTES,
    DEFAULT_MAX_WORKFLOW_PAUSE_DURATION, DEFAULT_MAX_WORKFLOW_START_DELAY,
    DEFAULT_PAYLOAD_OFFLOAD_THRESHOLD, DEFAULT_RETRY_AFTER_CEILING, DEFAULT_SHUTDOWN_TIMEOUT,
    DEFAULT_STICKY_TIMEOUT, MAX_CLAIM_SLOTS_PER_SHARD, raised_payload_cap,
};
pub use error::{FloatEq, HarvestBuilderError};
pub use validate_activities::{RESERVED_RATE_LIMIT_KEY_PREFIXES, validate_activity_rate_limits};
pub use validate_workflows::MAX_WORKFLOW_DURATION;
#[cfg(feature = "db")]
pub(crate) use worker_config::dedup_shard_assignments;
pub(crate) use worker_config::resolve_shard_assignments;
pub use worker_config::{
    DEFAULT_OWNER_DISK_CACHE_MIN_EVENTS, DEFAULT_WORKFLOW_CACHE_BYTES, StickyRoutingConfig,
    WorkerConfig,
};

use std::sync::Arc;
use std::time::Duration;

use crate::batch_start::BatchStartConfig;
use crate::context::{SharedStateMap, WorkflowHistoryPolicy};
use crate::info::{
    ActivityInfo, DagInfo, QueryHandlerInfo, SignalHandlerInfo, UpdateHandlerInfo, WorkflowInfo,
};
use crate::payload_codec::PayloadCodecs;
use crate::policy::WorkflowSchedule;
use crate::retention::RetentionConfig;
use crate::telemetry::TelemetryConfig;

/// Fluent builder for configuring the autumn-harvest engine.
///
/// In a full Autumn app, this is consumed by `HarvestPlugin` from the
/// `autumn-harvest-plugin` crate. In tests or standalone use, call
/// `.build()` directly.
///
/// ## Examples
///
/// ```rust
/// use autumn_harvest::builder::{HarvestBuilder, WorkerConfig};
///
/// struct DatabasePool;
///
/// let built = HarvestBuilder::new()
///     .workflows(vec![]) // usually from workflows![]
///     .activities(vec![]) // usually from activities![]
///     .dags(vec![]) // usually from dags![]
///     .worker(WorkerConfig::default())
///     .state(DatabasePool)
///     .build();
///
/// assert_eq!(built.workflow_count(), 0);
/// assert!(built.state::<DatabasePool>().is_some());
/// ```
pub struct HarvestBuilder {
    workflows: Vec<WorkflowInfo>,
    activities: Vec<ActivityInfo>,
    dags: Vec<DagInfo>,
    workflow_schedules: Vec<WorkflowSchedule>,
    auto_registered_dag_workflows: Vec<String>,
    /// Declarative query handlers collected via `queries![…]`.
    query_handlers: Vec<QueryHandlerInfo>,
    /// Declarative update handlers collected via `updates![…]`.
    update_handlers: Vec<UpdateHandlerInfo>,
    /// Declarative signal handler metadata collected via `signals![…]` (issue #610).
    signal_handlers: Vec<SignalHandlerInfo>,
    worker_config: WorkerConfig,
    state: SharedStateMap,
    telemetry: Option<TelemetryConfig>,
    retention: RetentionConfig,
    history_archiver: Option<Arc<dyn crate::retention::HistoryArchiver>>,
    /// Gets each aged event partition before the sweep drops it (issue #2009).
    partition_archiver: Option<Arc<dyn crate::partition_archive::PartitionArchiver>>,
    /// Ordered activity execution interceptor chain (issue #680). Index 0 is the
    /// OUTERMOST wrapper; the activity handler is innermost. Empty (default) =
    /// no interceptors.
    activity_interceptors: Vec<Arc<dyn crate::interceptor::ActivityInterceptor>>,
    payload_codecs: PayloadCodecs,
    /// Embedder-supplied external blob store for large-payload offloading (issue #524).
    payload_store: Option<Arc<dyn crate::payload_store::PayloadStore>>,
    /// Byte threshold above which payload-bearing fields are offloaded (issue #524).
    payload_offload_threshold: u64,
    history_policy: WorkflowHistoryPolicy,
    /// Server-side ceiling on `execution_timeout` (issue #243).
    ///
    /// When set, any `start_workflow` call that requests an `execution_timeout`
    /// larger than this ceiling is rejected with [`BuildError::ExecutionTimeoutExceedsCeiling`].
    /// `None` means no ceiling is enforced.
    max_workflow_execution_timeout: Option<Duration>,
    /// Server-side ceiling on the chain-scoped lifetime cap (issue #617).
    ///
    /// `max_workflow_execution_timeout` only caps a *specified* per-run
    /// timeout. This ceiling ALSO acts as a fleet-wide DEFAULT. A workflow that
    /// declares no chain cap inherits it as its chain deadline. So an operator
    /// can cap every chain even when a workflow under-specifies. `None` means
    /// no fleet-wide chain cap.
    max_workflow_chain_timeout: Option<Duration>,
    /// Optional hard ceiling on the number of durable events a RUNNING workflow
    /// execution may accumulate (issue #493). When a workflow's event count
    /// reaches or exceeds this value the execution is terminated with
    /// `WorkflowFailed` and a machine-readable reason. `None` = no ceiling.
    max_workflow_history_events: Option<u64>,
    /// Maximum allowed byte length for an activity input payload (issue #252).
    /// Default: 2 MiB.
    max_activity_input_bytes: u64,
    /// Maximum allowed byte length for an activity result payload (issue #252).
    /// Default: 2 MiB.
    max_activity_result_bytes: u64,
    /// Maximum allowed byte length for a signal payload (issue #252).
    /// Default: 256 KiB.
    max_signal_payload_bytes: u64,
    /// Maximum allowed byte length for a workflow start input payload (issue #252).
    /// Default: 2 MiB.
    max_workflow_input_bytes: u64,
    /// Maximum byte length for `current_details` strings set via
    /// `ctx.set_current_details(...)` (issue #473).
    /// Default: 1 KiB.
    max_current_details_bytes: usize,
    /// Opt-in durable workflow-log sink policy (issue #790). `None` = disabled.
    workflow_log_policy: Option<crate::context::WorkflowLogPolicy>,
    /// Server-side ceiling on workflow start delay (issue #322).
    /// Default: 365 days.
    max_workflow_start_delay: Option<Duration>,
    /// Grace window before cross-workflow signaling fails for unknown target (issue #330).
    unknown_target_grace_window: Option<Duration>,
    /// Hard caps for `POST /workflows/batch_start` (issue #357).
    batch_start_config: BatchStartConfig,
    /// Automatic per-queue load shedding (issue #1794). An empty config turns
    /// it off.
    load_shed: crate::load_shed::LoadShedConfig,
    /// Metric-gated automatic build-ramp abort (issue #1814). The default
    /// config is disabled.
    ramp_guard: crate::ramp_guard::RampGuardConfig,
    /// Declarative completion triggers (issue #517).
    completion_triggers: Vec<crate::completion_trigger::CompletionTrigger>,
    /// Server-side ceiling on `workflow_attempt` (issue #523).
    /// When set, `retry_policy.max_attempts` is clamped to `min(max_attempts, ceiling)`.
    max_workflow_attempts: Option<u32>,
    /// Ceiling on the `[from, to]` window accepted by `GET /admin/usage`
    /// (issue #596). `None` uses `crate::usage::default_usage_window_ceiling()`.
    usage_window_ceiling: Option<Duration>,
    /// Cap on distinct groups `GET /admin/usage` will return before failing
    /// loudly with `413` (issue #596). `None` uses
    /// `crate::usage::default_usage_max_groups()`.
    usage_max_groups: Option<usize>,
    /// Builder-wide completion-callback configuration (issue #605): default
    /// targets, SSRF host allowlist, HMAC secret, retry policy, and an
    /// optional custom deliverer.
    completion_callback_config: crate::completion_callback::CompletionCallbackBuilderConfig,
    audit_export_config: crate::audit_export::AuditExportBuilderConfig,
    /// The write ledger switch (issue #3073). `None`, the default, keeps the
    /// ledger off.
    write_ledger: Option<Arc<crate::write_ledger::WriteLedgerConfig>>,
    /// Retention window for request-scoped start idempotency keys (issue #808).
    /// A repeated `idempotency_key` within this window deduplicates onto the same
    /// execution; after it elapses the key is reusable. `None` uses
    /// [`crate::start_idempotency::DEFAULT_START_IDEMPOTENCY_WINDOW`] (24h).
    start_idempotency_window: Option<Duration>,
    /// Sandbox policy per registered WASM activity (issue #965), keyed by name.
    #[cfg(feature = "wasm-activities")]
    wasm_bindings: std::collections::HashMap<String, crate::wasm_store::WasmBinding>,
    /// Shared WASM engine + compiled-module cache, created lazily on the first
    /// `wasm_activity(...)` call (issue #965). `None` = no WASM activities.
    #[cfg(feature = "wasm-activities")]
    wasm_store: Option<Arc<crate::wasm_activities::WasmModuleStore>>,
    /// `(activity_name, module_bytes, signature)` entries published to each
    /// worker's shard DB at startup (issue #965, issue #1838).
    #[cfg(feature = "wasm-activities")]
    wasm_module_registrations: Vec<(String, Vec<u8>, Option<String>)>,
    /// Trusted WASM publisher keys and the accepted signature schemes
    /// (issues #1838 and #2867).
    #[cfg(feature = "wasm-activities")]
    wasm_trust: crate::wasm_signing::WasmTrustConfig,
}

/// Built harvest registration set produced by [`HarvestBuilder::build`].
pub struct BuiltHarvest {
    workflows: Vec<WorkflowInfo>,
    activities: Vec<ActivityInfo>,
    dags: Vec<DagInfo>,
    workflow_schedules: Vec<WorkflowSchedule>,
    /// Declarative query handlers indexed by workflow name for fast lookup.
    query_handlers: Vec<QueryHandlerInfo>,
    /// Declarative update handlers indexed by workflow name for fast lookup.
    update_handlers: Vec<UpdateHandlerInfo>,
    /// Declarative signal handler metadata (issue #610).
    signal_handlers: Vec<SignalHandlerInfo>,
    worker_config: WorkerConfig,
    state: SharedStateMap,
    telemetry: Arc<TelemetryConfig>,
    retention: RetentionConfig,
    history_archiver: Option<Arc<dyn crate::retention::HistoryArchiver>>,
    /// Gets each aged event partition before the sweep drops it (issue #2009).
    partition_archiver: Option<Arc<dyn crate::partition_archive::PartitionArchiver>>,
    /// Ordered activity execution interceptor chain (issue #680). Index 0 = outermost.
    activity_interceptors: Vec<Arc<dyn crate::interceptor::ActivityInterceptor>>,
    payload_codecs: PayloadCodecs,
    /// Configured large-payload offloader (issue #524). `None` = no store registered.
    payload_offloader: Option<Arc<crate::payload_store::PayloadOffloader>>,
    history_policy: WorkflowHistoryPolicy,
    /// Server-side ceiling on `execution_timeout` (issue #243). `None` = no ceiling.
    pub max_workflow_execution_timeout: Option<Duration>,
    /// Server-side ceiling on the chain-scoped lifetime cap AND fleet-wide chain
    /// default (issue #617). `None` = no chain cap applied fleet-wide.
    pub max_workflow_chain_timeout: Option<Duration>,
    /// Hard ceiling on durable event count per execution (issue #493). `None` = no ceiling.
    pub max_workflow_history_events: Option<u64>,
    /// Maximum allowed byte length for an activity input payload (issue #252).
    /// Default: 2 MiB.
    pub max_activity_input_bytes: u64,
    /// Maximum allowed byte length for an activity result payload (issue #252).
    /// Default: 2 MiB.
    pub max_activity_result_bytes: u64,
    /// Maximum allowed byte length for a signal payload (issue #252).
    /// Default: 256 KiB.
    pub max_signal_payload_bytes: u64,
    /// Maximum allowed byte length for a workflow start input payload (issue #252).
    /// Default: 2 MiB.
    pub max_workflow_input_bytes: u64,
    /// Maximum byte length for `current_details` strings (issue #473).
    /// Default: 1 KiB.
    pub max_current_details_bytes: usize,
    /// Opt-in durable workflow-log sink policy (issue #790). `None` = disabled.
    pub workflow_log_policy: Option<crate::context::WorkflowLogPolicy>,
    /// Server-side ceiling on workflow start delay (issue #322).
    /// Default: 365 days.
    pub max_workflow_start_delay: Duration,
    /// Grace window before cross-workflow signaling fails for unknown target (issue #330).
    pub unknown_target_grace_window: Duration,
    /// Hard caps for `POST /workflows/batch_start` (issue #357).
    pub batch_start_config: BatchStartConfig,
    /// Automatic per-queue load shedding (issue #1794). An empty config turns
    /// it off.
    pub load_shed: crate::load_shed::LoadShedConfig,
    /// Metric-gated automatic build-ramp abort (issue #1814). The default
    /// config is disabled.
    pub ramp_guard: crate::ramp_guard::RampGuardConfig,
    /// Declarative completion triggers (issue #517).
    completion_triggers: Vec<crate::completion_trigger::CompletionTrigger>,
    /// Server-side ceiling on workflow retry attempts (issue #523). `None` = no ceiling.
    pub max_workflow_attempts: Option<u32>,
    /// Ceiling on the `[from, to]` window accepted by `GET /admin/usage`
    /// (issue #596). Defaults to 90 days.
    pub usage_window_ceiling: Duration,
    /// Cap on distinct groups `GET /admin/usage` will return before failing
    /// loudly with `413` (issue #596). Defaults to 10,000.
    pub usage_max_groups: usize,
    /// Resolved builder-wide completion-callback configuration (issue #605).
    /// `deliverer` is still `None` here when the embedder did not supply a
    /// custom one — the plugin substitutes its default `reqwest`-based
    /// implementation at runtime startup.
    completion_callback_config: crate::completion_callback::CompletionCallbackBuilderConfig,
    audit_export_config: crate::audit_export::AuditExportBuilderConfig,
    /// The write ledger switch (issue #3073). `None`, the default, keeps the
    /// ledger off.
    write_ledger: Option<Arc<crate::write_ledger::WriteLedgerConfig>>,
    /// When set, `into_worker_parts*` does **not** install the process-global
    /// audit-export config (issue #953).
    ///
    /// The plugin runner publishes it itself, once its whole build has
    /// succeeded. Without this, the conversion installs the config partway
    /// through a still-fallible build. The scanner of a runtime already
    /// running in this process can tick inside that window. It can then ship
    /// audit records to a sink that never came into service. A webhook-only
    /// build can instead stop exporting, because the direct-worker path writes
    /// `None` when it finds no embedder sink. A later restore cannot un-send
    /// those records, so the write is suppressed rather than compensated.
    defer_audit_export_install: bool,
    /// Retention window for request-scoped start idempotency keys (issue #808).
    /// Defaults to [`crate::start_idempotency::DEFAULT_START_IDEMPOTENCY_WINDOW`]
    /// (24h) when unset on the builder.
    pub start_idempotency_window: Duration,
    /// Sandbox policy per registered WASM activity (issue #965), keyed by name.
    #[cfg(feature = "wasm-activities")]
    wasm_bindings: std::collections::HashMap<String, crate::wasm_store::WasmBinding>,
    /// Shared WASM engine + compiled-module cache (issue #965). `None` = no WASM
    /// activities registered.
    #[cfg(feature = "wasm-activities")]
    wasm_store: Option<Arc<crate::wasm_activities::WasmModuleStore>>,
    /// `(activity_name, module_bytes)` pairs published to each worker's shard DB
    /// at startup (issue #965).
    #[cfg(feature = "wasm-activities")]
    wasm_module_registrations: Vec<(String, Vec<u8>, Option<String>)>,
}
