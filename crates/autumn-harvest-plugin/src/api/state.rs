//! Runtime handles and the shared state of the management API.

use super::health::ReadyDatabaseVerdict;
use crate::state::HarvestDbPool;
use autumn_harvest::WorkflowHandleClient;
use autumn_harvest::audit::HEADER_ACTOR;
use autumn_harvest::batch_start::{
    BatchStartConfig, DEFAULT_BATCH_START_MAX_BYTES, DEFAULT_BATCH_START_MAX_ITEMS,
};
use autumn_harvest::error::{HarvestError, HarvestResult};
use autumn_harvest::policy::WorkflowSchedule;
use autumn_harvest::retention::{RetentionConfig, RetentionMonitor};
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor, SchedulerSnapshot};
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::types::ShardId;
use autumn_harvest::worker::HandlerRegistry;
#[cfg(all(
    feature = "sqlite",
    any(feature = "mcp", feature = "webhooks", feature = "connectors")
))]
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

#[derive(Clone)]
pub struct HarvestRetentionRuntime {
    pub(super) config: RetentionConfig,
    pub(super) monitor: Option<RetentionMonitor>,
    pub(super) trigger: Option<tokio::sync::mpsc::Sender<()>>,
    /// Retention is on, but `run_on` places it on other processes. The status says so, and
    /// `run-now` names the fix.
    pub(super) placed_elsewhere: bool,
}

impl HarvestRetentionRuntime {
    #[must_use]
    pub const fn new(
        config: RetentionConfig,
        monitor: Option<RetentionMonitor>,
        trigger: Option<tokio::sync::mpsc::Sender<()>>,
    ) -> Self {
        Self {
            config,
            monitor,
            trigger,
            placed_elsewhere: false,
        }
    }

    #[must_use]
    pub const fn disabled(config: RetentionConfig) -> Self {
        Self::new(config, None, None)
    }

    /// Retention is on, but this process does not run it.
    ///
    /// The role or an explicit `scheduler_enabled` places the janitor on other
    /// processes. `GET /admin/retention` then reports `placed_elsewhere:
    /// true`. `run-now` returns a 503 that names `run_on = "all"`.
    #[must_use]
    pub const fn placed_elsewhere(config: RetentionConfig) -> Self {
        let mut runtime = Self::new(config, None, None);
        runtime.placed_elsewhere = true;
        runtime
    }
}

#[derive(Clone)]
pub struct HarvestApiRuntime {
    pub(super) registry: Arc<HandlerRegistry>,
    pub(super) dags: Arc<DagCatalog>,
    registered_dag_names: Arc<HashSet<String>>,
    workflow_schedules: Arc<Vec<WorkflowSchedule>>,
    pub(super) worker_id: Option<String>,
    pub(super) queues: Vec<String>,
    pub(super) scheduler: SchedulerMonitor,
    pub(super) retention: HarvestRetentionRuntime,
    pub(super) router: ShardRouter,
    /// Secret-free effective-config snapshot, served by `GET /admin/config`. The runtime carries
    /// it, so no integrator must remember a separate `set_effective_config` call. Every
    /// `BuiltHarvest` consumer goes through the shared `HarvestRunner::start` seam. That seam
    /// attaches the snapshot via [`HarvestApiRuntime::with_effective_config`].
    ///
    /// **`None` when never captured.** `HarvestApiRuntime::new` leaves this
    /// unset. A runtime built directly through that constructor then *fails
    /// closed* on `GET /admin/config` and serves no fabricated defaults. For
    /// an incident-triage endpoint, a plausible but wrong config is worse than
    /// an honest error.
    /// Wrapped in `Arc` so the per-request `runtime()` clone stays cheap.
    effective_config: Option<Arc<autumn_harvest::effective_config::EffectiveConfigView>>,
    /// The history archiver that retention writes to.
    ///
    /// `GET /workflows/{id}/archived-history` and its Vantage page read
    /// pruned runs back through it. `None` when no archiver is set.
    history_archiver: Option<Arc<dyn autumn_harvest::HistoryArchiver>>,
}

impl HarvestApiRuntime {
    /// Build an API runtime snapshot from the available Harvest registrations
    /// and any locally owned worker/scheduler state.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        registry: Arc<HandlerRegistry>,
        dags: Arc<DagCatalog>,
        workflow_schedules: Arc<Vec<WorkflowSchedule>>,
        worker_id: Option<String>,
        queues: Vec<String>,
        scheduler: SchedulerMonitor,
        retention: HarvestRetentionRuntime,
        router: ShardRouter,
    ) -> Self {
        let mut registered_dag_names = dags
            .values()
            .filter(|dag| dag.is_unified)
            .map(|dag| dag.name.clone())
            .collect::<HashSet<_>>();
        registered_dag_names.extend(
            workflow_schedules
                .iter()
                .filter_map(|schedule| schedule.dag_name.clone()),
        );

        let this = Self {
            registry,
            dags,
            registered_dag_names: Arc::new(registered_dag_names),
            workflow_schedules,
            worker_id,
            queues,
            scheduler,
            retention,
            router: router.clone(),
            // The shared `HarvestRunner::start` seam attaches the snapshot via
            // `with_effective_config`. Without it, `GET /admin/config` fails
            // closed (see the field doc).
            effective_config: None,
            history_archiver: None,
        };
        if let Some(first_queue) = this.queues.as_slice().first()
            && let Ok(mut lock) =
                autumn_harvest::completion_trigger::GLOBAL_DEFAULT_WORKFLOW_QUEUE.write()
            && lock.is_none()
        {
            *lock = Some(first_queue.clone());
        }
        autumn_harvest::shard::install_global_router(router);
        this
    }

    /// Shard router used to pick a destination for new workflows.
    #[must_use]
    pub const fn router(&self) -> &ShardRouter {
        &self.router
    }

    /// In-process workflow schedule registrations known to this runtime.
    ///
    /// Returns the schedules that were registered via
    /// [`autumn_harvest::builder::HarvestBuilder::workflow_schedule`] at startup. Schedules added
    /// dynamically via the management API are stored only in the database and
    /// will not appear here.
    #[must_use]
    pub fn workflow_schedules(&self) -> &[WorkflowSchedule] {
        &self.workflow_schedules
    }

    /// Add DAG names that were promoted to the unified workflow execution path.
    #[must_use]
    pub fn with_registered_dag_names(mut self, names: impl IntoIterator<Item = String>) -> Self {
        let mut registered = (*self.registered_dag_names).clone();
        registered.extend(names);
        self.registered_dag_names = Arc::new(registered);
        self
    }

    /// Attach the history archiver that retention writes to.
    ///
    /// The archived-history route and page read pruned runs through it.
    #[must_use]
    pub fn with_history_archiver(
        mut self,
        archiver: Arc<dyn autumn_harvest::HistoryArchiver>,
    ) -> Self {
        self.history_archiver = Some(archiver);
        self
    }

    /// The history archiver on this runtime, if any.
    #[must_use]
    pub fn history_archiver(&self) -> Option<&Arc<dyn autumn_harvest::HistoryArchiver>> {
        self.history_archiver.as_ref()
    }

    /// Attach the resolved, secret-free effective-config snapshot.
    ///
    /// The shared `HarvestRunner::start` bring-up path calls this. Every
    /// `BuiltHarvest` consumer goes through it: the `HarvestPlugin` web-app
    /// path and the standalone runner. So `GET /admin/config` serves the
    /// resolved config with no separate `set_effective_config` call to
    /// remember. A runtime built through
    /// [`HarvestApiRuntime::new`] without this call fails closed on
    /// `GET /admin/config`.
    #[must_use]
    pub fn with_effective_config(
        mut self,
        view: autumn_harvest::effective_config::EffectiveConfigView,
    ) -> Self {
        self.effective_config = Some(Arc::new(view));
        self
    }

    /// The resolved effective-config snapshot carried by this runtime.
    ///
    /// `None` when [`HarvestApiRuntime::new`] built the runtime without
    /// [`with_effective_config`](HarvestApiRuntime::with_effective_config).
    /// The `GET /admin/config` handler then fails closed.
    #[must_use]
    pub(crate) fn effective_config(
        &self,
    ) -> Option<autumn_harvest::effective_config::EffectiveConfigView> {
        self.effective_config.as_ref().map(|v| (**v).clone())
    }

    #[must_use]
    pub(crate) fn is_registered_dag(&self, dag_name: &str) -> bool {
        self.registered_dag_names.contains(dag_name)
    }

    /// All registered unified-DAG names (derived from `DagCatalog` + schedule DAG names at
    /// startup). Used by the reachability report to avoid classifying a registered DAG with
    /// live executions as `orphaned`.
    #[must_use]
    pub(crate) fn registered_dag_names(&self) -> &HashSet<String> {
        &self.registered_dag_names
    }
}

/// A function that extracts an actor identity string from request headers.
///
/// Implement this to integrate with the application's authentication layer.
/// The returned string should identify the operator performing the action
/// (e.g. a username, API key owner, or service account name).
///
/// If no extractor is configured, the default header-based fallback is used:
/// read `X-Harvest-Actor`, otherwise return `"anonymous"`. Using `"anonymous"`
/// is only acceptable for local or dev deployments.
pub type ActorExtractorFn = Arc<dyn Fn(&axum::http::HeaderMap) -> String + Send + Sync + 'static>;

#[derive(Clone)]
pub struct HarvestApiState {
    runtime: Arc<Mutex<Option<HarvestApiRuntime>>>,
    storage_pool: Arc<Mutex<Option<HarvestDbPool>>>,
    /// `2 × worker_heartbeat_interval`; derived from `WorkerConfig` at startup.
    pub(super) worker_stale_threshold: Arc<Mutex<std::time::Duration>>,
    /// Optional actor extractor injected by the plugin embedder.
    actor_extractor: Arc<Mutex<Option<ActorExtractorFn>>>,
    /// Audit log retention in days (default: 90).
    audit_retention_days: Arc<Mutex<Option<i64>>>,
    /// Runtime profile used to decide whether unauthenticated admin routes are acceptable.
    deployment_profile: Arc<Mutex<String>>,
    /// Whether the management API was mounted behind an embedder-provided auth boundary.
    admin_auth_boundary: Arc<Mutex<bool>>,
    /// Explicit opt-out that opens mutating routes with no auth.
    allow_unauthenticated_mutations: Arc<Mutex<bool>>,
    /// Autumn session key used by built-in guards when no outer auth boundary is configured.
    admin_auth_session_key: Arc<Mutex<String>>,
    /// When enabled, `/health` returns 503 until writable shards are ready.
    health_requires_shard_readiness: Arc<Mutex<bool>>,
    /// Set at shutdown. `/health/ready` then returns 503.
    draining: Arc<std::sync::atomic::AtomicBool>,
    /// The autumn-web probe state, linked on the plugin path. autumn-web marks it at SIGTERM,
    /// before its shutdown hooks run.
    host_probes: Arc<Mutex<Option<autumn_web::probe::ProbeState>>>,
    /// The last readiness database result and its time.
    pub(super) ready_cache:
        Arc<tokio::sync::Mutex<Option<(tokio::time::Instant, ReadyDatabaseVerdict)>>>,
    /// Default drain deadline offset used when `POST /workers/{id}/drain` omits `deadline_at`.
    /// Set from `WorkerConfig::shutdown_timeout` at startup. It defaults to
    /// `DEFAULT_SHUTDOWN_TIMEOUT` (25 s).
    worker_shutdown_timeout: Arc<Mutex<std::time::Duration>>,
    /// Per-shard Postgres URLs used by workflow result LISTEN/NOTIFY waits.
    workflow_result_notification_urls: Arc<Mutex<BTreeMap<ShardId, String>>>,
    /// Maximum wait accepted by `GET /workflows/{id}/result?wait=...`.
    workflow_result_max_wait: Arc<Mutex<std::time::Duration>>,
    /// Per-query execution timeout; derived from `WorkerConfig::query_timeout` at startup. Defaults
    /// to 5 s.
    query_timeout: Arc<Mutex<std::time::Duration>>,
    /// Server-side ceiling on `execution_timeout`. `None` = no ceiling enforced.
    max_workflow_execution_timeout: Arc<Mutex<Option<std::time::Duration>>>,
    /// Server-side ceiling on the chain-scoped lifetime cap AND fleet-wide chain default. `None` =
    /// no chain cap applied fleet-wide.
    max_workflow_chain_timeout: Arc<Mutex<Option<std::time::Duration>>>,
    /// The base wait before the settle raises of the live rows.
    concurrency_raise_settle_delay: Arc<Mutex<std::time::Duration>>,
    /// SSE keepalive comment interval. Default 15 s.
    sse_keepalive_interval: Arc<Mutex<std::time::Duration>>,
    /// Maximum SSE event buffer depth per stream. Default 1024.
    sse_buffer_depth: Arc<Mutex<usize>>,
    /// Maximum allowed workflow start delay. Defaults to 365 days.
    max_workflow_start_delay: Arc<Mutex<std::time::Duration>>,
    /// Hard caps for `POST /workflows/batch_start`.
    batch_start_max_items: Arc<Mutex<usize>>,
    batch_start_max_bytes: Arc<Mutex<u64>>,
    /// In-process snapshot of active admission gates.
    ///
    /// Refreshed from Postgres every ≤1 s by the background gate-refresh task
    /// so cross-replica gate creates/lifts propagate within the ≤2 s p95 SLO.
    /// Loaded from Postgres before the worker pool starts accepting new work so
    /// there is no admission window between plugin boot and re-apply.
    gate_cache: Arc<autumn_harvest::AdmissionGateCache>,
    /// Hard ceiling on per-execution event count. `None` = ceiling disabled; executions are
    /// terminated when they exceed this count.
    max_workflow_history_events: Arc<Mutex<Option<u64>>>,
    /// Default max-wait cap for debounced workflow starts. Applied when `DebouncePolicy.max_wait`
    /// is `None`. Defaults to 1 hour.
    default_debounce_max_wait: Arc<Mutex<std::time::Duration>>,
    /// Server-side ceiling on `workflow_retry_policy.max_attempts`. `None` = no ceiling enforced.
    max_workflow_attempts: Arc<Mutex<Option<u32>>>,
    /// Ceiling on the `[from, to]` window accepted by `GET /admin/usage`.
    ///
    /// Defaults to 90 days; guards against an accidental full-table scan
    /// across every shard.
    usage_window_ceiling: Arc<Mutex<std::time::Duration>>,
    /// Cap on distinct groups `GET /admin/usage` will return before failing loudly with `413`.
    /// Defaults to 10,000.
    usage_max_groups: Arc<Mutex<usize>>,
    /// Build ramp guard settings, mirrored from `BuiltHarvest::ramp_guard` at startup. The default
    /// is disabled.
    ramp_guard_config: Arc<Mutex<autumn_harvest::ramp_guard::RampGuardConfig>>,
    /// SSRF policy for completion-callback targets, mirrored from
    /// `BuiltHarvest::completion_callback_config()` at startup. The HTTP start route validates a
    /// target the same way that `enqueue_completion_deliveries` does at delivery time.
    completion_callback_ssrf_policy: Arc<Mutex<autumn_harvest::completion_callback::SsrfPolicy>>,
    /// Codec registry mirrored from `BuiltHarvest::payload_codecs()` at startup so admin read
    /// surfaces can decode envelopes. Defaults to the identity-only registry.
    payload_codecs: Arc<Mutex<autumn_harvest::payload_codec::PayloadCodecs>>,
    /// Deployment-level opt-in for read-path payload decoding. Default **off**: no handler decodes
    /// a payload.
    decode_payloads_on_read: Arc<Mutex<bool>>,
    /// Retention window for start idempotency keys, mirrored from
    /// `BuiltHarvest::start_idempotency_window` at startup. The start route dedups a repeated
    /// `idempotency_key` within it. Defaults to 24h.
    start_idempotency_window: Arc<Mutex<std::time::Duration>>,
    /// Thresholds for the rolled-up `GET /admin/status` verdict. Starter defaults; overridable per
    /// deployment via the plugin builder.
    status_thresholds: Arc<Mutex<crate::status_summary::StatusThresholds>>,
    /// Synthetic liveness canary configuration, mirrored from the plugin builder at startup. `GET
    /// /admin/canary` reads the probe interval and staleness window from it. `None` when the canary
    /// is off.
    canary_config: Arc<Mutex<Option<crate::canary::CanaryConfig>>>,
    /// The agent profile overlay store of the `/agents/{kind}/profile` routes. `None` makes each of
    /// those routes answer `404`.
    agent_overlay_store: Arc<Mutex<Option<Arc<dyn autumn_harvest_agent::ProfileOverlayStore>>>>,
    /// Refuse `start_harvest_runtime` unless ambient Harvest configuration resolves to `embedded`
    /// mode.
    ///
    /// Set only by the dev runtime (`crate::dev`), which owns one ephemeral
    /// cluster and has no second database for `split`/`external` storage.
    /// Every ordinary embedder leaves this `false` and keeps full support
    /// for both modes. This is a backstop, not the primary gate. The dev
    /// runtime already refuses before provisioning, and again before the
    /// server starts. This only matters if ambient configuration changed in
    /// the narrow window after that.
    require_embedded_harvest_mode: Arc<Mutex<bool>>,
    /// The revision fence of the stored TLS key exchange policy. The admin
    /// routes and the refresh of this app apply through it. Each install
    /// of a store makes a new fence, because the revisions count per store.
    tls_policy_fence: Arc<Mutex<Arc<autumn_harvest::pq_tls::stored::RevisionFence>>>,
    /// The token and audit store of a SQLite app.
    #[cfg(feature = "sqlite")]
    sqlite_auth_store: Arc<Mutex<Option<Arc<autumn_harvest_sqlite::SqliteAuthStore>>>>,
    /// The control Harvest of a SQLite app. MCP, webhook and connector starts go through it, not
    /// the Postgres start path.
    #[cfg(feature = "sqlite")]
    sqlite_backend: Arc<SqliteBackendSlot>,
    /// The run tenant reader of a SQLite app. The tenant binding layer
    /// reads the run tenant through it, not through the storage pool.
    #[cfg(feature = "sqlite")]
    sqlite_run_tenants: Arc<std::sync::OnceLock<crate::sqlite::RunTenants>>,
    /// The sampling policy store of a SQLite app, on the control Harvest
    /// file. The sampling policy routes read it, not the storage pool.
    #[cfg(feature = "sqlite")]
    sqlite_sampling_store:
        Arc<std::sync::OnceLock<Arc<autumn_harvest_agent::sampling::SqliteSamplingPolicyStore>>>,
    /// The activity names that a stored DAG upload may use (issue #3269).
    /// The build sets it from the registered activities.
    #[cfg(feature = "stored-dags")]
    stored_dag_catalog: Arc<Mutex<autumn_harvest::stored_dag::ActivityCatalog>>,
    /// The stored DAG store of a SQLite app, on the control Harvest file.
    #[cfg(all(feature = "sqlite", feature = "stored-dags"))]
    sqlite_dag_store: Arc<std::sync::OnceLock<Arc<autumn_harvest_sqlite::SqliteDagStore>>>,
}

/// The SQLite handle of a [`HarvestApiState`].
///
/// `on` is set at build. The handle is set at startup. A request between
/// the two gets `503`, never the Postgres path.
#[cfg(feature = "sqlite")]
#[derive(Default)]
struct SqliteBackendSlot {
    on: std::sync::atomic::AtomicBool,
    /// A shared control file moves between hosts, so the handle changes
    /// with each drive of this process.
    handle: crate::sqlite::ControlCell,
    /// The slot fleet cell of the boot. A start surface outside the HTTP
    /// routes reads its start files through it.
    slots: std::sync::OnceLock<crate::sqlite::SlotCell>,
}

impl Default for HarvestApiState {
    fn default() -> Self {
        Self {
            runtime: Arc::default(),
            storage_pool: Arc::default(),
            worker_stale_threshold: Arc::new(Mutex::new(std::time::Duration::from_secs(10))),
            actor_extractor: Arc::default(),
            audit_retention_days: Arc::new(Mutex::new(None)),
            deployment_profile: Arc::new(Mutex::new("unknown".to_string())),
            admin_auth_boundary: Arc::new(Mutex::new(false)),
            allow_unauthenticated_mutations: Arc::new(Mutex::new(false)),
            admin_auth_session_key: Arc::new(Mutex::new("user_id".to_string())),
            health_requires_shard_readiness: Arc::new(Mutex::new(false)),
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            host_probes: Arc::new(Mutex::new(None)),
            ready_cache: Arc::new(tokio::sync::Mutex::new(None)),
            worker_shutdown_timeout: Arc::new(Mutex::new(
                autumn_harvest::builder::DEFAULT_SHUTDOWN_TIMEOUT,
            )),
            workflow_result_notification_urls: Arc::default(),
            workflow_result_max_wait: Arc::new(Mutex::new(std::time::Duration::from_secs(30))),
            query_timeout: Arc::new(Mutex::new(std::time::Duration::from_secs(5))),
            max_workflow_execution_timeout: Arc::new(Mutex::new(None)),
            max_workflow_chain_timeout: Arc::new(Mutex::new(None)),
            concurrency_raise_settle_delay: Arc::new(Mutex::new(
                crate::run_defaults_api::CONCURRENCY_RAISE_SETTLE_DELAY,
            )),
            sse_keepalive_interval: Arc::new(Mutex::new(std::time::Duration::from_secs(15))),
            sse_buffer_depth: Arc::new(Mutex::new(1024)),
            max_workflow_start_delay: Arc::new(Mutex::new(std::time::Duration::from_hours(8760))),
            batch_start_max_items: Arc::new(Mutex::new(DEFAULT_BATCH_START_MAX_ITEMS)),
            batch_start_max_bytes: Arc::new(Mutex::new(DEFAULT_BATCH_START_MAX_BYTES)),
            gate_cache: Arc::new(autumn_harvest::AdmissionGateCache::new()),
            max_workflow_history_events: Arc::new(Mutex::new(None)),
            default_debounce_max_wait: Arc::new(Mutex::new(std::time::Duration::from_secs(3600))),
            max_workflow_attempts: Arc::new(Mutex::new(None)),
            usage_window_ceiling: Arc::new(Mutex::new(
                autumn_harvest::usage::default_usage_window_ceiling(),
            )),
            usage_max_groups: Arc::new(Mutex::new(
                autumn_harvest::usage::default_usage_max_groups(),
            )),
            ramp_guard_config: Arc::new(Mutex::new(
                autumn_harvest::ramp_guard::RampGuardConfig::default(),
            )),
            completion_callback_ssrf_policy: Arc::new(Mutex::new(
                autumn_harvest::completion_callback::SsrfPolicy::default(),
            )),
            payload_codecs: Arc::new(Mutex::new(
                autumn_harvest::payload_codec::PayloadCodecs::default(),
            )),
            decode_payloads_on_read: Arc::new(Mutex::new(false)),
            start_idempotency_window: Arc::new(Mutex::new(
                autumn_harvest::start_idempotency::DEFAULT_START_IDEMPOTENCY_WINDOW,
            )),
            status_thresholds: Arc::new(Mutex::new(
                crate::status_summary::StatusThresholds::default(),
            )),
            canary_config: Arc::new(Mutex::new(None)),
            agent_overlay_store: Arc::new(Mutex::new(None)),
            require_embedded_harvest_mode: Arc::new(Mutex::new(false)),
            tls_policy_fence: Arc::default(),
            #[cfg(feature = "sqlite")]
            sqlite_auth_store: Arc::new(Mutex::new(None)),
            #[cfg(feature = "sqlite")]
            sqlite_backend: Arc::default(),
            #[cfg(feature = "sqlite")]
            sqlite_run_tenants: Arc::default(),
            #[cfg(feature = "sqlite")]
            sqlite_sampling_store: Arc::default(),
            #[cfg(feature = "stored-dags")]
            stored_dag_catalog: Arc::default(),
            #[cfg(all(feature = "sqlite", feature = "stored-dags"))]
            sqlite_dag_store: Arc::default(),
        }
    }
}

impl HarvestApiState {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Update the worker stale threshold used by `/workers` routes.
    ///
    /// Call this during startup with `2 × WorkerConfig::worker_heartbeat_interval`
    /// so the API correctly reflects the configured heartbeat cadence.
    pub fn set_worker_stale_threshold(&self, threshold: std::time::Duration) {
        *self
            .worker_stale_threshold
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = threshold;
    }

    /// Override the per-query execution timeout (default 5 s).
    ///
    /// Call this at startup with `WorkerConfig::query_timeout` so the management
    /// API honours the same timeout as the worker's in-process query dispatch.
    pub fn set_query_timeout(&self, timeout: std::time::Duration) {
        *self
            .query_timeout
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = timeout;
    }

    /// Current per-query execution timeout.
    #[must_use]
    pub fn query_timeout(&self) -> std::time::Duration {
        *self
            .query_timeout
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Set the server-side ceiling for workflow execution timeouts.
    ///
    /// The plugin calls this at startup with
    /// `BuiltHarvest::max_workflow_execution_timeout`. `POST /workflows` then
    /// applies the cap to every start request.
    pub fn set_max_workflow_execution_timeout(&self, ceiling: Option<std::time::Duration>) {
        *self
            .max_workflow_execution_timeout
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = ceiling;
    }

    /// Current server-side ceiling for workflow execution timeouts.
    #[must_use]
    pub fn max_workflow_execution_timeout(&self) -> Option<std::time::Duration> {
        *self
            .max_workflow_execution_timeout
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Set the server-side ceiling for the chain-scoped lifetime cap.
    ///
    /// Propagated from `BuiltHarvest::max_workflow_chain_timeout` at startup. This
    /// ceiling both caps a workflow-declared chain cap AND acts as a fleet-wide
    /// default so `POST /workflows` starts inherit it even when a workflow
    /// under-specifies.
    pub fn set_max_workflow_chain_timeout(&self, ceiling: Option<std::time::Duration>) {
        *self
            .max_workflow_chain_timeout
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = ceiling;
    }

    /// Set the base wait before the settle raises of the live rows. A test sets a short wait.
    pub fn set_concurrency_raise_settle_delay(&self, delay: std::time::Duration) {
        *self
            .concurrency_raise_settle_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = delay;
    }

    /// The base wait before the settle raises of the live rows.
    #[must_use]
    pub fn concurrency_raise_settle_delay(&self) -> std::time::Duration {
        *self
            .concurrency_raise_settle_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Current server-side ceiling for workflow chain timeouts.
    #[must_use]
    pub fn max_workflow_chain_timeout(&self) -> Option<std::time::Duration> {
        *self
            .max_workflow_chain_timeout
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Set the server-side ceiling for workflow-level retry attempts.
    ///
    /// Call this during startup from the plugin to propagate
    /// `BuiltHarvest::max_workflow_attempts` into the API state so every start
    /// request can have the cap applied.
    pub fn set_max_workflow_attempts(&self, ceiling: Option<u32>) {
        *self
            .max_workflow_attempts
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = ceiling;
    }

    /// Current server-side ceiling for workflow attempts.
    #[must_use]
    pub fn max_workflow_attempts(&self) -> Option<u32> {
        *self
            .max_workflow_attempts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Set the SSRF policy used to validate completion-callback targets at registration time. Call
    /// this during startup from the plugin to mirror `BuiltHarvest::completion_callback_config()`.
    pub fn set_completion_callback_ssrf_policy(
        &self,
        policy: autumn_harvest::completion_callback::SsrfPolicy,
    ) {
        *self
            .completion_callback_ssrf_policy
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = policy;
    }

    /// Current SSRF policy for completion-callback targets.
    #[must_use]
    pub fn completion_callback_ssrf_policy(
        &self,
    ) -> autumn_harvest::completion_callback::SsrfPolicy {
        self.completion_callback_ssrf_policy
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Mirror the codec registry configured on the builder into the API state. Call this during
    /// startup from the plugin with `BuiltHarvest::payload_codecs()` so admin read surfaces can
    /// decode stored envelopes. Mirroring the registry alone changes nothing — decoding also
    /// requires the [`Self::set_decode_payloads_on_read`] opt-in and harvest-admin access on the
    /// request.
    pub fn set_payload_codecs(&self, codecs: autumn_harvest::payload_codec::PayloadCodecs) {
        *self
            .payload_codecs
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = codecs;
    }

    /// Snapshot of the mirrored codec registry.
    #[must_use]
    pub(crate) fn payload_codecs(&self) -> autumn_harvest::payload_codec::PayloadCodecs {
        self.payload_codecs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Enable or disable read-path payload decoding.
    ///
    /// Default **off**. With the flag off, no handler consults the codec registry, so no response
    /// carries a decoded payload.
    pub fn set_decode_payloads_on_read(&self, enabled: bool) {
        *self
            .decode_payloads_on_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = enabled;
    }

    /// Override the thresholds for the rolled-up `GET /admin/status` verdict. Mirrored from the
    /// plugin builder at startup.
    pub fn set_status_thresholds(&self, thresholds: crate::status_summary::StatusThresholds) {
        *self
            .status_thresholds
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = thresholds;
    }

    /// Current thresholds for the rolled-up `GET /admin/status` verdict.
    #[must_use]
    pub fn status_thresholds(&self) -> crate::status_summary::StatusThresholds {
        self.status_thresholds
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Mirror the built-in synthetic liveness canary configuration from the plugin builder at
    /// startup. `None` disables the canary.
    pub fn set_canary_config(&self, config: Option<crate::canary::CanaryConfig>) {
        *self
            .canary_config
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = config;
    }

    /// The mirrored synthetic liveness canary configuration, if enabled.
    #[must_use]
    pub fn canary_config(&self) -> Option<crate::canary::CanaryConfig> {
        self.canary_config
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Install the agent profile overlay store of the `/agents/{kind}/profile` routes. `None`
    /// removes it.
    pub fn set_agent_overlay_store(
        &self,
        store: Option<Arc<dyn autumn_harvest_agent::ProfileOverlayStore>>,
    ) {
        *self
            .agent_overlay_store
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = store;
    }

    /// The installed agent profile overlay store, if any.
    #[must_use]
    pub fn agent_overlay_store(
        &self,
    ) -> Option<Arc<dyn autumn_harvest_agent::ProfileOverlayStore>> {
        self.agent_overlay_store
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Mirror [`crate::plugin::HarvestPlugin`]'s dev-runtime-only flag, so `start_harvest_runtime`
    /// can also refuse a non-embedded ambient mode. See the field doc on
    /// `require_embedded_harvest_mode`.
    pub(crate) fn set_require_embedded_harvest_mode(&self, value: bool) {
        *self
            .require_embedded_harvest_mode
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = value;
    }

    /// Whether `start_harvest_runtime` must refuse a non-embedded ambient Harvest mode. See the
    /// field doc on `require_embedded_harvest_mode`.
    pub(crate) fn require_embedded_harvest_mode(&self) -> bool {
        *self
            .require_embedded_harvest_mode
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether read-path payload decoding is enabled.
    #[must_use]
    pub fn decode_payloads_on_read(&self) -> bool {
        *self
            .decode_payloads_on_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Set the hard ceiling on per-execution event count.
    ///
    /// Call this during startup from the plugin to propagate
    /// `BuiltHarvest::max_workflow_history_events` into the API state so the
    /// preflight check can surface it.
    pub fn set_max_workflow_history_events(&self, ceiling: Option<u64>) {
        *self
            .max_workflow_history_events
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = ceiling;
    }

    /// Current hard ceiling on per-execution event count.
    #[must_use]
    pub fn max_workflow_history_events(&self) -> Option<u64> {
        *self
            .max_workflow_history_events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Override the SSE keepalive comment interval (default 15 s).
    ///
    /// # Panics
    ///
    /// Panics if `interval` is zero.
    pub fn set_sse_keepalive_interval(&self, interval: std::time::Duration) {
        assert!(
            !interval.is_zero(),
            "SSE keepalive interval must be non-zero"
        );
        *self
            .sse_keepalive_interval
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = interval;
    }

    /// Current SSE keepalive comment interval.
    #[must_use]
    pub fn sse_keepalive_interval(&self) -> std::time::Duration {
        *self
            .sse_keepalive_interval
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Override the SSE per-stream event buffer depth (default 1024).
    ///
    /// When the producer falls behind by more than this many events the stream
    /// closes with a slow-consumer response.
    pub fn set_sse_buffer_depth(&self, depth: usize) {
        *self
            .sse_buffer_depth
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = depth;
    }

    /// Current SSE per-stream event buffer depth.
    #[must_use]
    pub fn sse_buffer_depth(&self) -> usize {
        *self
            .sse_buffer_depth
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Set the maximum start delay allowed.
    pub fn set_max_workflow_start_delay(&self, delay: std::time::Duration) {
        *self
            .max_workflow_start_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = delay;
    }

    /// Maximum allowed workflow start delay.
    #[must_use]
    pub fn max_workflow_start_delay(&self) -> std::time::Duration {
        *self
            .max_workflow_start_delay
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns the default max-wait cap applied to debounced workflow starts.
    #[must_use]
    pub fn default_debounce_max_wait(&self) -> std::time::Duration {
        *self
            .default_debounce_max_wait
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Override the default debounce max-wait cap.
    pub fn set_default_debounce_max_wait(&self, max_wait: std::time::Duration) {
        *self
            .default_debounce_max_wait
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = max_wait;
    }

    /// Returns the retention window for request-scoped start idempotency keys. Defaults to 24h.
    #[must_use]
    pub fn start_idempotency_window(&self) -> std::time::Duration {
        *self
            .start_idempotency_window
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Override the start-idempotency retention window.
    pub fn set_start_idempotency_window(&self, window: std::time::Duration) {
        *self
            .start_idempotency_window
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = window;
    }

    /// Returns the ceiling on the `[from, to]` window accepted by `GET /admin/usage`. Defaults to
    /// 90 days.
    #[must_use]
    pub fn usage_window_ceiling(&self) -> std::time::Duration {
        *self
            .usage_window_ceiling
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Override the `GET /admin/usage` window ceiling.
    pub fn set_usage_window_ceiling(&self, ceiling: std::time::Duration) {
        *self
            .usage_window_ceiling
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = ceiling;
    }

    /// Returns the cap on distinct groups `GET /admin/usage` will return before failing loudly with
    /// `413`. Defaults to 10,000.
    #[must_use]
    pub fn usage_max_groups(&self) -> usize {
        *self
            .usage_max_groups
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Override the `GET /admin/usage` group-count cap.
    pub fn set_usage_max_groups(&self, cap: usize) {
        *self
            .usage_max_groups
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = cap;
    }

    /// The build ramp guard settings.
    #[must_use]
    pub fn ramp_guard_config(&self) -> autumn_harvest::ramp_guard::RampGuardConfig {
        *self
            .ramp_guard_config
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Set the build ramp guard settings.
    ///
    /// The boot path reads them when it spawns the guard loop, so set them
    /// first.
    pub fn set_ramp_guard_config(&self, config: autumn_harvest::ramp_guard::RampGuardConfig) {
        *self
            .ramp_guard_config
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = config;
    }

    /// Set the hard caps for `POST /workflows/batch_start`.
    ///
    /// Call this during startup with values from [`BatchStartConfig`] so the
    /// management API honours operator-configured limits.
    pub fn set_batch_start_config(&self, config: &BatchStartConfig) {
        *self
            .batch_start_max_items
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = config.max_items_per_batch;
        *self
            .batch_start_max_bytes
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = config.max_total_bytes;
    }

    /// Maximum items per `POST /workflows/batch_start` request.
    #[must_use]
    pub fn batch_start_max_items(&self) -> usize {
        *self
            .batch_start_max_items
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Maximum total bytes for a `POST /workflows/batch_start` request body.
    #[must_use]
    pub fn batch_start_max_bytes(&self) -> u64 {
        *self
            .batch_start_max_bytes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Return a clone of the shared admission gate cache.
    ///
    /// The cache is populated at startup and refreshed every ≤1 s.
    #[must_use]
    pub fn gate_cache(&self) -> Arc<autumn_harvest::AdmissionGateCache> {
        Arc::clone(&self.gate_cache)
    }

    /// Switch the gate cache to fail-closed mode during plugin boot.
    ///
    /// The plugin calls this immediately after `new()`. A request that arrives
    /// before the boot-time gate load (see `initialize_gate_cache`) is then
    /// rejected, not let through by a transient DB error. A standalone router
    /// that skips this starts with an empty, fail-open cache.
    pub fn arm_gate_cache_fail_closed(&self) {
        self.gate_cache.set_fail_closed();
    }

    /// Pre-load the gate cache from Postgres during plugin startup.
    ///
    /// Called before the worker pool starts so there is no admission window
    /// between boot and re-apply. Also spawns the background refresh task.
    pub fn initialize_gate_cache(&self, gates: Vec<autumn_harvest::AdmissionGate>) {
        self.gate_cache.refresh(gates);
    }

    /// Install a custom actor extractor used to derive the `actor` field of
    /// audit records from incoming request headers.
    ///
    /// The closure receives the full `HeaderMap` of the mutating request and
    /// must return a non-empty string identifying the caller. Common patterns:
    /// - Read a `X-User-ID` header set by an upstream auth gateway.
    /// - Decode a JWT claim from `Authorization`.
    /// - Fall back to `"anonymous"` for unauthenticated dev routes.
    ///
    /// When no extractor is installed the default behaviour reads the
    /// `X-Harvest-Actor` header and falls back to `"anonymous"`.
    pub fn set_actor_extractor<F>(&self, f: F)
    where
        F: Fn(&axum::http::HeaderMap) -> String + Send + Sync + 'static,
    {
        *self
            .actor_extractor
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(f));
    }

    /// Set the audit log retention period in days.
    ///
    /// Audit records older than this threshold will be deleted on each
    /// retention sweep. Default: 90 days.
    pub fn set_audit_retention_days(&self, days: i64) {
        *self
            .audit_retention_days
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(days);
    }

    /// Record the host application's deployment profile for preflight checks.
    ///
    /// `dev` allows an unauthenticated local management API; every other
    /// profile is treated as non-dev and must have an auth boundary.
    ///
    /// A standalone embedder declares the profile with
    /// [`StandaloneAdminAuth::with_deployment_profile`]. See `docs/embedding.md`.
    pub fn set_deployment_profile(&self, profile: impl Into<String>) {
        *self
            .deployment_profile
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = profile.into();
    }

    /// Mark whether the Harvest management API is mounted behind auth.
    ///
    /// This reports the boundary provided via [`crate::plugin::HarvestPlugin::api_with_auth`]
    /// or [`StandaloneAdminAuth::with_admin_auth_boundary`]. It does not implement RBAC.
    /// See `docs/embedding.md` for the standalone path.
    pub fn set_admin_auth_boundary(&self, present: bool) {
        *self
            .admin_auth_boundary
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = present;
    }

    /// Open the mutating routes to a caller with no credential.
    ///
    /// Outside the `dev` profile, a mount with no auth boundary refuses every mutating route with
    /// 401. This opt-out admits such a caller to every route with no admin gate. Admin-gated routes
    /// keep their gate. `HarvestPlugin` and `HarvestEmbedding` log a startup warning while the
    /// opt-out opens the routes. A raw router mount logs nothing.
    pub fn set_allow_unauthenticated_mutations(&self, allow: bool) {
        *self
            .allow_unauthenticated_mutations
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = allow;
    }

    /// Set the Autumn session key used by built-in management guards.
    ///
    /// This mirrors `AppState::auth_session_key()` during plugin startup. Standalone
    /// integrations that mount `harvest_api_router` directly can call this to keep
    /// Harvest's built-in high-impact route guard aligned with their app auth config.
    /// [`StandaloneAdminAuth::with_admin_auth_session_key`] declares it for them.
    pub fn set_admin_auth_session_key(&self, session_key: impl Into<String>) {
        *self
            .admin_auth_session_key
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = session_key.into();
    }

    /// Configure `/health` to fail when writable shard rollout readiness is not `ready`.
    ///
    /// The default is `false` so local single-shard development keeps a cheap
    /// liveness-style health check. Production deployments can enable this to
    /// make readiness probes and rollout pipelines gate on worker and scheduler
    /// coverage before accepting starts.
    pub fn set_health_requires_shard_readiness(&self, required: bool) {
        *self
            .health_requires_shard_readiness
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = required;
    }

    /// Mark this replica as draining.
    ///
    /// `GET /health/ready` then returns 503. `GET /health/live` stays 200.
    /// Both stop paths call this first. An embedder can call it earlier, when
    /// SIGTERM arrives. The next runtime start ends the drain.
    pub fn begin_draining(&self) {
        self.draining
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Report whether this replica is draining.
    ///
    /// A linked autumn-web probe state that is shutting down also counts.
    #[must_use]
    pub fn is_draining(&self) -> bool {
        // The full path is necessary. Diesel `RunQueryDsl::load` shadows the method.
        std::sync::atomic::AtomicBool::load(&self.draining, std::sync::atomic::Ordering::SeqCst)
            || self
                .host_probes
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
                .is_some_and(autumn_web::probe::ProbeState::is_shutting_down)
    }

    /// End a drain. Each runtime start calls this before its first await.
    pub(crate) fn end_draining(&self) {
        self.draining
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// Link the autumn-web probe state.
    ///
    /// autumn-web marks it at SIGTERM. It closes the listener before it runs
    /// the `HarvestPlugin` shutdown hook, so the hook alone is too late.
    pub(crate) fn link_host_probes(&self, probes: autumn_web::probe::ProbeState) {
        *self
            .host_probes
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(probes);
    }

    /// Returns `Some(days)` only when explicitly set via [`HarvestApiState::set_audit_retention_days`];
    /// `None` means "use the builder's retention config unchanged".
    pub(crate) fn audit_retention_days(&self) -> Option<i64> {
        *self
            .audit_retention_days
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn deployment_profile(&self) -> String {
        self.deployment_profile
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn admin_auth_boundary(&self) -> bool {
        *self
            .admin_auth_boundary
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn allow_unauthenticated_mutations(&self) -> bool {
        *self
            .allow_unauthenticated_mutations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn admin_auth_session_key(&self) -> String {
        self.admin_auth_session_key
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(super) fn health_requires_shard_readiness(&self) -> bool {
        *self
            .health_requires_shard_readiness
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Override the default deadline applied when `POST /workers/{id}/drain` does not
    /// supply a `deadline_at`. Defaults to the `WorkerConfig::shutdown_timeout`
    /// default, `DEFAULT_SHUTDOWN_TIMEOUT` (25 s). Set this at startup from the
    /// actual `WorkerConfig`.
    pub fn set_worker_shutdown_timeout(&self, timeout: std::time::Duration) {
        *self
            .worker_shutdown_timeout
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = timeout;
    }

    pub(crate) fn worker_shutdown_timeout(&self) -> std::time::Duration {
        *self
            .worker_shutdown_timeout
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Configure the default-shard database URL used by workflow result waits.
    pub fn set_workflow_result_notification_database_url(&self, url: impl Into<String>) {
        self.set_workflow_result_notification_database_urls([(ShardId::new(0), url)]);
    }

    /// Configure per-shard database URLs used by workflow result waits.
    pub fn set_workflow_result_notification_database_urls<I, S>(&self, urls: I)
    where
        I: IntoIterator<Item = (ShardId, S)>,
        S: Into<String>,
    {
        *self
            .workflow_result_notification_urls
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = urls
            .into_iter()
            .map(|(shard, url)| (shard, url.into()))
            .collect();
    }

    /// Override the maximum long-poll wait for workflow result requests.
    pub fn set_workflow_result_max_wait(&self, max_wait: std::time::Duration) {
        *self
            .workflow_result_max_wait
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = max_wait;
    }

    pub(crate) fn workflow_result_max_wait(&self) -> std::time::Duration {
        *self
            .workflow_result_max_wait
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn workflow_result_notification_database_urls(
        &self,
    ) -> HarvestResult<BTreeMap<ShardId, String>> {
        let urls = self
            .workflow_result_notification_urls
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if urls.is_empty() {
            return Err(HarvestError::Config(
                "workflow result notification database URL is not configured".to_string(),
            ));
        }
        Ok(urls)
    }

    /// Return the LISTEN/NOTIFY database URL for the given shard.
    pub(crate) fn sse_notification_url(&self, shard: ShardId) -> HarvestResult<String> {
        let urls = self.workflow_result_notification_database_urls()?;
        urls.get(&shard).cloned().ok_or_else(|| {
            HarvestError::Config(format!(
                "no SSE notification URL configured for shard {shard:?}"
            ))
        })
    }

    pub(super) fn workflow_handle_client(&self) -> HarvestResult<WorkflowHandleClient> {
        let pool = self.storage_pool()?;
        let runtime = self.runtime()?;
        let urls = self.workflow_result_notification_database_urls()?;
        Ok(
            WorkflowHandleClient::new(pool.sharded_pool().clone(), runtime.router().clone(), urls)
                // Wire the engine recorder so the in-process typed-update path emits
                // harvest.update.admitted.
                .with_metrics(runtime.registry.telemetry().metrics.clone())
                // The route decodes the output itself, through the gated read-path decoder.
                .with_codecs(self.payload_codecs())
                .with_stored_result_output(),
        )
    }

    /// Extract the actor identity from request headers using the configured
    /// extractor, or fall back to reading `X-Harvest-Actor` / `"anonymous"`.
    pub(crate) fn extract_actor(&self, headers: &axum::http::HeaderMap) -> String {
        let extractor = self
            .actor_extractor
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(f) = extractor {
            return f(headers);
        }
        // Default: read X-Harvest-Actor header.
        headers
            .get(HEADER_ACTOR)
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.is_empty())
            .unwrap_or("anonymous")
            .to_string()
    }

    pub(crate) fn worker_stale_threshold(&self) -> std::time::Duration {
        *self
            .worker_stale_threshold
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Install the currently running Harvest runtime snapshot.
    pub fn install(&self, runtime: HarvestApiRuntime) {
        *self.runtime.lock().unwrap_or_else(PoisonError::into_inner) = Some(runtime);
    }

    /// Install the Harvest storage pool used by management routes.
    pub fn install_storage_pool(&self, pool: HarvestDbPool) {
        *self
            .storage_pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(pool);
        self.renew_tls_policy_fence();
    }

    /// The revision fence of the stored TLS key exchange policy of this
    /// app.
    pub(crate) fn tls_policy_fence(&self) -> Arc<autumn_harvest::pq_tls::stored::RevisionFence> {
        Arc::clone(
            &self
                .tls_policy_fence
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    /// Make a new fence for a new store. A new store counts its revisions
    /// from one again.
    fn renew_tls_policy_fence(&self) {
        *self
            .tls_policy_fence
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Arc::default();
    }

    /// Clear the currently running Harvest runtime snapshot.
    pub fn clear(&self) {
        *self.runtime.lock().unwrap_or_else(PoisonError::into_inner) = None;
        *self
            .storage_pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
    }

    pub(crate) fn runtime(&self) -> HarvestResult<HarvestApiRuntime> {
        self.runtime
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| HarvestError::Config("harvest runtime is not started".to_string()))
    }

    /// The metrics recorder of the webhook receivers.
    ///
    /// A SQLite app has no telemetry registry, so it records nothing. Before startup, both backends
    /// return an error, which the caller answers with `503`.
    ///
    /// # Errors
    ///
    /// Returns a message when the backend is not running yet.
    #[cfg(feature = "webhooks")]
    pub(crate) fn trigger_metrics(
        &self,
    ) -> Result<Arc<dyn autumn_harvest::telemetry::MetricsRecorder>, String> {
        #[cfg(feature = "sqlite")]
        if let Some(handle) = self.sqlite_handle() {
            return handle
                .map(|_| {
                    Arc::new(autumn_harvest::NoOpMetrics)
                        as Arc<dyn autumn_harvest::telemetry::MetricsRecorder>
                })
                .map_err(|error| error.to_string());
        }
        self.runtime()
            .map(|runtime| runtime.registry().telemetry().metrics.clone())
            .map_err(|error| error.to_string())
    }

    /// The store of tokens and audit rows, or `None` before startup.
    ///
    /// A SQLite app uses its Harvest file. Every other app uses the Harvest pool.
    pub(crate) fn auth_store(&self) -> Option<crate::auth_store::AuthStore> {
        #[cfg(feature = "sqlite")]
        {
            let store = self
                .sqlite_auth_store
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            if let Some(store) = store {
                return Some(crate::auth_store::AuthStore::Sqlite(store));
            }
        }
        self.storage_pool()
            .ok()
            .map(crate::auth_store::AuthStore::Postgres)
    }

    /// Install the token and audit store of a SQLite app.
    #[cfg(feature = "sqlite")]
    pub(crate) fn install_sqlite_auth_store(
        &self,
        store: Arc<autumn_harvest_sqlite::SqliteAuthStore>,
    ) {
        *self
            .sqlite_auth_store
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(store);
        self.renew_tls_policy_fence();
    }

    /// The token and audit store of a SQLite app, or `None` before startup
    /// and on Postgres. The audit export routes run on it (issue #953).
    #[cfg(feature = "sqlite")]
    pub(crate) fn sqlite_auth_store(&self) -> Option<Arc<autumn_harvest_sqlite::SqliteAuthStore>> {
        self.sqlite_auth_store
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Mark this state as the state of a SQLite app.
    #[cfg(feature = "sqlite")]
    pub(crate) fn set_sqlite_backend(&self) {
        self.sqlite_backend
            .on
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Install the control Harvest of a SQLite app.
    #[cfg(feature = "sqlite")]
    pub(crate) fn install_sqlite_handle(&self, handle: crate::sqlite::HarvestSqlite) {
        self.sqlite_backend.handle.set(handle);
    }

    /// Install the front handle of a shared control file that another host
    /// drives. The handle of a driver of this process wins.
    #[cfg(feature = "sqlite")]
    pub(crate) fn set_sqlite_front(&self, handle: crate::sqlite::HarvestSqlite) {
        self.sqlite_backend.handle.set_front(handle);
    }

    /// Remove the control Harvest when this process stops driving it.
    #[cfg(feature = "sqlite")]
    pub(crate) fn clear_sqlite_handle(&self) {
        self.sqlite_backend.handle.clear();
    }

    /// The control Harvest of a SQLite app.
    ///
    /// `None` on Postgres. `Some(Err)` is a `503` before startup.
    #[cfg(all(
        feature = "sqlite",
        any(feature = "mcp", feature = "webhooks", feature = "connectors")
    ))]
    pub(crate) fn sqlite_handle(
        &self,
    ) -> Option<Result<crate::sqlite::HarvestSqlite, AutumnError>> {
        // Fully qualified: diesel's `RunQueryDsl::load` would win.
        if !std::sync::atomic::AtomicBool::load(
            &self.sqlite_backend.on,
            std::sync::atomic::Ordering::Acquire,
        ) {
            return None;
        }
        Some(self.sqlite_backend.handle.get().ok_or_else(|| {
            AutumnError::service_unavailable_msg("the Harvest SQLite backend is not running yet")
        }))
    }

    /// Install the slot fleet cell of a SQLite app.
    #[cfg(feature = "sqlite")]
    pub(crate) fn install_sqlite_slots(&self, cell: crate::sqlite::SlotCell) {
        let _ = self.sqlite_backend.slots.set(cell);
    }

    /// The start files of a SQLite app: the control Harvest and, in slot
    /// mode, the slot fleet.
    ///
    /// `None` on Postgres. `Some(Err)` is a `503` before startup, and in
    /// slot mode before the slot fleet runs.
    #[cfg(all(
        feature = "sqlite",
        any(feature = "mcp", feature = "webhooks", feature = "connectors")
    ))]
    pub(crate) fn sqlite_files(&self) -> Option<Result<crate::sqlite::StartFiles, AutumnError>> {
        let control = self.sqlite_handle()?;
        Some(control.and_then(|control| {
            self.sqlite_backend
                .slots
                .get()
                .cloned()
                .unwrap_or_default()
                .files(control)
        }))
    }

    /// Install the run tenant reader of a SQLite app (issue #1977).
    #[cfg(feature = "sqlite")]
    pub(crate) fn install_sqlite_run_tenants(&self, reader: crate::sqlite::RunTenants) {
        let _ = self.sqlite_run_tenants.set(reader);
    }

    /// The run tenant reader of a SQLite app, or `None` on Postgres.
    #[cfg(feature = "sqlite")]
    pub(crate) fn sqlite_run_tenants(&self) -> Option<&crate::sqlite::RunTenants> {
        self.sqlite_run_tenants.get()
    }

    /// Install the sampling policy store of a SQLite app.
    #[cfg(feature = "sqlite")]
    pub(crate) fn install_sqlite_sampling_store(
        &self,
        store: Arc<autumn_harvest_agent::sampling::SqliteSamplingPolicyStore>,
    ) {
        let _ = self.sqlite_sampling_store.set(store);
    }

    /// The sampling policy store of a SQLite app, or `None` on Postgres and
    /// before startup.
    #[cfg(feature = "sqlite")]
    pub(crate) fn sqlite_sampling_store(
        &self,
    ) -> Option<Arc<autumn_harvest_agent::sampling::SqliteSamplingPolicyStore>> {
        self.sqlite_sampling_store.get().cloned()
    }

    /// Set the activity names that a stored DAG upload may use.
    #[cfg(feature = "stored-dags")]
    pub fn set_stored_dag_catalog(&self, catalog: autumn_harvest::stored_dag::ActivityCatalog) {
        *self
            .stored_dag_catalog
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = catalog;
    }

    /// The activity names that a stored DAG upload may use.
    #[cfg(feature = "stored-dags")]
    pub(crate) fn stored_dag_catalog(&self) -> autumn_harvest::stored_dag::ActivityCatalog {
        self.stored_dag_catalog
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Install the stored DAG store of the control Harvest file.
    #[cfg(all(feature = "sqlite", feature = "stored-dags"))]
    pub(crate) fn install_sqlite_dag_store(
        &self,
        store: Arc<autumn_harvest_sqlite::SqliteDagStore>,
    ) {
        let _ = self.sqlite_dag_store.set(store);
    }

    /// The stored DAG store: the control Harvest file of a SQLite app, else
    /// the default shard.
    ///
    /// # Errors
    ///
    /// Returns the error of a storage pool that startup has not installed.
    #[cfg(feature = "stored-dags")]
    pub(crate) fn dag_version_store(
        &self,
    ) -> HarvestResult<Arc<dyn autumn_harvest::stored_dag::DagVersionStore>> {
        #[cfg(feature = "sqlite")]
        if let Some(store) = self.sqlite_dag_store.get() {
            // The blocking pool keeps a busy file off the async executor.
            return Ok(Arc::new(autumn_harvest_sqlite::BlockingDagStore::new(
                Arc::clone(store),
            )));
        }
        let pool = self.storage_pool()?;
        Ok(Arc::new(autumn_harvest::stored_dag::PgDagSource::new(
            pool.default_pool().clone(),
        )))
    }

    pub(crate) fn storage_pool(&self) -> HarvestResult<HarvestDbPool> {
        self.storage_pool
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| {
                HarvestError::Config("harvest storage pool is not configured".to_string())
            })
    }
}

impl HarvestApiRuntime {
    pub(crate) const fn registry(&self) -> &Arc<HandlerRegistry> {
        &self.registry
    }

    pub(crate) const fn dags(&self) -> &Arc<DagCatalog> {
        &self.dags
    }

    pub(crate) fn queues(&self) -> &[String] {
        &self.queues
    }

    pub(crate) fn scheduler_snapshot(&self) -> SchedulerSnapshot {
        self.scheduler.snapshot()
    }

    pub(crate) const fn retention_config(&self) -> &RetentionConfig {
        &self.retention.config
    }
}
