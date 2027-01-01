//! `HarvestPlugin` on the SQLite backend (issue #2467, epic #2466).
//!
//! The `sqlite` feature is a backend flip, like `autumn-web/sqlite`, which it
//! turns on. Under it `HarvestPlugin::build` takes this path, not the Postgres
//! one:
//!
//! - It registers no migration set. The Postgres sets would fail on the
//!   app's SQLite database. `autumn-harvest-sqlite` applies its own schema
//!   when it opens its file.
//! - Harvest storage is its own file, next to the app database: `app.db`
//!   gives `app.harvest.db`. `harvest.sqlite.path` overrides it. The
//!   runtime holds an exclusive writer lock on that file, so it cannot share
//!   the app's pooled file.
//! - One driver task owns the runtime. See [`driver`].
//! - The management API serves the core routes. See [`api`].
//! - API tokens, roles, OIDC, the authorizer and the rate limiter run the
//!   admin-auth layer stack of the Postgres path (issue #2469). Tokens and
//!   audit rows live in the Harvest file.
//! - The transactional outbox lives in the app database. A relay hands each
//!   committed start to the driver. See [`outbox`] (issue #2470).
//! - The driver fires schedules and runs retention (issue #2471). See
//!   [`ops`] for the admin routes.
//! - MCP tools and tasks, webhook receivers and broker connectors start runs
//!   through the [`HarvestSqlite`] handle (issue #2471).
//! - `HarvestPlugin::agent` hosts the durable agent. The [`agent`] module
//!   sends its ops and decisions through the handle.
//!
//! Every builder option and mode that this slice cannot honour fails the
//! build or the boot, and names the issue that ports it. A silent no-op would
//! let an app believe a protection or a feature is on.

mod activities;
mod admin_reads;
mod admission;
pub mod agent;
mod answers;
mod api;
mod archived_history;
mod audit_export;
mod batch;
#[doc(hidden)]
pub mod boot_hook;
mod build_routing;
mod calendars;
mod canary;
mod change_feed;
mod circuits;
mod completion_callbacks;
mod completion_triggers;
mod control_watch;
pub(crate) mod dags;
mod dead_letters;
mod decode;
mod diagnose;
mod driver;
mod eligibility;
mod erase_fleet;
mod fanout;
mod fence;
mod fleet;
mod fork_rerun;
mod forwarded;
mod front;
mod gates;
mod handle;
mod handlers;
mod inbox;
mod layout;
mod ledger;
mod lineage_reads;
mod list_filter;
mod live_workers;
mod load_shed;
mod market;
#[cfg(feature = "mcp")]
pub(crate) mod mcp;
mod ops;
mod outbox;
mod owned_reads;
#[cfg(test)]
mod parity;
mod pause;
mod payload_scope;
mod progress_relay;
mod queue_metrics;
mod queues;
mod ramp_guard;
mod rate_limits;
mod reads;
mod registry;
mod relay;
mod replica;
mod reset;
mod run_tenants;
mod schedule_backfill;
mod schedule_forecast;
mod schedule_history;
mod shards;
mod slot_schedules;
mod slots;
mod status;
mod stream_hub;
mod streams;
mod task_priority;
mod tls_policy;
mod triage;
#[cfg(any(feature = "webhooks", feature = "connectors"))]
pub(crate) mod triggers;
mod type_defaults;
mod ui;
mod ui_pages;
mod version_reads;
mod wake;
mod workers;
mod write_audit;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use autumn_harvest::builder::HarvestBuilder;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_web::AppState;
use autumn_web::app::AppBuilder;
use autumn_web::error::AutumnError;
use tokio_util::sync::CancellationToken;

pub use control_watch::{ControlWake, ControlWatch};
pub use driver::{RoutedSignal, RoutedUpdate, SignalWithStartParams, StopAck};
pub use fleet::{HarvestFleet, HarvestTenant, tenant_harvest_file};
pub use handle::{HarvestSqlite, HarvestSqliteError};
pub use inbox::SCHEMA_SQL as FLEET_INBOX_SCHEMA_SQL;
pub use layout::SCHEMA_SQL as FLEET_LAYOUT_SCHEMA_SQL;
pub use live_workers::RegistryLiveWorkers;
pub use outbox::{SCHEMA_SQL as OUTBOX_SCHEMA_SQL, enqueue_workflow_start_outbox};
pub(crate) use outbox::{SqliteOutbox, warn_if_stranded};
pub use replica::{REPLICA_ENGINE, TenantReplica, tenant_harvest_replica_root};
pub(crate) use run_tenants::RunTenants;
pub use slots::{SLOT_FLEET_NAME, SlotCell, StartFiles};
pub use stream_hub::{
    DurableSubscription, EventSubscription, PROGRESS_HUB_CAPACITY, ProgressRecv,
    ProgressSubscription,
};
pub use wake::SCHEMA_SQL as TENANT_WAKES_SCHEMA_SQL;

/// The `autumn-harvest-sqlite` types that [`HarvestSqlite`] takes and returns.
pub use autumn_harvest_sqlite::{
    Admission, AdmittedUpdate, BatchAdmission, DebounceAdmission, ExecutionDescription,
    ExecutionFilter, ExecutionPage, ExecutionSummary, HistoryFilter, HistoryPage, ListCursor,
    ListOrder, PagedEvent, PausedWorkflowExecution, ResumedWorkflowExecution, SignalDelivery,
    SignalWithStartOutcome, SqliteError, StartOptions, StartOutcome, Stored, ThrottleAdmission,
};

use crate::api::HarvestApiState;
use crate::config::{HarvestMode, HarvestRuntimeConfig, HarvestSqliteConfig};
use crate::mcp_unserved::warn_for_builder;
use driver::{Driver, Registry, Retention};
use payload_scope::FleetRefScope;

/// The epic that tracks every surface this slice does not port.
pub(crate) const EPIC_ISSUE: u32 = 2466;

/// The plugin settings the SQLite path reads.
#[cfg_attr(
    feature = "metrics",
    expect(
        clippy::struct_excessive_bools,
        reason = "each flag is one plugin option"
    )
)]
pub(crate) struct SqliteParts {
    pub builder: HarvestBuilder,
    pub api_path: Option<String>,
    pub api_middleware: Option<crate::plugin::ApiMiddlewareFn>,
    pub allow_unauthenticated_mutations: bool,
    /// `HarvestPlugin::decode_payloads_on_read`. It opts the admin reads
    /// into payload decode, as on Postgres.
    pub decode_payloads_on_read: bool,
    /// The Harvest file that the app chose with `HarvestPlugin::sqlite_path`.
    pub path: Option<PathBuf>,
    /// One Harvest per open fleet tenant (issue #2472).
    pub per_tenant: bool,
    /// Where the tenant Harvest files ship, when the app sets it in code.
    pub tenant_replica: Option<TenantReplica>,
    /// The shard count of slot mode, from `HarvestPlugin::sqlite_slots`.
    pub slots: Option<u32>,
    /// The admin-auth layers (issue #2469). They run as on Postgres.
    pub auth: crate::api::AdminAuthLayers,
    /// The MCP tools and tasks (issue #2471). The build fills in the roles,
    /// the login and the API path.
    #[cfg(feature = "mcp")]
    pub mcp: crate::plugin::McpMount,
    /// The webhook receivers (issue #2471).
    #[cfg(feature = "webhooks")]
    pub webhooks: Vec<autumn_harvest::webhook_trigger::WebhookTriggerInfo>,
    /// The broker connectors (issue #2471).
    #[cfg(feature = "connectors")]
    pub connectors: Vec<crate::plugin::ConnectorRegistration>,
    /// The OIDC login (issue #2469).
    #[cfg(feature = "oidc")]
    pub oidc: Option<crate::oidc::OidcLogin>,
    /// `HarvestPlugin::with_metrics_scrape`. The build then serves the
    /// engine samples on `/actuator/prometheus`, as on Postgres.
    #[cfg(feature = "metrics")]
    pub metrics_scrape: bool,
    /// `HarvestPlugin::cost_deferrable_activities`. The start reads the
    /// cost signal of the app state for it, as on Postgres.
    pub cost_deferral: crate::cost::CostDeferral,
    /// `HarvestPlugin::concurrency_raise_settle_delay`. The settle passes
    /// of a raise wait for it, as on Postgres.
    pub concurrency_raise_settle_delay: Option<Duration>,
    /// `HarvestPlugin::agent_overlay_store`. The agent profile routes read
    /// it, as on Postgres.
    pub agent_overlay_store: Option<Arc<dyn autumn_harvest_agent::ProfileOverlayStore>>,
    /// `HarvestPlugin::synthetic_canary`. The build registers the probe,
    /// and `GET /admin/canary` reads it, as on Postgres.
    pub canary: Option<crate::canary::CanaryConfig>,
    /// `HarvestPlugin::with_status_thresholds`. `GET /admin/status` reads
    /// them, as on Postgres.
    pub status_thresholds: crate::status_summary::StatusThresholds,
    /// Each option that was set but has no SQLite port: its name and issue.
    pub refused: Vec<(&'static str, u32)>,
}

/// The engine recorder of `HarvestPlugin::with_metrics_scrape`, or a
/// no-op one when `scrape` is off.
///
/// One scrape recorder backs the engine and `/actuator/prometheus`, as on
/// Postgres. It goes on the builder before the take, so the payload
/// offloader records in it too.
#[cfg(feature = "metrics")]
fn scrape_recorder(
    app: AppBuilder,
    builder: &mut HarvestBuilder,
    scrape: bool,
) -> (AppBuilder, Arc<dyn MetricsRecorder>) {
    if !scrape {
        return (app, Arc::new(autumn_harvest::telemetry::NoOpMetrics));
    }
    let recorder = crate::metrics_scrape::HarvestMetricsRecorder::new();
    *builder = std::mem::take(builder).telemetry(
        autumn_harvest::telemetry::TelemetryConfig::builder()
            .metrics(Arc::new(recorder.clone()))
            .build(),
    );
    let app = app.metrics_source("harvest", Arc::new(recorder.clone()));
    (app, Arc::new(recorder))
}

/// The state the startup hook fills and the shutdown hook drains.
#[derive(Default)]
struct Slot {
    parts: Option<StartParts>,
    driver: Option<Driver>,
    /// The path from `HarvestPlugin::sqlite_path`, if any.
    code_path: Option<PathBuf>,
    /// Whether to run one Harvest per open fleet tenant.
    per_tenant: bool,
    /// Where the tenant Harvest files ship, when the app sets it in code.
    tenant_replica: Option<TenantReplica>,
    /// The slot count that the app set in code.
    slots: Option<u32>,
    /// The per-tenant Harvests, or the slot Harvests. The shutdown hook
    /// releases them.
    fleet: Option<HarvestFleet>,
    /// The loops of the slot fleet. The shutdown hook stops them.
    fleet_loops: Option<slots::SlotLoops>,
    /// The outbox relay and its stop token (issue #2470).
    relay: Option<Relay>,
    /// The sweep that wakes closed tenants, and its stop token.
    wake_sweep: Option<Relay>,
    /// The sweep that applies the inbox rows of the owned slots, and its
    /// stop token.
    inbox_sweep: Option<Relay>,
    /// The drain of the inbox rows of the control file, while this process
    /// drives it, and its stop token.
    control_inbox: Option<Relay>,
    /// The copy of the shared route completion triggers into the control
    /// file, while this process drives it, and its stop token.
    trigger_sync: Option<Relay>,
    /// The write ledger pump of the control file (issue #3074).
    ledger_pump: Option<Relay>,
    /// The completion-callback delivery pump of the control file.
    callback_pump: Option<Relay>,
    /// The audit exporter of the control file (issue #953).
    audit_pump: Option<Relay>,
    /// The refresh of the stored TLS key exchange policy (issue #2920).
    tls_refresh: Option<Relay>,
    /// The standby loop, while a sibling process drives the control file
    /// (issue #2948). It takes the control file over when the lock frees.
    standby: Option<Relay>,
    /// The worker heartbeat. Its stop marks the worker row `Stopped`.
    heartbeat: Option<Relay>,
    /// The claims and the sweep of the task market.
    market: Option<Relay>,
    /// The build ramp guard, when `HarvestPlugin::ramp_guard` turns it on.
    ramp_guard: Option<Relay>,
    /// The load shed sampler, when `HarvestPlugin::load_shed` names a queue.
    load_shed: Option<Relay>,
    /// The broker connectors. The startup hook starts them after the
    /// driver. The shutdown hook stops them before it (issue #2471).
    #[cfg(feature = "connectors")]
    connectors: Vec<crate::plugin::ConnectorRegistration>,
    /// The running connector loops.
    #[cfg(feature = "connectors")]
    connector_loops: Vec<crate::plugin::ConnectorRuntimeHandle>,
    /// The task that rebuilds the positional sources and then starts the
    /// connector loops again, on a host that got the control slot back.
    #[cfg(feature = "connectors")]
    connector_restart: Option<Relay>,
    /// Whether the connector loops ran once in this process.
    #[cfg(feature = "connectors")]
    connectors_ran: bool,
}

/// Whether the app mounts MCP tool or task routes (issue #2488).
#[cfg(feature = "mcp")]
macro_rules! mcp_mounted {
    ($mcp:ident) => {
        $mcp.tools || $mcp.tasks
    };
}
#[cfg(not(feature = "mcp"))]
macro_rules! mcp_mounted {
    ($mcp:ident) => {
        false
    };
}

struct StartParts {
    workflows: Vec<autumn_harvest::info::WorkflowInfo>,
    activities: Vec<autumn_harvest::info::ActivityInfo>,
    updates: Vec<autumn_harvest::UpdateHandlerInfo>,
    /// The declarative `#[signal]` handlers, for their payload schemas.
    signals: Vec<autumn_harvest::SignalHandlerInfo>,
    /// The declarative `#[query]` handlers (issue #2468).
    queries: Vec<autumn_harvest::QueryHandlerInfo>,
    /// The durable log sink policy (issue #2468).
    log_policy: Option<autumn_harvest::context::WorkflowLogPolicy>,
    /// The days to keep an audit row, as on Postgres. Zero keeps it.
    audit_retention_days: i64,
    /// The code schedules (issue #2471).
    schedules: Vec<autumn_harvest::policy::WorkflowSchedule>,
    /// The `#[dag]` definitions (issue #2934).
    dags: Vec<autumn_harvest::DagInfo>,
    /// The code completion triggers. Each open syncs them as static rows.
    completion_triggers: Vec<autumn_harvest::completion_trigger::CompletionTrigger>,
    /// `HarvestPlugin::retention` (issue #2471).
    retention: autumn_harvest::retention::RetentionConfig,
    /// The worker-session cap of the worker configuration.
    max_sessions: u32,
    /// The capability labels of the worker configuration.
    worker_labels: std::collections::HashMap<String, String>,
    /// `HarvestBuilder::write_ledger` (issue #3073). `None` keeps the
    /// ledger off.
    write_ledger: Option<std::sync::Arc<autumn_harvest::write_ledger::WriteLedgerConfig>>,
    /// The pause ceiling of the worker configuration.
    max_workflow_pause_duration: Duration,
    /// The run timeout ceilings of the builder.
    run_ceilings: autumn_harvest_sqlite::RunCeilings,
    /// The window of a start idempotency key, from the builder.
    start_idempotency_window: Duration,
    /// The `HarvestPlugin::state` values. The startup hook adds `AppState`.
    state: autumn_harvest::context::SharedStateMap,
    /// The worker configuration, for `GET /admin/config`.
    worker_config: autumn_harvest::builder::WorkerConfig,
    /// The resolved payload caps and usage limits, for `GET /admin/config`.
    payload_caps: autumn_harvest::effective_config::PayloadCapsView,
    /// The payload codecs of the builder.
    codecs: autumn_harvest::payload_codec::PayloadCodecs,
    /// The payload store of the builder, behind its offloader.
    payload_offloader: Option<Arc<autumn_harvest::payload_store::PayloadOffloader>>,
    /// The history archiver of the builder. Retention ships each run to it
    /// before the run goes.
    history_archiver: Option<Arc<dyn autumn_harvest::HistoryArchiver>>,
    /// The engine metrics recorder: the scrape recorder, or a no-op one.
    metrics: Arc<dyn MetricsRecorder>,
    /// `HarvestPlugin::cost_deferrable_activities`. The start resolves it
    /// into the cost hold of the worker configuration.
    cost_deferral: crate::cost::CostDeferral,
    /// The `audit_export_*` options, resolved as on Postgres. `None` runs
    /// no exporter (issue #953).
    audit_export: Option<Arc<autumn_harvest::audit_export::AuditExportRuntimeConfig>>,
    /// The completion-callback config, resolved as on Postgres. With no
    /// deliverer from the builder, the HTTP deliverer sends each callback.
    completion_callbacks: Option<Arc<autumn_harvest::completion_callback::CallbackRuntimeConfig>>,
    /// `HarvestPlugin::ramp_guard`. The default config runs no guard.
    ramp_guard: autumn_harvest::ramp_guard::RampGuardConfig,
    /// `HarvestPlugin::load_shed`. The default config sheds no queue and
    /// runs no sampler.
    load_shed: autumn_harvest::load_shed::LoadShedConfig,
}

impl StartParts {
    /// Take the definitions and worker settings that the start needs.
    /// `metrics` is the engine recorder of each driver.
    ///
    /// Each tenant driver shares the one agent harness. So with a Harvest
    /// `per_tenant`, its stores take the namespace of each tenant.
    fn take(
        builder: &mut HarvestBuilder,
        metrics: Arc<dyn MetricsRecorder>,
        cost_deferral: crate::cost::CostDeferral,
        per_tenant: bool,
    ) -> Self {
        Self {
            workflows: builder.workflow_infos().to_vec(),
            activities: builder.take_activities(),
            updates: builder.update_handlers().to_vec(),
            signals: builder.signal_handlers().to_vec(),
            queries: builder.query_handlers().to_vec(),
            log_policy: builder.workflow_log_policy(),
            state: fleet::scope_agent_stores(builder.take_state(), per_tenant),
            audit_retention_days: audit_retention_days(builder.retention_config()),
            schedules: builder.workflow_schedules().to_vec(),
            dags: builder.dag_infos().to_vec(),
            completion_triggers: builder.registered_completion_triggers().to_vec(),
            retention: builder.retention_config().clone(),
            max_sessions: session_cap(builder.worker_config().max_concurrent_sessions),
            worker_labels: builder.worker_config().labels.clone(),
            max_workflow_pause_duration: builder.worker_config().max_workflow_pause_duration,
            run_ceilings: autumn_harvest_sqlite::RunCeilings {
                max_workflow_execution_timeout: builder.max_workflow_execution_timeout_config(),
                max_workflow_chain_timeout: builder.max_workflow_chain_timeout_config(),
                max_workflow_attempts: builder.max_workflow_attempts_config(),
            },
            start_idempotency_window: builder
                .start_idempotency_window_config()
                .unwrap_or(autumn_harvest::start_idempotency::DEFAULT_START_IDEMPOTENCY_WINDOW),
            worker_config: builder.worker_config().clone(),
            payload_caps: builder.payload_caps_view(),
            codecs: builder.payload_codecs().clone(),
            payload_offloader: builder.payload_offloader(),
            history_archiver: builder.configured_history_archiver(),
            metrics,
            write_ledger: builder.write_ledger_config(),
            cost_deferral,
            audit_export: crate::audit_sink::runtime_config(builder.audit_export_config()),
            completion_callbacks: completion_callback_config(builder),
            ramp_guard: builder.ramp_guard_config(),
            load_shed: builder.load_shed_config(),
        }
    }

    /// The retention options of the token and audit store. The file is
    /// shard `0` of the retention config.
    fn audit_store(&self) -> AuditStore {
        AuditStore {
            retention_days: self.audit_retention_days,
            guard: autumn_harvest_sqlite::audit_export::PurgeGuard {
                protect_unexported: self
                    .retention
                    .protects_unexported_audit(autumn_harvest::types::ShardId::new(0)),
                export_configured: self.audit_export.is_some(),
            },
        }
    }

    /// The configuration that `GET /admin/config` reports, for a driver
    /// that ticks every `tick`, with the slot setup of slot mode.
    fn effective_config(
        &self,
        tick: Duration,
        slots: Option<&slots::SlotSetup>,
    ) -> autumn_harvest::effective_config::EffectiveConfigView {
        let shard_ids = slots.map_or_else(
            || vec![fanout::FILE_SHARD],
            |setup| {
                autumn_harvest::shard_rules::fleet_slot_shards(setup.shard_count)
                    .unwrap_or_default()
                    .iter()
                    .map(|slot| slot.as_i32())
                    .chain([fanout::CONTROL_SHARD])
                    .collect()
            },
        );
        admin_reads::capture_config(
            &self.worker_config,
            self.payload_caps.clone(),
            tick,
            shard_ids,
        )
    }
}

/// The completion-callback config of `builder`, as the Postgres runner
/// resolves it. A deliverer from the builder wins. Else the HTTP deliverer
/// sends each callback, as on Postgres.
fn completion_callback_config(
    builder: &HarvestBuilder,
) -> Option<Arc<autumn_harvest::completion_callback::CallbackRuntimeConfig>> {
    autumn_harvest::completion_callback::resolve_callback_runtime_config(
        builder.completion_callback_config(),
        || {
            let deliverer: Arc<
                dyn autumn_harvest::completion_callback::CompletionCallbackDeliverer,
            > = Arc::new(crate::callback_deliverer::ReqwestCallbackDeliverer::new());
            Some(deliverer)
        },
    )
    .map(Arc::new)
}

/// The SQLite session cap for a worker-config cap.
///
/// Postgres reads a cap of `0` or less as "sessions off". So does this
/// backend: each acquire then waits for its acquisition timeout.
fn session_cap(configured: i32) -> u32 {
    u32::try_from(configured).unwrap_or(0)
}

/// Fail now on a bad `[harvest.sqlite]`, not at the first request.
fn validate_config() {
    HarvestSqliteConfig::load()
        .unwrap_or_else(|error| panic!("cannot load the Harvest SQLite configuration: {error}"));
}

/// Fail the build on a refused option or on a refused pair of fleet modes.
/// Also fail it on a cost hold that names a local activity, as `try_build`
/// does on Postgres. Then fail it on a bad `[harvest.sqlite]`.
fn refuse_build(
    refused: &[(&'static str, u32)],
    cost_deferral: &crate::cost::CostDeferral,
    builder: &HarvestBuilder,
    per_tenant: bool,
    slots: Option<u32>,
) {
    let modes = slots_refusal(per_tenant, slots);
    if let Some(message) = refusal_message(refused).or(modes) {
        panic!("{message}");
    }
    if let Err(message) = cost_deferral.check(
        builder.worker_config().cost_hold.as_ref(),
        builder.activity_infos(),
    ) {
        panic!("{message}");
    }
    // `try_build` refuses these options on Postgres (issue #953).
    if let Err(error) = builder.validate_audit_export() {
        panic!("{error}");
    }
    // `try_build` refuses a workflow duration past the Postgres range.
    if let Err(error) = builder.validate_workflow_durations() {
        panic!("{error}");
    }
    // `try_build` refuses a trigger with an unknown workflow.
    if let Err(error) = builder.validate_completion_triggers() {
        panic!("{error}");
    }
    // `try_build` refuses a plain workflow schedule on every writable shard.
    if let Err(error) = builder.validate_all_writable_shards() {
        panic!("{error}");
    }
    // `try_build` refuses a default callback target that the allowlist
    // refuses, with the same error.
    if let Err((url, rejection)) = builder
        .completion_callback_config()
        .validate_default_targets()
    {
        panic!(
            "{}",
            autumn_harvest::HarvestBuilderError::CallbackTargetRejected { url, rejection }
        );
    }
    validate_config();
}

/// Set the status thresholds and the settle delay of a raise on
/// `api_state`, as the Postgres build does.
fn apply_tuning(
    api_state: &HarvestApiState,
    status_thresholds: crate::status_summary::StatusThresholds,
    concurrency_raise_settle_delay: Option<Duration>,
) {
    api_state.set_status_thresholds(status_thresholds);
    if let Some(delay) = concurrency_raise_settle_delay {
        api_state.set_concurrency_raise_settle_delay(delay);
    }
}

/// Build the plugin on the SQLite backend.
///
/// # Panics
///
/// Panics when an option or a mode has no SQLite port. The message names it
/// and its issue. The Postgres path panics on a bad registration the same
/// way, so a misconfigured app never starts.
pub(crate) fn build(app: AppBuilder, parts: SqliteParts) -> AppBuilder {
    let SqliteParts {
        mut builder,
        api_path,
        api_middleware,
        allow_unauthenticated_mutations,
        decode_payloads_on_read,
        path: code_path,
        per_tenant,
        tenant_replica,
        slots,
        auth,
        #[cfg(feature = "mcp")]
        mut mcp,
        #[cfg(feature = "webhooks")]
        webhooks,
        #[cfg(feature = "connectors")]
        connectors,
        #[cfg(feature = "oidc")]
        oidc,
        #[cfg(feature = "metrics")]
        metrics_scrape,
        cost_deferral,
        concurrency_raise_settle_delay: settle_delay,
        agent_overlay_store,
        canary,
        status_thresholds,
        refused,
    } = parts;

    refuse_build(&refused, &cost_deferral, &builder, per_tenant, slots);

    #[cfg(feature = "connectors")]
    crate::plugin::validate_connectors(&connectors, &builder);

    let app = app.config_section(crate::config::HARVEST_CONFIG_ROOT);

    warn_for_builder("sqlite", &builder, mcp_mounted!(mcp));
    #[cfg(feature = "metrics")]
    let (app, metrics) = scrape_recorder(app, &mut builder, metrics_scrape);
    #[cfg(not(feature = "metrics"))]
    let metrics: Arc<dyn MetricsRecorder> = Arc::new(autumn_harvest::telemetry::NoOpMetrics);
    // A login declares the boundary, as on Postgres.
    #[cfg(feature = "oidc")]
    let boundary = api_middleware.is_some() || oidc.is_some();
    #[cfg(not(feature = "oidc"))]
    let boundary = api_middleware.is_some();
    let api_state = sqlite_api_state(allow_unauthenticated_mutations, boundary);
    apply_tuning(&api_state, status_thresholds, settle_delay);
    api_settings(
        &api_state,
        &builder,
        decode_payloads_on_read,
        agent_overlay_store,
        canary,
    );
    #[cfg(feature = "oidc")]
    let auth = with_login_roles(auth, oidc.as_ref());
    let handles = Handles::installed(&api_state);

    // The trigger routes are app-level routes, as on Postgres. Each one
    // reaches the handle through `api_state` (issue #2471).
    #[cfg(feature = "webhooks")]
    let app = if webhooks.is_empty() {
        app
    } else {
        app.routes(crate::webhook_receiver::build_webhook_routes(
            &webhooks,
            builder.workflow_infos(),
            builder.dag_infos(),
            &api_state,
        ))
    };
    #[cfg(feature = "mcp")]
    let app = {
        mcp.roles.clone_from(&auth.roles);
        #[cfg(feature = "oidc")]
        mcp.oidc.clone_from(&oidc);
        mcp.api_path.clone_from(&api_path);
        match crate::plugin::build_mcp_routes(mcp, &builder, &api_state) {
            Some(routes) => app.routes(routes),
            None => app,
        }
    };

    // The canary goes in after the MCP and webhook routes read the
    // workflows, so neither one serves a probe.
    builder = with_late_workflows(builder, &api_state);
    let start_parts = StartParts::take(&mut builder, metrics, cost_deferral, per_tenant);

    let slot = Arc::new(Mutex::new(Slot {
        parts: Some(start_parts),
        code_path,
        per_tenant,
        tenant_replica,
        slots,
        #[cfg(feature = "connectors")]
        connectors,
        ..Slot::default()
    }));
    let app = lifecycle_hooks(app, slot, &handles, &api_state);

    let Some(path) = api_path else {
        return app;
    };
    let router = api_router(
        handles,
        &api_state,
        &auth,
        api_middleware,
        #[cfg(feature = "oidc")]
        oidc.as_ref(),
    );
    // `AppBuilder::nest` takes a `Router<AppState>`. No handler reads it.
    app.nest(&path, router.with_state(()))
}

/// Open a reader on `path` that decodes with the codecs of `registry`.
///
/// # Errors
///
/// Returns the open error, or the error of the codec install, as text.
pub(crate) fn open_reader(
    path: &std::path::Path,
    registry: &Registry,
) -> Result<autumn_harvest_sqlite::SqliteReader, String> {
    autumn_harvest_sqlite::SqliteReader::open(path)
        .and_then(|reader| {
            reader
                .set_payload_store(registry.codecs.clone(), registry.payload_offloader.clone())?;
            Ok(reader)
        })
        .map_err(|error| format!("cannot open a reader on {}: {error}", path.display()))
}

/// `builder` with the probes of the synthetic canary `cfg`, if any.
///
/// The canary and stored DAGs register their workflows after the app ones.
/// Stored DAGs read the control file (issue #3269).
fn with_late_workflows(builder: HarvestBuilder, api_state: &HarvestApiState) -> HarvestBuilder {
    let builder = with_canary(builder, api_state.canary_config().as_ref());
    crate::stored_dag_api::wire(builder, api_state)
}

/// The canary registers its probe workflows, its activity, its schedules
/// and a retention override, as on Postgres. Each schedule has the single
/// writer shape, so the probe starts on its probe queue in the file.
fn with_canary(
    builder: HarvestBuilder,
    cfg: Option<&crate::canary::CanaryConfig>,
) -> HarvestBuilder {
    match cfg {
        Some(cfg) => crate::canary::register_canary_on(
            builder,
            cfg,
            crate::canary::ProbeSchedule::SingleWriter,
        ),
        None => builder,
    }
}

/// The roles of a login replace those of `with_roles`, as on Postgres.
#[cfg(feature = "oidc")]
fn with_login_roles(
    auth: crate::api::AdminAuthLayers,
    oidc: Option<&crate::oidc::OidcLogin>,
) -> crate::api::AdminAuthLayers {
    crate::api::AdminAuthLayers {
        roles: oidc.map(|login| login.roles().clone()).or(auth.roles),
        ..auth
    }
}

/// Give `api_state` the settings that its routes read from the builder.
/// Each one is in place before the server binds.
fn api_settings(
    api_state: &HarvestApiState,
    builder: &HarvestBuilder,
    decode_payloads_on_read: bool,
    agent_overlay_store: Option<Arc<dyn autumn_harvest_agent::ProfileOverlayStore>>,
    canary: Option<crate::canary::CanaryConfig>,
) {
    // The read routes decode with the codecs of the runtime, as on Postgres.
    api_state.set_payload_codecs(builder.payload_codecs().clone());
    api_state.set_decode_payloads_on_read(decode_payloads_on_read);
    api_state.set_agent_overlay_store(agent_overlay_store);
    // `GET /admin/canary` reads the probe queues and the staleness window.
    api_state.set_canary_config(canary);
    // The start route checks each per-run callback target against the
    // allowlist of the builder, as on Postgres.
    api_state
        .set_completion_callback_ssrf_policy(builder.completion_callback_config().ssrf_policy());
}

fn sqlite_api_state(allow_unauthenticated_mutations: bool, boundary: bool) -> HarvestApiState {
    let api_state = HarvestApiState::new();
    // MCP, webhook and connector starts go through the SQLite handle
    // (issue #2471). Before startup they answer `503`.
    api_state.set_sqlite_backend();
    api_state.set_allow_unauthenticated_mutations(allow_unauthenticated_mutations);
    api_state.set_admin_auth_boundary(boundary);
    api_state
}

fn lifecycle_hooks(
    app: AppBuilder,
    slot: Arc<Mutex<Slot>>,
    handles: &Handles,
    api_state: &HarvestApiState,
) -> AppBuilder {
    let startup_slot = Arc::clone(&slot);
    let startup_handles = handles.clone();
    let startup_api_state = api_state.clone();
    app.on_startup(move |state| {
        let slot = Arc::clone(&startup_slot);
        let handles = startup_handles.clone();
        let api_state = startup_api_state.clone();
        async move { Box::pin(start(&state, &slot, &handles, &api_state)).await }
    })
    .on_shutdown(move || {
        let slot = Arc::clone(&slot);
        async move { stop(&slot).await }
    })
}

/// Take the loop that `pick` names out of `slot`.
fn take_loop(slot: &Mutex<Slot>, pick: impl FnOnce(&mut Slot) -> Option<Relay>) -> Option<Relay> {
    pick(&mut slot.lock().unwrap_or_else(PoisonError::into_inner))
}

/// Stop the loop `task` of the plugin, and wait for it. A loop that
/// panicked logs a warning that names `what`.
async fn stop_loop(task: Option<Relay>, what: &str) {
    if let Some((stop, task)) = task {
        stop.cancel();
        if task.await.is_err() {
            tracing::warn!("the harvest-sqlite {what} did not stop cleanly");
        }
    }
}

/// Stop the connector restart task, then the connector loops.
///
/// The restart task sets the loops, so it stops first.
#[cfg(feature = "connectors")]
async fn stop_connector_loops(slot: &Mutex<Slot>) {
    let restart = take_loop(slot, |slot| slot.connector_restart.take());
    stop_loop(restart, "connector restart").await;
    let loops = std::mem::take(
        &mut slot
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .connector_loops,
    );
    crate::plugin::stop_connectors(loops).await;
}

/// Stop the ramp guard and the load shed sampler.
///
/// Both read the files through the drivers, so they stop before them.
async fn stop_guards(slot: &Mutex<Slot>) {
    stop_loop(take_loop(slot, |slot| slot.ramp_guard.take()), "ramp guard").await;
    stop_loop(
        take_loop(slot, |slot| slot.load_shed.take()),
        "load shed sampler",
    )
    .await;
}

/// Stop the connectors and the outbox relay, then release the fleet, then
/// stop the driver.
///
/// The connectors and the relay stop first. Neither may send a start to a
/// driver that is stopping.
async fn stop(slot: &Mutex<Slot>) {
    stop_guards(slot).await;
    // The market claims stop first, so no claim starts on a stopping worker.
    stop_loop(take_loop(slot, |slot| slot.market.take()), "task market").await;
    // The row goes `Stopped` first, so no reader counts a stopping worker.
    let heartbeat = take_loop(slot, |slot| slot.heartbeat.take());
    stop_loop(heartbeat, "worker heartbeat").await;
    // A takeover in flight ends first. Its driver and loops then stop below.
    let standby = slot
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .standby
        .take();
    if let Some((stop, task)) = standby {
        stop.cancel();
        if task.await.is_err() {
            tracing::warn!("the harvest-sqlite control standby did not stop cleanly");
        }
    }
    #[cfg(feature = "connectors")]
    stop_connector_loops(slot).await;
    let (tls_refresh, inbox_sweep, control_inbox, trigger_sync) = {
        let mut slot = slot.lock().unwrap_or_else(PoisonError::into_inner);
        (
            slot.tls_refresh.take(),
            slot.inbox_sweep.take(),
            slot.control_inbox.take(),
            slot.trigger_sync.take(),
        )
    };
    stop_loop(tls_refresh, "TLS policy refresh").await;
    // The inbox sweeps apply through the drivers, so they stop first.
    stop_loop(inbox_sweep, "inbox sweep").await;
    stop_loop(control_inbox, "control inbox").await;
    stop_loop(trigger_sync, "completion trigger sync").await;
    let (driver, fleet, relay, wake_sweep, ledger_pump, audit_pump, fleet_loops) = {
        let mut slot = slot.lock().unwrap_or_else(PoisonError::into_inner);
        (
            slot.driver.take(),
            slot.fleet.take(),
            slot.relay.take(),
            slot.wake_sweep.take(),
            slot.ledger_pump.take(),
            slot.audit_pump.take(),
            slot.fleet_loops.take(),
        )
    };
    let callback_pump = slot
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .callback_pump
        .take();
    // The pump claims and applies through the driver, so it stops first. A
    // claim that it drops is sent again when its lease ends.
    if let Some((stop, task)) = callback_pump {
        stop.cancel();
        if task.await.is_err() {
            tracing::warn!("the harvest-sqlite completion-callback pump did not stop cleanly");
        }
    }
    // The exporter releases its claim, so the next start sends it at once.
    if let Some((stop, task)) = audit_pump {
        stop.cancel();
        if task.await.is_err() {
            tracing::warn!("the harvest-sqlite audit exporter did not stop cleanly");
        }
    }
    // The pump releases its claim through the driver, so it stops first.
    if let Some((stop, task)) = ledger_pump {
        stop.cancel();
        if task.await.is_err() {
            tracing::warn!("the harvest-sqlite write ledger pump did not stop cleanly");
        }
    }
    if let Some((stop, task)) = relay {
        stop.cancel();
        if task.await.is_err() {
            tracing::warn!("the harvest-sqlite outbox relay did not stop cleanly");
        }
    }
    // The sweep wakes no tenant after this. It writes its book once more.
    if let Some((stop, task)) = wake_sweep {
        stop.cancel();
        if task.await.is_err() {
            tracing::warn!("the harvest-sqlite tenant wake sweep did not stop cleanly");
        }
    }
    if let Some(fleet) = fleet {
        // The fleet's own shutdown flush bounds this one too.
        let within = fleet.flush_window();
        let flushing = fleet.clone();
        let _ = tokio::task::spawn_blocking(move || flushing.flush_replicas(within)).await;
        fleet.release();
    }
    // No app code closes the slot fleet, so its loops close each file here.
    if let Some(loops) = fleet_loops {
        loops.stop().await;
    }
    if let Some(driver) = driver {
        driver.shutdown().await;
    }
}

/// Stop the driver of the control file and each loop that works through
/// it, as [`stop`] does. The slot files and their loops keep running. A
/// host that lost the control slot calls it.
async fn stop_control_parts(slot: &Mutex<Slot>) {
    #[cfg(feature = "connectors")]
    stop_connector_loops(slot).await;
    let control_inbox = take_loop(slot, |slot| slot.control_inbox.take());
    stop_loop(control_inbox, "control inbox").await;
    let trigger_sync = take_loop(slot, |slot| slot.trigger_sync.take());
    stop_loop(trigger_sync, "completion trigger sync").await;
    let callback_pump = take_loop(slot, |slot| slot.callback_pump.take());
    stop_loop(callback_pump, "completion-callback pump").await;
    let audit_pump = take_loop(slot, |slot| slot.audit_pump.take());
    stop_loop(audit_pump, "audit exporter").await;
    let ledger_pump = take_loop(slot, |slot| slot.ledger_pump.take());
    stop_loop(ledger_pump, "write ledger pump").await;
    stop_loop(take_loop(slot, |slot| slot.relay.take()), "outbox relay").await;
    let driver = slot
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .driver
        .take();
    if let Some(driver) = driver {
        driver.shutdown().await;
    }
}

/// The management router with its auth (issue #2469).
///
/// The one layer stack of both backends wraps the routes, and the OIDC
/// session boundary wraps the stack, as on Postgres. Host auth runs outside
/// them. A login and host auth are alternatives, so one of them is `None`.
fn api_router(
    handles: Handles,
    api_state: &HarvestApiState,
    auth: &crate::api::AdminAuthLayers,
    api_middleware: Option<crate::plugin::ApiMiddlewareFn>,
    #[cfg(feature = "oidc")] oidc: Option<&crate::oidc::OidcLogin>,
) -> autumn_web::reexports::axum::Router<()> {
    // One limiter for the control and the tenant routes, so a client gets
    // one budget.
    let limiter = auth
        .rate_limit
        .clone()
        .map(crate::api_rate_limit::ApiRateLimiter::new);
    // The OIDC session boundary joins the stack, inside the tenant nest too.
    // It then sees the core path, so a tenant health route stays public.
    let stack = |router| {
        let router =
            crate::api::apply_admin_auth_layers_with(router, api_state, auth, limiter.clone());
        #[cfg(feature = "oidc")]
        let router = match oidc {
            Some(login) => crate::oidc::session_boundary(router, login, auth.api_tokens),
            None => router,
        };
        router
    };
    let mut router = api::router(
        api::ApiState {
            handle: handles.control,
            fleet: handles.fleet,
            workers: handles.workers,
            inbox: handles.inbox,
            gates: handles.gates,
            serving_breakers: handles.serving_breakers,
            flags: api_state.clone(),
        },
        &stack,
    );
    if let Some(middleware) = api_middleware {
        router = middleware(router);
    }
    // The login routes sit once, at the top, outside the boundary.
    #[cfg(feature = "oidc")]
    if let Some(login) = oidc {
        router = router.merge(crate::oidc::login_router(login.clone()));
    }
    router
}

/// One option that the SQLite build checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OptionCheck {
    /// The option, as the refusal names it. A reason can follow its name
    /// after `": "`.
    pub option: &'static str,
    /// The issue that ports the option.
    pub issue: u32,
    /// Whether the plugin sets the option.
    pub set: bool,
}

impl OptionCheck {
    /// The name of the option, without its reason. The allow list uses it,
    /// so a new wording of the reason does not read as a new gap.
    #[cfg(test)]
    pub(crate) fn key(&self) -> &'static str {
        self.option
            .split_once(": ")
            .map_or(self.option, |(name, _)| name)
    }
}

/// The checks of the options that live on the builder.
///
/// No retention field is refused (issues #2471 and #1977). The driver
/// honours `max_age_secs`, `overrides`, `tenant_overrides`, `dry_run`,
/// `summary` and `tick_interval_secs`. The audit store honours
/// `audit_retention_days`.
///
/// The driver also honours `payload_orphan_grace_secs`. It sweeps the store
/// of the builder after each pass, as the Postgres retention loop does.
///
/// The driver honours `HarvestBuilder::history_archiver` and
/// `archival_timeout_secs`. Each pass ships each run to the archiver before
/// it removes the run, as the Postgres tick does.
///
/// The other retention fields tune Postgres machinery, such as partitions
/// and the task-queue janitor. They change nothing here.
///
/// The driver honours `WorkerConfig::with_cost_hold` too (autumn#1720). The
/// build checks its names, as `try_build` does.
pub(crate) const fn builder_checks(_builder: &HarvestBuilder) -> Vec<OptionCheck> {
    Vec::new()
}

/// The options set on the builder that have no SQLite port.
#[cfg(test)]
fn builder_refusals(builder: &HarvestBuilder) -> Vec<(&'static str, u32)> {
    set_only(builder_checks(builder))
}

/// The `(option, issue)` of each check that is set.
pub(crate) fn set_only(checks: Vec<OptionCheck>) -> Vec<(&'static str, u32)> {
    checks
        .into_iter()
        .filter(|check| check.set)
        .map(|check| (check.option, check.issue))
        .collect()
}

/// The days to keep an audit row. A dry run keeps every row.
const fn audit_retention_days(config: &autumn_harvest::retention::RetentionConfig) -> i64 {
    if config.dry_run {
        0
    } else {
        config.audit_retention_days
    }
}

/// The panic message for a refused option, or `None` when there is none.
fn refusal_message(refused: &[(&'static str, u32)]) -> Option<String> {
    if refused.is_empty() {
        return None;
    }
    let list = refused
        .iter()
        .map(|(option, issue)| format!("{option} (#{issue})"))
        .collect::<Vec<_>>()
        .join(", ");
    Some(format!(
        "HarvestPlugin on the SQLite backend does not support: {list}. Remove the option, or \
         build on Postgres. The SQLite plugin epic is autumn-harvest#{EPIC_ISSUE}"
    ))
}

/// The plugin path that serves a mode on a SQLite app (issue #2472).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Backend {
    /// Harvest in its own SQLite file. See [`build`].
    Sqlite,
    /// Harvest in a Postgres database: the Postgres path, with its own pool.
    Postgres,
}

/// Embedded mode keeps Harvest next to the app, so it runs on SQLite. Split
/// and external mode keep Harvest in a Postgres database.
pub(crate) const fn backend_for(mode: HarvestMode) -> Backend {
    match mode {
        HarvestMode::Embedded => Backend::Sqlite,
        HarvestMode::Split | HarvestMode::External => Backend::Postgres,
    }
}

/// The SQLite-only settings that split and external mode refuse.
#[derive(Debug, Default)]
pub(crate) struct SplitSettings<'a> {
    /// `HarvestPlugin::sqlite_per_tenant`.
    pub per_tenant: bool,
    /// `HarvestPlugin::sqlite_slots` or `[harvest.sqlite.slots]`.
    pub slots: bool,
    /// `harvest.sqlite.path`.
    pub configured_path: Option<&'a str>,
}

/// The refusal of a SQLite-only setting in split or external mode, or
/// `None`.
///
/// Neither setting has an effect on a Postgres Harvest database. A refusal
/// keeps an operator from believing that the setting works.
pub(crate) fn split_refusal(mode: HarvestMode, settings: &SplitSettings<'_>) -> Option<String> {
    let mut set = Vec::new();
    if settings.configured_path.is_some() {
        set.push("harvest.sqlite.path");
    }
    if settings.per_tenant {
        set.push("HarvestPlugin::sqlite_per_tenant");
    }
    if settings.slots {
        set.push("HarvestPlugin::sqlite_slots");
    }
    if set.is_empty() {
        return None;
    }
    Some(format!(
        "harvest.mode = {mode:?} keeps Harvest in Postgres, so these SQLite settings have no \
         effect: {}. Remove them, or use harvest.mode = \"embedded\" (autumn-harvest#2472)",
        set.join(", ")
    ))
}

/// The refusal of slot mode together with `sqlite_per_tenant`, or `None`.
///
/// Both modes write `slot:NNNNN` rows to the one wake table, and each
/// would read the rows of the other as its own.
pub(crate) fn slots_refusal(per_tenant: bool, slots: Option<u32>) -> Option<String> {
    (per_tenant && slots.is_some()).then(|| {
        "HarvestPlugin::sqlite_slots (or [harvest.sqlite.slots]) and \
         HarvestPlugin::sqlite_per_tenant cannot run together: choose one file per slot or one \
         file per tenant"
            .to_owned()
    })
}

/// The path of the control file of a boot, as [`resolve_path`] picks it.
/// A boot with no path answers `503`.
fn start_path(
    state: &AppState,
    configured: Option<&str>,
    code: Option<&Path>,
) -> autumn_web::AutumnResult<PathBuf> {
    resolve_path(
        configured,
        code,
        state.config().database.effective_primary_url(),
    )
    .map_err(AutumnError::service_unavailable_msg)
}

/// Where the Harvest file goes (issue #2467).
///
/// `harvest.sqlite.path` wins, then the path the app set in code with
/// `HarvestPlugin::sqlite_path`. Otherwise the app's primary database URL
/// gives the directory and the stem: `sqlite:///srv/app.db` gives
/// `/srv/app.harvest.db`. In a fleet app that URL is the control database.
///
/// # Errors
///
/// Returns a message when neither source names a file. An in-memory app
/// database has no file to sit next to.
pub(crate) fn resolve_path(
    configured: Option<&str>,
    code: Option<&Path>,
    app_url: Option<&str>,
) -> Result<PathBuf, String> {
    if let Some(path) = configured {
        return Ok(PathBuf::from(path));
    }
    if let Some(path) = code {
        return Ok(path.to_path_buf());
    }
    let Some(url) = app_url else {
        return Err("the SQLite Harvest backend needs harvest.sqlite.path, \
             HarvestPlugin::sqlite_path, or a file-backed database.url to derive it from"
            .to_owned());
    };
    let target = sqlite_file_of(url).ok_or_else(|| {
        format!(
            "database.url {url:?} names no SQLite file, so the Harvest file cannot be placed \
             next to it. Set harvest.sqlite.path"
        )
    })?;
    Ok(sibling_harvest_file(&target))
}

/// The file of the token, audit and sampling stores.
///
/// A shared control file moves between hosts, and a takeover replaces it
/// with its replica. So with `shared_control` the stores live on the shared
/// control database, which every host opens and no restore replaces.
/// Without it, they live in the control Harvest file at `path`.
///
/// # Errors
///
/// Returns a refusal when `shared_control` is on and the control database
/// is not a SQLite file.
fn control_store_path(
    state: &AppState,
    path: &Path,
    shared: bool,
) -> autumn_web::AutumnResult<PathBuf> {
    if !shared {
        return Ok(path.to_path_buf());
    }
    shared_store_file(&state.config().database).ok_or_else(|| {
        AutumnError::service_unavailable_msg(
            "harvest.sqlite.shared_control needs a file-backed SQLite database.url",
        )
    })
}

/// The file of the control database that the app writes, or `None` when it
/// is not a SQLite file. `primary_url` comes before `url`.
fn shared_store_file(database: &autumn_web::config::DatabaseConfig) -> Option<PathBuf> {
    database.effective_primary_url().and_then(sqlite_file_of)
}

/// The file a SQLite URL names, or `None` for an in-memory database.
///
/// It accepts the spellings autumn-web accepts: `sqlite:///path`,
/// `sqlite://path`, `sqlite:path` and `file:path?query`.
fn sqlite_file_of(url: &str) -> Option<PathBuf> {
    let rest = if let Some(uri) = url.strip_prefix("file:") {
        if uri.contains("mode=memory") {
            return None;
        }
        uri.split('?').next().unwrap_or(uri)
    } else {
        url.strip_prefix("sqlite://")
            .or_else(|| url.strip_prefix("sqlite:"))
            .unwrap_or(url)
    };
    if rest.is_empty() || rest.starts_with(":memory:") {
        return None;
    }
    Some(PathBuf::from(rest))
}

/// `dir/app.db` gives `dir/app.harvest.db`. `dir/app` gives
/// `dir/app.harvest.db`.
fn sibling_harvest_file(app_file: &Path) -> PathBuf {
    let stem = app_file
        .file_stem()
        .map_or_else(|| "app".into(), |stem| stem.to_string_lossy().into_owned());
    app_file.with_file_name(format!("{stem}.harvest.db"))
}

/// The control Harvest of this process.
///
/// A shared control file moves between hosts. So this process can drive it,
/// let it go, and drive it again, and the cell changes with it. While
/// another host drives the file, the cell gives its front handle.
#[derive(Default)]
pub(crate) struct ControlCell {
    /// The handle of the driver of this process.
    driver: std::sync::RwLock<Option<HarvestSqlite>>,
    /// The front handle of a shared control file that another host drives.
    front: std::sync::RwLock<Option<HarvestSqlite>>,
}

impl ControlCell {
    /// The control Harvest: the driver of this process, or else the front
    /// handle of the shared control file. `None` before the boot fills
    /// either.
    pub(crate) fn get(&self) -> Option<HarvestSqlite> {
        self.driver().or_else(|| {
            self.front
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        })
    }

    /// The handle of the driver of this process, or `None` while this
    /// process does not drive the control file.
    pub(crate) fn driver(&self) -> Option<HarvestSqlite> {
        self.driver
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Install the control Harvest of a driver that this process started.
    pub(crate) fn set(&self, handle: HarvestSqlite) {
        *self.driver.write().unwrap_or_else(PoisonError::into_inner) = Some(handle);
    }

    /// Install the front handle of a shared control file that another
    /// host drives. The driver of this process, when it has one, wins.
    pub(crate) fn set_front(&self, handle: HarvestSqlite) {
        *self.front.write().unwrap_or_else(PoisonError::into_inner) = Some(handle);
    }

    /// Remove the control Harvest when this process stops its driver. The
    /// front handle stays.
    pub(crate) fn clear(&self) {
        *self.driver.write().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

/// The follower copy of the shared control file at `path`, beside it.
///
/// A host that does not drive the shared control file reads this copy.
fn follower_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".follower");
    PathBuf::from(name)
}

/// The control cell of a host that shares the control file, as an app
/// state extension. The `HarvestSqlite` extractor reads it first, so a
/// demoted host never gives the handle of its stopped driver.
pub(crate) struct SharedControl(pub(crate) Arc<ControlCell>);

/// The handles that the startup hook fills and the API reads.
#[derive(Clone, Default)]
struct Handles {
    /// The control Harvest.
    control: Arc<ControlCell>,
    /// The per-tenant Harvests, when `sqlite_per_tenant` is on, or the slot
    /// Harvests in slot mode.
    fleet: Arc<OnceLock<HarvestFleet>>,
    /// The slot fleet cell over `fleet`. The start surfaces outside the
    /// HTTP routes read it.
    slots: SlotCell,
    /// The worker registry on the control database. The `/workers`
    /// routes read it.
    workers: Arc<OnceLock<Arc<workers::Workers>>>,
    /// The inbox of the control database. The erase route reads it.
    inbox: Arc<OnceLock<Arc<inbox::Inbox>>>,
    /// The gate store of a fleet on the control database. The gate routes
    /// read it.
    gates: Arc<OnceLock<Arc<autumn_harvest_sqlite::FleetGateStore>>>,
    /// The circuit breakers of the serving loops of this process. The force
    /// routes force them too.
    serving_breakers: api::ServingBreakers,
}

impl Handles {
    /// Empty handles, installed as the run tenant source of `api_state`.
    ///
    /// The tenant binding layer reads the run tenant from the file of the
    /// verified tenant (issue #1977).
    fn installed(api_state: &HarvestApiState) -> Self {
        let fleet = Arc::default();
        let handles = Self {
            control: Arc::default(),
            slots: SlotCell::new(Arc::clone(&fleet)),
            fleet,
            workers: Arc::default(),
            inbox: Arc::default(),
            gates: Arc::default(),
            serving_breakers: Arc::default(),
        };
        api_state.install_sqlite_run_tenants(RunTenants::new(
            Arc::clone(&handles.control),
            Arc::clone(&handles.fleet),
        ));
        api_state.install_sqlite_slots(handles.slots.clone());
        handles
    }

    /// Keep `inbox`, the inbox of the control database, for the erase
    /// route. An app with no control database has none.
    fn keep_inbox(&self, inbox: Option<&Arc<inbox::Inbox>>) {
        if let Some(inbox) = inbox {
            let _ = self.inbox.set(Arc::clone(inbox));
        }
    }

    /// Keep `gates`, the gate store of a fleet on the control database, for
    /// the gate routes. One file or no control database has none.
    fn keep_gates(&self, gates: Option<&Arc<autumn_harvest_sqlite::FleetGateStore>>) {
        if let Some(gates) = gates {
            let _ = self.gates.set(Arc::clone(gates));
        }
    }
}

/// Refuse a start that this build cannot serve.
fn check_start_config(
    runtime_config: &HarvestRuntimeConfig,
    state: &AppState,
) -> autumn_web::AutumnResult<bool> {
    if backend_for(runtime_config.mode) != Backend::Sqlite {
        // The build read `embedded`. A mode that changed since then would
        // need the Postgres path, which this build did not mount.
        return Err(AutumnError::service_unavailable_msg(format!(
            "harvest.mode changed to {:?} after the build. Restart the app",
            runtime_config.mode
        )));
    }
    Ok(apply_driver_check(
        runtime_config.worker_enabled,
        state.role(),
    ))
}

/// Read the deployment settings into `api_state`, then load and check the
/// runtime and SQLite configuration.
///
/// # Errors
///
/// Returns the error of a configuration that does not load or that the
/// SQLite backend refuses.
fn load_start_config(
    state: &AppState,
    api_state: &HarvestApiState,
) -> autumn_web::AutumnResult<(HarvestRuntimeConfig, HarvestSqliteConfig)> {
    api_state.set_deployment_profile(state.profile().to_string());
    api_state.set_admin_auth_session_key(state.auth_session_key());
    warn_if_open(state.profile(), api_state);

    let runtime_config = HarvestRuntimeConfig::load()
        .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))?;
    // The outbound HTTP clients read the TLS policy (issue #2866).
    autumn_harvest::pq_tls::set_config_policy(runtime_config.tls.key_exchange);
    check_start_config(&runtime_config, state)?;
    let sqlite_config = HarvestSqliteConfig::load()
        .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))?;
    Ok((runtime_config, sqlite_config))
}

/// The inputs of a start that the slot holds: the definitions, the code
/// path, the fleet modes and the replica. A second take gets no definitions.
fn take_start_inputs(
    slot: &Arc<Mutex<Slot>>,
) -> (
    Option<StartParts>,
    Option<PathBuf>,
    bool,
    Option<TenantReplica>,
    Option<u32>,
) {
    let mut slot = slot.lock().unwrap_or_else(PoisonError::into_inner);
    (
        slot.parts.take(),
        slot.code_path.clone(),
        slot.per_tenant,
        slot.tenant_replica.take(),
        slot.slots,
    )
}

/// Start the refresh of the stored TLS key exchange policy, and keep its
/// task in `slot`. It applies through the fence of the admin routes of the
/// app. A standby process runs it too, because its admin routes serve the
/// same policy.
fn keep_tls_refresh(
    slot: &Mutex<Slot>,
    auth_store: &Arc<autumn_harvest_sqlite::SqliteAuthStore>,
    api_state: &HarvestApiState,
) {
    let fence = api_state.tls_policy_fence();
    slot.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .tls_refresh = Some(tls_policy::start_refresh(Arc::clone(auth_store), fence));
}

/// The gate store of a fleet with an in-memory control database: the
/// admission gates of the control file at `path`. Each tenant file and
/// slot file reads it, as each Postgres shard reads the one gate store.
fn control_gates(path: &std::path::Path) -> Arc<dyn autumn_harvest_sqlite::GateStore> {
    Arc::new(autumn_harvest_sqlite::FileGateStore::new(path))
}

/// The gate store of a fleet on its control database, or `None` without a
/// fleet or with an in-memory control database.
///
/// Each host of a fleet drives the control file of its own volume. So the
/// gates of a fleet of many hosts cannot live in a control file. The control
/// database is shared, as the default shard of Postgres is. So the gates
/// live there, and every host reads and writes the same rows. A create and
/// a lift of the store record `harvest.admission.gates_active` on `metrics`.
///
/// The store opens the file that the pool of the app opened. SQLite names
/// that file after it decodes the URL, so each spelling of one control
/// database gives each host the same table.
///
/// An in-memory control database has no file, so its fleet keeps the gates
/// in the control file. No other process can open that database. So its
/// fleet has one process, and the control file is its one gate store. A
/// fleet of many hosts needs `database.fleet`, which takes a file-backed
/// SQLite control database only.
///
/// # Errors
///
/// Returns the refusal of the open, such as a control database that cannot
/// add the gate table or that gives no connection.
async fn fleet_gate_store(
    state: &AppState,
    files: &Files,
    metrics: Arc<dyn MetricsRecorder>,
) -> autumn_web::AutumnResult<Option<Arc<autumn_harvest_sqlite::FleetGateStore>>> {
    let Some(pool) = state.pool().filter(|_| files.fleet().is_some()) else {
        return Ok(None);
    };
    let Some(path) = control_watch::control_file(pool)
        .await
        .map_err(AutumnError::service_unavailable_msg)?
    else {
        return Ok(None);
    };
    let store =
        tokio::task::spawn_blocking(move || autumn_harvest_sqlite::FleetGateStore::open(&path))
            .await
            .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))?
            .map_err(|error| {
                AutumnError::service_unavailable_msg(format!(
                    "cannot open the admission gate store on the control database: {error}"
                ))
            })?;
    Ok(Some(Arc::new(store.with_metrics(metrics))))
}

/// The shared store of a fleet with ownership on: its control database.
///
/// Each host keeps its own control file. So the run-default and activity
/// overrides live on the control database, which every host shares, as
/// they live on the one default shard of Postgres. The route completion
/// triggers get a copy there too. The open adds the override
/// tables. The first host copies the overrides of its control file there,
/// so a deployment that turns ownership on keeps them. `None` without
/// ownership or without a control database file.
///
/// # Errors
///
/// Returns the refusal of the open or of the copy.
async fn shared_fleet_store(
    state: &AppState,
    files: &Files,
    control_file: &std::path::Path,
) -> autumn_web::AutumnResult<Option<PathBuf>> {
    // The slot fleet joins the ownership of the app only at its start, so
    // the config decides here.
    let ownership = state
        .config()
        .database
        .fleet
        .as_ref()
        .is_some_and(|config| config.ownership.is_some());
    let Some(pool) = state
        .pool()
        .filter(|_| ownership && files.fleet().is_some())
    else {
        return Ok(None);
    };
    let Some(path) = control_watch::control_file(pool)
        .await
        .map_err(AutumnError::service_unavailable_msg)?
    else {
        return Ok(None);
    };
    let control_file = control_file.to_path_buf();
    let store = path.clone();
    tokio::task::spawn_blocking(move || {
        let conn = autumn_harvest_sqlite::run_defaults::open_fleet_store(&store)?;
        autumn_harvest_sqlite::run_defaults::adopt_into_fleet_store(&conn, &control_file)
    })
    .await
    .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))?
    .map_err(|error| {
        AutumnError::service_unavailable_msg(format!(
            "cannot open the run-default overrides on the control database: {error}"
        ))
    })?;
    Ok(Some(path))
}

/// The gate stores of a start: the store that each file reads beside its
/// own gates, and the fleet store on the control database.
///
/// One file has neither store. A fleet with an in-memory control database
/// reads the gates of its control file. The gate routes keep the fleet
/// store.
///
/// # Errors
///
/// Returns the refusal of the open of the fleet store.
async fn gate_stores(
    state: &AppState,
    files: &Files,
    handles: &Handles,
    (path, metrics): (&std::path::Path, Arc<dyn MetricsRecorder>),
) -> autumn_web::AutumnResult<(
    Option<Arc<dyn autumn_harvest_sqlite::GateStore>>,
    Option<Arc<autumn_harvest_sqlite::FleetGateStore>>,
)> {
    let fleet_gates = fleet_gate_store(state, files, metrics).await?;
    handles.keep_gates(fleet_gates.as_ref());
    let gate_store = files.fleet().map(|_| {
        fleet_gates.clone().map_or_else(
            || control_gates(path),
            |store| store as Arc<dyn autumn_harvest_sqlite::GateStore>,
        )
    });
    Ok((gate_store, fleet_gates))
}

/// Open the token, audit and sampling stores of the control file, install
/// them in `api_state`, and start the refresh of the TLS policy.
///
/// # Errors
///
/// Returns the refusal of the open of a store.
async fn install_control_stores(
    path: PathBuf,
    audit: AuditStore,
    slot: &Mutex<Slot>,
    api_state: &HarvestApiState,
) -> autumn_web::AutumnResult<Arc<autumn_harvest_sqlite::SqliteAuthStore>> {
    let stores = open_control_stores(path, audit).await?;
    let auth_store = Arc::new(stores.auth);
    api_state.install_sqlite_auth_store(Arc::clone(&auth_store));
    api_state.install_sqlite_sampling_store(Arc::new(stores.sampling));
    #[cfg(feature = "stored-dags")]
    api_state.install_sqlite_dag_store(Arc::new(stores.dags));
    keep_tls_refresh(slot, &auth_store, api_state);
    Ok(auth_store)
}

/// The load shedder of `api_state`, configured with `config`, or `None`
/// when `config` sheds no queue.
///
/// The shedder lives in the gate cache, as on Postgres. Each runtime of
/// this process checks it, and the sampler of this process fills it.
fn load_shedder(
    api_state: &HarvestApiState,
    config: &autumn_harvest::load_shed::LoadShedConfig,
) -> Option<Arc<autumn_harvest::load_shed::LoadShedder>> {
    let shedder = Arc::clone(api_state.gate_cache().load_shedder());
    shedder.configure(config.clone());
    config.is_enabled().then_some(shedder)
}

#[allow(clippy::too_many_lines)] // the boot steps run in one fixed order
async fn start(
    state: &AppState,
    slot: &Arc<Mutex<Slot>>,
    handles: &Handles,
    api_state: &HarvestApiState,
) -> autumn_web::AutumnResult<()> {
    let (runtime_config, sqlite_config) = load_start_config(state, api_state)?;
    // The boot refuses a front with no control database once it knows the
    // layout. See `front_refusal`.
    let front = runtime_config.worker_enabled == Some(false);
    let (parts, code_path, per_tenant, tenant_replica, code_slots) = take_start_inputs(slot);
    let tenant_replica = tenant_replica.map(|replica| {
        let on = replica.ships_before_ack() || sqlite_config.ship_before_ack;
        let shared = replica.shares_control() || sqlite_config.shared_control;
        replica.ship_before_ack(on).share_control(shared)
    });
    let shared = sqlite_config.shared_control
        || tenant_replica
            .as_ref()
            .is_some_and(TenantReplica::shares_control);
    let Some(mut parts) = parts else {
        // A second startup in one process keeps the running driver.
        return Ok(());
    };
    let queues = start_worker_config(&mut parts, &runtime_config, state, front)?;
    let path = start_path(state, sqlite_config.path.as_deref(), code_path.as_deref())?;
    let slot_setup = slots::SlotSetup::resolve(&sqlite_config.slots, code_slots, &path);
    let choice = FileChoice::of(per_tenant, tenant_replica.is_some(), slot_setup);
    let tick = Duration::from_millis(sqlite_config.tick_ms);
    let effective_config = Arc::new(describe_queues(
        parts.effective_config(tick, choice.slots.as_ref()),
        &queues,
    ));
    let files = choose_files(state, choice, &handles.slots).await?;
    if shared {
        let replicated = has_replica(
            tenant_replica.is_some(),
            state.config().replication.as_deref(),
        );
        check_shared_control(state, &files, replicated, front)?;
        check_standby_control_file(state, &files, &path).await?;
        // No local control file hands its schedules to the slots, so the
        // slots open with the code values.
        if let Some(carried) = files.carried() {
            carried.load_none();
        }
    }
    let (gate_store, fleet_gates) =
        gate_stores(state, &files, handles, (&path, Arc::clone(&parts.metrics))).await?;
    let audit = parts.audit_store();
    let load_shedder = load_shedder(api_state, &parts.load_shed);
    let control = control_pool(state, &files, &path)?;
    if let Some(refusal) = front_refusal(front, control.is_some()) {
        return Err(refusal);
    }
    // A front drives no file, so it gets no task market.
    let market_pool = control.as_ref().filter(|_| !front);
    let registry = Arc::new(Registry {
        workflows: parts.workflows,
        activities: parts.activities,
        updates: parts.updates,
        signals: parts.signals,
        queries: parts.queries,
        log_policy: parts.log_policy,
        state: Arc::new(with_app_state(parts.state, state)),
        schedules: parts.schedules,
        dags: parts.dags,
        scheduler_enabled: sqlite_scheduler(runtime_config.scheduler_enabled),
        retention: parts.retention,
        max_sessions: parts.max_sessions,
        worker_labels: parts.worker_labels,
        write_ledger: parts.write_ledger,
        cost_hold: parts.worker_config.cost_hold.clone(),
        max_workflow_pause_duration: parts.max_workflow_pause_duration,
        workflow_task_timeout: parts.worker_config.workflow_task_timeout,
        eager_activity_start: parts.worker_config.eager_activity_start,
        poison_pill_threshold: parts.worker_config.poison_pill_threshold,
        run_ceilings: parts.run_ceilings,
        start_idempotency_window: parts.start_idempotency_window,
        run_defaults: Arc::default(),
        fleet_store: shared_fleet_store(state, &files, &path).await?,
        worker_id: uuid::Uuid::new_v4().to_string(),
        effective_config: Some(effective_config),
        codecs: parts.codecs,
        payload_offloader: parts.payload_offloader,
        history_archiver: parts.history_archiver,
        metrics: parts.metrics,
        payload_ref_scope: files.fleet().map(|f| FleetRefScope::shared(&path, f)),
        gate_store,
        load_shedder,
        fleet_gates,
        circuit_breakers: matches!(files, Files::Slots(..)).then(Arc::default),
        rate_gauges: Arc::default(),
        codec_rotation_batch_size: parts.worker_config.codec_rotation_batch_size,
        completion_triggers: parts.completion_triggers,
        completion_callbacks: parts.completion_callbacks,
        relay: relay::Relay::of_files(&files, handles, &parts.worker_config, market_pool),
        served_queues: served_without_market(&queues),
        worker_build: parts.worker_config.build_id.clone(),
        task_outcomes: Arc::new(
            autumn_harvest::worker_outlier::TaskOutcomeWindow::for_heartbeat(
                parts.worker_config.worker_heartbeat_interval,
            ),
        ),
    });
    let spread = ControlSpread::of(&files);
    let workers = WorkersBoot::of(
        &parts.worker_config,
        &registry,
        &path,
        front,
        &queues,
        control.as_ref(),
    );
    let inbox = control_inbox(state, control.as_ref(), &path, &registry.codecs, shared).await?;
    handles.keep_inbox(inbox.as_ref());
    // Slot mode gives its relay the inbox when its fleet starts. The market
    // of a single file wakes at each commit of the inbox from the boot.
    if let (Files::Single, Some(relay), Some(inbox)) = (&files, &registry.relay, &inbox) {
        relay.set_inbox(Arc::clone(inbox));
    }
    // A front opens no control runtime: it drives no file.
    let runtime = if front {
        None
    } else if shared {
        Some(ControlOpen::Shared)
    } else {
        Some(open_control(path.clone(), Arc::clone(&registry), spread.clone()).await?)
    };
    let auth_store = install_control_stores(
        control_store_path(state, &path, shared)?,
        audit,
        slot,
        api_state,
    )
    .await?;
    if shared {
        state.insert_extension(SharedControl(Arc::clone(&handles.control)));
    }
    let boot = ControlBoot {
        state: state.clone(),
        slot: Arc::clone(slot),
        handles: handles.clone(),
        api_state: api_state.clone(),
        path: path.clone(),
        catalog: Arc::new(handle::Catalog::of(&registry)),
        registry: Arc::clone(&registry),
        tick,
        outbox: runtime_config.outbox,
        audit_export: parts.audit_export,
        auth_store,
        spread,
        inbox: inbox.clone(),
        shared,
    };
    let handoff = boot.begin(runtime).await?;

    let boot = FilesBoot {
        registry,
        tick,
        inbox,
        front,
        handoff,
        control: path,
    };
    if let Some(spread) = boot.start(state, slot, files, tenant_replica).await? {
        let _ = handles.fleet.set(spread);
    }
    let metrics = Arc::clone(&workers.registry.metrics);
    serve_ramp_guard(
        slot,
        handles,
        api_state,
        parts.ramp_guard,
        Arc::clone(&metrics),
    );
    // A front drives no file, so no start of this process can shed. The
    // owner of each slot samples and sheds its starts.
    if !front {
        serve_load_shed(slot, handles, api_state, &workers.registry, metrics);
    }
    workers.start(state, slot, handles, api_state).await
}

/// Refuse a shared control file without the parts that it needs: slot
/// mode, `[database.fleet.ownership]`, a replica of the slot files and a
/// worker process.
///
/// # Errors
///
/// Returns the refusal, which stops the boot.
fn check_shared_control(
    state: &AppState,
    files: &Files,
    replicated: bool,
    front: bool,
) -> autumn_web::AutumnResult<()> {
    let owned = state
        .config()
        .database
        .fleet
        .is_some_and(|fleet| fleet.ownership.is_some());
    shared_control_gap(matches!(files, Files::Slots(..)), owned, replicated, front).map_or(
        Ok(()),
        |what| {
            Err(AutumnError::service_unavailable_msg(format!(
                "harvest.sqlite.shared_control needs {what}"
            )))
        },
    )
}

/// Refuse the boot of a host that can never hold the control slot while
/// its own control file holds a run that is not terminal.
///
/// Such a host never drives the shared control file. It never drives its
/// own control file either, so each run there would stop for good. The
/// error names the file and the runs. Finish or cancel the runs with
/// `shared_control` off, then turn it on.
///
/// A host that claims the control slot can drive its own file, so the
/// check passes it.
///
/// # Errors
///
/// Returns a `503` that names the file, or the error of the read.
async fn check_standby_control_file(
    state: &AppState,
    files: &Files,
    path: &Path,
) -> autumn_web::AutumnResult<()> {
    let Some(slot) = control_routing_slot(files) else {
        return Ok(());
    };
    let claims = state
        .config()
        .database
        .fleet
        .as_ref()
        .and_then(|fleet| fleet.ownership.as_ref())
        .map(autumn_web::config::FleetOwnershipConfig::ranges);
    // The fleet checks its own ownership config and reports it.
    let Some(Ok(claims)) = claims else {
        return Ok(());
    };
    if claims
        .iter()
        .any(|(start, end)| (*start..=*end).contains(&slot))
    {
        return Ok(());
    }
    let file = path.to_path_buf();
    let open = tokio::task::spawn_blocking(move || live_runs_of(&file))
        .await
        .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))?
        .map_err(|error| {
            AutumnError::service_unavailable_msg(format!(
                "cannot read the control file {}: {error}",
                path.display()
            ))
        })?;
    standby_refusal(path, &open).map_or(Ok(()), |message| {
        Err(AutumnError::service_unavailable_msg(message))
    })
}

/// The routing slot of the control slot of `files`, or `None` outside
/// slot mode.
fn control_routing_slot(files: &Files) -> Option<u16> {
    match files {
        Files::Slots(_, fleet::Placement::Slot { slots, .. }) => slots
            .first()
            .and_then(|first| slots::key_of(slots, *first))
            .map(|key| key.routing_slot()),
        _ => None,
    }
}

/// The open runs of the control file at `path`, by workflow type.
///
/// A missing file has none. A file with a fleet epoch was once the shared
/// control file. Its runs went to the replica, and the next owner drives
/// them. So such a file has no run of its own either. An unfenced open
/// after the last fenced open cancels that rule: those writes are in no
/// replica.
fn live_runs_of(
    path: &Path,
) -> Result<Vec<autumn_harvest_sqlite::OpenRunCount>, autumn_harvest_sqlite::SqliteError> {
    use autumn_harvest_sqlite::fleet_epoch;
    if !path.exists() || (fleet_epoch::read(path)? > 0 && !fleet_epoch::opened_unfenced(path)?) {
        return Ok(Vec::new());
    }
    autumn_harvest_sqlite::SqliteReader::open(path)?.open_runs_by_workflow(None, 3)
}

/// The refusal of a standby host whose control file at `path` holds the
/// open runs `open`, or `None` when it holds none.
fn standby_refusal(path: &Path, open: &[autumn_harvest_sqlite::OpenRunCount]) -> Option<String> {
    let total: i64 = open.iter().map(|row| row.count).sum();
    if total == 0 {
        return None;
    }
    let sample: Vec<&str> = open
        .iter()
        .flat_map(|row| row.sample_exec_ids.iter().map(String::as_str))
        .take(3)
        .collect();
    let (noun, verb) = if total == 1 {
        ("run", "is")
    } else {
        ("runs", "are")
    };
    Some(format!(
        "harvest.sqlite.shared_control: this host cannot hold the control slot, and its control \
         file {} holds {total} {noun} that {verb} not terminal (for example {}). This host never \
         drives that file, so those runs would stop. Finish or cancel them with shared_control \
         off, then turn it on",
        path.display(),
        sample.join(", ")
    ))
}

/// Whether the Harvest files get a replica: from the plugin builder
/// (`explicit`) or from the `[replication]` section of the app.
fn has_replica(
    explicit: bool,
    replication: Option<&autumn_web::config::ReplicationConfig>,
) -> bool {
    explicit || replication.is_some_and(|section| section.enabled)
}

/// The first part that a shared control file needs and does not have.
///
/// A front does not forward to the host of the control slot yet. It would
/// serve its own stale copy, so the boot refuses it.
#[allow(
    clippy::fn_params_excessive_bools,
    reason = "each flag is one boot fact, in the order of the checks"
)]
const fn shared_control_gap(
    slots: bool,
    owned: bool,
    replicated: bool,
    front: bool,
) -> Option<&'static str> {
    if !slots {
        Some("slot mode: set harvest.sqlite.slots.shard_count")
    } else if !owned {
        Some("[database.fleet.ownership]")
    } else if !replicated {
        Some("a replica of the slot files: configure [replication]")
    } else if front {
        Some("a worker process: a front with harvest.worker_enabled = false cannot share it")
    } else {
        None
    }
}

/// Spawn the load shed sampler into `slot`, when the registry has a
/// shedder.
fn serve_load_shed(
    slot: &Mutex<Slot>,
    handles: &Handles,
    api_state: &HarvestApiState,
    registry: &Registry,
    metrics: Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
) {
    let Some(shedder) = registry.load_shedder.clone() else {
        return;
    };
    // As on Postgres, an empty rate bucket does not hide a task of an
    // activity with a circuit breaker.
    let breakers = registry
        .activities
        .iter()
        .filter(|activity| activity.circuit_breaker.is_some())
        .map(|activity| activity.name.to_owned())
        .collect();
    let sampler = load_shed::spawn(api_state_of(handles, api_state), shedder, breakers, metrics);
    slot.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .load_shed = sampler;
}

/// The route state of `handles`, for a background loop of the plugin.
fn api_state_of(handles: &Handles, api_state: &HarvestApiState) -> api::ApiState {
    api::ApiState {
        handle: Arc::clone(&handles.control),
        fleet: Arc::clone(&handles.fleet),
        workers: Arc::clone(&handles.workers),
        inbox: Arc::clone(&handles.inbox),
        gates: Arc::clone(&handles.gates),
        serving_breakers: Arc::clone(&handles.serving_breakers),
        flags: api_state.clone(),
    }
}

/// Spawn the build ramp guard into `slot`, when `config` turns it on.
fn serve_ramp_guard(
    slot: &Mutex<Slot>,
    handles: &Handles,
    api_state: &HarvestApiState,
    config: autumn_harvest::ramp_guard::RampGuardConfig,
    metrics: Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
) {
    let guard = ramp_guard::spawn(api_state_of(handles, api_state), config, metrics);
    slot.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .ramp_guard = guard;
}

/// What the boot of the worker registry needs.
struct WorkersBoot {
    worker_config: autumn_harvest::builder::WorkerConfig,
    registry: Arc<Registry>,
    control_path: PathBuf,
    /// A front runs no task, so it writes no worker row.
    front: bool,
    /// The queues that the code declares. The boot warns about each one
    /// that no live worker serves.
    declared_queues: Vec<String>,
    /// The control database of the market and the inbox. The worker
    /// registry lives there too, so a market sweep sees the heartbeat of
    /// each process. With none, the registry of this process is private.
    control: Option<ControlPool>,
}

impl WorkersBoot {
    fn of(
        worker_config: &autumn_harvest::builder::WorkerConfig,
        registry: &Arc<Registry>,
        control_path: &Path,
        front: bool,
        queues: &crate::worker_queues::WorkerQueues,
        control: Option<&ControlPool>,
    ) -> Self {
        Self {
            worker_config: worker_config.clone(),
            registry: Arc::clone(registry),
            control_path: control_path.to_owned(),
            front,
            declared_queues: queues.declared().to_vec(),
            control: control.cloned(),
        }
    }

    /// Open the registry and start the heartbeat of this process.
    ///
    /// The stale window is twice the heartbeat interval, as on Postgres. A
    /// drain with no deadline gets the worker shutdown timeout.
    async fn start(
        self,
        state: &AppState,
        slot: &Mutex<Slot>,
        handles: &Handles,
        api_state: &HarvestApiState,
    ) -> autumn_web::AutumnResult<()> {
        let config = &self.worker_config;
        let interval = config.worker_heartbeat_interval;
        api_state.set_worker_stale_threshold(interval.saturating_mul(2));
        api_state.set_worker_shutdown_timeout(config.shutdown_timeout);
        let registry = self.open_registry(state, handles).await?;
        let registry = Arc::new(registry);
        let _ = handles.workers.set(Arc::clone(&registry));
        state.insert_extension(live_workers::RegistryLiveWorkers::new(
            registry.registry().clone(),
            autumn_harvest::shard_rules::worker_stale_secs(interval),
        ));
        if self.front {
            return Ok(());
        }
        self.warn_unserved(&registry, interval.saturating_mul(2))
            .await;
        let host = autumn_harvest::workers::local_hostname();
        let owner = handles
            .fleet
            .get()
            .and_then(|fleet| fleet.database_fleet().ownership())
            .map_or_else(|| host.clone(), |ownership| ownership.owner().to_string());
        let concurrency = config
            .max_concurrent_workflows
            .saturating_add(config.max_concurrent_activities);
        let template = registry::Beat {
            worker_id: self.registry.worker_id.clone(),
            started_at: jiff::Timestamp::now().as_millisecond(),
            now: 0,
            queues: serde_json::json!(row_queues(
                &config.queues,
                registry.own(),
                &self.registry.activities
            ))
            .to_string(),
            shard_assignments: "[]".to_owned(),
            max_concurrency: i32::try_from(concurrency).unwrap_or(i32::MAX),
            in_flight_count: 0,
            host,
            version: Some(env!("CARGO_PKG_VERSION").to_owned()),
            build_id: config.build_id.clone(),
            deployment_name: config.deployment_name.clone(),
            labels: serde_json::json!(self.registry.worker_labels).to_string(),
            max_concurrent_sessions: config.max_concurrent_sessions,
            in_use_sessions: 0,
            owner,
            pid: i64::from(std::process::id()),
            driven_files: "[]".to_owned(),
            scheduler: self.registry.scheduler_enabled,
            handlers: serde_json::to_string(&market::claim_state::Handlers {
                activities: self
                    .registry
                    .activities
                    .iter()
                    .map(|info| info.name.to_owned())
                    .collect(),
                workflows: self
                    .registry
                    .workflows
                    .iter()
                    .map(|info| info.name.to_owned())
                    .collect(),
            })
            .ok(),
            // A driver with no task market and no queue list claims each
            // queue of its files. Its row names only the known queues.
            every_queue: registry.own().is_none(),
            task_stats: None,
        };
        let heartbeat = workers::Heartbeat {
            workers: Arc::clone(&registry),
            state: api::ApiState {
                handle: Arc::clone(&handles.control),
                fleet: Arc::clone(&handles.fleet),
                workers: Arc::clone(&handles.workers),
                inbox: Arc::clone(&handles.inbox),
                gates: Arc::clone(&handles.gates),
                serving_breakers: Arc::clone(&handles.serving_breakers),
                flags: api_state.clone(),
            },
            template,
            interval,
            shutdown_timeout: config.shutdown_timeout,
            market: self
                .registry
                .relay
                .as_ref()
                .and_then(|relay| relay.market())
                .cloned(),
            task_outcomes: Arc::clone(&self.registry.task_outcomes),
            metrics: Arc::clone(&self.registry.metrics),
        };
        // The window enters its cohort before the market serves a task.
        heartbeat.seed_cohort();
        self.serve_market(&registry, slot, handles);
        let stop = CancellationToken::new();
        let task = tokio::spawn(heartbeat.run(stop.clone()));
        slot.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .heartbeat = Some((stop, task));
        Ok(())
    }
}

impl WorkersBoot {
    /// Open the worker registry on the control database, with the queues
    /// that this process serves.
    async fn open_registry(
        &self,
        state: &AppState,
        handles: &Handles,
    ) -> autumn_web::AutumnResult<workers::Workers> {
        // The worker routes check the lease of each slot and tenant file,
        // so each fleet app reads the slot owner store.
        let owners = if handles.fleet.get().is_some() {
            autumn_web::fleet::ownership_store(state)
        } else {
            None
        };
        let registry = workers::Workers::open(
            self.control.clone(),
            self.control_path.clone(),
            &self.registry.activities,
            owners,
            self.registry.worker_id.clone(),
        )
        .await
        .map_err(|error| {
            autumn_web::AutumnError::internal_server_error_msg(format!(
                "the Harvest SQLite worker registry did not open: {error}"
            ))
        })?
        .with_declared(self.declared_queues.clone());
        // A driver serves the queues of its task market, or else the queues
        // that its config names. With neither, it serves each queue.
        Ok(if self.front {
            registry
        } else {
            registry.with_own(self.registry.driver_queues())
        })
    }
}

impl WorkersBoot {
    /// Warn once when no live worker serves a declared queue.
    ///
    /// The boot goes on, as on Postgres. A run of such a queue waits until
    /// a process that serves it starts.
    async fn warn_unserved(&self, workers: &workers::Workers, threshold: Duration) {
        let unserved = match workers
            .unserved_queues(&self.declared_queues, &self.worker_config.queues, threshold)
            .await
        {
            Ok(unserved) => unserved,
            Err(error) => {
                tracing::warn!(%error, "harvest-sqlite cannot read the worker registry");
                return;
            }
        };
        if !unserved.is_empty() {
            tracing::warn!(
                unserved = ?unserved,
                "no live Harvest SQLite worker serves these declared queues; their runs wait \
                 until a process that serves them starts"
            );
        }
    }

    /// Start the claims and the sweep of the task market, if the fleet has
    /// one. `workers` judges each claimant.
    fn serve_market(&self, workers: &Arc<workers::Workers>, slot: &Mutex<Slot>, handles: &Handles) {
        let relay = self.registry.relay.as_ref();
        let Some(market) = relay.and_then(|relay| relay.market()) else {
            return;
        };
        let breakers = self.serving_breakers();
        let _ = handles.serving_breakers.set(Arc::clone(&breakers));
        let serving = market::Serving {
            market: Arc::clone(market),
            workers: Arc::clone(workers),
            handlers: self
                .registry
                .activities
                .iter()
                .map(|info| (info.name.to_owned(), info.handler))
                .collect(),
            state: Arc::clone(&self.registry.state),
            codecs: self.registry.codecs.clone(),
            worker_id: self.registry.worker_id.clone(),
            fleet: Arc::clone(&handles.fleet),
            decider: Mutex::new(self.decider(handles.fleet.get())),
            labels: self.registry.worker_labels.clone(),
            cost_hold: self.registry.cost_hold.clone(),
            breakers,
            metrics: Arc::clone(&self.registry.metrics),
            worker_build: self.registry.worker_build.clone(),
            task_outcomes: Arc::clone(&self.registry.task_outcomes),
            write_ledger: self.registry.write_ledger.clone(),
            result_caps: self
                .registry
                .activities
                .iter()
                .filter_map(|info| Some((info.name.to_owned(), info.max_result_bytes?)))
                .collect(),
        };
        let stop = CancellationToken::new();
        let task = tokio::spawn(serving.run(stop.clone()));
        slot.lock().unwrap_or_else(PoisonError::into_inner).market = Some((stop, task));
    }

    /// The circuit breakers of the serving loops of this process.
    ///
    /// In slot mode, they are the one registry of the process, which each
    /// driver of the process shares. So a trip on a remote call holds the
    /// activity inline too. Else the serving loops keep their own registry.
    /// Each holds the breaker policy of each activity that is not local.
    fn serving_breakers(&self) -> Arc<autumn_harvest::circuit_breaker::CircuitBreakerRegistry> {
        let fresh = || {
            let policies = self
                .registry
                .activities
                .iter()
                .filter(|info| !info.is_local)
                .filter_map(|info| Some((info.name.to_owned(), info.circuit_breaker?)))
                .collect();
            Arc::new(autumn_harvest::circuit_breaker::CircuitBreakerRegistry::new(policies))
        };
        self.registry
            .circuit_breakers
            .as_ref()
            .map_or_else(fresh, |shared| Arc::clone(shared.get_or_init(fresh)))
    }

    /// The runtime that decides the claimed decisions of this process.
    /// `None` claims no decision: a decider that does not open logs why.
    ///
    /// In slot mode it takes the router and the occupancy probe of `fleet`,
    /// as each slot driver does. So a child of a remote cycle gets its slot.
    fn decider(
        &self,
        fleet: Option<&HarvestFleet>,
    ) -> Option<autumn_harvest_sqlite::SqliteRuntime> {
        match Driver::decider(&self.registry) {
            Ok(mut runtime) => {
                if let Some(fleet) = fleet {
                    fleet.place_decider(&mut runtime);
                }
                Some(runtime)
            }
            Err(error) => {
                tracing::warn!(%error, "harvest-sqlite cannot open its decision runtime");
                None
            }
        }
    }
}

/// What the boot of the tenant or slot files needs.
struct FilesBoot {
    registry: Arc<Registry>,
    tick: Duration,
    inbox: Option<Arc<inbox::Inbox>>,
    /// Whether this process is a front: it drives no file.
    front: bool,
    /// The wait for the schedule handoff, on a standby in slot mode.
    handoff: Option<HandoffGate>,
    /// The control Harvest file. Each slot file and each tenant file copies
    /// its route completion triggers at the open.
    control: PathBuf,
}

impl FilesBoot {
    /// Start the fleet of `files`, or a front fleet. `None` for one file.
    async fn start(
        self,
        state: &AppState,
        slot: &Mutex<Slot>,
        files: Files,
        tenant_replica: Option<TenantReplica>,
    ) -> autumn_web::AutumnResult<Option<HarvestFleet>> {
        let Self {
            registry,
            tick,
            inbox,
            front,
            handoff,
            control,
        } = self;
        Ok(Some(match files {
            Files::Single => return Ok(None),
            Files::Tenant(fleet) if front => front_fleet(state, fleet, registry, tick, inbox, None),
            Files::Slots(fleet, placement) if front => {
                front_fleet(state, fleet, registry, tick, inbox, Some(placement))
            }
            Files::Tenant(fleet) => {
                let files = (fleet, control);
                start_tenants(state, slot, files, registry, tick, tenant_replica, inbox).await?
            }
            Files::Slots(fleet, placement) => {
                if let Some(handoff) = handoff {
                    handoff.wait().await?;
                }
                let files = (fleet, placement, control);
                start_slots(state, slot, files, registry, tick, inbox, tenant_replica).await?
            }
        }))
    }
}

/// What a boot asks for: one file, a file per tenant or a file per slot.
struct FileChoice {
    per_tenant: bool,
    /// `HarvestPlugin::sqlite_tenant_replica` is set.
    replica_set: bool,
    slots: Option<slots::SlotSetup>,
}

impl FileChoice {
    /// The choice of a boot: a file per tenant when `per_tenant` holds, and
    /// a file per slot when `slots` holds.
    const fn of(per_tenant: bool, replica_set: bool, slots: Option<slots::SlotSetup>) -> Self {
        Self {
            per_tenant,
            replica_set,
            slots,
        }
    }
}

/// The Harvest files of a boot, beside the control file.
enum Files {
    /// The control file only.
    Single,
    /// One file for each database of the app fleet.
    Tenant(autumn_web::db::fleet::DatabaseFleet),
    /// One file for each slot of the named slot fleet.
    Slots(autumn_web::db::fleet::DatabaseFleet, fleet::Placement),
}

impl Files {
    /// The fleet of the files, if the boot has one.
    const fn fleet(&self) -> Option<&autumn_web::db::fleet::DatabaseFleet> {
        match self {
            Self::Single => None,
            Self::Tenant(fleet) | Self::Slots(fleet, _) => Some(fleet),
        }
    }

    /// The code schedules that leave the control file in slot mode, else
    /// `None`. See [`slot_schedules`].
    fn carried(&self) -> Option<Arc<slot_schedules::CarriedSchedules>> {
        match self {
            Self::Slots(_, fleet::Placement::Slot { carried, .. }) => Some(Arc::clone(carried)),
            _ => None,
        }
    }

    /// The probe over the slot files in slot mode, else `None`.
    ///
    /// The control file holds schedule fires and the starts of app code.
    /// A cross-type continue-as-new there reads every slot file with it.
    fn occupancy(&self) -> Option<Arc<dyn autumn_harvest_sqlite::FleetOccupancy>> {
        match self {
            Self::Slots(_, fleet::Placement::Slot { occupancy, .. }) => {
                Some(Arc::clone(occupancy) as _)
            }
            _ => None,
        }
    }
}

/// Check `choice` and the layout row, then build the fleet of the files.
///
/// A slot fleet is marked as expected in `slot_cell`. The outbox and the
/// connectors start before the slot fleet. Each of their starts then waits
/// for the fleet, so none lands on the control file.
///
/// # Errors
///
/// Returns the refusal of slot mode beside `sqlite_per_tenant`, or of a
/// layout change. Also returns the refusal of a tenant mode with no app
/// fleet, or of a bad slot count.
async fn choose_files(
    state: &AppState,
    choice: FileChoice,
    slot_cell: &SlotCell,
) -> autumn_web::AutumnResult<Files> {
    let shard_count = choice.slots.as_ref().map(|setup| setup.shard_count);
    if let Some(message) = slots_refusal(choice.per_tenant, shard_count) {
        return Err(AutumnError::service_unavailable_msg(message));
    }
    // Build the files before the layout check. The check records the layout
    // of a first boot. A setup that the build then refuses would leave a
    // layout row that blocks the fixed setup.
    let files = if let Some(setup) = &choice.slots {
        let ownership = state
            .config()
            .database
            .fleet
            .as_ref()
            .is_some_and(|config| config.ownership.is_some());
        let (fleet, placement) =
            slots::build_fleet(setup, ownership).map_err(AutumnError::service_unavailable_msg)?;
        Files::Slots(fleet, placement)
    } else {
        tenant_fleet(state, choice.per_tenant, choice.replica_set)
            .map_err(AutumnError::service_unavailable_msg)?
            .map_or(Files::Single, Files::Tenant)
    };
    check_layout(state, choice.per_tenant, choice.slots.as_ref()).await?;
    if matches!(files, Files::Slots(..)) {
        slot_cell.expect();
    }
    Ok(files)
}

/// Check the layout of this boot against the row of the control database,
/// before any Harvest file opens. See [`layout`].
///
/// An app with no control database has no row, so it checks nothing. Slot
/// mode needs one: its wake rows and its layout row live there.
///
/// # Errors
///
/// Returns the refusal of a mode change or of a narrowed shard count.
async fn check_layout(
    state: &AppState,
    per_tenant: bool,
    slots: Option<&slots::SlotSetup>,
) -> autumn_web::AutumnResult<()> {
    let wanted = match (per_tenant, slots) {
        (_, Some(setup)) => layout::Layout::Slot(setup.shard_count),
        (true, None) => layout::Layout::Tenant,
        (false, None) => layout::Layout::Single,
    };
    let Some(pool) = state.pool() else {
        if slots.is_some() {
            return Err(AutumnError::service_unavailable_msg(
                "harvest.sqlite.slots needs a control database: configure database.url",
            ));
        }
        return Ok(());
    };
    layout::check_layout(pool, wanted)
        .await
        .map_err(AutumnError::service_unavailable_msg)
}

/// Start the slot Harvests and the sweep that wakes a closed slot. Keep them
/// in `slot` for the shutdown hook.
///
/// The slot fleet joins the slot ownership of the app first, so a slot of
/// another host never opens here. Its replication goes in before that, so
/// each slot file opens with its shipper. See [`slot_replicas`].
///
/// # Errors
///
/// Returns the refusal of the ownership join or of the replication, or the
/// error of the wake table DDL.
async fn start_slots(
    state: &AppState,
    slot: &Mutex<Slot>,
    (fleet, placement, control): (
        autumn_web::db::fleet::DatabaseFleet,
        fleet::Placement,
        PathBuf,
    ),
    registry: Arc<Registry>,
    tick: Duration,
    inbox: Option<Arc<inbox::Inbox>>,
    replica: Option<TenantReplica>,
) -> autumn_web::AutumnResult<HarvestFleet> {
    let replicas = slot_replicas(state, &fleet, replica)
        .await
        .map_err(AutumnError::service_unavailable_msg)?;
    let loops = slots::SlotLoops::start(state, &fleet)
        .await
        .map_err(AutumnError::service_unavailable_msg)?;
    // The loops go into the slot first, so a later error still stops them.
    slot.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .fleet_loops = Some(loops);
    let wakes = tenant_wakes(state, &fleet).await?;
    // `check_layout` refused slot mode with no control database.
    let inbox = inbox.ok_or_else(|| {
        AutumnError::service_unavailable_msg(
            "harvest.sqlite.slots needs a control database: configure database.url",
        )
    })?;
    if let Some(warning) =
        fleet::ownership_warning(fleet.ownership().is_some(), replicas.is_some(), true)
    {
        tracing::warn!(root = %fleet.root().display(), "{warning}");
    }
    if let Some(relay) = &registry.relay {
        relay.set_inbox(Arc::clone(&inbox));
    }
    let harvest = HarvestFleet::new(fleet, registry, tick, replicas, wakes.clone(), placement);
    harvest.set_control_file(control);
    harvest.set_inbox(Arc::clone(&inbox));
    harvest.reach_default_slot_schedules();
    harvest.install().await;
    harvest
        .open_schedule_slots()
        .await
        .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))?;
    state.insert_extension(harvest.clone());
    tracing::info!("harvest runs one SQLite file per slot of the harvest fleet");
    let wake_sweep = wakes.map(|wakes| {
        let stop = CancellationToken::new();
        let task = wake::WakeSweep::new(harvest.clone(), wakes).spawn(tick, stop.clone());
        (stop, task)
    });
    let inbox_sweep = {
        let stop = CancellationToken::new();
        let task = inbox::InboxSweep::new(harvest.clone(), inbox).spawn(tick, stop.clone());
        (stop, task)
    };
    let mut slot = slot.lock().unwrap_or_else(PoisonError::into_inner);
    slot.fleet = Some(harvest.clone());
    slot.wake_sweep = wake_sweep;
    slot.inbox_sweep = Some(inbox_sweep);
    drop(slot);
    Ok(harvest)
}

/// The shippers of the slot Harvest files, or `None` when nothing ships.
///
/// The slot fleet ships its own files too, under the replica base of the
/// fleet `harvest`. A request open then restores a missing slot file, and
/// the Harvest file beside it follows. `[database.fleet] restore_missing`
/// turns that restore on, as it does for the app fleet.
///
/// App code cannot reach the slot fleet. So with
/// `HarvestPlugin::sqlite_tenant_replica`, the plugin installs the fleet
/// replication itself. Else `[replication]` gives it, as for the app fleet.
///
/// # Errors
///
/// Returns the refusal of the fleet replication, or the error of a
/// replication thread start.
async fn slot_replicas(
    state: &AppState,
    fleet: &autumn_web::db::fleet::DatabaseFleet,
    explicit: Option<TenantReplica>,
) -> Result<Option<Arc<replica::Replicas>>, String> {
    let name = fleet
        .name()
        .cloned()
        .ok_or("the slot fleet has no name, so its replica has no base")?;
    let app = state.config().database.fleet;
    let replica = if let Some(explicit) = explicit {
        let replica = explicit.for_fleet(&name);
        let restore_missing = app.as_ref().is_some_and(|config| config.restore_missing);
        let mut replication =
            replica.fleet_replication(restore_missing, autumn_web::db::DbState::clock(state));
        if let Some(control) = state.pool() {
            replication = replication.with_tombstones(Arc::new(
                autumn_web::db::fleet_tombstones::FleetTombstones::new(
                    control.clone(),
                    autumn_web::db::DbState::clock(state),
                )
                .for_fleet(Some(name.clone())),
            ));
        }
        let replication = Arc::new(replication);
        fleet
            .install_replication(Arc::clone(&replication))
            .map_err(|_| "the slot fleet already replicates".to_owned())?;
        replication
            .spawn_loop()
            .map_err(|error| format!("cannot start the slot fleet replication thread: {error}"))?;
        replica
    } else {
        let config = slots::replication_config(fleet, app.as_ref())?;
        match autumn_web::fleet::install_replication(state, fleet, &config) {
            Ok(autumn_web::fleet::ReplicationInstall::Installed) => {}
            Ok(_) => return Ok(None),
            Err(error) => return Err(format!("cannot replicate the slot fleet: {error}")),
        }
        let Some(replica) = replica_from_config(state).await else {
            tracing::warn!(
                root = %fleet.root().display(),
                "the slot fleet replicates, but its Harvest files do not ship: no \
                 [replication] destination reaches the plugin"
            );
            return Ok(None);
        };
        replica.for_fleet(&name)
    };
    let replicas = Arc::new(replica::Replicas::new(
        replica.clone(),
        autumn_web::db::DbState::clock(state),
        fleet.clone(),
    ));
    replicas
        .spawn_loop()
        .map_err(|error| format!("cannot start the slot Harvest replication thread: {error}"))?;
    tracing::info!(root = %replica.root(), "slot Harvest files ship with their slot files");
    Ok(Some(replicas))
}

/// The inbox on the control database, or `None` with no control database.
///
/// Slot mode relays its external requests through it, and a front process
/// sends its writes through it. The rows of the control file carry the key
/// of its volume, so a host drains only the rows of its own control file. A DONE row stays for `rpo_secs +
/// lease_secs`, so the first open of a takeover can re-apply it. The
/// defaults of the app config fill a missing section. Each payload field of
/// a row is sealed under `codecs`, as a row of the task market is.
///
/// # Errors
///
/// Returns the error of the inbox table DDL.
async fn control_inbox(
    state: &AppState,
    pool: Option<&ControlPool>,
    control_file: &std::path::Path,
    codecs: &autumn_harvest::payload_codec::PayloadCodecs,
    shared: bool,
) -> autumn_web::AutumnResult<Option<Arc<inbox::Inbox>>> {
    let Some(pool) = pool else {
        return Ok(None);
    };
    let config = state.config();
    let rpo = config
        .replication
        .as_ref()
        .map_or(DEFAULT_RPO_SECS, |replication| replication.rpo_secs);
    let lease = config
        .database
        .fleet
        .as_ref()
        .and_then(|fleet| fleet.ownership.as_ref())
        .map_or(DEFAULT_LEASE_SECS, |ownership| ownership.lease_secs);
    let keep = Duration::from_secs(rpo.saturating_add(lease));
    let inbox = inbox::Inbox::open(pool.clone(), keep)
        .await
        .map_err(AutumnError::service_unavailable_msg)?
        .with_codecs(codecs.clone());
    // One shared control file has one key on every host. Only its driver
    // drains it, and each other host sends its writes there.
    if shared {
        return Ok(Some(Arc::new(
            inbox.for_control(front::CONTROL_KEY.to_owned()),
        )));
    }
    let key = control_file.to_path_buf();
    let key = tokio::task::spawn_blocking(move || front::control_key_of(&key))
        .await
        .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))?
        .map_err(AutumnError::service_unavailable_msg)?;
    Ok(Some(Arc::new(inbox.for_control(key))))
}

/// The fleet of a front process. It opens no file, runs no loop and
/// installs no lifecycle. Each file gets a front handle.
fn front_fleet(
    state: &AppState,
    fleet: autumn_web::db::fleet::DatabaseFleet,
    registry: Arc<Registry>,
    tick: Duration,
    inbox: Option<Arc<inbox::Inbox>>,
    placement: Option<fleet::Placement>,
) -> HarvestFleet {
    let placement = placement.unwrap_or(fleet::Placement::Tenant);
    let harvest = HarvestFleet::new(fleet, registry, tick, None, None, placement);
    harvest.set_front();
    if let Some(inbox) = inbox {
        harvest.set_inbox(inbox);
    }
    state.insert_extension(harvest.clone());
    tracing::info!("harvest serves its files as a front: their driver processes apply its writes");
    harvest
}

/// The `[replication] rpo_secs` of an app with no such section.
const DEFAULT_RPO_SECS: u64 = 10;

/// The `[database.fleet.ownership] lease_secs` of an app with no ownership.
const DEFAULT_LEASE_SECS: u64 = 30;

/// The book of tenant wake times on the control database.
///
/// `None` when the app has no control database. A closed tenant then runs
/// nothing until its next open, and the boot says so.
///
/// # Errors
///
/// Returns the error of the wake table DDL.
async fn tenant_wakes(
    state: &AppState,
    fleet: &autumn_web::db::fleet::DatabaseFleet,
) -> autumn_web::AutumnResult<Option<Arc<wake::WakeBook>>> {
    let Some(pool) = state.pool() else {
        tracing::warn!(
            "the app has no control database, so no sweep wakes a closed tenant: its timers \
             and schedules wait for its next open"
        );
        return Ok(None);
    };
    let book = wake::WakeBook::open(pool.clone(), Some(fleet.clone()))
        .await
        .map_err(AutumnError::service_unavailable_msg)?;
    Ok(Some(Arc::new(book)))
}

/// Start the per-tenant Harvests, the shippers of their files and the sweep
/// that wakes a closed tenant. Keep them in `slot` for the shutdown hook.
///
/// # Errors
///
/// Returns the error of the replication thread start or of the wake table
/// DDL.
async fn start_tenants(
    state: &AppState,
    slot: &Mutex<Slot>,
    (fleet, control): (autumn_web::db::fleet::DatabaseFleet, PathBuf),
    registry: Arc<Registry>,
    tick: Duration,
    tenant_replica: Option<TenantReplica>,
    inbox: Option<Arc<inbox::Inbox>>,
) -> autumn_web::AutumnResult<HarvestFleet> {
    // The wake table comes first. Its error then starts no replication loop.
    let wakes = tenant_wakes(state, &fleet).await?;
    let replicas = tenant_replicas(state, &fleet, tenant_replica)
        .await
        .map_err(AutumnError::service_unavailable_msg)?;
    // The ownership can start after the plugin, so the config counts too.
    let owned = fleet.ownership().is_some()
        || state
            .config()
            .database
            .fleet
            .as_ref()
            .is_some_and(|config| config.ownership.is_some());
    if let Some(warning) = fleet::ownership_warning(owned, replicas.is_some(), false) {
        tracing::warn!(root = %fleet.root().display(), "{warning}");
    }
    let tenants = HarvestFleet::new(
        fleet,
        registry,
        tick,
        replicas,
        wakes.clone(),
        fleet::Placement::Tenant,
    );
    tenants.set_control_file(control);
    // A front process sends its writes of a tenant file through the inbox.
    if let Some(inbox) = &inbox {
        tenants.set_inbox(Arc::clone(inbox));
    }
    tenants.install().await;
    state.insert_extension(tenants.clone());
    tracing::info!("harvest runs one SQLite file per open fleet tenant");
    let wake_sweep = wakes.map(|wakes| {
        let stop = CancellationToken::new();
        let task = wake::WakeSweep::new(tenants.clone(), wakes).spawn(tick, stop.clone());
        (stop, task)
    });
    let inbox_sweep = inbox.map(|inbox| {
        let stop = CancellationToken::new();
        let task = inbox::InboxSweep::new(tenants.clone(), inbox).spawn(tick, stop.clone());
        (stop, task)
    });
    let mut slot = slot.lock().unwrap_or_else(PoisonError::into_inner);
    slot.fleet = Some(tenants.clone());
    slot.wake_sweep = wake_sweep;
    slot.inbox_sweep = inbox_sweep;
    drop(slot);
    Ok(tenants)
}

/// The app's fleet when `sqlite_per_tenant` is on, else `None`.
///
/// # Errors
///
/// Returns a message when `sqlite_per_tenant` is on and the app has no
/// fleet.
fn tenant_fleet(
    state: &AppState,
    per_tenant: bool,
    replica_set: bool,
) -> Result<Option<autumn_web::db::fleet::DatabaseFleet>, String> {
    if per_tenant {
        return app_fleet(state).map(Some);
    }
    if replica_set {
        tracing::warn!(
            "HarvestPlugin::sqlite_tenant_replica has no effect without sqlite_per_tenant \
             or sqlite_slots"
        );
    }
    Ok(None)
}

/// What the control file takes from the slot files of slot mode.
#[derive(Clone)]
struct ControlSpread {
    /// The probe over the slot files. A cross-type continue-as-new on the
    /// control file reads it.
    occupancy: Option<Arc<dyn autumn_harvest_sqlite::FleetOccupancy>>,
    /// The code schedules that leave the control file. With `None`, the
    /// control file registers them.
    carried: Option<Arc<slot_schedules::CarriedSchedules>>,
}

impl ControlSpread {
    fn of(files: &Files) -> Self {
        Self {
            occupancy: files.occupancy(),
            carried: files.carried(),
        }
    }
}

/// The stores that the control file opens beside its runtime.
struct ControlStores {
    /// The token and audit store.
    auth: autumn_harvest_sqlite::SqliteAuthStore,
    /// The store of the sampling policy routes.
    sampling: autumn_harvest_agent::sampling::SqliteSamplingPolicyStore,
    /// The store of the stored DAG routes (issue #3269).
    #[cfg(feature = "stored-dags")]
    dags: autumn_harvest_sqlite::SqliteDagStore,
}

/// The answer of an open of the control file.
enum ControlOpen {
    /// This process drives the control file.
    Opened(Box<autumn_harvest_sqlite::SqliteRuntime>),
    /// A sibling process on this volume drives it (issue #2948).
    Sibling,
    /// The control file is shared between hosts. This process drives it
    /// only while its host holds the control slot.
    Shared,
}

/// Open the control file on a blocking thread, with its code schedules. In
/// slot mode the code schedules leave the control file instead.
///
/// A sibling process that drives the control file keeps it. The probe of
/// its lock never waits. This process then stands by. Its slot files wait
/// for the handoff of the sibling: see [`HandoffGate`].
async fn open_control(
    path: PathBuf,
    registry: Arc<Registry>,
    spread: ControlSpread,
) -> autumn_web::AutumnResult<ControlOpen> {
    tokio::task::spawn_blocking(move || {
        let sibling = || autumn_harvest_sqlite::held_by_another_process(&path).unwrap_or(false);
        if sibling() {
            return Ok(ControlOpen::Sibling);
        }
        let mut runtime = match Driver::open(&path, &registry) {
            Ok(runtime) => runtime,
            // The sibling took the lock after the probe.
            Err(_) if sibling() => return Ok(ControlOpen::Sibling),
            Err(error) => return Err(error),
        };
        // A former owner of the shared control file now writes runs that
        // no replica holds. The mark makes its standby boot check them.
        runtime
            .mark_unfenced_open()
            .map_err(|error| format!("cannot mark the control file {}: {error}", path.display()))?;
        set_up_control(&mut runtime, &path, &registry, &spread)?;
        Ok::<_, String>(ControlOpen::Opened(Box::new(runtime)))
    })
    .await
    .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))?
    .map_err(AutumnError::service_unavailable_msg)
}

/// Set up the control runtime that this process opened: the occupancy
/// probe, the gate store and the code schedules.
fn set_up_control(
    runtime: &mut autumn_harvest_sqlite::SqliteRuntime,
    path: &Path,
    registry: &Registry,
    spread: &ControlSpread,
) -> Result<(), String> {
    // The control file has no slot, so it still mints `UNENCODED` ids.
    // The router places a child of a control run on a slot file, as a
    // slot driver places one, and the relay starts it there.
    runtime.set_shard_router(
        spread
            .occupancy
            .as_ref()
            .map(|occupancy| occupancy.router().clone()),
    );
    runtime.set_fleet_occupancy(spread.occupancy.clone());
    // The gates of a fleet live on the control database. Each gate of
    // an older build moves there once, with its id.
    if let Some(store) = &registry.fleet_gates {
        runtime
            .move_gates_to(store)
            .map_err(|error| format!("cannot move the admission gates: {error}"))?;
        runtime.set_gate_store(Some(Arc::clone(store) as _));
    }
    if let Some(carried) = &spread.carried {
        boot_hook::reach(path, boot_hook::BootStep::ControlLocked);
        slot_schedules::sync_control_schedules(runtime, registry, carried)?;
        boot_hook::reach(path, boot_hook::BootStep::ControlHandedOff);
    } else {
        Driver::upsert_code_schedules(runtime, registry)?;
    }
    Ok(())
}

/// Open the shared control file on a blocking thread, when this host holds
/// the control slot. `None` while another host holds it.
///
/// The open restores the file from the replica first, when the replica
/// holds a newer epoch. The runtime opens behind the fence of the control
/// slot, so a host that lost the slot commits nothing more.
async fn open_shared_control(
    path: PathBuf,
    registry: Arc<Registry>,
    spread: ControlSpread,
    fleet: HarvestFleet,
) -> autumn_web::AutumnResult<
    Option<(
        autumn_harvest_sqlite::SqliteRuntime,
        Arc<fence::FleetWriteFence>,
    )>,
> {
    tokio::task::spawn_blocking(move || {
        let Some(fence) = fleet.take_control(&path)? else {
            return Ok(None);
        };
        let mut runtime = Driver::open_fenced(&path, &registry, true, Arc::clone(&fence) as _)
            .map_err(|error| error.to_string())?;
        set_up_control(&mut runtime, &path, &registry, &spread)?;
        Ok::<_, String>(Some((runtime, fence)))
    })
    .await
    .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))?
    .map_err(AutumnError::service_unavailable_msg)
}

/// The wait of a standby process for the handoff of the code schedules.
///
/// The sibling that drives the control file moves the code schedules off
/// it. The standby can see the lock of the sibling before the moves
/// commit. So its slot files open only after it loads the complete
/// handoff set. A read error does not end the wait. The takeover of the
/// control file also ends it, because the takeover moves the rows too.
///
/// The wait runs in the startup hook. The app runs its shutdown hooks only
/// after each startup hook ends. So the wait also ends on the shutdown
/// signal of the app, which fires during the startup hooks too.
struct HandoffGate {
    control: PathBuf,
    registry: Arc<Registry>,
    carried: Arc<slot_schedules::CarriedSchedules>,
    /// The stop of the standby loop. The shutdown hook fires it.
    stop: CancellationToken,
    /// The shutdown signal of the app.
    shutdown: CancellationToken,
}

impl HandoffGate {
    /// The first pause between two reads.
    const FIRST_PAUSE: Duration = Duration::from_millis(20);
    /// The longest pause between two reads.
    const MAX_PAUSE: Duration = Duration::from_secs(2);
    /// How often a long wait logs a warning.
    const WARN_EVERY: Duration = Duration::from_secs(30);

    /// Wait until the handoff of the control file is complete, and load it.
    ///
    /// # Errors
    ///
    /// Returns an error when the shutdown of the app or the stop of the
    /// standby loop comes first. The slot files then do not open.
    async fn wait(self) -> autumn_web::AutumnResult<()> {
        let mut pause = Self::FIRST_PAUSE;
        let mut warned = tokio::time::Instant::now();
        loop {
            let (control, registry, carried) = (
                self.control.clone(),
                Arc::clone(&self.registry),
                Arc::clone(&self.carried),
            );
            let read = tokio::task::spawn_blocking(move || {
                let read = slot_schedules::load_when_complete(&carried, &control, &registry);
                boot_hook::reach(&control, boot_hook::BootStep::StandbyRead);
                read
            })
            .await
            .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))?;
            let waiting = match read {
                Ok(true) => return Ok(()),
                Ok(false) => "the sibling process has not moved the code schedules yet".to_owned(),
                Err(error) => error,
            };
            if warned.elapsed() >= Self::WARN_EVERY {
                warned = tokio::time::Instant::now();
                tracing::warn!(
                    reason = %waiting,
                    "the slot files of the standby wait for the schedule handoff of the control file"
                );
            }
            tokio::select! {
                () = self.stop.cancelled() => return Err(Self::shut_down()),
                () = self.shutdown.cancelled() => return Err(Self::shut_down()),
                () = tokio::time::sleep(pause) => {}
            }
            pause = (pause * 2).min(Self::MAX_PAUSE);
        }
    }

    /// The error of a wait that a shutdown ends.
    fn shut_down() -> AutumnError {
        AutumnError::service_unavailable_msg(
            "the shutdown came before the schedule handoff of the control file",
        )
    }
}

/// Open the token and audit store and the sampling policy store of the
/// control file, on a blocking thread.
///
/// Tokens and audit rows live in the Harvest file (issue #2469). So does
/// the sampling policy of each agent kind. A driving process opens them
/// before the driver starts, so their schema steps never meet a driver
/// write. A standby process opens them too, so it checks a token.
async fn open_control_stores(
    path: PathBuf,
    audit: AuditStore,
) -> autumn_web::AutumnResult<ControlStores> {
    tokio::task::spawn_blocking(move || {
        // The export gates go first: the retention purges on open.
        let auth_store = autumn_harvest_sqlite::SqliteAuthStore::open(&path)
            .map(|store| {
                store
                    .with_audit_export_configured(audit.guard.export_configured)
                    .with_protect_unexported_audit(audit.guard.protect_unexported)
            })
            .and_then(|store| store.with_audit_retention_days(audit.retention_days))
            .map_err(|error| {
                format!(
                    "cannot open the token and audit store on {}: {error}",
                    path.display()
                )
            })?;
        let sampling = autumn_harvest_agent::sampling::SqliteSamplingPolicyStore::open(&path)
            .map_err(|error| {
                format!(
                    "cannot open the sampling policy store on {}: {error}",
                    path.display()
                )
            })?;
        #[cfg(feature = "stored-dags")]
        let dags = autumn_harvest_sqlite::SqliteDagStore::open(&path).map_err(|error| {
            format!(
                "cannot open the stored DAG store on {}: {error}",
                path.display()
            )
        })?;
        Ok::<_, String>(ControlStores {
            auth: auth_store,
            sampling,
            #[cfg(feature = "stored-dags")]
            dags,
        })
    })
    .await
    .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))?
    .map_err(AutumnError::service_unavailable_msg)
}

/// What the control Harvest of this process needs to run: at the boot, or
/// at a takeover from a sibling process that died (issue #2948).
#[derive(Clone)]
struct ControlBoot {
    state: AppState,
    slot: Arc<Mutex<Slot>>,
    handles: Handles,
    api_state: HarvestApiState,
    path: PathBuf,
    registry: Arc<Registry>,
    catalog: Arc<handle::Catalog>,
    tick: Duration,
    outbox: crate::config::HarvestOutboxConfig,
    audit_export: Option<Arc<autumn_harvest::audit_export::AuditExportRuntimeConfig>>,
    /// The token and audit store, which the boot installed.
    auth_store: Arc<autumn_harvest_sqlite::SqliteAuthStore>,
    spread: ControlSpread,
    /// The inbox of the control database. The driver of the control file
    /// applies its rows. A front sends its writes there.
    inbox: Option<Arc<inbox::Inbox>>,
    /// Whether the hosts share one control file
    /// (`harvest.sqlite.shared_control`).
    shared: bool,
}

impl ControlBoot {
    /// Drive the control file of `runtime`, stand by beside its driver, or
    /// serve it as a front when `runtime` is `None`.
    ///
    /// A standby in slot mode returns the wait of its slot files for the
    /// schedule handoff of the sibling.
    ///
    /// # Errors
    ///
    /// Returns the error of the driver start, or of a front with no
    /// control database.
    async fn begin(
        &self,
        runtime: Option<ControlOpen>,
    ) -> autumn_web::AutumnResult<Option<HandoffGate>> {
        match runtime {
            Some(ControlOpen::Opened(runtime)) => self.drive(*runtime, None).await.map(|()| None),
            Some(ControlOpen::Sibling) => {
                let stop = self.stand_by();
                Ok(self
                    .spread
                    .carried
                    .clone()
                    .filter(|_| self.registry.scheduler_enabled)
                    .map(|carried| HandoffGate {
                        control: self.path.clone(),
                        registry: Arc::clone(&self.registry),
                        carried,
                        stop,
                        shutdown: self.state.shutdown_token(),
                    }))
            }
            // The slot files of a shared control file take no handoff
            // from a local control file: the slot owner drives the file.
            Some(ControlOpen::Shared) => {
                self.stand_by();
                Ok(None)
            }
            None => self.front().map(|()| None),
        }
    }

    /// Install a front handle of the control file. Its reads open a reader
    /// for each call. Its writes go to the driver process of the control
    /// file through the inbox.
    ///
    /// # Errors
    ///
    /// Returns the refusal of a front with no control database.
    fn front(&self) -> autumn_web::AutumnResult<()> {
        let Some(handle) = self.front_handle() else {
            return Err(AutumnError::service_unavailable_msg(
                "harvest.worker_enabled = false on the SQLite backend needs a control database",
            ));
        };
        self.state.insert_extension(handle.clone());
        self.api_state.install_sqlite_handle(handle.clone());
        self.handles.control.set(handle);
        tracing::info!(
            path = %self.path.display(),
            "harvest serves the control SQLite file as a front"
        );
        Ok(())
    }

    /// Start the driver of the control file, then its outbox, pumps,
    /// audit exporter and connectors, and install its handle.
    ///
    /// # Errors
    ///
    /// Returns the error of the reader or of the outbox. The driver stops
    /// first, so the writer lock is free.
    async fn drive(
        &self,
        runtime: autumn_harvest_sqlite::SqliteRuntime,
        durable: Option<Arc<dyn Fn() -> Result<(), String> + Send + Sync>>,
    ) -> autumn_web::AutumnResult<()> {
        let registry = &self.registry;
        let retention = Arc::new(Retention::new(&registry.retention).with_archiver(registry));
        let driver = Driver::start(
            runtime,
            self.tick,
            Arc::clone(&retention),
            registry.relay.clone(),
        );
        let reader = match open_reader(&self.path, registry) {
            Ok(reader) => reader,
            Err(error) => {
                driver.shutdown().await;
                return Err(AutumnError::service_unavailable_msg(error));
            }
        };
        let handle = HarvestSqlite::new(
            driver.sender.clone(),
            reader,
            self.path.clone(),
            Arc::clone(&self.catalog),
            retention,
            Arc::clone(&driver.hub),
        );
        // A shared control file that ships before the answer holds each
        // answer until the replica holds the write.
        let handle = match durable {
            Some(ship) => handle.durable_by(ship),
            None => handle,
        };
        let outbox = self.outbox.clone();
        keep_control(
            &self.state,
            &self.slot,
            driver,
            &handle,
            &self.handles,
            outbox,
            self.tick,
        )
        .await?;
        self.state.insert_extension(handle.clone());
        self.api_state.install_sqlite_handle(handle.clone());
        if let Some(inbox) = &self.inbox {
            let stop = CancellationToken::new();
            let task = inbox::ControlInbox::new(handle.clone(), Arc::clone(inbox))
                .spawn(self.tick, stop.clone());
            self.slot
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .control_inbox = Some((stop, task));
        }
        if let Some(store) = registry.fleet_store.clone() {
            let stop = CancellationToken::new();
            let task =
                completion_triggers::spawn_sync(handle.clone(), store, self.tick, stop.clone());
            self.slot
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .trigger_sync = Some((stop, task));
        }
        start_audit_export(
            &self.slot,
            self.audit_export.clone(),
            &self.auth_store,
            self.tick,
        );
        #[cfg(feature = "connectors")]
        start_connectors(
            &self.slot,
            &self.api_state,
            registry,
            Arc::clone(&self.auth_store),
        );
        self.handles.control.set(handle);
        tracing::info!(path = %self.path.display(), "harvest is running on SQLite");
        Ok(())
    }

    /// A front handle of the control file, or `None` with no control
    /// database. Its reads open a reader for each call. Its writes go
    /// through the inbox to the driver process of the control file.
    ///
    /// Its retention runs no pass. It keeps the archiver of the app, so the
    /// archived-history read of a front reads the same archive.
    fn front_handle(&self) -> Option<HarvestSqlite> {
        self.front_handle_at(self.path.clone())
    }

    /// A front handle of the control file that reads the file at `path`.
    fn front_handle_at(&self, path: PathBuf) -> Option<HarvestSqlite> {
        let inbox = self.inbox.as_ref()?;
        let registry = &self.registry;
        let front = front::Front::new(Arc::clone(inbox), inbox.control_key().to_owned(), -1);
        Some(HarvestSqlite::front(
            path,
            Arc::clone(&self.catalog),
            registry.codecs.clone(),
            registry.payload_offloader.clone(),
            Arc::new(Retention::new(&registry.retention).with_archiver(registry)),
            front,
        ))
    }

    /// Give this process the front handle of the shared control file that
    /// another host drives. Its writes go through the inbox, and the
    /// fan-out sends its reads there too. A read with a closure reads the
    /// follower copy at [`follower_path`], which each tick of
    /// [`share_until`](Self::share_until) refreshes from the replica. Until
    /// a copy exists, such a read fails, so no read sees the local file.
    fn share_front(&self) {
        let Some(front) = self.front_handle_at(follower_path(&self.path)) else {
            return;
        };
        let front = front.of_another_host();
        if let Some(relay) = &self.registry.relay {
            relay.set_control_front(front.clone());
        }
        self.api_state.set_sqlite_front(front.clone());
        self.handles.control.set_front(front);
    }

    /// Stand by while a sibling process drives the control file. Each tick
    /// tries its lock with no wait. The first tick that finds it free takes
    /// the control file over.
    ///
    /// The slot files of this process still relay their requests. So the
    /// relay gets a front handle of the control file until the takeover.
    /// Returns the stop of the loop, which the shutdown hook fires.
    fn stand_by(&self) -> CancellationToken {
        if self.shared {
            tracing::info!(
                path = %self.path.display(),
                "the control Harvest file is shared: this process drives it while its host holds the control slot"
            );
        } else {
            tracing::info!(
                path = %self.path.display(),
                "a sibling process drives the control Harvest file: this process stands by"
            );
        }
        if self.shared {
            self.share_front();
        } else if let (Some(relay), Some(front)) = (&self.registry.relay, self.front_handle()) {
            relay.set_control_front(front);
        }
        let stop = CancellationToken::new();
        let task = if self.shared {
            tokio::spawn(self.clone().share_until(stop.clone()))
        } else {
            tokio::spawn(self.clone().stand_by_until(stop.clone()))
        };
        self.slot
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .standby = Some((stop.clone(), task));
        stop
    }

    /// The standby loop. It ends at the takeover, or when `stop` fires.
    async fn stand_by_until(self, stop: CancellationToken) {
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(self.tick) => {}
            }
            let opened = open_control(
                self.path.clone(),
                Arc::clone(&self.registry),
                self.spread.clone(),
            )
            .await;
            let taken = match opened {
                Ok(ControlOpen::Opened(runtime)) => self.drive(*runtime, None).await,
                Ok(ControlOpen::Sibling | ControlOpen::Shared) => continue,
                Err(error) => Err(error),
            };
            match taken {
                Ok(()) => {
                    tracing::info!(
                        path = %self.path.display(),
                        "the sibling process is gone: this process drives the control Harvest file"
                    );
                    return;
                }
                Err(error) => {
                    tracing::warn!(%error, "the standby cannot take the control Harvest file over yet");
                }
            }
        }
    }
}

impl ControlBoot {
    /// Drive the shared control file once this host holds the control
    /// slot. `false` while the slot fleet has not started, or while
    /// another host holds the slot.
    ///
    /// # Errors
    ///
    /// Returns the error of the restore, of the open, or of the driver
    /// start.
    async fn take_shared(&self) -> autumn_web::AutumnResult<Option<Arc<fence::FleetWriteFence>>> {
        let Some(fleet) = self.handles.fleet.get().cloned() else {
            return Ok(None);
        };
        let opened = open_shared_control(
            self.path.clone(),
            Arc::clone(&self.registry),
            self.spread.clone(),
            fleet.clone(),
        )
        .await?;
        let Some((runtime, fence)) = opened else {
            return Ok(None);
        };
        // The shipper starts before the handle goes out, so the first write
        // that waits for the replica finds it.
        if let Some(epoch) = autumn_harvest_sqlite::fence::WriteFence::epoch(fence.as_ref()) {
            fleet.attach_control(&self.path, epoch);
        }
        if let Err(error) = self.drive(runtime, fleet.control_durability()).await {
            fleet.drop_control();
            return Err(error);
        }
        Ok(Some(fence))
    }

    /// The loop of a host that shares the control file. It drives the file
    /// while its host holds the control slot. When the host loses the slot,
    /// it stops the driver and waits for the slot again. It ends when
    /// `stop` fires.
    async fn share_until(self, stop: CancellationToken) {
        loop {
            let fence = loop {
                tokio::select! {
                    () = stop.cancelled() => return,
                    () = tokio::time::sleep(self.tick) => {}
                }
                match self.take_shared().await {
                    Ok(Some(fence)) => break fence,
                    Ok(None) => self.refresh_follower().await,
                    Err(error) => {
                        tracing::warn!(%error, "this host cannot drive the shared control Harvest file yet");
                    }
                }
            };
            tracing::info!(
                path = %self.path.display(),
                "this host holds the control slot: it drives the shared control Harvest file"
            );
            while fence.holds() && !fence.tripped() {
                tokio::select! {
                    () = stop.cancelled() => return,
                    () = tokio::time::sleep(self.tick) => {}
                }
            }
            tracing::warn!(
                path = %self.path.display(),
                "this host lost the control slot: it stops the shared control Harvest file"
            );
            self.demote().await;
        }
    }

    /// Refresh the follower copy of the shared control file, which the
    /// reads of this host open while another host drives the file. A
    /// failed refresh keeps the old copy and logs a warning.
    async fn refresh_follower(&self) {
        let Some(fleet) = self.handles.fleet.get().cloned() else {
            return;
        };
        let follower = follower_path(&self.path);
        let refreshed =
            tokio::task::spawn_blocking(move || fleet.refresh_control_follower(&follower)).await;
        match refreshed {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                tracing::warn!(%error, "the follower copy of the shared control Harvest file is not fresh");
            }
            Err(error) => {
                tracing::warn!(%error, "the follower copy of the shared control Harvest file is not fresh");
            }
        }
    }

    /// Let the shared control file go: remove its handle, stop its ship,
    /// and stop its driver and loops.
    async fn demote(&self) {
        self.handles.control.clear();
        self.api_state.clear_sqlite_handle();
        if let Some(fleet) = self.handles.fleet.get() {
            fleet.drop_control();
        }
        stop_control_parts(&self.slot).await;
    }
}

/// The retention options of the token and audit store of the control file.
#[derive(Clone, Copy)]
struct AuditStore {
    /// `audit_retention_days` of the retention config.
    retention_days: i64,
    /// The rows that the purge keeps for the audit export.
    guard: autumn_harvest_sqlite::audit_export::PurgeGuard,
}

/// Publish the audit export config, and start its exporter (issue #953).
///
/// The config goes to the process-wide slot, as on Postgres. Each turn of
/// the exporter reads that slot, so a replaced sink gets the backlog and a
/// cleared slot stops the delivery. The delivery compares its config with
/// the slot, so a sink replaced in flight sends the batch again. With no
/// export, nothing is published: the slot of another runtime in this
/// process stays as it is. The exporter polls at `tick`, the interval of
/// the driver.
fn start_audit_export(
    slot: &Mutex<Slot>,
    config: Option<Arc<autumn_harvest::audit_export::AuditExportRuntimeConfig>>,
    store: &Arc<autumn_harvest_sqlite::SqliteAuthStore>,
    tick: Duration,
) {
    let Some(config) = config else {
        return;
    };
    autumn_harvest::audit_export::set_global_audit_export_config(Some(config));
    let pump = audit_export::start(Arc::clone(store), tick);
    slot.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .audit_pump = Some(pump);
}

/// Start the broker connectors on the control Harvest (issue #2471).
///
/// The handle is installed first, so no message meets a backend that is
/// not running. Poison messages go to the Harvest file. SQLite has no
/// telemetry registry, so the loops record no metric.
///
/// A host that gets the control slot back calls this again (issue #3241).
/// The registrations stay in the slot, so it finds them. The old loops
/// forgot their unsettled offsets. So a positional source (Kafka) first
/// rebuilds its consumer from the last commit, in a task. Else a new loop
/// can commit past a message that the old loop did not settle.
#[cfg(feature = "connectors")]
fn start_connectors(
    slot: &Arc<Mutex<Slot>>,
    api_state: &HarvestApiState,
    registry: &Registry,
    store: Arc<autumn_harvest_sqlite::SqliteAuthStore>,
) {
    let mut held = slot.lock().unwrap_or_else(PoisonError::into_inner);
    let registrations = held.connectors.clone();
    let restart = !registrations.is_empty() && std::mem::replace(&mut held.connectors_ran, true);
    drop(held);
    if registrations.is_empty() {
        return;
    }
    let start = ConnectorStart {
        slot: Arc::clone(slot),
        api_state: api_state.clone(),
        metrics: Arc::clone(&registry.metrics),
        workflows: registry.workflows.clone(),
        sink: Arc::new(crate::connector::SqliteDeadLetterSink::new(store)),
    };
    if !restart {
        start.spawn(&registrations);
        return;
    }
    let stop = CancellationToken::new();
    let task = tokio::spawn(start.restart(registrations, stop.clone()));
    slot.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .connector_restart = Some((stop, task));
}

/// The longest wait for one rebuild of a connector source.
#[cfg(feature = "connectors")]
const CONNECTOR_RECOVER_BUDGET: Duration = Duration::from_secs(30);

/// The longest wait between two rebuild attempts of a connector source.
#[cfg(feature = "connectors")]
const CONNECTOR_RECOVER_MAX_BACKOFF: Duration = Duration::from_secs(30);

/// What the connector loops need to start.
#[cfg(feature = "connectors")]
struct ConnectorStart {
    slot: Arc<Mutex<Slot>>,
    api_state: HarvestApiState,
    metrics: Arc<dyn autumn_harvest::telemetry::MetricsRecorder>,
    workflows: Vec<autumn_harvest::info::WorkflowInfo>,
    sink: Arc<dyn crate::connector::DeadLetterSink>,
}

#[cfg(feature = "connectors")]
impl ConnectorStart {
    /// Start one loop for each of `registrations`, and add the loops to
    /// the slot.
    fn spawn(&self, registrations: &[crate::plugin::ConnectorRegistration]) {
        let loops = crate::plugin::spawn_connectors(
            registrations,
            &self.api_state,
            &self.metrics,
            &self.workflows,
            &self.sink,
        );
        self.slot
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .connector_loops
            .extend(loops);
        tracing::info!(
            bindings = registrations.len(),
            "harvest connectors run on SQLite"
        );
    }

    /// Start the loops again. A source that redelivers starts at once.
    /// Each positional source rebuilds on its own, then starts. So a
    /// source whose broker is down holds back no other binding.
    async fn restart(
        self,
        registrations: Vec<crate::plugin::ConnectorRegistration>,
        stop: CancellationToken,
    ) {
        let (ready, positional): (Vec<_>, Vec<_>) = registrations
            .into_iter()
            .partition(|registration| registration.source().abandon_redelivers());
        if !ready.is_empty() {
            self.spawn(&ready);
        }
        let this = &self;
        let stop = &stop;
        futures::future::join_all(positional.into_iter().map(|registration| async move {
            if rebuild(&registration, stop).await {
                this.spawn(std::slice::from_ref(&registration));
            }
        }))
        .await;
    }
}

/// Rebuild the consumer of the positional source of `registration`. A
/// failed rebuild tries again after a backoff. Returns `false` when `stop`
/// fires, or when the source cannot rebuild. Such a source stays stopped:
/// a new loop on it could skip a message.
#[cfg(feature = "connectors")]
async fn rebuild(
    registration: &crate::plugin::ConnectorRegistration,
    stop: &CancellationToken,
) -> bool {
    let source = registration.source();
    let mut backoff = Duration::from_secs(1);
    loop {
        let attempt = tokio::select! {
            () = stop.cancelled() => return false,
            attempt = tokio::time::timeout(CONNECTOR_RECOVER_BUDGET, source.recover()) => attempt,
        };
        match attempt {
            Ok(Ok(true)) => return true,
            Ok(Ok(false)) => {
                tracing::error!(
                    binding = registration.name(),
                    "a positional connector source cannot rebuild its consumer; \
                     the binding stays stopped until the process restarts"
                );
                return false;
            }
            Ok(Err(error)) => {
                tracing::warn!(binding = registration.name(), %error, "a connector source did not rebuild; it tries again");
            }
            Err(_) => {
                tracing::warn!(
                    binding = registration.name(),
                    "a connector source rebuild timed out; it tries again"
                );
            }
        }
        tokio::select! {
            () = stop.cancelled() => return false,
            () = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(CONNECTOR_RECOVER_MAX_BACKOFF);
    }
}

/// The relay of the outbox and its stop token.
type Relay = (CancellationToken, tokio::task::JoinHandle<()>);

/// Start the outbox, the write ledger pump and the completion-callback
/// pump, then keep the driver, the relay and the pumps for the shutdown
/// hook.
///
/// The ledger pump runs only when the write ledger switch has an export.
/// The callback pump runs only with a completion-callback config. Each
/// one polls at `tick`, the interval of the driver.
///
/// # Errors
///
/// Returns the outbox error. The driver stops first, so the writer lock is
/// free.
async fn keep_control(
    state: &AppState,
    slot: &Mutex<Slot>,
    driver: Driver,
    handle: &HarvestSqlite,
    handles: &Handles,
    config: crate::config::HarvestOutboxConfig,
    tick: Duration,
) -> autumn_web::AutumnResult<()> {
    let relay = match start_outbox(state, handle, &handles.slots, config).await {
        Ok(relay) => relay,
        Err(error) => {
            driver.shutdown().await;
            return Err(AutumnError::service_unavailable_msg(error));
        }
    };
    {
        let mut slot = slot.lock().unwrap_or_else(PoisonError::into_inner);
        slot.driver = Some(driver);
        slot.relay = relay;
    }
    let ledger_pump = ledger::start(handle, tick).await;
    slot.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .ledger_pump = ledger_pump;
    let callback_pump = completion_callbacks::start(handle, tick).await;
    slot.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .callback_pump = callback_pump;
    Ok(())
}

/// Create the outbox table and start its relay (issue #2470).
///
/// The table goes to the app's primary database. In a fleet app, that is the
/// control database, so the control Harvest runs each start. An app with no
/// database has no outbox. A disabled relay still gets the table, so app code
/// can write starts that a later boot runs, as on Postgres.
///
/// # Errors
///
/// Returns a message when the table cannot be created.
async fn start_outbox(
    state: &AppState,
    harvest: &HarvestSqlite,
    slots: &SlotCell,
    config: crate::config::HarvestOutboxConfig,
) -> Result<Option<Relay>, String> {
    let Some(pool) = state.pool() else {
        return Ok(None);
    };
    outbox::ensure_schema(pool).await?;
    let enabled = config.enabled;
    let relay = SqliteOutbox::with_slots(pool.clone(), harvest.clone(), slots.clone(), config);
    state.insert_extension(relay.clone());
    if !enabled {
        tracing::info!(
            "the Harvest SQLite outbox relay is disabled: harvest.outbox.enabled = false"
        );
        return Ok(None);
    }
    let stop = CancellationToken::new();
    let task = relay.spawn(stop.clone());
    Ok(Some((stop, task)))
}

/// The shippers of the tenant Harvest files, with their loop running.
///
/// They run only when the fleet replicates. The destination comes from
/// app code, or else from `[replication]`, as the fleet's does.
///
/// # Errors
///
/// Returns a message when the loop thread cannot start.
async fn tenant_replicas(
    state: &AppState,
    fleet: &autumn_web::db::fleet::DatabaseFleet,
    explicit: Option<TenantReplica>,
) -> Result<Option<Arc<replica::Replicas>>, String> {
    if fleet.replication().is_none() {
        if explicit.is_some() {
            tracing::warn!(
                "HarvestPlugin::sqlite_tenant_replica is set, but the fleet does not replicate: \
                 the tenant Harvest files do not ship"
            );
        }
        return Ok(None);
    }
    let replica = match explicit {
        Some(replica) => Some(replica),
        None => replica_from_config(state).await,
    };
    let Some(replica) = replica else {
        tracing::warn!(
            "the fleet replicates its databases, but the tenant Harvest files do not ship: \
             no [replication] destination reaches the plugin"
        );
        return Ok(None);
    };
    let replicas = Arc::new(replica::Replicas::new(
        replica.clone(),
        autumn_web::db::DbState::clock(state),
        fleet.clone(),
    ));
    replicas
        .spawn_loop()
        .map_err(|error| format!("cannot start the tenant Harvest replication thread: {error}"))?;
    tracing::info!(root = %replica.root(), "tenant Harvest files ship with their databases");
    Ok(Some(replicas))
}

/// The tenant replica from `[replication]`, with the root of the fleet.
async fn replica_from_config(state: &AppState) -> Option<TenantReplica> {
    let config = state.config();
    let replication = config.replication.as_deref()?.clone();
    // The same URL and profile as the fleet replication of the app, so the
    // root is the same.
    let url = config
        .database
        .primary_url
        .clone()
        .or_else(|| config.database.url.clone())
        .unwrap_or_default();
    let profile = config.profile.clone().unwrap_or_else(|| "dev".to_owned());
    let clock = autumn_web::db::DbState::clock(state);
    // The S3 destination uses a blocking client.
    let built = tokio::task::spawn_blocking(move || {
        autumn_web::replication::build(&replication, &url, &profile, None, clock)
    })
    .await;
    match built {
        Ok(Ok(runtime)) => Some(
            TenantReplica::new(
                Arc::clone(runtime.replicator.destination()),
                runtime.settings,
            )
            .ship_before_ack(HarvestSqliteConfig::load().is_ok_and(|config| config.ship_before_ack))
            .share_control(HarvestSqliteConfig::load().is_ok_and(|config| config.shared_control)),
        ),
        Ok(Err(autumn_web::replication::SetupError::Disabled)) => None,
        Ok(Err(error)) => {
            tracing::warn!(%error, "cannot build the tenant Harvest replica from [replication]");
            None
        }
        Err(error) => {
            tracing::warn!(%error, "the tenant Harvest replica setup task failed");
            None
        }
    }
}

/// The app's SQLite fleet, for `sqlite_per_tenant` (issue #2472).
///
/// # Errors
///
/// Returns a message when the app has no fleet.
fn app_fleet(state: &AppState) -> Result<autumn_web::db::fleet::DatabaseFleet, String> {
    state
        .shards()
        .and_then(autumn_web::sharding::ShardSet::fleet)
        .cloned()
        .ok_or_else(|| {
            "HarvestPlugin::sqlite_per_tenant needs a SQLite fleet: configure \
             [database.fleet], or remove the option (autumn-harvest#2472)"
                .to_owned()
        })
}

/// Add `AppState` to the activity state, as the Postgres worker does.
///
/// An activity reads the app's pool or fleet with `ctx.state::<AppState>()`.
/// Those exist only once the app boots, so a value given to
/// `HarvestPlugin::state` at build time cannot carry them. A value of the
/// same type that the app registered wins.
fn with_app_state(
    mut map: autumn_harvest::context::SharedStateMap,
    state: &AppState,
) -> autumn_harvest::context::SharedStateMap {
    map.entry(std::any::TypeId::of::<AppState>())
        .or_insert_with(|| Box::new(state.clone()));
    map
}

/// Announce an open management API, as the Postgres path does.
fn warn_if_open(profile: &str, api_state: &HarvestApiState) {
    let boundary = api_state.admin_auth_boundary();
    if crate::boot::dev_admin_api_is_open(profile, boundary) {
        tracing::warn!(
            "AUTUMN_PROFILE=dev with no HarvestPlugin::api_with_auth(..) boundary: the Harvest \
             SQLite management API, including every mutating route, is reachable \
             UNAUTHENTICATED. Do not expose this process beyond localhost."
        );
    }
    crate::boot::warn_if_mutation_opt_out_is_open(
        profile,
        boundary,
        api_state.allow_unauthenticated_mutations(),
    );
}

/// The scheduler switch on SQLite (issues #2471 and #2477).
///
/// An explicit value wins. An unset switch is on for every process role,
/// as the driver is. The app process is the only writer, so no other
/// process would fire its schedules.
const fn sqlite_scheduler(explicit: Option<bool>) -> bool {
    match explicit {
        Some(enabled) => enabled,
        None => true,
    }
}

/// What the SQLite path does with `harvest.worker_enabled` (issue #2477).
#[derive(Debug, PartialEq, Eq)]
enum DriverCheck {
    /// Run the driver.
    Run,
    /// Run the driver, and warn that the role does not stop it.
    RunAgainstRole,
    /// Boot a front: no driver, no task and no worker row.
    Front,
}

/// Warn after [`driver_check`]. Returns whether the process boots as a
/// front.
///
/// A front writes through the inbox of a control database. The boot checks
/// that it has one when it knows the layout: see [`front_refusal`].
fn apply_driver_check(explicit: Option<bool>, role: &autumn_web::config::Role) -> bool {
    let check = driver_check(
        explicit,
        role.runs_plugin(crate::process_role::HARVEST_WORKER),
    );
    if check != DriverCheck::Front {
        let source = if explicit.is_some() {
            "explicit"
        } else {
            "sqlite"
        };
        tracing::info!(
            role = %role.name(),
            worker_enabled = true,
            worker_source = %source,
            "harvest SQLite driver runs on every process role"
        );
    }
    match check {
        DriverCheck::Run => false,
        DriverCheck::RunAgainstRole => {
            tracing::warn!(
                "the Autumn process role `{}` does not turn off the Harvest SQLite driver: \
                 only harvest.worker_enabled = false makes a front process. Set \
                 harvest.worker_enabled = true to remove this warning",
                role.name()
            );
            false
        }
        DriverCheck::Front => {
            tracing::info!(
                role = %role.name(),
                worker_enabled = false,
                "harvest SQLite runs as a front: it drives no file, and its writes go to the \
                 driver process through the inbox of the control database"
            );
            true
        }
    }
}

/// The refusal of a front with no control database, or `None`.
///
/// A front writes through the inbox of the control database. A single file
/// with no `database.url` gets a control file beside it, so only a
/// per-tenant front can have none. It could not write at all, so the boot
/// refuses it. Slot mode refuses a missing control database for each
/// process.
fn front_refusal(front: bool, control: bool) -> Option<AutumnError> {
    (front && !control).then(|| {
        AutumnError::service_unavailable_msg(
            "harvest.worker_enabled = false with harvest.sqlite per-tenant files needs a \
             control database: a front process sends its writes through it. Configure \
             database.url",
        )
    })
}

/// The control database of this process: the app database, or else a
/// control file beside the single Harvest file `path`.
///
/// The inbox and the task market live there. Each process of a single file
/// shares the volume of the file, so each one opens the same control file.
/// A per-tenant layout with no app database gets none.
///
/// # Errors
///
/// Returns the error of the pool of the control file.
fn control_pool(
    state: &AppState,
    files: &Files,
    path: &Path,
) -> autumn_web::AutumnResult<Option<ControlPool>> {
    if let Some(pool) = state.pool() {
        return Ok(Some(pool.clone()));
    }
    if !matches!(files, Files::Single) {
        return Ok(None);
    }
    let file = beside_control_file(path);
    tracing::info!(
        path = %file.display(),
        "the app has no control database: harvest keeps its inbox and task market in a \
         control file beside the Harvest file"
    );
    autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
        url: Some(format!("sqlite://{}", file.display())),
        ..autumn_web::config::DatabaseConfig::default()
    })
    .map_err(|error| {
        AutumnError::service_unavailable_msg(format!(
            "cannot open the control file {}: {error}",
            file.display()
        ))
    })
}

/// The control file beside the Harvest file `path`: `app.harvest.db` gives
/// `app.harvest.control.db`.
fn beside_control_file(path: &Path) -> PathBuf {
    path.with_extension("control.db")
}

/// A pool on a control database.
type ControlPool =
    diesel_async::pooled_connection::deadpool::Pool<autumn_web::db::RuntimeConnection>;

/// Resolve the queues that the driver of this process decides and claims
/// (issue #2479).
///
/// `explicit` is `[harvest.worker] queues`. It reads no file, so an
/// undeclared queue stops the boot first, as on Postgres.
///
/// # Errors
///
/// Returns a 503 error that names each undeclared queue.
fn resolve_worker_queues(
    worker: &autumn_harvest::builder::WorkerConfig,
    explicit: &[String],
    pin: Option<&[String]>,
) -> autumn_web::AutumnResult<crate::worker_queues::WorkerQueues> {
    crate::worker_queues::WorkerQueues::resolve(&worker.queues, explicit, pin)
        .map_err(|error| AutumnError::service_unavailable_msg(error.to_string()))
}

/// Resolve the cost hold and the queues of this process, log the queues,
/// and narrow the worker config of `parts` to them.
///
/// # Errors
///
/// Returns a 503 error that names each undeclared queue.
fn start_worker_config(
    parts: &mut StartParts,
    runtime_config: &HarvestRuntimeConfig,
    state: &AppState,
    front: bool,
) -> autumn_web::AutumnResult<crate::worker_queues::WorkerQueues> {
    // The plugin hold reads the cost signal of the app state, as on
    // Postgres. `GET /admin/config` then reports the hold that runs.
    parts.worker_config.cost_hold = parts
        .cost_deferral
        .resolve(parts.worker_config.cost_hold.take(), state);
    // Issue #2479: config and the role pin narrow the declared queues, as on
    // Postgres. An undeclared queue stops the boot before any file opens.
    let pin = crate::worker_queues::role_pin(state.role());
    let queues = resolve_worker_queues(
        &parts.worker_config,
        &runtime_config.worker.queues,
        pin.as_deref(),
    )?;
    queues.log(!front);
    narrow_worker_queues(&mut parts.worker_config, &queues);
    Ok(queues)
}

/// `view` with the declared queues and the source, as the Postgres view
/// reports them. The worker config already holds the polled queues.
fn describe_queues(
    mut view: autumn_harvest::effective_config::EffectiveConfigView,
    queues: &crate::worker_queues::WorkerQueues,
) -> autumn_harvest::effective_config::EffectiveConfigView {
    queues
        .declared()
        .clone_into(&mut view.worker.declared_queues);
    view.worker.queue_source = queues.source().as_str();
    view
}

/// The queues that the worker row of a driver names.
///
/// A front reads the queues of the worker rows for its `worker_coverage`
/// check, and the driver reads `own` for the same check. A driver with no
/// task market and no queue list serves each queue. So its row names each
/// queue that the code knows: the configured list and the queue of each
/// activity. The driver and a front then answer the same check.
fn row_queues(
    configured: &[String],
    own: Option<&[String]>,
    activities: &[autumn_harvest::info::ActivityInfo],
) -> Vec<String> {
    let mut queues = configured.to_vec();
    if own.is_none() {
        for info in activities {
            let queue = info.default_queue.unwrap_or(handle::DEFAULT_QUEUE);
            if !queues.iter().any(|known| known == queue) {
                queues.push(queue.to_owned());
            }
        }
    }
    queues
}

/// The queues that a driver with no task market serves.
///
/// A list from config or the role pin narrows the driver, as it narrows a
/// Postgres worker. A run of another queue then waits for a process that
/// serves it. With the declared queues of the code, the driver serves each
/// queue, as one driver of a file did before the list.
fn served_without_market(queues: &crate::worker_queues::WorkerQueues) -> Option<Vec<String>> {
    (queues.source() != crate::worker_queues::QueueSource::Code).then(|| queues.polled().to_vec())
}

/// Point the worker config of this process at the resolved queues, as the
/// Postgres runner does.
///
/// The task market of slot mode then serves the polled queues. The worker
/// row and `GET /admin/config` name them. A weight of a queue that the
/// driver does not serve is dropped.
fn narrow_worker_queues(
    worker: &mut autumn_harvest::builder::WorkerConfig,
    queues: &crate::worker_queues::WorkerQueues,
) {
    let polled = queues.polled();
    worker.queues = polled.to_vec();
    worker
        .queue_weights
        .retain(|queue, _| polled.contains(queue));
}

/// What the SQLite backend does with the worker switch.
///
/// One process holds the writer lock of each file. An explicit `false`
/// makes a front, which drives no file and sends its writes to the driver
/// process. `worker_default` is the `harvest.worker` default of the role.
/// A role default of off does not apply.
const fn driver_check(explicit: Option<bool>, worker_default: bool) -> DriverCheck {
    match explicit {
        Some(false) => DriverCheck::Front,
        None if !worker_default => DriverCheck::RunAgainstRole,
        Some(true) | None => DriverCheck::Run,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A shared control file needs slot mode, the fleet ownership, a
    /// replica and a worker process. The boot names the first part that is missing.
    #[test]
    fn a_shared_control_file_names_the_part_that_it_lacks() {
        assert_eq!(shared_control_gap(true, true, true, false), None);
        let gap = |slots, owned, replicated, front| {
            shared_control_gap(slots, owned, replicated, front).expect("a gap")
        };
        assert!(gap(false, true, true, false).contains("slot mode"));
        assert!(gap(true, false, true, false).contains("ownership"));
        assert!(gap(true, true, false, false).contains("replica"));
        assert!(gap(true, true, true, true).contains("worker_enabled"));
    }

    /// A replica comes from the plugin builder or from `[replication]`. A
    /// section that is off gives no replica.
    #[test]
    fn a_shared_control_file_takes_the_replica_of_the_app_settings() {
        let section = |enabled| autumn_web::config::ReplicationConfig {
            enabled,
            path: Some("/replica".to_owned()),
            ..autumn_web::config::ReplicationConfig::default()
        };
        assert!(has_replica(true, None));
        assert!(has_replica(false, Some(&section(true))));
        assert!(!has_replica(false, Some(&section(false))));
        assert!(!has_replica(false, None));
    }

    /// A control handle on a new file at `path`, and its driver.
    fn control_handle(path: &Path) -> (HarvestSqlite, Driver) {
        let registry = Registry::empty();
        let runtime = Driver::open(path, &registry).expect("open");
        let retention = Arc::new(Retention::new(&registry.retention));
        let driver = Driver::start(
            runtime,
            Duration::from_millis(20),
            Arc::clone(&retention),
            None,
        );
        let reader = autumn_harvest_sqlite::SqliteReader::open(path).expect("a reader");
        let handle = HarvestSqlite::new(
            driver.sender.clone(),
            reader,
            path.to_path_buf(),
            Arc::new(handle::Catalog::of(&registry)),
            retention,
            Arc::clone(&driver.hub),
        );
        (handle, driver)
    }

    /// A host that lets the shared control file go and drives it again
    /// gives the API the handle of the new driver.
    #[tokio::test]
    async fn the_api_state_takes_the_control_handle_of_each_drive() {
        let dir = tempfile::tempdir().expect("a directory");
        let (first, _first) = control_handle(&dir.path().join("first.harvest.db"));
        let (second, _second) = control_handle(&dir.path().join("second.harvest.db"));
        let api = HarvestApiState::new();
        api.set_sqlite_backend();
        api.install_sqlite_handle(first);
        api.clear_sqlite_handle();
        assert!(matches!(api.sqlite_handle(), Some(Err(_))));
        api.install_sqlite_handle(second);
        let read = api.sqlite_handle().expect("on").expect("a handle");
        assert_eq!(read.path(), dir.path().join("second.harvest.db"));
    }

    /// The `HarvestSqlite` extractor of a host that shares the control file
    /// reads the control cell. After a demotion it refuses, and it does not
    /// give the stopped driver's handle.
    #[tokio::test]
    async fn the_extractor_follows_the_shared_control_cell() {
        use autumn_web::reexports::axum::{self, extract::FromRequestParts};
        let dir = tempfile::tempdir().expect("a directory");
        let (first, _first) = control_handle(&dir.path().join("first.harvest.db"));
        let state = AppState::for_test();
        let cell = Arc::new(ControlCell::default());
        state.insert_extension(SharedControl(Arc::clone(&cell)));
        state.insert_extension(first.clone());
        cell.set(first);
        let extract = |state: AppState| async move {
            let (mut parts, ()) = axum::http::Request::new(()).into_parts();
            HarvestSqlite::from_request_parts(&mut parts, &state).await
        };
        assert!(extract(state.clone()).await.is_ok());
        cell.clear();
        assert!(extract(state).await.is_err());
    }

    /// A standby control file with no open run passes. One with open runs
    /// gets a refusal that names the file, the count and a sample.
    #[test]
    fn a_standby_refusal_names_the_file_and_its_open_runs() {
        let path = Path::new("/data/host-b/control.harvest.db");
        assert_eq!(standby_refusal(path, &[]), None);
        let row = |name: &str, count: i64, ids: &[&str]| autumn_harvest_sqlite::OpenRunCount {
            workflow_name: name.to_owned(),
            count,
            oldest_started_at: jiff::Timestamp::UNIX_EPOCH,
            sample_exec_ids: ids.iter().map(|id| (*id).to_owned()).collect(),
        };
        let refusal = standby_refusal(
            path,
            &[row("a", 3, &["r1", "r2", "r3"]), row("b", 1, &["r4"])],
        )
        .expect("a refusal");
        assert!(
            refusal.contains("/data/host-b/control.harvest.db"),
            "{refusal}"
        );
        assert!(refusal.contains("holds 4 runs"), "{refusal}");
        assert!(refusal.contains("r1, r2, r3)"), "{refusal}");
        assert!(!refusal.contains("r4"), "{refusal}");
    }

    /// A missing control file has no open run.
    #[test]
    fn a_missing_control_file_has_no_live_run() {
        let dir = tempfile::tempdir().expect("a dir");
        let runs = live_runs_of(&dir.path().join("none.db")).expect("no read error");
        assert_eq!(runs, Vec::<autumn_harvest_sqlite::OpenRunCount>::new());
        assert!(
            !dir.path().join("none.db").exists(),
            "the check creates no file"
        );
    }

    /// The shared control stores open the control database that the app
    /// writes: `primary_url` first, then `url`.
    #[test]
    fn the_shared_control_stores_follow_the_primary_url() {
        let config =
            |url: Option<&str>, primary: Option<&str>| autumn_web::config::DatabaseConfig {
                url: url.map(str::to_owned),
                primary_url: primary.map(str::to_owned),
                ..Default::default()
            };
        assert_eq!(
            shared_store_file(&config(None, Some("sqlite:///srv/control.db"))),
            Some(PathBuf::from("/srv/control.db"))
        );
        assert_eq!(
            shared_store_file(&config(
                Some("sqlite:///srv/other.db"),
                Some("sqlite:///srv/control.db")
            )),
            Some(PathBuf::from("/srv/control.db"))
        );
        assert_eq!(
            shared_store_file(&config(Some("sqlite:///srv/control.db"), None)),
            Some(PathBuf::from("/srv/control.db"))
        );
        assert_eq!(shared_store_file(&config(None, None)), None);
    }

    /// An archiver that accepts each document.
    struct NullArchiver;

    impl autumn_harvest::HistoryArchiver for NullArchiver {
        fn archive(
            &self,
            _doc: &autumn_harvest::history_export::HistoryExportDocument,
        ) -> autumn_harvest::ArchiverFuture<'_> {
            Box::pin(async { Ok(()) })
        }
    }

    /// A fleet takes a file-backed SQLite control database only. The SQLite
    /// plugin builds autumn-web with SQLite, so the control database of a
    /// slot fleet is never Postgres. The fleet gate store then always has a
    /// SQLite control file to hold its table.
    #[test]
    fn a_fleet_refuses_a_control_database_that_is_not_a_sqlite_file() {
        let config = |url: &str| autumn_web::config::DatabaseConfig {
            url: Some(url.to_owned()),
            fleet: Some(
                serde_json::from_value(serde_json::json!({
                    "mode": "slot",
                    "root": "/srv/harvest-fleet",
                    "ownership": { "owner": "host-a" },
                }))
                .expect("fleet config"),
            ),
            ..autumn_web::config::DatabaseConfig::default()
        };
        for url in [
            "postgres://harvest@db/control",
            "sqlite::memory:",
            "file:control?mode=memory&cache=shared",
        ] {
            assert!(config(url).validate().is_err(), "{url}");
        }
        for url in [
            "sqlite:///srv/control.db",
            "file:/srv/control%2Edb",
            "file://localhost/srv/control.db?mode=rwc",
        ] {
            config(url)
                .validate()
                .unwrap_or_else(|error| panic!("{url}: {error}"));
        }
        let built = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
            url: Some("postgres://harvest@db/control".to_owned()),
            ..autumn_web::config::DatabaseConfig::default()
        });
        assert!(built.is_err(), "a SQLite build opens no Postgres pool");
    }

    /// The history archiver of the builder reaches the start parts, so the
    /// retention of each file ships to it.
    #[test]
    fn the_history_archiver_reaches_the_start_parts() {
        let take = |mut builder: HarvestBuilder| {
            StartParts::take(
                &mut builder,
                Arc::new(autumn_harvest::telemetry::NoOpMetrics),
                crate::cost::CostDeferral::default(),
                false,
            )
        };
        assert!(take(HarvestBuilder::default()).history_archiver.is_none());
        let parts = take(HarvestBuilder::default().history_archiver(NullArchiver));
        assert!(parts.history_archiver.is_some());
    }

    /// The builder write ledger switch reaches the start parts, so each
    /// SQLite runtime gets it (issue #3073). With no switch, it stays off.
    #[test]
    fn the_write_ledger_switch_reaches_the_start_parts() {
        use autumn_harvest::ledger_digest::LedgerRoot;
        use autumn_harvest::write_ledger::{LedgerCode, WriteLedgerConfig};
        let mut off = HarvestBuilder::default();
        assert!(
            StartParts::take(
                &mut off,
                Arc::new(autumn_harvest::telemetry::NoOpMetrics),
                crate::cost::CostDeferral::default(),
                false,
            )
            .write_ledger
            .is_none()
        );
        let config = WriteLedgerConfig::new(
            LedgerCode::new("root-1").expect("a code"),
            LedgerRoot::generate(),
        );
        let mut on = HarvestBuilder::default().write_ledger(config);
        let parts = StartParts::take(
            &mut on,
            Arc::new(autumn_harvest::telemetry::NoOpMetrics),
            crate::cost::CostDeferral::default(),
            false,
        );
        let ledger = parts.write_ledger.expect("the switch is on");
        assert_eq!(ledger.root_id().as_str(), "root-1");
    }

    /// The start key window of the builder reaches the start parts, so each
    /// runtime keeps a key for it, as the Postgres registry does.
    #[test]
    fn the_start_idempotency_window_of_the_builder_reaches_the_start_parts() {
        let take = |mut builder: HarvestBuilder| {
            StartParts::take(
                &mut builder,
                Arc::new(autumn_harvest::telemetry::NoOpMetrics),
                crate::cost::CostDeferral::default(),
                false,
            )
            .start_idempotency_window
        };
        assert_eq!(
            take(HarvestBuilder::default()),
            autumn_harvest::start_idempotency::DEFAULT_START_IDEMPOTENCY_WINDOW
        );
        assert_eq!(
            take(HarvestBuilder::default().start_idempotency_window(Duration::from_secs(60))),
            Duration::from_secs(60)
        );
    }

    /// The run ceilings of the builder reach the start parts, so each
    /// runtime applies them, as the Postgres registry does.
    #[test]
    fn the_run_ceilings_of_the_builder_reach_the_start_parts() {
        let take = |mut builder: HarvestBuilder| {
            StartParts::take(
                &mut builder,
                Arc::new(autumn_harvest::telemetry::NoOpMetrics),
                crate::cost::CostDeferral::default(),
                false,
            )
            .run_ceilings
        };
        assert_eq!(
            take(HarvestBuilder::default()),
            autumn_harvest_sqlite::RunCeilings::default()
        );
        let ceilings = take(
            HarvestBuilder::default()
                .max_workflow_execution_timeout(Duration::from_secs(60))
                .max_workflow_chain_timeout(Duration::from_secs(3600))
                .max_workflow_attempts(3),
        );
        assert_eq!(
            ceilings,
            autumn_harvest_sqlite::RunCeilings {
                max_workflow_execution_timeout: Some(Duration::from_secs(60)),
                max_workflow_chain_timeout: Some(Duration::from_secs(3600)),
                max_workflow_attempts: Some(3),
            }
        );
    }

    /// A cap of `0` or less turns sessions off, as on Postgres.
    #[test]
    fn a_session_cap_below_one_is_off() {
        assert_eq!(session_cap(-1), 0);
        assert_eq!(session_cap(0), 0);
        assert_eq!(session_cap(4), 4);
    }

    /// An explicit `false` boots a front on either role default. Only an app
    /// with no control database refuses it: a front writes through the
    /// inbox there.
    #[test]
    fn the_sqlite_driver_ignores_the_role_default() {
        use autumn_web::config::{ProcessRole, Role};
        for default in [true, false] {
            assert_eq!(
                driver_check(Some(false), default),
                DriverCheck::Front,
                "{default}"
            );
            assert_eq!(
                driver_check(Some(true), default),
                DriverCheck::Run,
                "{default}"
            );
        }
        assert_eq!(driver_check(None, false), DriverCheck::RunAgainstRole);
        assert_eq!(driver_check(None, true), DriverCheck::Run);
        let worker = Role::from(ProcessRole::Worker);
        assert!(apply_driver_check(Some(false), &worker));
        assert!(front_refusal(false, false).is_none(), "a driver needs none");
        assert!(
            front_refusal(true, true).is_none(),
            "a front with one boots"
        );
        let refused = front_refusal(true, false).expect("a refusal");
        assert!(refused.to_string().contains("database.url"), "{refused}");
    }

    /// The control file of a single file sits beside it, with a name of
    /// its own.
    #[test]
    fn the_control_file_sits_beside_the_harvest_file() {
        assert_eq!(
            beside_control_file(Path::new("/srv/app.harvest.db")),
            Path::new("/srv/app.harvest.control.db")
        );
        assert_eq!(
            beside_control_file(Path::new("/srv/harvest")),
            Path::new("/srv/harvest.control.db")
        );
    }

    /// A named role that turns off `harvest.worker` gets the warning too.
    #[test]
    fn the_sqlite_driver_warns_for_a_named_role() {
        use crate::process_role::capture_logs;

        let cron = crate::process_role::tests::resolve_role(
            "role = \"cron\"\n[roles.cron]\nbase = \"worker\"\n\
             capabilities = { \"harvest.worker\" = false }\n",
        );
        let out = capture_logs(tracing::Level::WARN, || {
            assert!(!apply_driver_check(None, &cron));
        });
        assert!(out.contains("role `cron`"), "{out}");
    }

    /// Issue #2477: a `web` SQLite app warns that its driver still runs, and
    /// names the fix. Each start logs the value and its source.
    #[test]
    fn the_sqlite_web_role_warns_that_the_driver_still_runs() {
        use autumn_web::config::ProcessRole;

        use crate::process_role::capture_logs;

        let run = |explicit, role: ProcessRole| {
            let role = autumn_web::config::Role::from(role);
            capture_logs(tracing::Level::INFO, || {
                apply_driver_check(explicit, &role);
            })
        };
        let out = run(None, ProcessRole::Web);
        let warn = out
            .lines()
            .find(|line| line.contains(" WARN "))
            .unwrap_or_else(|| panic!("no warning: {out}"));
        assert!(warn.contains("role `web`"), "{warn}");
        assert!(warn.contains("harvest.worker_enabled = true"), "{warn}");
        assert!(out.contains("role=web"), "{out}");
        assert!(out.contains("worker_source=sqlite"), "{out}");

        let out = run(Some(true), ProcessRole::Web);
        assert!(!out.contains(" WARN "), "{out}");
        assert!(out.contains("worker_source=explicit"), "{out}");
        assert!(!run(None, ProcessRole::Worker).contains(" WARN "));
    }

    /// Issue #2479: a declared queue list narrows the driver of this
    /// process, as it narrows a Postgres worker. An undeclared name stops
    /// the boot, and the error names it and the declared queues.
    #[test]
    fn the_sqlite_backend_narrows_the_driver_to_a_worker_queue_list() {
        let declared =
            autumn_harvest::builder::WorkerConfig::default().with_queues(["default", "priority"]);
        let mut worker = declared.clone();
        let queues = resolve_worker_queues(&worker, &["priority".to_owned()], None)
            .expect("a declared queue");
        narrow_worker_queues(&mut worker, &queues);
        assert_eq!(worker.queues, vec!["priority".to_owned()]);
        assert_eq!(queues.declared(), ["default", "priority"]);
        assert_eq!(queues.source().as_str(), "explicit");

        let unset = resolve_worker_queues(&declared, &[], None).expect("no list");
        assert_eq!(unset.polled(), ["default", "priority"]);
        assert_eq!(unset.source().as_str(), "code");

        let error = resolve_worker_queues(&declared, &["priorty".to_owned()], None)
            .expect_err("an undeclared queue")
            .to_string();
        assert!(error.contains("priorty"), "{error}");
        assert!(error.contains("default, priority"), "{error}");
    }

    #[test]
    fn a_configured_path_wins_then_the_code_path() {
        let code = Path::new("/code/h.db");
        let app = Some("sqlite:///srv/app.db");
        let path = resolve_path(Some("/data/h.db"), Some(code), app).unwrap();
        assert_eq!(path, PathBuf::from("/data/h.db"));
        assert_eq!(resolve_path(None, Some(code), app).unwrap(), code);
        let memory = Some("sqlite::memory:");
        assert_eq!(resolve_path(None, Some(code), memory).unwrap(), code);
    }

    #[test]
    fn the_file_sits_next_to_the_app_database() {
        for (url, want) in [
            ("sqlite:///srv/app.db", "/srv/app.harvest.db"),
            ("sqlite://data/app.sqlite", "data/app.harvest.db"),
            ("sqlite:control.db", "control.harvest.db"),
            ("file:/srv/app.db?mode=rwc", "/srv/app.harvest.db"),
            ("sqlite:///srv/app", "/srv/app.harvest.db"),
        ] {
            assert_eq!(
                resolve_path(None, None, Some(url)).unwrap(),
                PathBuf::from(want),
                "{url}"
            );
        }
    }

    #[test]
    fn an_in_memory_app_database_needs_an_explicit_path() {
        for url in [
            "sqlite::memory:",
            "sqlite://:memory:",
            "sqlite://",
            "file::memory:?cache=shared",
            "file:x?mode=memory",
        ] {
            let error = resolve_path(None, None, Some(url)).unwrap_err();
            assert!(error.contains("harvest.sqlite.path"), "{url}: {error}");
        }
        let error = resolve_path(None, None, None).unwrap_err();
        assert!(error.contains("harvest.sqlite.path"), "{error}");
    }

    /// Split and external mode keep Harvest in Postgres, so they take the
    /// Postgres path (issue #2472). Only embedded mode runs on SQLite.
    #[test]
    fn embedded_takes_the_sqlite_path_and_split_takes_postgres() {
        assert_eq!(backend_for(HarvestMode::Embedded), Backend::Sqlite);
        assert_eq!(backend_for(HarvestMode::Split), Backend::Postgres);
        assert_eq!(backend_for(HarvestMode::External), Backend::Postgres);
    }

    /// A SQLite-only setting has no effect on a Postgres Harvest database.
    /// The build refuses it, so it is never ignored (issue #2472).
    #[test]
    fn split_mode_refuses_the_sqlite_only_settings() {
        let set = |per_tenant: bool, path: Option<&'static str>| SplitSettings {
            per_tenant,
            slots: false,
            configured_path: path,
        };
        for mode in [HarvestMode::Split, HarvestMode::External] {
            assert!(split_refusal(mode, &set(false, None)).is_none());
            let path = split_refusal(mode, &set(false, Some("/srv/h.db"))).unwrap();
            assert!(path.contains("harvest.sqlite.path"), "{path}");
            assert!(path.contains("#2472"), "{path}");
            let tenant = split_refusal(mode, &set(true, None)).unwrap();
            assert!(tenant.contains("sqlite_per_tenant"), "{tenant}");
            let slots = SplitSettings {
                slots: true,
                ..SplitSettings::default()
            };
            let slots = split_refusal(mode, &slots).unwrap();
            assert!(slots.contains("sqlite_slots"), "{slots}");
            let both = split_refusal(mode, &set(true, Some("/srv/h.db"))).unwrap();
            assert!(
                both.contains("harvest.sqlite.path") && both.contains("sqlite_per_tenant"),
                "{both}"
            );
        }
    }

    /// Slot mode and `sqlite_per_tenant` both write `slot:NNNNN` wake rows.
    /// So the build refuses the two together, and either one alone passes.
    #[test]
    fn sqlite_slots_and_sqlite_per_tenant_refuse_together() {
        assert!(slots_refusal(false, None).is_none());
        assert!(slots_refusal(true, None).is_none());
        assert!(slots_refusal(false, Some(4)).is_none());
        let both = slots_refusal(true, Some(4)).expect("a refusal");
        assert!(
            both.contains("sqlite_slots") && both.contains("sqlite_per_tenant"),
            "{both}"
        );
    }

    #[test]
    fn a_refusal_names_every_option_and_its_issue() {
        assert!(refusal_message(&[]).is_none());
        let message =
            refusal_message(&[("HarvestPlugin::dags", 2019), ("enable_api_tokens", 2469)]).unwrap();
        assert!(message.contains("HarvestPlugin::dags (#2019)"), "{message}");
        assert!(message.contains("enable_api_tokens (#2469)"), "{message}");
        assert!(message.contains("#2466"), "{message}");
    }

    #[test]
    fn a_plain_builder_has_no_refusal() {
        assert_eq!(
            builder_refusals(&HarvestBuilder::default()),
            [] as [(&str, u32); 0]
        );
    }

    /// Each tenant driver scopes the agent stores to its own tenant. So the
    /// build takes the agent with a Harvest per tenant.
    #[test]
    fn the_agent_is_taken_with_a_harvest_per_tenant() {
        let model: Arc<dyn autumn_harvest_agent::AgentModel> = Arc::new(Idle);
        let plugin = crate::HarvestPlugin::new()
            .agent(autumn_harvest_agent::AgentHarness::new(model))
            .sqlite_per_tenant();
        assert_eq!(set_only(plugin.sqlite_option_checks()), []);
    }

    /// Issue #3074: an export with a Harvest per tenant is no refusal. Each
    /// tenant file streams under its own stream id.
    #[test]
    fn the_ledger_export_is_not_refused_with_a_harvest_per_tenant() {
        use autumn_harvest::audit_chain::AuditChainKey;
        use autumn_harvest::completion_callback::CallbackSecret;
        use autumn_harvest::ledger_digest::LedgerRoot;
        use autumn_harvest::write_ledger::{LedgerCode, WriteLedgerConfig, WriteLedgerExport};

        let export = WriteLedgerExport::new(
            Arc::new(crate::audit_sink::ReqwestAuditSink::new(
                "https://siem.example.com/ledger",
            )),
            CallbackSecret::new(b"ledger".to_vec()),
            AuditChainKey::new(vec![3; 32]).expect("a chain key"),
        )
        .expect("an export");
        let config = WriteLedgerConfig::new(
            LedgerCode::new("root-1").expect("a code"),
            LedgerRoot::generate(),
        )
        .with_export(export);
        let streamed = HarvestBuilder::default().write_ledger(config.clone());
        assert_eq!(builder_refusals(&streamed), []);
        let plugin = crate::HarvestPlugin::new()
            .write_ledger(config)
            .sqlite_per_tenant();
        assert_eq!(set_only(plugin.sqlite_option_checks()), []);
    }

    /// A model that the build test never calls.
    #[derive(Debug)]
    struct Idle;

    impl autumn_harvest_agent::AgentModel for Idle {
        fn chat<'a>(
            &'a self,
            _request: &'a autumn_harvest_agent::ChatRequest,
        ) -> autumn_harvest_agent::BoxFuture<
            'a,
            Result<autumn_harvest_agent::ChatResponse, autumn_harvest_agent::AgentError>,
        > {
            panic!("the build calls no model")
        }
    }

    /// The SQLite driver honours a cost hold (autumn#1720), so the build no
    /// longer refuses it.
    #[test]
    fn a_cost_hold_is_not_refused() {
        let builder = HarvestBuilder::default().worker(
            autumn_harvest::builder::WorkerConfig::default().with_cost_hold(
                autumn_harvest::cost_hold::CostHold::new(|| true, ["train_model"]),
            ),
        );
        assert_eq!(builder_refusals(&builder), []);
    }

    /// The SQLite replay serves declarative queries (issue #2468), so the
    /// build no longer refuses them.
    #[test]
    fn a_declarative_query_is_not_refused() {
        // The query handler type fixes the return type.
        #[allow(clippy::unnecessary_wraps)]
        fn answer(
            _ctx: &autumn_harvest::context::WorkflowContext,
            _args: serde_json::Value,
        ) -> Result<serde_json::Value, String> {
            Ok(serde_json::Value::Null)
        }
        let query = autumn_harvest::QueryHandlerInfo {
            name: "stage",
            workflow: "greet",
            module: module_path!(),
            input_type_hint: "()",
            output_type_hint: "()",
            handler: answer,
            description: None,
            arg_schema: None,
            response_schema: None,
        };
        let builder = HarvestBuilder::default().queries(vec![query]);
        assert_eq!(builder_refusals(&builder), [] as [(&str, u32); 0]);
    }

    /// The scheduler follows an explicit value, and is on when unset, on
    /// every role (issues #2471 and #2477).
    #[test]
    fn the_sqlite_scheduler_is_on_unless_turned_off() {
        assert!(sqlite_scheduler(None));
        assert!(sqlite_scheduler(Some(true)));
        assert!(!sqlite_scheduler(Some(false)));
    }

    /// A run purge is honoured (issue #2471). The tenant overrides are
    /// honoured too, because each SQLite run keeps its tenant (issue #1977).
    #[test]
    fn a_run_purge_and_its_tenant_overrides_are_honoured() {
        use autumn_harvest::retention::{RetentionConfig, SummaryPolicy};
        let config = RetentionConfig {
            max_age_secs: Some(60),
            overrides: [("greet".to_owned(), 30)].into(),
            dry_run: true,
            ..RetentionConfig::default()
        };
        let builder = HarvestBuilder::default().retention(config.clone());
        assert_eq!(builder_refusals(&builder), []);

        // The orphan sweep runs on the payload store of the builder.
        let swept = RetentionConfig {
            payload_orphan_grace_secs: Some(3600),
            ..config.clone()
        };
        let builder = HarvestBuilder::default().retention(swept);
        assert_eq!(builder_refusals(&builder), []);

        // The summary tier demotes each purged run into a summary row.
        let summarized = RetentionConfig {
            summary: Some(SummaryPolicy::for_days(7).with_payload_capture()),
            ..config.clone()
        };
        let builder = HarvestBuilder::default().retention(summarized);
        assert_eq!(builder_refusals(&builder), []);

        let tenanted = RetentionConfig {
            tenant_overrides: [("acme".to_owned(), 30)].into(),
            ..config
        };
        let builder = HarvestBuilder::default().retention(tenanted);
        assert_eq!(builder_refusals(&builder), []);
    }

    /// The driver maps the Postgres ages and the dry run (issue #2471).
    #[test]
    fn the_purge_policy_takes_the_postgres_ages() {
        use autumn_harvest::retention::{RetentionConfig, SummaryPolicy};
        assert!(driver::purge_policy(&RetentionConfig::default()).is_none());
        let config = RetentionConfig {
            max_age_secs: Some(60),
            overrides: [("greet".to_owned(), 30)].into(),
            dry_run: true,
            ..RetentionConfig::default()
        };
        let policy = driver::purge_policy(&config).expect("an age is set");
        assert_eq!(policy.max_age, Some(Duration::from_secs(60)));
        assert_eq!(
            policy.overrides.get("greet"),
            Some(&Duration::from_secs(30))
        );
        assert!(policy.dry_run);
        assert_eq!(policy.summary, None);
        let summarized = RetentionConfig {
            summary: Some(SummaryPolicy::unbounded()),
            ..config
        };
        assert_eq!(
            driver::purge_policy(&summarized).unwrap().summary,
            Some(SummaryPolicy::unbounded())
        );
        let only = RetentionConfig {
            overrides: [("greet".to_owned(), 30)].into(),
            ..RetentionConfig::default()
        };
        assert_eq!(driver::purge_policy(&only).unwrap().max_age, None);
        // A tenant override alone turns retention on, as on Postgres.
        let tenant_only = RetentionConfig {
            tenant_overrides: [("acme".to_owned(), 45)].into(),
            ..RetentionConfig::default()
        };
        let policy = driver::purge_policy(&tenant_only).expect("a tenant age is set");
        assert_eq!(
            policy.tenant_overrides.get("acme"),
            Some(&Duration::from_secs(45))
        );
        assert_eq!(policy.max_age, None);
    }

    /// The purge takes the Postgres batch size: the candidate runs of one
    /// pass. The write transaction keeps its default size.
    #[test]
    fn the_purge_policy_takes_the_postgres_batch_size() {
        use autumn_harvest::retention::RetentionConfig;
        let config = RetentionConfig {
            max_age_secs: Some(60),
            batch_size: 7,
            ..RetentionConfig::default()
        };
        let policy = driver::purge_policy(&config).expect("an age is set");
        assert_eq!(policy.max_runs, Some(7));
        assert_eq!(policy.batch_size, None);
    }
}
