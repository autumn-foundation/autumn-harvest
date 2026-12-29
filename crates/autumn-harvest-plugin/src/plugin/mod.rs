//! `HarvestPlugin` — the [`Plugin`](autumn_web::plugin::Plugin) implementation that wires
//! the Harvest workflow engine into an Autumn [`AppBuilder`](autumn_web::app::AppBuilder).

use std::sync::Arc;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::boot::GateRefreshRuntime;
use crate::runner::HarvestRunner;
use autumn_harvest::builder::HarvestBuilder;

mod build;
#[cfg(feature = "connectors")]
mod connectors;
mod contract;
#[cfg(feature = "mcp")]
mod mcp;
mod migrations;
mod options;
mod shutdown;
mod startup;
#[cfg(test)]
mod tests;
#[cfg(feature = "webhooks")]
mod webhook_defaults;

#[cfg(feature = "connectors")]
pub(crate) use connectors::{ConnectorRegistration, ConnectorRuntimeHandle};
#[cfg(all(feature = "sqlite", feature = "connectors"))]
pub(crate) use connectors::{spawn_connectors, stop_connectors, validate_connectors};
pub use contract::{AUTUMN_WEB_REQUIREMENT, HARVEST_ROUTE_GROUP, harvest_plugin_contract};
#[cfg(all(feature = "sqlite", feature = "mcp"))]
pub(crate) use mcp::{McpMount, build_mcp_routes};

struct OutboxRuntime {
    shutdown: CancellationToken,
    handle: JoinHandle<()>,
}

struct HarvestRuntime {
    runner: HarvestRunner,
    outbox: Option<OutboxRuntime>,
    gate_refresh: Option<GateRefreshRuntime>,
    /// Running broker connector consumer loops (issue #944).
    #[cfg(feature = "connectors")]
    connectors: Vec<ConnectorRuntimeHandle>,
}

/// Plugin-local shared slot: holds the pre-built `HarvestBuilder` until the
/// first `on_startup` call consumes it, then holds the running `HarvestRuntime`
/// until `on_shutdown` stops it.
#[derive(Default)]
struct HarvestRuntimeSlot {
    builder: Option<HarvestBuilder>,
    /// Applied to `builder` at startup, when the app state holds the autumn
    /// cost signal (autumn#1720).
    cost_deferral: crate::cost::CostDeferral,
    runtime: Option<HarvestRuntime>,
    /// The loops of the Harvest background tasks. The runner fills it.
    hosted: crate::background::HostedLoops,
    /// The task switches of this build. The startup hook checks the runner
    /// plan against them.
    switches: crate::process_role::LoopSwitches,
    /// Broker connector registrations (issue #944), stashed alongside the
    /// builder so `start_harvest_runtime` can spawn one consumer loop each
    /// once the API state and pools exist.
    #[cfg(feature = "connectors")]
    connectors: Vec<ConnectorRegistration>,
}

/// Wraps the nested management-API router in the embedder's auth layer.
///
/// Operates on `Router<()>` because both exported routers are state-free
/// (issue #1606). The router is converted to `Router<AppState>` once, at the
/// `AppBuilder::nest` boundary below.
pub(crate) type ApiMiddlewareFn = Box<
    dyn FnOnce(autumn_web::reexports::axum::Router<()>) -> autumn_web::reexports::axum::Router<()>
        + Send
        + Sync,
>;

/// Applies the same auth layer configured via [`HarvestPlugin::api_with_auth`]
/// to one generated MCP tool route's `MethodRouter` (issue #597 hardening).
///
/// The MCP tool routes are registered via `AppBuilder::routes(...)`, not
/// `nest()`, so they never pass through the `ApiMiddlewareFn` above (which
/// only wraps the nested management-API router). Without this, a caller
/// could call a mutating tool route's own HTTP path directly. That bypasses
/// the configured admin auth and autumn-web's `secure_mcp`. `secure_mcp` gates
/// only the `/mcp` JSON-RPC envelope, not a typed route's direct path. `Fn`
/// (not `FnOnce`) lets it clone onto every generated route.
pub(crate) type McpToolMiddlewareFn = std::sync::Arc<
    dyn Fn(
            autumn_web::reexports::axum::routing::MethodRouter<autumn_web::AppState>,
        ) -> autumn_web::reexports::axum::routing::MethodRouter<autumn_web::AppState>
        + Send
        + Sync,
>;

/// Autumn plugin that embeds the Harvest workflow engine in an application.
///
/// # Example
///
/// ```rust,no_run
/// use autumn_harvest_plugin::HarvestPlugin;
/// use autumn_harvest::prelude::*;
///
/// # #[autumn_web::main]
/// # async fn main() {
/// autumn_web::app()
///     .plugin(
///         HarvestPlugin::new()
///             .worker(WorkerConfig::default())
///             .api("/api/harvest"),
///     )
///     .run()
///     .await;
/// # }
/// ```
// Each bool is an independent opt-in mirrored onto `HarvestApiState`.
// They are not a state machine that a bitfield or enum would model better.
// The count crosses the clippy threshold only under the `metrics` feature.
#[allow(clippy::struct_excessive_bools)]
pub struct HarvestPlugin {
    builder: HarvestBuilder,
    api_path: Option<String>,
    api_middleware: Option<ApiMiddlewareFn>,
    /// Same auth layer as `api_middleware`, applicable to a `MethodRouter` so
    /// it can also wrap the generated MCP tool routes (issue #597
    /// hardening). Populated alongside `api_middleware` by
    /// [`Self::api_with_auth`].
    mcp_tool_middleware: Option<McpToolMiddlewareFn>,
    /// Register MCP tool routes for `#[workflow(mcp)]` workflows (issue #597).
    /// Set via [`Self::mcp_tools`] / [`Self::mcp_tools_at`] (feature `mcp`).
    mcp_tools_enabled: bool,
    /// Optional prefix override for the generated MCP tool routes.
    mcp_tools_prefix: Option<String>,
    /// Serve the MCP Tasks route (issue #2005). Set via [`Self::mcp_tasks`].
    mcp_tasks_enabled: bool,
    /// Optional path override for the MCP Tasks route.
    mcp_tasks_path: Option<String>,
    /// Deployment-level opt-in for operator read-path payload decoding
    /// (issue #608). Set via [`Self::decode_payloads_on_read`]; default off.
    decode_payloads_on_read: bool,
    /// Opt-in for the read-only operator role (issue #776). Set true by
    /// [`Self::api_with_role_auth`]; installs the class-aware enforcement
    /// layer. Default off — the router is byte-for-byte unchanged.
    role_auth_enabled: bool,
    /// Opt-in for scoped API tokens (issue #942). Set true by
    /// [`Self::enable_api_tokens`]; installs the token verification + scope
    /// layer. Default off — the router is byte-for-byte unchanged (AC7).
    api_tokens_enabled: bool,
    /// The authorizer hook (issue #1803). Set via [`Self::with_authorizer`].
    /// `None` installs no layer, so the router is unchanged.
    authorizer: Option<crate::authz::SharedAuthorizer>,
    /// The per-client API rate limiter (issue #1827). Set via
    /// [`Self::with_api_rate_limit`]. `None` installs no layer.
    api_rate_limit: Option<crate::api_rate_limit::ApiRateLimit>,
    /// The custom roles (issue #1978). Set via [`Self::with_roles`] or
    /// `api_with_oidc`. `None` installs no layer.
    roles: Option<crate::roles::HarvestRoles>,
    /// The OIDC login (issue #1978). Set via `api_with_oidc`. It declares the
    /// auth boundary.
    #[cfg(feature = "oidc")]
    oidc: Option<crate::oidc::OidcLogin>,
    /// Opt-out that opens mutating routes with no auth (issue #1802). Set
    /// true by [`Self::allow_unauthenticated_mutations`]. Default off.
    allow_unauthenticated_mutations: bool,
    /// Thresholds for the rolled-up `GET /admin/status` verdict (issue #679).
    /// Set via [`Self::with_status_thresholds`]; starter defaults otherwise.
    status_thresholds: crate::status_summary::StatusThresholds,
    /// Built-in synthetic liveness canary configuration (issue #796). Set via
    /// [`Self::synthetic_canary`]; `None` (default) leaves the canary entirely
    /// off and the runtime byte-for-byte unchanged (AC1).
    canary_config: Option<crate::canary::CanaryConfig>,
    /// The agent profile overlay store of the `/agents/{kind}/profile`
    /// routes (issue #2374). Set via [`Self::agent_overlay_store`].
    agent_overlay_store: Option<Arc<dyn autumn_harvest_agent::ProfileOverlayStore>>,
    /// Inbound webhook trigger bindings produced by `autumn_harvest::webhooks!`
    /// (issue #344). Set via [`Self::webhooks`] (feature `webhooks`).
    #[cfg(feature = "webhooks")]
    webhook_triggers: Vec<autumn_harvest::webhook_trigger::WebhookTriggerInfo>,
    /// Broker event-source connectors (issue #944). Set via
    /// [`Self::connector`] (feature `connectors`). Each entry pairs one
    /// binding with the adapter that feeds it.
    #[cfg(feature = "connectors")]
    connectors: Vec<ConnectorRegistration>,
    /// Built-in Prometheus scrape endpoint (issue #355). Set via
    /// [`Self::with_metrics_scrape`] (feature `metrics`).
    #[cfg(feature = "metrics")]
    metrics_scrape_enabled: bool,
    /// Refuse to build unless ambient Harvest configuration resolves to
    /// `embedded` mode (issue #1291). Set only by the dev runtime
    /// (`crate::dev`) via [`Self::require_embedded_harvest_mode`]; every
    /// ordinary embedder leaves this `false` and keeps full `split`/
    /// `external` support. This is a backstop: the dev runtime's own
    /// startup gate already refuses this case earlier. It only matters if
    /// ambient configuration changed in the narrow window since.
    require_embedded_harvest_mode: bool,
    /// The cap on durable-route requests that wait at the same time. Set via
    /// [`Self::durable_route_max_waiters`].
    durable_route_max_waiters: usize,
    /// The cap on the continue-as-new steps of one durable-route wait. Set
    /// via [`Self::durable_route_max_chain_steps`].
    durable_route_max_chain_steps: usize,
    /// The cap on live durable streams. Set via
    /// [`Self::durable_route_max_streams`].
    durable_route_max_streams: usize,
    /// The activity types that the autumn cost signal holds (autumn#1720).
    /// Set via [`Self::cost_deferrable_activities`].
    cost_deferral: crate::cost::CostDeferral,
    /// The base wait of the concurrency raise settle passes. `None` keeps
    /// the default. Set via [`Self::concurrency_raise_settle_delay`].
    concurrency_raise_settle_delay: Option<std::time::Duration>,
    /// The Harvest file on the SQLite backend (issue #2467). Set via
    /// [`Self::sqlite_path`]. Operator config wins over it.
    #[cfg(feature = "sqlite")]
    sqlite_path: Option<std::path::PathBuf>,
    /// One Harvest per open fleet tenant (issue #2472). Set via
    /// [`Self::sqlite_per_tenant`].
    #[cfg(feature = "sqlite")]
    sqlite_per_tenant: bool,
    /// Where the tenant Harvest files ship. Set via
    /// [`Self::sqlite_tenant_replica`].
    #[cfg(feature = "sqlite")]
    sqlite_tenant_replica: Option<crate::sqlite::TenantReplica>,
    /// The shard count of slot mode. Set via [`Self::sqlite_slots`].
    #[cfg(feature = "sqlite")]
    sqlite_slots: Option<u32>,
}

impl Default for HarvestPlugin {
    fn default() -> Self {
        Self::new()
    }
}
