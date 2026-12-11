//! The SQLite and Postgres build paths of [`HarvestPlugin`].

use std::sync::{Arc, Mutex};

use autumn_web::app::AppBuilder;

use crate::api::{HarvestApiState, harvest_api_router};
#[cfg(feature = "sqlite")]
use crate::config::HarvestMode;
use crate::config::HarvestRuntimeConfig;
use crate::ui::harvest_ui_router;
use autumn_harvest::builder::HarvestBuilder;

#[cfg(all(feature = "sqlite", feature = "connectors"))]
use super::connectors::sqlite_coordinate_starts;
#[cfg(feature = "connectors")]
use super::connectors::validate_connectors;
#[cfg(feature = "mcp")]
use super::mcp::McpMount;
#[cfg(feature = "mcp")]
use super::mcp::build_mcp_routes;
use super::migrations::register_plugin_migrations;
use super::shutdown::stop_harvest_runtime;
use super::startup::start_harvest_runtime;
use super::{HarvestPlugin, HarvestRuntimeSlot};

impl HarvestPlugin {
    /// Each option that the SQLite build checks, and whether `self` sets it.
    ///
    /// The list holds each check, whatever the cargo features. Only its test
    /// reads a feature. So the parity guard sees every refusal on every build.
    #[cfg(feature = "sqlite")]
    pub(crate) fn sqlite_option_checks(&self) -> Vec<crate::sqlite::OptionCheck> {
        use crate::sqlite::OptionCheck as Check;
        let mut checks = vec![
            // MCP, webhooks and connectors start runs through the SQLite
            // handle. This build refuses a field that SQLite cannot honor.
            Check::new(
                "#[webhook(queue = ..)]: one SQLite writer drains every queue",
                2948,
                self.webhook_sets_a_queue(),
            ),
            Check::new(
                "SourceBinding::queue: one SQLite writer drains every queue",
                2948,
                self.connector_sets_a_queue(),
            ),
            Check::new(
                "a Starts connector binding in BrokerCoordinates mode: SQLite has no start \
                 idempotency table. Use IdempotencyMode::WorkflowId",
                2948,
                self.connector_coordinates_starts(),
            ),
            Check::new(
                "HarvestPlugin::with_metrics_scrape",
                2946,
                self.metrics_scrape_set(),
            ),
            Check::new(
                "HarvestPlugin::synthetic_canary",
                2946,
                self.canary_config.is_some(),
            ),
            Check::new(
                "HarvestPlugin::agent_overlay_store",
                2947,
                self.agent_overlay_store.is_some(),
            ),
            // This backend stores no codec envelope, so a read has nothing to
            // decode. The option would only look like a protection.
            Check::new(
                "HarvestPlugin::decode_payloads_on_read",
                2945,
                self.decode_payloads_on_read,
            ),
            // The SQLite worker reads no cost hold, so a held type would run.
            Check::new(
                "HarvestPlugin::cost_deferrable_activities",
                2947,
                !self.cost_deferral.activities.is_empty(),
            ),
            crate::sqlite::tenant_check(&self.builder, self.sqlite_per_tenant),
        ];
        checks.extend(crate::sqlite::builder_checks(&self.builder));
        checks
    }

    #[cfg(all(feature = "sqlite", feature = "webhooks"))]
    fn webhook_sets_a_queue(&self) -> bool {
        self.webhook_triggers.iter().any(|t| t.queue.is_some())
    }

    #[cfg(all(feature = "sqlite", not(feature = "webhooks")))]
    #[expect(clippy::unused_self, reason = "the twin with the feature reads self")]
    const fn webhook_sets_a_queue(&self) -> bool {
        false
    }

    #[cfg(all(feature = "sqlite", feature = "connectors"))]
    fn connector_sets_a_queue(&self) -> bool {
        self.connectors.iter().any(|c| c.binding.queue.is_some())
    }

    #[cfg(all(feature = "sqlite", not(feature = "connectors")))]
    #[expect(clippy::unused_self, reason = "the twin with the feature reads self")]
    const fn connector_sets_a_queue(&self) -> bool {
        false
    }

    #[cfg(all(feature = "sqlite", feature = "connectors"))]
    fn connector_coordinates_starts(&self) -> bool {
        sqlite_coordinate_starts(&self.connectors, self.builder.workflow_infos())
    }

    #[cfg(all(feature = "sqlite", not(feature = "connectors")))]
    #[expect(clippy::unused_self, reason = "the twin with the feature reads self")]
    const fn connector_coordinates_starts(&self) -> bool {
        false
    }

    #[cfg(all(feature = "sqlite", feature = "metrics"))]
    const fn metrics_scrape_set(&self) -> bool {
        self.metrics_scrape_enabled
    }

    #[cfg(all(feature = "sqlite", not(feature = "metrics")))]
    #[expect(clippy::unused_self, reason = "the twin with the feature reads self")]
    const fn metrics_scrape_set(&self) -> bool {
        false
    }

    /// Build on the SQLite backend (issue #2467).
    ///
    /// Each option that this backend cannot honour yet is collected with
    /// its issue. `crate::sqlite::build` then refuses them all in one panic.
    ///
    /// The destructure has no `..`. A new plugin field is a compile error
    /// here until its author decides what SQLite does with it.
    #[cfg(feature = "sqlite")]
    pub(super) fn build_sqlite(self, app: AppBuilder) -> AppBuilder {
        let refused = crate::sqlite::set_only(self.sqlite_option_checks());
        let Self {
            builder,
            api_path,
            api_middleware,
            mcp_tool_middleware,
            mcp_tools_enabled,
            mcp_tools_prefix,
            mcp_tasks_enabled,
            mcp_tasks_path,
            // `sqlite_option_checks` refuses it when set.
            decode_payloads_on_read: _,
            role_auth_enabled,
            api_tokens_enabled,
            authorizer,
            api_rate_limit,
            roles,
            #[cfg(feature = "oidc")]
            oidc,
            allow_unauthenticated_mutations,
            // These tune Postgres machinery that SQLite does not have.
            status_thresholds: _,
            durable_route_max_waiters: _,
            durable_route_max_chain_steps: _,
            durable_route_max_streams: _,
            require_embedded_harvest_mode: _,
            // `sqlite_option_checks` refuses it when set.
            canary_config: _,
            agent_overlay_store: _,
            cost_deferral: _,
            #[cfg(feature = "metrics")]
                metrics_scrape_enabled: _,
            #[cfg(feature = "webhooks")]
            webhook_triggers,
            #[cfg(feature = "connectors")]
            connectors,
            sqlite_path,
            sqlite_per_tenant,
            sqlite_tenant_replica,
        } = self;
        #[cfg(not(feature = "mcp"))]
        let _ = (
            mcp_tool_middleware,
            mcp_tools_enabled,
            mcp_tools_prefix,
            mcp_tasks_enabled,
            mcp_tasks_path,
        );
        // The SQLite driver is the only writer, so no role moves it. A role
        // can still name a Harvest capability.
        crate::sqlite::build(
            crate::background::declare_capabilities(app),
            crate::sqlite::SqliteParts {
                builder,
                api_path,
                api_middleware,
                allow_unauthenticated_mutations,
                path: sqlite_path,
                per_tenant: sqlite_per_tenant,
                tenant_replica: sqlite_tenant_replica,
                auth: crate::api::AdminAuthLayers {
                    api_tokens: api_tokens_enabled,
                    read_only_role: role_auth_enabled,
                    authorizer,
                    rate_limit: api_rate_limit,
                    roles,
                },
                #[cfg(feature = "mcp")]
                mcp: McpMount {
                    tools: mcp_tools_enabled,
                    tasks: mcp_tasks_enabled,
                    middleware: mcp_tool_middleware,
                    tools_prefix: mcp_tools_prefix,
                    tasks_path: mcp_tasks_path,
                    roles: None,
                    #[cfg(feature = "oidc")]
                    oidc: None,
                    api_path: None,
                    role_auth_enabled,
                },
                #[cfg(feature = "webhooks")]
                webhooks: webhook_triggers,
                #[cfg(feature = "connectors")]
                connectors,
                #[cfg(feature = "oidc")]
                oidc,
                refused,
            },
        )
    }

    /// Build a SQLite app whose Harvest lives in Postgres (issue #2472).
    ///
    /// Split and external mode take the Postgres path. It builds its own
    /// pool from `harvest.database.url`. The SQLite app pool never reaches
    /// it, so the outbox relay and `AppDbPool` stay off.
    ///
    /// # Panics
    ///
    /// Panics on a SQLite-only setting, which has no effect here.
    #[cfg(feature = "sqlite")]
    pub(super) fn build_postgres_on_sqlite(
        mut self,
        app: AppBuilder,
        mode: HarvestMode,
    ) -> AppBuilder {
        let configured = crate::config::HarvestSqliteConfig::load()
            .unwrap_or_else(|error| panic!("cannot load the Harvest SQLite configuration: {error}"))
            .path;
        if let Some(message) =
            crate::sqlite::split_refusal(mode, self.sqlite_per_tenant, configured.as_deref())
        {
            panic!("{message}");
        }
        if let Some(path) = self.sqlite_path.take() {
            // A default location for embedded mode. The operator chose
            // another mode, so the value is unused, not wrong.
            tracing::warn!(
                path = %path.display(),
                ?mode,
                "HarvestPlugin::sqlite_path has no effect: Harvest uses harvest.database.url"
            );
        }
        tracing::info!(
            ?mode,
            "harvest runs on Postgres; a SQLite app runs the transactional outbox in embedded \
             mode only (autumn-harvest#2470)"
        );
        // Rows left from embedded mode wait with no relay. Say so at boot.
        let app = app.on_startup(|state| async move {
            crate::sqlite::warn_if_stranded(&state).await;
            Ok(())
        });
        self.build_postgres(app)
    }

    /// Build on the Postgres backend, the default.
    #[allow(clippy::too_many_lines)]
    pub(super) fn build_postgres(self, app: AppBuilder) -> AppBuilder {
        let Self {
            builder,
            api_path,
            api_middleware,
            mcp_tool_middleware,
            mcp_tools_enabled,
            mcp_tools_prefix,
            mcp_tasks_enabled,
            mcp_tasks_path,
            decode_payloads_on_read,
            role_auth_enabled,
            api_tokens_enabled,
            authorizer,
            api_rate_limit,
            roles,
            #[cfg(feature = "oidc")]
            oidc,
            allow_unauthenticated_mutations,
            status_thresholds,
            canary_config,
            agent_overlay_store,
            #[cfg(feature = "webhooks")]
            webhook_triggers,
            #[cfg(feature = "connectors")]
            connectors,
            #[cfg(feature = "metrics")]
            metrics_scrape_enabled,
            require_embedded_harvest_mode,
            durable_route_max_waiters,
            durable_route_max_chain_steps,
            durable_route_max_streams,
            cost_deferral,
            #[cfg(feature = "sqlite")]
                sqlite_path: _,
            #[cfg(feature = "sqlite")]
                sqlite_per_tenant: _,
            #[cfg(feature = "sqlite")]
                sqlite_tenant_replica: _,
        } = self;
        crate::mcp_unserved::warn_for_builder(
            "postgres",
            &builder,
            mcp_tools_enabled || mcp_tasks_enabled,
        );
        #[cfg(not(feature = "mcp"))]
        let _ = (
            mcp_tool_middleware,
            mcp_tools_enabled,
            mcp_tools_prefix,
            mcp_tasks_enabled,
            mcp_tasks_path,
        );
        // Issue #1978: an OIDC login brings its own role set. A later
        // `api_with_auth` clears the login, and with it these roles.
        #[cfg(feature = "oidc")]
        let roles = oidc.as_ref().map(|login| login.roles().clone()).or(roles);

        // The `prod` profile of autumn-web 0.9 refuses an undeclared top-level
        // table. Declaring `[harvest]` keeps the strict check on every other key.
        let app = app.config_section(crate::config::HARVEST_CONFIG_ROOT);

        // Autumn owns migrations for every set that lives in the application
        // database (since autumn-web 0.7). See `register_plugin_migrations`.
        let app = register_plugin_migrations(app, require_embedded_harvest_mode);

        let api_state = HarvestApiState::new();
        api_state.set_allow_unauthenticated_mutations(allow_unauthenticated_mutations);
        // Issue #1291: mirror onto `api_state` so `start_harvest_runtime` --
        // which only receives `api_state`, not this consumed `HarvestPlugin`
        // -- can also refuse a non-embedded ambient mode.
        api_state.set_require_embedded_harvest_mode(require_embedded_harvest_mode);

        // Issue #355: one shared `HarvestMetricsRecorder` backs the engine-side
        // `MetricsRecorder` and the app-level `MetricsSource`. So the shared
        // `/actuator/prometheus` endpoint renders the exact samples that the
        // engine recorded. No Harvest-owned scrape route exists, by design.
        // `HarvestBuilder::telemetry(..)` must apply before `try_build()` runs
        // in `start_harvest_runtime`, so it goes on `builder` before the stash.
        #[cfg(feature = "metrics")]
        let metrics_recorder =
            metrics_scrape_enabled.then(crate::metrics_scrape::HarvestMetricsRecorder::new);
        #[cfg(feature = "metrics")]
        let app = if let Some(recorder) = &metrics_recorder {
            app.metrics_source("harvest", Arc::new(recorder.clone()))
        } else {
            app
        };
        #[cfg(feature = "metrics")]
        let builder = if let Some(recorder) = metrics_recorder {
            builder.telemetry(
                autumn_harvest::telemetry::TelemetryConfig::builder()
                    .metrics(Arc::new(recorder))
                    .build(),
            )
        } else {
            builder
        };

        // Issue #344: generate the inbound webhook receiver routes before the
        // builder goes into the runtime slot. `builder.workflow_infos()`
        // exists only pre-build, as for the MCP tool routes. It panics on a
        // duplicate or malformed binding path. It also panics on a trigger
        // that targets an unregistered workflow.
        #[cfg(feature = "webhooks")]
        let webhook_routes = if webhook_triggers.is_empty() {
            Vec::new()
        } else {
            crate::webhook_receiver::build_webhook_routes(
                &webhook_triggers,
                builder.workflow_infos(),
                builder.dag_infos(),
                &api_state,
            )
        };

        // Issue #944: validate broker bindings before the builder goes into
        // the runtime slot, because `builder.workflow_infos()` exists only
        // pre-build. A misconfigured binding is then a startup panic, not a
        // consumer that silently dispatches nothing.
        #[cfg(feature = "connectors")]
        validate_connectors(&connectors, &builder);

        // Issue #597: generate the MCP tool routes before the builder is
        // stashed in the runtime slot. They are app-level typed routes from
        // `AppBuilder::routes`, not `nest`. So autumn-web's `mount_mcp` can
        // project them into the tool catalog. Handlers fail closed until
        // `on_startup` installs the runtime.
        #[cfg(feature = "mcp")]
        let mcp_routes = build_mcp_routes(
            McpMount {
                tools: mcp_tools_enabled,
                tasks: mcp_tasks_enabled,
                middleware: mcp_tool_middleware,
                tools_prefix: mcp_tools_prefix,
                tasks_path: mcp_tasks_path,
                roles: roles.clone(),
                #[cfg(feature = "oidc")]
                oidc: oidc.clone(),
                api_path: api_path.clone(),
                role_auth_enabled,
            },
            &builder,
            &api_state,
        );

        // Issue #608: the read-path payload decoding opt-in sits beside the
        // codec-registry mirror. Both are in place before the HTTP server
        // binds. So no decode-eligible request sees a default identity-only
        // registry during boot. `try_build` clones the registry verbatim, so
        // this pre-build view equals the post-build one. Mirroring is
        // unconditional and cheap. The flag and the per-request admin gate
        // control behavior. This must run before `builder` moves into the
        // runtime slot.
        api_state.set_payload_codecs(builder.payload_codecs().clone());
        api_state.set_decode_payloads_on_read(decode_payloads_on_read);
        // Issue #679: mirror the rolled-up status thresholds into the API state.
        api_state.set_status_thresholds(status_thresholds);
        // Issue #796: `start_harvest_runtime` reads this canary config to
        // register the probe workflow, activity and schedule. The follow-up
        // `GET /admin/canary` read model reads its interval and staleness
        // window. `None` leaves the canary off.
        api_state.set_canary_config(canary_config);
        // Issue #2374: the store of the agent profile overlay routes.
        api_state.set_agent_overlay_store(agent_overlay_store);

        // Issue #796: the synthetic canary registers its probe workflow and
        // activity, and a retention override for their runs. It goes in here,
        // after the MCP and webhook routes read the workflows. The task
        // switches below then see its retention override.
        let builder = match api_state.canary_config() {
            Some(cfg) => crate::canary::register_canary(builder, &cfg),
            None => builder,
        };

        // Autumn places each Harvest runtime by role. The tasks read the
        // explicit switches and the declared queues of this build.
        let hosted = crate::background::HostedLoops::default();
        let switches = build_loop_switches(&builder);
        let app =
            crate::background::register(app, switches, declared_worker_queues(&builder), &hosted);

        let slot = Arc::new(Mutex::new(HarvestRuntimeSlot {
            builder: Some(builder),
            cost_deferral,
            runtime: None,
            hosted,
            switches,
            #[cfg(feature = "connectors")]
            connectors,
        }));
        // issue #377: arm fail-closed so any request in the window between
        // HTTP server bind and the boot-time gate load is safely rejected.
        api_state.arm_gate_cache_fail_closed();
        #[cfg(feature = "oidc")]
        let auth_boundary = api_middleware.is_some() || oidc.is_some();
        #[cfg(not(feature = "oidc"))]
        let auth_boundary = api_middleware.is_some();
        api_state.set_admin_auth_boundary(auth_boundary);

        let startup_slot = Arc::clone(&slot);
        let shutdown_slot = Arc::clone(&slot);
        let startup_api_state = api_state.clone();
        let shutdown_api_state = api_state.clone();
        // One waiter cap and one stream cap for the process. They outlive a
        // runtime restart.
        let durable_waiters = Arc::new(tokio::sync::Semaphore::new(
            durable_route_max_waiters.min(tokio::sync::Semaphore::MAX_PERMITS),
        ));
        let durable_streams = Arc::new(tokio::sync::Semaphore::new(
            durable_route_max_streams.min(tokio::sync::Semaphore::MAX_PERMITS),
        ));

        let app = app
            .on_startup(move |state| {
                let slot = Arc::clone(&startup_slot);
                let api_state = startup_api_state.clone();
                let durable_waiters = Arc::clone(&durable_waiters);
                let durable_streams = Arc::clone(&durable_streams);
                async move {
                    tracing::info!("on_startup hook: executing start_harvest_runtime");
                    // `start_harvest_runtime` returns a large future (clippy::large_futures under
                    // the workspace pedantic lints); box it to keep this closure's future small.
                    let res = Box::pin(start_harvest_runtime(&state, &slot, &api_state)).await;
                    // Durable routes answer 503 until the runtime is ready.
                    let limits = crate::durable_route::DurableRouteLimits {
                        waiters: durable_waiters,
                        streams: durable_streams,
                        max_chain_steps: durable_route_max_chain_steps,
                    };
                    // A stream without this URL polls the table.
                    let notify_url = |shard| api_state.sse_notification_url(shard).ok();
                    if res.is_ok() && !crate::durable_route::install(&state, limits, notify_url) {
                        tracing::warn!(
                            "on_startup hook: durable routes are off; the Harvest client or pool \
                             is missing"
                        );
                    }
                    match &res {
                        Ok(()) => tracing::info!(
                            "on_startup hook: start_harvest_runtime completed successfully"
                        ),
                        Err(e) => tracing::error!(
                            "on_startup hook: start_harvest_runtime failed with error: {:?}",
                            e
                        ),
                    }
                    res
                }
            })
            .on_shutdown(move || {
                let slot = Arc::clone(&shutdown_slot);
                let api_state = shutdown_api_state.clone();
                async move {
                    stop_harvest_runtime(slot, api_state).await;
                }
            });

        #[cfg(feature = "mcp")]
        let app = match mcp_routes {
            Some(routes) => app.routes(routes),
            None => app,
        };

        #[cfg(feature = "webhooks")]
        let app = if webhook_routes.is_empty() {
            app
        } else {
            app.routes(webhook_routes)
        };

        if let Some(path) = api_path {
            let ui_router = harvest_ui_router(api_state.clone());
            let router = harvest_api_router(api_state.clone()).nest("/ui", ui_router);
            // The layer stack and its load-bearing ordering live in
            // `apply_admin_auth_layers`, which the standalone mount path also
            // calls (issue #1608), so the two cannot drift. Only the tenant
            // binding layer (issue #1977) is always installed. It passes a
            // request with no verified tenant unchanged.
            let mut router = crate::api::apply_admin_auth_layers(
                router,
                &api_state,
                &crate::api::AdminAuthLayers {
                    api_tokens: api_tokens_enabled,
                    read_only_role: role_auth_enabled,
                    authorizer,
                    rate_limit: api_rate_limit,
                    roles,
                },
            );
            if let Some(mw) = api_middleware {
                router = mw(router);
            }
            #[cfg(feature = "oidc")]
            if let Some(login) = &oidc {
                router = crate::oidc::apply_oidc(router, login, api_tokens_enabled);
            }
            // `AppBuilder::nest` takes a `Router<AppState>`. The router is
            // `Router<()>`, so it declares the state type it never reads
            // (issue #1606). No handler in either router takes a `State`
            // extractor for it.
            app.nest(&path, router.with_state(()))
        } else {
            let _ = (api_tokens_enabled, authorizer, api_rate_limit, roles);
            app
        }
    }
}

/// The queue of the built-in webhook delivery workflow.
#[cfg(feature = "webhooks")]
const WEBHOOK_QUEUE: &str = "webhooks";

/// Declare the webhook queue, once.
#[cfg(feature = "webhooks")]
pub(super) fn ensure_webhook_queue(builder: &mut HarvestBuilder) {
    let queues = &mut builder.worker_config_mut().queues;
    if !queues.iter().any(|q| q == WEBHOOK_QUEUE) {
        queues.push(WEBHOOK_QUEUE.to_owned());
    }
}

/// The queues that the worker of this build declares.
///
/// The startup hook adds the webhook queue, so the list holds it too.
fn declared_worker_queues(builder: &HarvestBuilder) -> Vec<String> {
    #[allow(unused_mut)]
    let mut queues = builder.worker_config().queues.clone();
    #[cfg(feature = "webhooks")]
    if !queues.iter().any(|q| q == WEBHOOK_QUEUE) {
        queues.push(WEBHOOK_QUEUE.to_owned());
    }
    queues
}

/// The explicit switch of each Harvest runtime in this build.
///
/// A config that does not load gives no switch. The startup hook loads it
/// again and stops the boot with the error.
fn build_loop_switches(builder: &HarvestBuilder) -> crate::process_role::LoopSwitches {
    loop_switches_with_env(builder, &autumn_web::config::OsEnv)
}

/// [`build_loop_switches`] with an explicit environment.
pub(super) fn loop_switches_with_env(
    builder: &HarvestBuilder,
    env: &dyn autumn_web::config::Env,
) -> crate::process_role::LoopSwitches {
    let retention = builder.retention_config().enabled();
    HarvestRuntimeConfig::load_with_env(env).map_or_else(
        |_| HarvestRuntimeConfig::default().loop_switches(retention),
        |config| config.loop_switches(retention),
    )
}
