use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use autumn_web::AppState;
use autumn_web::config::AutumnConfig;
use autumn_web::plugin::Plugin;
#[cfg(feature = "connectors")]
use tokio_util::sync::CancellationToken;

use crate::api::HarvestApiState;
use crate::boot::dev_admin_api_is_open;
use crate::runner::{HarvestRunner, HarvestRunnerResources};
use autumn_harvest::builder::{HarvestBuilder, WorkerConfig};
use autumn_harvest::info::{ActivityInfo, DagInfo, WorkflowInfo};
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::worker::DbPool;

use super::build::loop_switches_with_env;
#[cfg(feature = "connectors")]
use super::connectors::ConnectorRuntimeHandle;
#[cfg(feature = "connectors")]
use super::connectors::UntunedDedupeBound;
#[cfg(feature = "connectors")]
use super::connectors::binding_stream_matches_adapter;
#[cfg(feature = "connectors")]
use super::connectors::first_duplicate_stream_target;
#[cfg(feature = "connectors")]
use super::connectors::first_shared_identity;
#[cfg(feature = "connectors")]
use super::connectors::first_shared_source;
#[cfg(feature = "connectors")]
use super::connectors::stop_connectors;
#[cfg(feature = "connectors")]
use super::connectors::untuned_dedupe_bound;
#[cfg(feature = "connectors")]
use super::connectors::workflow_infos_by_name;
use super::contract::AUTUMN_WEB_REQUIREMENT;
use super::contract::HARVEST_ROUTE_GROUP;
use super::contract::harvest_plugin_contract;
#[cfg(feature = "mcp")]
use super::mcp::mcp_tools_unprotected;
#[cfg(all(feature = "mcp", feature = "oidc"))]
use super::mcp::oidc_mcp_tool_gate;
#[cfg(feature = "mcp")]
use super::mcp::with_mcp_tool_roles;
use super::migrations::embedded_harvest_mode_violated;
use super::migrations::ensure_runtime_migrations;
use super::migrations::ensure_runtime_migrations_blocking;
use super::migrations::migration_registration_mode;
use super::shutdown::stop_harvest_runtime;
use super::startup::preferred_app_config;
#[cfg(not(feature = "sqlite"))]
use super::startup::resolve_harvest_pool;
use super::startup::transactional_client_workflows;
use super::{HarvestPlugin, HarvestRuntimeSlot};
use std::any::TypeId;

/// The declared range is the `autumn-web` requirement in `Cargo.toml`.
/// A dependency bump that skips the constant fails here.
#[test]
fn contract_range_matches_the_cargo_toml_requirement() {
    let manifest: toml::Table =
        toml::from_str(include_str!("../../Cargo.toml")).expect("the crate manifest parses");
    let requirement = manifest["dependencies"]["autumn-web"]
        .as_str()
        .expect("autumn-web is a plain version requirement");
    assert_eq!(AUTUMN_WEB_REQUIREMENT, requirement);
}

/// The contract accepts the `autumn-web` this crate compiles against.
/// Otherwise `AppBuilder::plugin` panics when an app mounts the plugin.
#[test]
fn contract_accepts_the_compiled_autumn_web() {
    use autumn_web::plugin_contract::{AUTUMN_WEB_VERSION, ContractVerdict, evaluate};

    let contract = HarvestPlugin::new()
        .contract()
        .expect("HarvestPlugin declares a contract");
    assert_eq!(contract, harvest_plugin_contract());
    assert_eq!(contract.plugin, "autumn-harvest-plugin");
    assert_eq!(
        contract.plugin_version.as_deref(),
        Some(env!("CARGO_PKG_VERSION"))
    );
    assert_eq!(contract.experimental_surfaces, Vec::<String>::new());
    assert_eq!(
        evaluate(&contract, AUTUMN_WEB_VERSION),
        ContractVerdict::Compatible
    );
}

/// The API rate limiter is off by default, and the builder keeps the
/// declared rates (issue #1827). `build` passes the field to
/// `apply_admin_auth_layers`, which the standalone suites exercise.
#[test]
fn api_rate_limit_is_off_by_default_and_kept_when_declared() {
    use crate::api_rate_limit::{ApiRateLimit, BucketRate};

    assert!(HarvestPlugin::new().api_rate_limit.is_none());

    let limit = ApiRateLimit::new(BucketRate::per_second(10), BucketRate::per_second(50));
    let plugin = HarvestPlugin::new().with_api_rate_limit(limit);
    let kept = plugin
        .api_rate_limit
        .expect("the builder keeps the limiter");
    assert_eq!(kept.mutating(), BucketRate::per_second(10));
    assert_eq!(kept.read(), BucketRate::per_second(50));
}

/// A `mount` list names Harvest routes by a stable group, not by the
/// Rust type path.
#[test]
fn harvest_routes_have_a_stable_group() {
    assert_eq!(HarvestPlugin::new().route_group(), "harvest");
    assert_eq!(HARVEST_ROUTE_GROUP, "harvest");
}

/// The build reads the worker override, so its tasks take it.
#[test]
fn the_build_switches_read_the_worker_override() {
    use crate::process_role::HarvestLoop;
    use autumn_web::config::MockEnv;

    let builder = HarvestBuilder::new();
    let env = MockEnv::new().with("AUTUMN_HARVEST__WORKER_ENABLED", "true");
    let switches = loop_switches_with_env(&builder, &env);
    assert_eq!(switches.explicit(HarvestLoop::Worker), Some(true));
    assert_eq!(switches.explicit(HarvestLoop::Batch), Some(true));
    assert_eq!(switches.explicit(HarvestLoop::Scheduler), None);

    // The default build keeps audit retention, so the role places the
    // janitor. `process_role` tests the build with retention off.
    assert!(builder.retention_config().enabled());
    assert_eq!(switches.explicit(HarvestLoop::Retention), None);

    // A config that does not load gives no worker switch.
    let bad = MockEnv::new().with("AUTUMN_HARVEST__WORKER_ENABLED", "maybe");
    let switches = loop_switches_with_env(&builder, &bad);
    assert_eq!(switches.explicit(HarvestLoop::Worker), None);
}

/// The range excludes the previous and the next `autumn-web` series.
#[test]
fn contract_rejects_other_autumn_web_series() {
    use autumn_web::plugin_contract::{ContractVerdict, evaluate};

    let contract = harvest_plugin_contract();
    for other in ["0.11.0", "0.13.0"] {
        assert!(
            matches!(evaluate(&contract, other), ContractVerdict::Incompatible(_)),
            "autumn-web {other} must be outside the declared range"
        );
    }
}

/// Issue #1812: the shutdown hook sets the drain, also with no runtime.
#[tokio::test]
async fn stop_harvest_runtime_sets_the_drain() {
    let api_state = HarvestApiState::new();
    let slot = Arc::new(Mutex::new(HarvestRuntimeSlot::default()));
    stop_harvest_runtime(slot, api_state.clone()).await;
    assert!(api_state.is_draining());
}

/// **Issue #1284.** The startup warning's predicate must be exact. It fires
/// for exactly one configuration: the one where `has_harvest_admin_access`
/// admits a caller with no credential. A warning for closed deployments is noise
/// that operators learn to scroll past. Silence for an open deployment is
/// the incident the warning prevents.
#[test]
fn dev_admin_api_is_open_only_without_a_boundary_in_the_dev_profile() {
    assert!(
        dev_admin_api_is_open("dev", false),
        "dev profile with no declared boundary is the open case"
    );
    assert!(
        !dev_admin_api_is_open("dev", true),
        "a declared boundary closes the dev profile"
    );
    for profile in [
        "prod",
        "staging",
        "test",
        "unknown",
        "",
        "development",
        "DEV",
    ] {
        assert!(
            !dev_admin_api_is_open(profile, false),
            "profile {profile:?} is not `dev` and stays fail-closed"
        );
        assert!(!dev_admin_api_is_open(profile, true));
    }
}

/// Issue #1802: the predicate is true exactly when a caller with no
/// credential reaches a mutating route. A declared boundary makes it false.
#[test]
fn unauthenticated_mutations_are_open_only_for_dev_or_the_opt_out() {
    use crate::boot::unauthenticated_mutations_open;
    assert!(unauthenticated_mutations_open("dev", false, false));
    assert!(unauthenticated_mutations_open("prod", false, true));
    assert!(unauthenticated_mutations_open("unknown", false, true));
    assert!(!unauthenticated_mutations_open("dev", true, false));
    assert!(!unauthenticated_mutations_open("prod", true, true));
    for profile in ["prod", "staging", "unknown", "", "DEV", "development"] {
        assert!(
            !unauthenticated_mutations_open(profile, false, false),
            "profile {profile:?} fails closed with no opt-out"
        );
    }
}

/// Issue #1802: the opt-out warning fires only when the opt-out, and not
/// the `dev` profile, opens the mutating routes.
#[test]
fn mutation_opt_out_warning_fires_only_when_the_opt_out_opens_the_routes() {
    #[derive(Clone, Default)]
    struct Buf(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buf {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Buf {
        type Writer = Self;
        fn make_writer(&'a self) -> Self {
            self.clone()
        }
    }
    let capture = |profile: &str, boundary: bool, opt_out: bool| {
        let buf = Buf::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(buf.clone())
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            crate::boot::warn_if_mutation_opt_out_is_open(profile, boundary, opt_out);
        });
        let bytes = buf.0.lock().unwrap().clone();
        String::from_utf8_lossy(&bytes).into_owned()
    };
    let marker = "allow_unauthenticated_mutations is set";
    for profile in ["prod", "unknown", "staging"] {
        assert!(capture(profile, false, true).contains(marker), "{profile}");
    }
    for (profile, boundary, opt_out) in [
        ("prod", true, true),
        ("prod", false, false),
        ("dev", false, true),
        ("dev", false, false),
    ] {
        assert!(
            !capture(profile, boundary, opt_out).contains(marker),
            "{profile} boundary={boundary} opt_out={opt_out}"
        );
    }
}

#[cfg(not(feature = "sqlite"))]
use crate::AppDbPool;
use crate::HarvestDbPool;
use crate::config::{
    HarvestDatabaseConfig, HarvestMode, HarvestOutboxConfig, HarvestRuntimeConfig,
};
use crate::runner::injected_runtime_state;
use autumn_harvest::dag::DagBuilder;
use autumn_harvest::policy::Schedule;
use autumn_web::config::DatabaseConfig;

/// An `AutumnConfig` naming `url`, or naming no database when `None`.
fn config_naming(url: Option<&str>) -> AutumnConfig {
    AutumnConfig {
        database: DatabaseConfig {
            url: url.map(str::to_owned),
            ..DatabaseConfig::default()
        },
        ..AutumnConfig::default()
    }
}

#[test]
fn the_app_s_own_config_wins_over_the_ambient_one() {
    // The whole point of reading `state.config()`: a `ConfigLoader` the
    // embedder installed must not be silently overridden by `autumn.toml`
    // or `AUTUMN_*`. This is the dev runtime's case.
    let chosen = preferred_app_config(
        config_naming(Some("postgres://loader/db")),
        Some(config_naming(Some("postgres://ambient/db"))),
    );
    assert_eq!(chosen.database.url.as_deref(), Some("postgres://loader/db"));
}

#[test]
fn the_ambient_config_fills_in_when_the_app_names_no_database() {
    // Regression: `autumn_web::test::TestApp` starts from
    // `AutumnConfig::default()`. `AppState::config_arc` falls back to a
    // default when no config extension is present. A harness that supplies
    // its database another way then has an empty `database.url`, while the
    // process environment still carries it. Reading only `state.config()`
    // broke those suites with "requires database.url when harvest.mode is
    // embedded".
    let chosen = preferred_app_config(
        config_naming(None),
        Some(config_naming(Some("postgres://ambient/db"))),
    );
    assert_eq!(
        chosen.database.url.as_deref(),
        Some("postgres://ambient/db")
    );
}

#[test]
fn no_database_anywhere_still_reports_the_real_invariant() {
    // The fallback may only ever ADD a URL. With neither source naming one
    // the caller must still fail with the embedded-mode message, not with
    // something about configuration precedence.
    let chosen = preferred_app_config(config_naming(None), Some(config_naming(None)));
    assert!(chosen.database.url.is_none());

    let chosen = preferred_app_config(config_naming(None), None);
    assert!(chosen.database.url.is_none());
}

/// Shutting a fleet of connectors down must not serialize their drains.
///
/// Deliberately *not* a wall-clock threshold. The first connector's drain
/// depends on the cancellation of the second. A cancel-then-await-one-at-a-time
/// shutdown can never satisfy that dependency. The second cancellation
/// still waits behind the first connector's `await`. So the shutdown
/// deadlocks and the timeout fires. A real fleet risks this deadlock in
/// slow motion, and here it either happens or it does not.
#[cfg(feature = "connectors")]
#[tokio::test]
async fn every_connector_is_cancelled_before_any_drain_is_awaited() {
    let (second_cancelled_tx, second_cancelled_rx) = tokio::sync::oneshot::channel::<()>();

    let first_shutdown = CancellationToken::new();
    let first = ConnectorRuntimeHandle {
        shutdown: first_shutdown.clone(),
        handle: tokio::spawn(async move {
            first_shutdown.cancelled().await;
            // Stand-in for "this drain outlives the next connector's
            // cancellation". That is true of any real drain that still
            // runs when the next connector gets its stop.
            let _ = second_cancelled_rx.await;
        }),
    };

    let second_shutdown = CancellationToken::new();
    let second = ConnectorRuntimeHandle {
        shutdown: second_shutdown.clone(),
        handle: tokio::spawn(async move {
            second_shutdown.cancelled().await;
            let _ = second_cancelled_tx.send(());
        }),
    };

    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        stop_connectors(vec![first, second]),
    )
    .await
    .expect(
        "shutdown must cancel every connector before awaiting any of their drains; \
         awaiting one at a time leaves later connectors running — and consuming — \
         for the whole of the earlier ones' bounded drains",
    );
}

fn fake_workflow_info() -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name: "echo",
        module: "tests",
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        execution_timeout: None,
        chain_execution_timeout: None,
        concurrency: None,

        debounce: None,
        batch: None,
        throttle: None,
        max_input_bytes: None,
        sla: None,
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

fn fake_activity_info() -> ActivityInfo {
    ActivityInfo {
        name: "echo_activity",
        module: "tests",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    }
}

fn fake_dag_info() -> DagInfo {
    fn build(_dag: &mut DagBuilder) {}

    DagInfo {
        name: "daily",
        module: "tests",
        schedule: Some(Schedule::Manual),
        catchup: false,
        max_active_runs: 1,
        default_queue: Some("default"),
        builder: build,
        workflow_handler: None,
        jitter: ::std::time::Duration::ZERO,
        overlap_policy: autumn_harvest::OverlapPolicy::Skip,
        buffer_all_max: 100,
        owner: None,
        runbook_url: None,
        severity: None,
        mcp: false,
        execution_timeout: None,
        sla: None,
    }
}

/// Issue #763: `transactional_client_workflows` drops exactly the names in
/// `registered_dag_names` and keeps every other registered workflow. That
/// mirrors the `HarvestApiRuntime::is_registered_dag` check of the HTTP
/// start route.
#[test]
fn transactional_client_workflows_excludes_registered_dag_names() {
    let plain = fake_workflow_info();
    let dag_shadow = WorkflowInfo {
        name: "daily",
        ..fake_workflow_info()
    };
    let registered_dags: HashSet<String> = HashSet::from(["daily".to_string()]);

    let kept = transactional_client_workflows([&plain, &dag_shadow].into_iter(), &registered_dags);

    let kept_names: Vec<&str> = kept.iter().map(|w| w.name).collect();
    assert_eq!(
        kept_names,
        vec!["echo"],
        "the DAG-shadow WorkflowInfo (name \"daily\", present in \
         registered_dag_names) must be excluded so a caller naming it hits the \
         same 'not registered' rejection as any other unregistered workflow \
         name -- never a silent bypass of trigger_unified_dag's pause / \
         max_active_runs admission checks"
    );
}

/// With no DAGs registered, every workflow passes through unchanged. The
/// filter must not cut out ordinary workflows.
#[test]
fn transactional_client_workflows_keeps_everything_when_no_dags_registered() {
    let a = fake_workflow_info();
    let b = WorkflowInfo {
        name: "other",
        ..fake_workflow_info()
    };
    let registered_dags: HashSet<String> = HashSet::new();

    let kept = transactional_client_workflows([&a, &b].into_iter(), &registered_dags);

    let kept_names: Vec<&str> = kept.iter().map(|w| w.name).collect();
    assert_eq!(kept_names, vec!["echo", "other"]);
}

#[cfg(feature = "webhooks")]
fn fake_webhook_trigger(
    name: &'static str,
    path: &'static str,
) -> autumn_harvest::webhook_trigger::WebhookTriggerInfo {
    // Must match `WebhookHandlerFn`'s Result-returning signature.
    #[allow(clippy::unnecessary_wraps)]
    fn dispatch(
        _ctx: &autumn_harvest::webhook_trigger::WebhookCtx,
        _payload: &serde_json::Value,
    ) -> Result<autumn_harvest::WorkflowId, autumn_harvest::webhook_trigger::WebhookHandlerError>
    {
        Ok(autumn_harvest::WorkflowId::new("wf"))
    }

    autumn_harvest::webhook_trigger::WebhookTriggerInfo {
        name,
        module: "tests",
        path,
        target: autumn_harvest::webhook_trigger::WebhookTarget::Starts { workflow: "echo" },
        handler: dispatch,
        queue: None,
    }
}

#[test]
fn workflow_log_persistence_threads_the_policy_into_the_built_harvest() {
    // Issue #790: the durable log sink lives on `HarvestBuilder`.
    // `HarvestPlugin` holds its builder privately behind a hand-picked
    // forwarder set. Without this forwarder, a plugin-wired app has NO way
    // to turn the feature on. That is the primary documented deployment
    // shape, and every doc snippet shows it.
    let built = HarvestPlugin::new()
        .workflow_log_persistence(
            autumn_harvest::WorkflowLogPolicy::new()
                .with_max_lines(7)
                .with_max_message_bytes(64),
        )
        .builder
        .try_build()
        .expect("builder must build");

    let policy = built
        .workflow_log_policy
        .expect("the forwarded policy must reach BuiltHarvest");
    assert_eq!(policy.max_lines(), 7);
    assert_eq!(policy.max_message_bytes(), 64);
}

#[test]
fn workflow_log_persistence_is_off_unless_the_forwarder_is_called() {
    // The AC6 opt-in boundary: absent the call the sink is disabled and
    // `ctx.logger()` is byte-for-byte today's tracing-only behaviour.
    let built = HarvestPlugin::new()
        .builder
        .try_build()
        .expect("builder must build");
    assert!(built.workflow_log_policy.is_none());
}

#[cfg(feature = "webhooks")]
#[test]
fn webhooks_accumulates_across_repeated_calls() {
    // PR #918: `.webhooks` used to *replace* rather than extend, unlike
    // `.workflows` / `.activities` / `.queries` / `.updates`. So a second
    // call from a separate module silently dropped the first call's
    // bindings.
    let plugin = HarvestPlugin::new()
        .webhooks(vec![fake_webhook_trigger("a", "/hooks/a")])
        .webhooks(vec![fake_webhook_trigger("b", "/hooks/b")]);
    assert_eq!(
        plugin.webhook_triggers.len(),
        2,
        "both .webhooks() calls must be preserved"
    );
    let paths: Vec<_> = plugin
        .webhook_triggers
        .iter()
        .map(|t| t.path)
        .collect::<Vec<_>>();
    assert!(paths.contains(&"/hooks/a"));
    assert!(paths.contains(&"/hooks/b"));
}

fn test_pool(database_url: &str, pool_size: usize) -> DbPool {
    crate::state::create_postgres_pool(&DatabaseConfig {
        url: Some(database_url.to_owned()),
        pool_size,
        ..DatabaseConfig::default()
    })
    .expect("test pool config should build")
    .expect("test pool should exist")
}

#[test]
fn harvest_plugin_accumulates_registrations_fluently() {
    let plugin = HarvestPlugin::new()
        .workflows(vec![fake_workflow_info()])
        .activities(vec![fake_activity_info()])
        .dags(vec![fake_dag_info()])
        .state(String::from("haunted"))
        .worker(WorkerConfig::default().with_queues(["harvest"]))
        .api("/api/harvest");

    assert_eq!(plugin.builder.workflow_count(), 1);
    assert_eq!(plugin.builder.activity_count(), 1);
    assert_eq!(plugin.builder.dag_count(), 1);
    assert_eq!(plugin.api_path.as_deref(), Some("/api/harvest"));

    let built = plugin.builder.build();
    assert_eq!(
        built.worker_config().queues.first().map(String::as_str),
        Some("harvest")
    );
    assert_eq!(built.state::<String>().map(String::as_str), Some("haunted"));
}

#[test]
fn harvest_plugin_api_with_auth_sets_path_and_middleware() {
    let plugin =
        HarvestPlugin::new().api_with_auth("/api", autumn_web::auth::RequireAuth::new("test"));

    assert_eq!(plugin.api_path.as_deref(), Some("/api"));
    assert!(plugin.api_middleware.is_some());
}

#[cfg(feature = "mcp")]
#[test]
fn harvest_plugin_api_with_auth_also_sets_mcp_tool_middleware() {
    let plugin =
        HarvestPlugin::new().api_with_auth("/api", autumn_web::auth::RequireAuth::new("test"));

    assert!(
        plugin.mcp_tool_middleware.is_some(),
        "api_with_auth must configure the same layer for generated MCP tool routes"
    );
}

#[test]
fn with_roles_sets_the_role_set() {
    let plugin = HarvestPlugin::new();
    assert!(plugin.roles.is_none());
    let plugin = plugin.with_roles(crate::roles::HarvestRoles::builtin());
    assert!(plugin.roles.is_some());
}

/// Issue #1978: with custom roles, a tool route needs a role whose scope
/// fits the method.
#[cfg(feature = "mcp")]
#[tokio::test]
async fn mcp_tool_routes_get_the_role_gate() {
    use autumn_web::reexports::axum;
    use tower::ServiceExt;

    let state = HarvestApiState::new();
    assert!(with_mcp_tool_roles(None, None, &state).is_none());
    let gate = with_mcp_tool_roles(None, Some(crate::roles::HarvestRoles::builtin()), &state)
        .expect("roles add a gate");
    let tool: axum::routing::MethodRouter<AppState> =
        axum::routing::get(|| async { "status" }).post(|| async { "start" });
    let app = axum::Router::new()
        .route("/tool", gate(tool))
        .with_state(AppState::for_test());
    let call = |method: axum::http::Method, role: Option<&'static str>| {
        let app = app.clone();
        async move {
            let mut request = axum::http::Request::builder()
                .method(method)
                .uri("/tool")
                .body(axum::body::Body::empty())
                .expect("request");
            if let Some(role) = role {
                request
                    .extensions_mut()
                    .insert(crate::roles::RoleGrant::new([role]));
            }
            app.oneshot(request).await.expect("served").status()
        }
    };
    let ok = axum::http::StatusCode::OK;
    let forbidden = axum::http::StatusCode::FORBIDDEN;
    let viewer = Some(crate::roles::ROLE_VIEWER);
    let operator = Some(crate::roles::ROLE_OPERATOR);
    assert_eq!(call(axum::http::Method::GET, viewer).await, ok);
    assert_eq!(call(axum::http::Method::POST, viewer).await, forbidden);
    assert_eq!(call(axum::http::Method::POST, operator).await, ok);
    assert_eq!(call(axum::http::Method::GET, None).await, forbidden);
}

#[cfg(feature = "oidc")]
fn oidc_login() -> crate::oidc::OidcLogin {
    let provider = crate::oidc::OAuth2ProviderConfig {
        client_id: "c".to_string(),
        client_secret: "s".to_string(),
        authorize_url: "https://idp.example.com/authorize".to_string(),
        token_url: "https://idp.example.com/token".to_string(),
        userinfo_url: None,
        redirect_uri: "https://h.example.com/api/auth/oidc/callback".to_string(),
        scope: "openid".to_string(),
        issuer: Some("https://idp.example.com".to_string()),
        jwks_url: Some("https://idp.example.com/jwks".to_string()),
        discovery_url: None,
    };
    crate::oidc::OidcLogin::new(
        provider,
        crate::roles::HarvestRoles::builtin(),
        crate::roles::ClaimRoleMap::new(),
    )
    .expect("valid login")
}

/// Issue #1978: under OIDC, each tool route needs a live principal and a
/// role whose scope fits the method.
#[cfg(all(feature = "mcp", feature = "oidc"))]
#[tokio::test]
async fn api_with_oidc_gates_generated_tool_routes() {
    use autumn_web::reexports::axum;
    use tower::ServiceExt;

    let gate = oidc_mcp_tool_gate(HarvestApiState::new(), oidc_login());
    let tool: axum::routing::MethodRouter<AppState> =
        axum::routing::get(|| async { "status" }).post(|| async { "start" });
    let app = axum::Router::new()
        .route("/tool", gate(tool))
        .with_state(AppState::for_test());
    let call = |method: axum::http::Method, role: Option<&'static str>| {
        let app = app.clone();
        async move {
            let mut request = axum::http::Request::builder()
                .method(method)
                .uri("/tool")
                .body(axum::body::Body::empty())
                .expect("request");
            if let Some(role) = role {
                request
                    .extensions_mut()
                    .insert(crate::roles::RoleGrant::new([role]));
            }
            app.oneshot(request).await.expect("served").status()
        }
    };
    let viewer = Some(crate::roles::ROLE_VIEWER);
    let operator = Some(crate::roles::ROLE_OPERATOR);
    assert_eq!(
        call(axum::http::Method::POST, None).await,
        axum::http::StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        call(axum::http::Method::GET, viewer).await,
        axum::http::StatusCode::OK
    );
    assert_eq!(
        call(axum::http::Method::POST, viewer).await,
        axum::http::StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(axum::http::Method::POST, operator).await,
        axum::http::StatusCode::OK
    );
}

#[cfg(feature = "oidc")]
#[test]
fn api_with_oidc_replaces_the_legacy_read_only_role() {
    let plugin =
        HarvestPlugin::new().api_with_role_auth("/api", autumn_web::auth::RequireAuth::new("test"));
    assert!(plugin.role_auth_enabled);
    let plugin = plugin.api_with_oidc("/api", oidc_login());
    assert!(!plugin.role_auth_enabled);
}

#[cfg(feature = "oidc")]
#[test]
fn api_with_oidc_takes_its_roles_and_yields_to_host_auth() {
    let plugin = HarvestPlugin::new()
        .api_with_auth("/old", autumn_web::auth::RequireAuth::new("test"))
        .api_with_oidc("/api", oidc_login());
    assert_eq!(plugin.api_path.as_deref(), Some("/api"));
    assert!(plugin.api_middleware.is_none());
    assert!(plugin.oidc.is_some());
    // `build` takes the roles from the login. `with_roles` stays unset.
    assert!(plugin.roles.is_none());

    // Host auth replaces the login, and with it the login's roles.
    let plugin = plugin.api_with_auth("/api", autumn_web::auth::RequireAuth::new("test"));
    assert!(plugin.oidc.is_none());
    assert!(plugin.roles.is_none());
    assert!(plugin.api_middleware.is_some());
}

/// Regression test (issue #597, PR #908): `mcp_tools()` combined
/// with no `api_with_auth(..)` must be flagged so the generated tool
/// routes' unauthenticated-at-their-own-path gap is never silent.
#[cfg(feature = "mcp")]
#[test]
fn mcp_tools_unprotected_flags_enabled_without_middleware_only() {
    assert!(mcp_tools_unprotected(true, false));
    assert!(!mcp_tools_unprotected(true, true));
    assert!(!mcp_tools_unprotected(false, false));
    assert!(!mcp_tools_unprotected(false, true));
}

/// Issue #608: read-path payload decoding is a deliberate, explicit
/// opt-in (mirrors the `mcp_tools()` const-fn flag precedent). The flag
/// must default off so a plugin that never mentions it produces
/// byte-for-byte identical responses to today.
#[test]
fn decode_payloads_on_read_flag_defaults_off_and_sets_on_builder() {
    let plugin = HarvestPlugin::new();
    assert!(
        !plugin.decode_payloads_on_read,
        "decode_payloads_on_read must default to false (issue #608 AC1)"
    );

    let plugin = plugin.decode_payloads_on_read();
    assert!(
        plugin.decode_payloads_on_read,
        "HarvestPlugin::decode_payloads_on_read() must set the opt-in flag"
    );
}

/// The synthetic liveness canary (issue #796) is off by default. A plugin
/// that never calls `synthetic_canary` keeps a byte-for-byte identical
/// runtime (AC1). The opt-in stores the config.
#[test]
fn synthetic_canary_defaults_off_and_sets_on_builder() {
    let plugin = HarvestPlugin::new();
    assert!(
        plugin.canary_config.is_none(),
        "canary must default off (issue #796 AC1)"
    );

    let cfg = crate::canary::CanaryConfig::new(std::time::Duration::from_secs(30))
        .with_queues(vec!["email".to_string()]);
    let plugin = plugin.synthetic_canary(cfg);
    let stored = plugin
        .canary_config
        .as_ref()
        .expect("synthetic_canary() must store the config");
    assert_eq!(stored.queues(), &["email".to_string()]);
}

/// The SQLite build serves the canary, so no check of it refuses the
/// option.
#[cfg(feature = "sqlite")]
#[test]
fn synthetic_canary_is_not_refused_on_sqlite() {
    let cfg = crate::canary::CanaryConfig::new(std::time::Duration::from_secs(30));
    let refused: Vec<_> = HarvestPlugin::new()
        .synthetic_canary(cfg)
        .sqlite_option_checks()
        .into_iter()
        .filter(|check| check.set)
        .collect();
    assert!(refused.is_empty(), "{refused:?}");
}

/// Issue #679: the rolled-up status thresholds default to the starter
/// values and are overridable via the builder.
#[test]
fn status_thresholds_default_and_override_on_builder() {
    let plugin = HarvestPlugin::new();
    assert_eq!(plugin.status_thresholds.dlq_critical_total, 100);

    let custom = crate::status_summary::StatusThresholds {
        dlq_critical_total: 7,
        ..crate::status_summary::StatusThresholds::default()
    };
    let plugin = plugin.with_status_thresholds(custom);
    assert_eq!(
        plugin.status_thresholds.dlq_critical_total, 7,
        "HarvestPlugin::with_status_thresholds() must override the thresholds"
    );
}

#[test]
fn harvest_plugin_build_registers_startup_and_shutdown_hooks() {
    let app = autumn_web::app().plugin(
        HarvestPlugin::new()
            .workflows(vec![fake_workflow_info()])
            .worker(WorkerConfig::default())
            .api("/api/harvest"),
    );

    assert!(app.has_plugin(std::any::type_name::<HarvestPlugin>()));
}

/// Under `strict_config`, an undeclared `[harvest]` table stops the boot.
/// The `prod` profile turns that check on since autumn-web 0.9.
#[test]
fn harvest_plugin_build_declares_the_harvest_config_section() {
    let app = autumn_web::app().plugin(HarvestPlugin::new().workflows(vec![fake_workflow_info()]));

    assert!(app.has_config_section(crate::config::HARVEST_CONFIG_ROOT));
}

#[tokio::test]
async fn harvest_runner_rejects_classic_dags_without_unified_handler() {
    let built = HarvestBuilder::new().dags(vec![fake_dag_info()]).build();
    let pool = test_pool("postgres://harvest:harvest@localhost:5432/harvest", 4);
    let result = HarvestRunner::start(
        built,
        &HarvestRuntimeConfig {
            mode: HarvestMode::External,
            worker_enabled: Some(false),
            scheduler_enabled: Some(false),
            database: HarvestDatabaseConfig {
                url: Some("postgres://harvest:harvest@localhost:5432/harvest".to_string()),
            },
            outbox: HarvestOutboxConfig::default(),
            batch: crate::config::HarvestBatchConfig::default(),
            readiness: crate::config::HarvestReadinessConfig::default(),
            // Deliberately the DEFAULT action (`warn`), not `off`. The
            // classic-DAG rejection is pure configuration validation.
            // `start` runs it BEFORE the issue-#1128 orphan gate. So this
            // `--lib` test stays DB-free with the gate fully enabled. If the
            // rejection ever moved back behind the gate, this test would
            // start reaching for a database it has no access to.
            startup: crate::config::HarvestStartupConfig::default(),
            redis: crate::config::HarvestRedisConfig::default(),
            retention: crate::config::HarvestRetentionConfig::default(),
            worker: crate::config::HarvestWorkerConfig::default(),
            tls: crate::config::HarvestTlsConfig::default(),
        },
        HarvestRunnerResources::new(pool),
    )
    .await;

    let Err(err) = result else {
        panic!("classic DAG runtime should be rejected before startup");
    };
    assert!(
        err.to_string().contains("classic DAG"),
        "error should identify unsupported classic DAG configuration: {err}"
    );
}

#[test]
fn injected_runtime_state_contains_app_state() {
    let state = AppState::for_test();
    let harvest_pool = test_pool("postgres://harvest:harvest@localhost:5432/harvest", 4);
    let injected = injected_runtime_state(
        Some(state.clone()),
        None,
        HarvestDbPool::from(harvest_pool),
        ShardRouter::single(),
    );
    let stored = injected
        .get(&TypeId::of::<AppState>())
        .and_then(|value| value.downcast_ref::<AppState>())
        .expect("app state should be injected");

    assert_eq!(stored.profile(), state.profile());
}

// An `AppState` around a Postgres app pool. Under `sqlite` the app pool
// is a SQLite pool (issue #2467).
#[cfg(not(feature = "sqlite"))]
#[test]
fn harvest_plugin_embedded_mode_reuses_app_pool() {
    let app_pool = test_pool("postgres://app:app@localhost:5432/app", 3);
    let state = AppState::for_test().with_pool(app_pool);
    let config = HarvestRuntimeConfig::default();

    let harvest_pool =
        resolve_harvest_pool(&state, &config).expect("embedded mode should reuse app pool");

    assert_eq!(harvest_pool.status().max_size, 3);
}

// An `AppState` around a Postgres app pool. Under `sqlite` the app pool
// is a SQLite pool (issue #2467).
#[cfg(not(feature = "sqlite"))]
#[test]
fn harvest_plugin_split_mode_builds_dedicated_harvest_pool() {
    let app_pool = test_pool("postgres://app:app@localhost:5432/app", 3);
    let state = AppState::for_test().with_pool(app_pool.clone());
    let config = HarvestRuntimeConfig {
        mode: HarvestMode::Split,
        database: HarvestDatabaseConfig {
            url: Some("postgres://harvest:harvest@localhost:5432/harvest".to_owned()),
        },
        ..HarvestRuntimeConfig::default()
    };

    let harvest_pool = resolve_harvest_pool(&state, &config)
        .expect("split mode should resolve a dedicated harvest pool");

    assert_eq!(app_pool.status().max_size, 3);
    assert_eq!(harvest_pool.status().max_size, 10);
}

// An `AppState` around a Postgres app pool. Under `sqlite` the app pool
// is a SQLite pool (issue #2467).
#[cfg(not(feature = "sqlite"))]
#[test]
fn injected_runtime_state_contains_explicit_app_and_harvest_pool_roles() {
    let app_pool = test_pool("postgres://app:app@localhost:5432/app", 3);
    let harvest_pool = test_pool("postgres://harvest:harvest@localhost:5432/harvest", 7);
    let app_state = AppState::for_test().with_pool(app_pool.clone());
    let injected = injected_runtime_state(
        Some(app_state),
        Some(app_pool),
        HarvestDbPool::from(harvest_pool),
        ShardRouter::single(),
    );

    let app_db = injected
        .get(&TypeId::of::<AppDbPool>())
        .and_then(|value| value.downcast_ref::<AppDbPool>())
        .expect("app db pool should be injected");
    let harvest_db = injected
        .get(&TypeId::of::<HarvestDbPool>())
        .and_then(|value| value.downcast_ref::<HarvestDbPool>())
        .expect("harvest db pool should be injected");
    let legacy_harvest_db = injected
        .get(&TypeId::of::<DbPool>())
        .and_then(|value| value.downcast_ref::<DbPool>())
        .expect("legacy harvest db pool should still be injected");

    assert_eq!(app_db.status().max_size, 3);
    assert_eq!(harvest_db.status().max_size, 7);
    assert_eq!(legacy_harvest_db.status().max_size, 7);
}

// An `AppState` around a Postgres app pool. Under `sqlite` the app pool
// is a SQLite pool (issue #2467).
#[cfg(not(feature = "sqlite"))]
#[test]
fn harvest_plugin_external_mode_builds_dedicated_harvest_pool() {
    let app_pool = test_pool("postgres://app:app@localhost:5432/app", 3);
    let state = AppState::for_test().with_pool(app_pool);
    let config = HarvestRuntimeConfig {
        mode: HarvestMode::External,
        worker_enabled: Some(false),
        scheduler_enabled: Some(false),
        database: HarvestDatabaseConfig {
            url: Some("postgres://harvest:harvest@localhost:5432/harvest".to_owned()),
        },
        outbox: HarvestOutboxConfig::default(),
        batch: crate::config::HarvestBatchConfig::default(),
        readiness: crate::config::HarvestReadinessConfig::default(),
        startup: crate::config::HarvestStartupConfig::default(),
        redis: crate::config::HarvestRedisConfig::default(),
        retention: crate::config::HarvestRetentionConfig::default(),
        worker: crate::config::HarvestWorkerConfig::default(),
        tls: crate::config::HarvestTlsConfig::default(),
    };

    let harvest_pool = resolve_harvest_pool(&state, &config)
        .expect("external mode should resolve a dedicated harvest pool");

    assert_eq!(harvest_pool.status().max_size, 10);
}

/// Fixture for the two TLS tests: a `Split`-mode `AutumnConfig` /
/// `HarvestRuntimeConfig` pair. Its **Harvest** database URL requires TLS
/// (`sslmode=require`) and points at a port with no listener.
/// `127.0.0.1:1` refuses the connection almost instantly on every
/// platform. So these tests are hermetic and fast, with no real
/// TLS-enabled Postgres server. The "`block_on` from within a runtime"
/// hazard fires when `autumn_web::migrate` reaches its rustls connection
/// path, before any network I/O. So the reachability of the target does
/// not matter here.
///
/// `Split` (rather than `Embedded`) is load bearing. Autumn owns the
/// application database's migrations through `plugin_migrations`. So the
/// plugin itself migrates *only* a dedicated Harvest database. That mode
/// alone reaches the connection path of this regression. Under `Embedded`,
/// `ensure_runtime_migrations_blocking` returns before connecting, and both
/// tests would pass vacuously.
fn tls_url_fixture() -> (AutumnConfig, HarvestRuntimeConfig) {
    let app_config = AutumnConfig {
        database: DatabaseConfig {
            url: Some("postgres://user:pass@127.0.0.1:1/app".to_owned()),
            ..DatabaseConfig::default()
        },
        ..AutumnConfig::default()
    };
    let harvest_config = HarvestRuntimeConfig {
        mode: HarvestMode::Split,
        database: crate::config::HarvestDatabaseConfig {
            url: Some("postgres://user:pass@127.0.0.1:1/harvest?sslmode=require".to_owned()),
        },
        ..HarvestRuntimeConfig::default()
    };
    (app_config, harvest_config)
}

/// Migration-only commands build plugins without running startup hooks, so
/// invalid Harvest configuration must fail during registration rather than
/// silently producing an incomplete migration plan.
#[test]
#[should_panic(expected = "cannot register Harvest migrations: configuration error: bad mode")]
fn migration_registration_rejects_unreadable_harvest_config() {
    migration_registration_mode(Err(autumn_web::config::ConfigError::Validation(
        "bad mode".to_owned(),
    )));
}

/// The pinned-mode backstop (issue #1291), unit-tested at the pure
/// predicate both `register_plugin_migrations` and
/// `start_harvest_runtime` share.
#[test]
fn embedded_harvest_mode_violated_only_when_required_and_not_embedded() {
    assert!(!embedded_harvest_mode_violated(
        false,
        HarvestMode::Embedded
    ));
    assert!(!embedded_harvest_mode_violated(false, HarvestMode::Split));
    assert!(!embedded_harvest_mode_violated(
        false,
        HarvestMode::External
    ));
    assert!(!embedded_harvest_mode_violated(true, HarvestMode::Embedded));
    assert!(embedded_harvest_mode_violated(true, HarvestMode::Split));
    assert!(embedded_harvest_mode_violated(true, HarvestMode::External));
}

/// Pins the ownership split itself. Under `Embedded` the plugin migrates
/// nothing, because Autumn applied the registered sets during
/// `setup_database`. So the body returns `Ok` **without** dialling the
/// database. A URL that would fail to connect proves it. That is why
/// `tls_url_fixture` must use `Split`.
#[test]
fn embedded_mode_migrates_nothing_and_never_connects() {
    let app_config = AutumnConfig {
        database: DatabaseConfig {
            url: Some("postgres://user:pass@127.0.0.1:1/app".to_owned()),
            ..DatabaseConfig::default()
        },
        ..AutumnConfig::default()
    };
    let harvest_config = HarvestRuntimeConfig {
        mode: HarvestMode::Embedded,
        ..HarvestRuntimeConfig::default()
    };

    let result = ensure_runtime_migrations_blocking("dev", &app_config, &harvest_config);

    assert!(
        result.is_ok(),
        "embedded mode must short-circuit before connecting: {result:?}"
    );
}

/// The one invariant that Autumn cannot check. `Embedded` means "Harvest
/// lives in the application database". So with no `database.url`, no
/// Harvest storage exists. Failing here beats a missing-table error deep
/// in the first workflow start.
#[test]
fn embedded_mode_without_a_database_url_is_rejected() {
    let harvest_config = HarvestRuntimeConfig {
        mode: HarvestMode::Embedded,
        ..HarvestRuntimeConfig::default()
    };

    let result =
        ensure_runtime_migrations_blocking("dev", &AutumnConfig::default(), &harvest_config);

    assert!(
        result.is_err(),
        "embedded mode with no database.url must be rejected: {result:?}"
    );
}

/// Pins the autumn-web 0.7 upstream fix behind the wrapper's original
/// rationale (issue #1232). The synchronous migration body is now safe to
/// call *directly* from an async task, even against a TLS-requiring URL.
/// A `#[tokio::test]` gives that shape, as the real `on_startup` hook does.
/// Under 0.6, the rustls branch reused this task's own runtime handle. It
/// panicked with "Cannot start a runtime from within a runtime". 0.7 runs
/// connect and body on a fresh thread that has never entered a runtime.
///
/// `ensure_runtime_migrations` still wraps this in `spawn_blocking`, now
/// purely so the blocking `join()` never stalls an async worker thread.
/// If a future autumn-web reintroduces the ambient-runtime dependency,
/// this test fails loudly here instead of at a customer's startup.
#[tokio::test]
async fn migration_body_is_safe_to_call_directly_from_an_async_context() {
    let (app_config, harvest_config) = tls_url_fixture();

    let result = ensure_runtime_migrations_blocking("dev", &app_config, &harvest_config);

    assert!(
        result.is_err(),
        "127.0.0.1:1 refuses the connection, so this must return an ordinary \
         error rather than panicking the calling task: {result:?}"
    );
}

/// Regression test for `ensure_runtime_migrations` on a TLS-enabled
/// Postgres. An async context must call it safely against a TLS-requiring
/// database URL. That replicates the real `start_harvest_runtime` /
/// `on_startup` call site. Before the fix, this panicked the calling task
/// instead of returning an ordinary connection error.
#[tokio::test]
async fn ensure_runtime_migrations_does_not_panic_on_a_tls_requiring_database_url() {
    let (app_config, harvest_config) = tls_url_fixture();

    let result = ensure_runtime_migrations("dev", &app_config, &harvest_config).await;

    assert!(
        result.is_err(),
        "127.0.0.1:1 refuses the connection, so this must fail cleanly with an \
         ordinary error rather than panicking the calling task: {result:?}"
    );
}

#[test]
fn harvest_plugin_forwards_updates_and_queries_to_builder() {
    // Issue #597 gap-fill: #[update(..., mcp)] handlers must reach the
    // builder through the plugin's fluent surface.
    fn fake_update() -> autumn_harvest::UpdateHandlerInfo {
        autumn_harvest::UpdateHandlerInfo {
            name: "approve",
            workflow: "echo",
            module: "tests",
            input_type_hint: "ApproveRequest",
            output_type_hint: "bool",
            has_validator: false,
            handler: |_ctx, _args| Box::pin(async move { Ok(serde_json::Value::Null) }),
            validator: None,
            mcp: true,
            description: None,
            arg_schema: None,
            response_schema: None,
        }
    }
    fn fake_query() -> autumn_harvest::QueryHandlerInfo {
        autumn_harvest::QueryHandlerInfo {
            name: "progress",
            workflow: "echo",
            module: "tests",
            input_type_hint: "()",
            output_type_hint: "u64",
            handler: |_ctx, _args| Ok(serde_json::Value::Null),
            description: None,
            arg_schema: None,
            response_schema: None,
        }
    }

    let plugin = HarvestPlugin::new()
        .workflows(vec![fake_workflow_info()])
        .updates(vec![fake_update()])
        .queries(vec![fake_query()]);
    assert_eq!(plugin.builder.update_handlers().len(), 1);
    assert_eq!(plugin.builder.update_handlers()[0].name, "approve");
    assert!(plugin.builder.update_handlers()[0].mcp);
    assert_eq!(plugin.builder.query_handlers().len(), 1);
    assert_eq!(plugin.builder.query_handlers()[0].name, "progress");
}

#[test]
fn harvest_plugin_forwards_signals_to_builder_and_registry() {
    // Issue #610 gap-fill: `#[signal(..)]` handlers from the plugin's
    // fluent surface must reach the builder AND the runtime
    // `HandlerRegistry`. The `GET /interface` route and the pre-enqueue
    // payload-validation gates read that registry. Without the
    // `.signals()` forwarding method, this test does not compile. A
    // registry-level assertion also catches a forwarder that drops the
    // handler.
    fn fake_signal() -> autumn_harvest::SignalHandlerInfo {
        autumn_harvest::SignalHandlerInfo {
            name: "cancel",
            workflow: "echo",
            module: "tests",
            arg_type_hint: "CancelRequest",
            description: None,
            arg_schema: None,
        }
    }

    let plugin = HarvestPlugin::new()
        .workflows(vec![fake_workflow_info()])
        .signals(vec![fake_signal()]);

    assert_eq!(plugin.builder.signal_handlers().len(), 1);
    assert_eq!(plugin.builder.signal_handlers()[0].name, "cancel");
    assert_eq!(plugin.builder.signal_handlers()[0].workflow, "echo");

    // Runtime registry level: the same handler survives through
    // `build()` into the `HandlerRegistry` that the `GET /interface` route
    // (`runtime.registry.signal_handlers`) and the boundary gates consult.
    let (registry, _dags, _schedules, _worker) = plugin.builder.build().into_worker_parts();
    assert_eq!(registry.signal_handlers.len(), 1);
    assert_eq!(registry.signal_handlers[0].name, "cancel");
    assert_eq!(registry.signal_handlers[0].workflow, "echo");
}

#[test]
fn harvest_plugin_forwards_retention_to_builder() {
    // Issue #355 follow-up: `.retention(...)` had no dedicated
    // coverage of its own -- only the metrics_scrape_quickstart example
    // (Docker-requiring) exercised it. `try_build()` only validates
    // config in-memory (no DB connection), so this stays a fast unit test.
    let custom = autumn_harvest::retention::RetentionConfig {
        max_age_secs: Some(42),
        tick_interval_secs: 7,
        ..autumn_harvest::retention::RetentionConfig::default()
    };
    let plugin = HarvestPlugin::new().retention(custom);
    let built = plugin
        .builder
        .try_build()
        .expect("valid retention config should build");
    assert_eq!(built.retention().max_age_secs, Some(42));
    assert_eq!(built.retention().tick_interval_secs, 7);
}

#[test]
fn harvest_plugin_forwards_load_shed_to_builder() {
    // Issue #1794: the plugin owns its builder, so without this forwarder
    // a plugin deployment cannot turn on load shedding.
    let policy = autumn_harvest::load_shed::LoadShedPolicy::new(
        std::time::Duration::from_secs(300),
        std::time::Duration::from_secs(60),
        std::time::Duration::from_secs(5),
    )
    .expect("valid policy");
    let config = autumn_harvest::load_shed::LoadShedConfig::new().queue("default", policy);
    let plugin = HarvestPlugin::new().load_shed(config.clone());
    let built = plugin
        .builder
        .try_build()
        .expect("valid load-shed config should build");
    assert_eq!(built.load_shed, config);
    assert!(built.load_shed.is_enabled());
}

#[test]
fn harvest_plugin_forwards_ramp_guard_to_builder() {
    // Issue #1814: the plugin owns its builder, so without this forwarder
    // a plugin deployment cannot turn on the ramp guard.
    let config = autumn_harvest::ramp_guard::RampGuardConfig::new().with_min_samples(7);
    let built = HarvestPlugin::new()
        .ramp_guard(config)
        .builder
        .try_build()
        .expect("valid ramp-guard config should build");
    assert_eq!(built.ramp_guard, config);
    assert!(built.ramp_guard.is_enabled());
    let default = HarvestPlugin::new()
        .builder
        .try_build()
        .expect("default build");
    assert!(!default.ramp_guard.is_enabled(), "the guard is opt-in");
}

// ── Connector build-time validation (issue #944) ──────────────────────
//
// These guard the two inline `assert!`s in `Plugin::build`, which are
// otherwise only reachable by standing up a whole plugin. Both failures
// are SILENT in production. A stream mismatch makes the consumer poll
// forever and deliver nothing. An unsupported broker-native mode re-reads
// a poison message forever.

#[cfg(feature = "connectors")]
#[test]
fn a_binding_whose_stream_does_not_match_its_adapter_is_rejected() {
    assert!(binding_stream_matches_adapter("orders", "orders"));
    assert!(!binding_stream_matches_adapter("orders", "orders.v2"));
    assert!(!binding_stream_matches_adapter("orders", "payments"));
    // Length-equal but different, so a naive length check cannot pass.
    assert!(!binding_stream_matches_adapter("orders", "ordera"));
    assert!(binding_stream_matches_adapter("", ""));
}

#[cfg(feature = "connectors")]
#[test]
fn two_registrations_sharing_one_source_are_rejected() {
    // This catches two receive loops over ONE client, each with its own
    // OffsetTracker. On Kafka, one loop can commit a mark over offsets that
    // the other has not made durable. A crash then skips them permanently.
    // On SQS the bindings split the stream, so neither target sees every
    // message.
    assert_eq!(first_shared_source(&[1, 2, 3]), None);
    assert_eq!(first_shared_source(&[1, 2, 1]), Some((0, 2)));
    assert_eq!(first_shared_source(&[7, 7]), Some((0, 1)));
    // Reports the FIRST offending pair, so the panic names a stable pair
    // rather than whichever one the iteration order happened to reach.
    assert_eq!(first_shared_source(&[4, 4, 5, 5]), Some((0, 1)));
    assert_eq!(first_shared_source(&[]), None);
    assert_eq!(first_shared_source(&[9]), None);
}

#[cfg(feature = "connectors")]
#[test]
fn two_sources_on_one_physical_subscription_are_rejected() {
    // Pointer identity only catches a *shared* `Arc`. Two separately
    // constructed sources over the same physical subscription have
    // distinct pointers. They compete for the same messages, so each
    // target sees an arbitrary subset. That is the shared-`Arc` split,
    // reached a different way.
    let q = |s: &str| Some(s.to_string());
    assert_eq!(
        first_shared_identity(&[q("sqs:a"), q("sqs:b")]),
        None,
        "distinct subscriptions are the normal case"
    );
    assert_eq!(
        first_shared_identity(&[q("sqs:a"), q("sqs:a")]),
        Some((0, 1)),
        "two sources on one queue url must be rejected"
    );
    // Two Kafka consumers on ONE topic under DISTINCT group ids are the
    // sanctioned fan-out, and the panic message recommends it. So the
    // identity must include the group, not just the topic.
    assert_eq!(
        first_shared_identity(&[q("kafka:g1/orders"), q("kafka:g2/orders")]),
        None,
        "distinct consumer groups on one topic are a legitimate fan-out"
    );
    assert_eq!(
        first_shared_identity(&[q("kafka:g1/orders"), q("kafka:g1/orders")]),
        Some((0, 1)),
        "two consumers in one group compete for the same partitions"
    );
    // An adapter that declares no identity is no evidence of a clash.
    // Two `None`s must never match. Otherwise every pair of custom
    // adapters would be rejected.
    assert_eq!(first_shared_identity::<String>(&[None, None]), None);
    assert_eq!(first_shared_identity(&[None, q("sqs:a")]), None);
    // Reports the FIRST offending pair, matching `first_shared_source`.
    assert_eq!(
        first_shared_identity(&[q("a"), q("a"), q("b"), q("b")]),
        Some((0, 1))
    );
    assert_eq!(first_shared_identity::<String>(&[]), None);
}

#[cfg(feature = "connectors")]
#[test]
fn a_duplicate_stream_target_pair_is_warned_about_not_rejected() {
    // A rejection would break legitimate fan-in from two independent
    // brokers with the same stream name. No operator could work around it.
    // A Kafka source's `stream()` IS the topic, and the binding must match
    // it. On one broker it still double-dispatches, so this drives a
    // warning.
    let p = |stream, wf, sig| (stream, wf, sig);
    assert_eq!(
        first_duplicate_stream_target(&[
            p("orders", "order_flow", None),
            p("orders", "order_flow", None),
        ]),
        Some((0, 1)),
    );
    // A different target on one stream is an ordinary fan-out.
    assert_eq!(
        first_duplicate_stream_target(&[
            p("orders", "order_flow", None),
            p("orders", "audit_flow", None),
        ]),
        None,
    );
    // The signal name is part of the target: two `signals_with_start`
    // bindings delivering DIFFERENT signals from one stream is normal.
    assert_eq!(
        first_duplicate_stream_target(&[
            p("orders", "cart", Some("add_item")),
            p("orders", "cart", Some("remove_item")),
        ]),
        None,
    );
    assert_eq!(
        first_duplicate_stream_target(&[
            p("orders", "cart", Some("add_item")),
            p("orders", "cart", Some("add_item")),
        ]),
        Some((0, 1)),
    );
    // Reports the FIRST offending pair, matching its siblings.
    assert_eq!(
        first_duplicate_stream_target(&[
            p("a", "w", None),
            p("a", "w", None),
            p("b", "w", None),
            p("b", "w", None),
        ]),
        Some((0, 1)),
    );
    assert_eq!(first_duplicate_stream_target(&[]), None);
}

#[cfg(feature = "connectors")]
#[test]
fn a_duplicate_workflow_name_resolves_last_wins_everywhere() {
    // `HandlerRegistry` collapses the builder's `Vec<WorkflowInfo>` into a
    // `HashMap`, so a name registered twice resolves LAST-wins. The engine
    // executes that info. Every connector path that reads a target's info
    // must agree. Otherwise the startup warning describes a definition
    // that never runs. Take a first *throttled* definition and then a plain
    // one. The runtime dedupes on broker coordinates. A first-wins lookup
    // suppresses the 24h claim-lifetime warning. The operator then does not
    // know that a late replay can start a second execution.
    let named = |name| WorkflowInfo {
        name,
        ..fake_workflow_info()
    };
    let throttled = named("order_flow").with_throttle(
        autumn_harvest::throttle::ThrottlePolicy::from_rate_str("100/m", None, None, None).unwrap(),
    );
    let plain = named("order_flow");
    let other = named("cart");

    let registered = [throttled, plain, other];
    let map = workflow_infos_by_name(&registered);
    assert!(
        map["order_flow"].throttle.is_none(),
        "the LAST definition of a duplicated name must win, matching \
         HandlerRegistry -- a first-wins lookup would return the throttled one"
    );
    assert_eq!(map["cart"].name, "cart");
    assert_eq!(map.len(), 2, "a duplicated name occupies one entry");
    assert!(workflow_infos_by_name(&[]).is_empty());
}

#[cfg(feature = "connectors")]
#[test]
fn a_signals_with_start_binding_is_bounded_by_retention_not_the_window() {
    use crate::connector::{ConnectorTarget, IdempotencyMode};
    use std::time::Duration;

    const STARTS: ConnectorTarget = ConnectorTarget::Starts {
        workflow: "order_flow",
    };
    const SIGNALS: ConnectorTarget = ConnectorTarget::SignalsWithStart {
        workflow: "cart",
        signal_name: "add_item",
    };
    let week = Duration::from_hours(168);

    // `Starts` reserves a `harvest_start_idempotency` row, so the window IS
    // the bound and an untuned one is the thing worth saying.
    assert_eq!(
        untuned_dedupe_bound(IdempotencyMode::BrokerCoordinates, STARTS, None, None),
        Some(UntunedDedupeBound::StartIdempotencyWindow),
    );
    assert_eq!(
        untuned_dedupe_bound(IdempotencyMode::BrokerCoordinates, STARTS, Some(week), None),
        None,
        "an explicit window is a considered one",
    );
    // Even a *shorter* explicit window is a deliberate choice.
    assert_eq!(
        untuned_dedupe_bound(
            IdempotencyMode::BrokerCoordinates,
            STARTS,
            Some(Duration::from_secs(60)),
            None,
        ),
        None,
    );
    // Retention is irrelevant to a `Starts` binding: its claim is its own
    // `harvest_start_idempotency` row, which outlives the execution.
    assert_eq!(
        untuned_dedupe_bound(
            IdempotencyMode::BrokerCoordinates,
            STARTS,
            Some(week),
            Some(Duration::from_secs(60)),
        ),
        None,
    );

    // `SignalsWithStart` persists its key ONLY on `harvest_signals`, which
    // is ON DELETE CASCADE on its execution. When retention deletes the
    // run, it deletes the claim. The window does nothing for this path. So
    // tuning it must NOT silence the warning.
    assert_eq!(
        untuned_dedupe_bound(
            IdempotencyMode::BrokerCoordinates,
            SIGNALS,
            Some(week),
            Some(Duration::from_hours(72)),
        ),
        Some(UntunedDedupeBound::ExecutionRetention {
            max_age: Duration::from_hours(72),
        }),
        "a tuned window must not silence the retention bound it does not govern",
    );

    // Retention is OFF by default, and then the signal row -- and with it
    // the claim -- outlives every window. Nothing to warn about.
    assert_eq!(
        untuned_dedupe_bound(IdempotencyMode::BrokerCoordinates, SIGNALS, None, None),
        None,
        "with retention off the claim is unbounded, which is stronger, not weaker",
    );

    // `WorkflowId` rides neither *claim table*, but that does not make it
    // unbounded -- see `a_workflow_id_binding_is_bounded_by_retention_too`.
    assert_eq!(
        untuned_dedupe_bound(IdempotencyMode::WorkflowId, STARTS, None, None),
        None,
        "with retention off nothing deletes the execution row, so the attach is unbounded",
    );
}

/// `WorkflowId` dedupe is bounded by retention, not by nothing.
///
/// The dispatcher passes `idempotency_key: None` in this mode, so dedupe
/// rests entirely on the `(workflow_name, workflow_id)` reuse-policy attach
/// -- resolved against the **execution row**. Retention deleting that row
/// deletes the only record that a redelivery was already handled, so the
/// next one starts a fresh run. `start_idempotency_window` governs a claim
/// table this path never touches, so naming it would be the wrong remedy.
#[cfg(feature = "connectors")]
#[test]
fn a_workflow_id_binding_is_bounded_by_retention_too() {
    use crate::connector::{ConnectorTarget, IdempotencyMode};
    use std::time::Duration;

    const STARTS: ConnectorTarget = ConnectorTarget::Starts {
        workflow: "order_flow",
    };
    let three_days = Duration::from_hours(72);
    let week = Duration::from_hours(168);

    assert_eq!(
        untuned_dedupe_bound(IdempotencyMode::WorkflowId, STARTS, None, Some(three_days)),
        Some(UntunedDedupeBound::ExecutionRetention {
            max_age: three_days,
        }),
        "an execution-row attach is bounded by how long that row survives",
    );

    // Same reason the SignalsWithStart case reports through a tuned window:
    // this knob does not govern the execution row at all.
    assert_eq!(
        untuned_dedupe_bound(
            IdempotencyMode::WorkflowId,
            STARTS,
            Some(week),
            Some(three_days),
        ),
        Some(UntunedDedupeBound::ExecutionRetention {
            max_age: three_days,
        }),
        "a tuned start-idempotency window must not silence a bound it does not govern",
    );
}

#[cfg(feature = "connectors")]
#[test]
fn connector_target_workflow_resolution_is_last_wins_like_the_registry() {
    // `spawn_connectors` resolves a binding's target `WorkflowInfo` from a
    // last-wins map. `HandlerRegistry` does the same when it collapses the
    // builder's `Vec` into a `HashMap`. A first-wins `.find()` would give
    // the connector a DIFFERENT info than the one the engine executes, such
    // as an un-throttled one. It would silently resolve the wrong
    // `IdempotencyMode`. That defeats the backpressure the operator set.
    let mut plain = fake_workflow_info();
    plain.name = "dup";
    let mut throttled = fake_workflow_info();
    throttled.name = "dup";
    throttled.throttle = Some(autumn_harvest::throttle::ThrottlePolicy {
        refill_per_sec: 1.0,
        burst: 1.0,
        key_expr: None,
        schedule_to_start: None,
    });

    let workflows = [plain, throttled];
    let by_name: std::collections::HashMap<&str, &WorkflowInfo> =
        workflows.iter().map(|w| (w.name, w)).collect();
    let resolved = by_name.get("dup").copied().expect("registered");

    assert!(
        resolved.throttle.is_some(),
        "last-wins must win: the engine executes the LAST registration, so \
         the connector must resolve its idempotency mode from that one",
    );
    // ...and that really does change the mode, so the distinction matters.
    assert_eq!(
        crate::connector::resolve_idempotency_mode(
            crate::connector::ConnectorTarget::Starts { workflow: "dup" },
            None,
            Some(resolved),
        ),
        crate::connector::IdempotencyMode::WorkflowId,
        "a deferred-admission target cannot carry a keyed start",
    );
    assert_eq!(
        crate::connector::resolve_idempotency_mode(
            crate::connector::ConnectorTarget::Starts { workflow: "dup" },
            None,
            Some(&workflows[0]),
        ),
        crate::connector::IdempotencyMode::BrokerCoordinates,
        "the FIRST registration would have resolved differently -- which is \
         exactly the silent bug last-wins resolution prevents",
    );
}

// AC-78
#[test]
fn durable_route_limits_have_defaults_and_a_floor() {
    let plugin = HarvestPlugin::new();
    assert_eq!(crate::durable_route::DEFAULT_MAX_WAITERS, 32);
    assert_eq!(crate::durable_route::DEFAULT_MAX_CHAIN_STEPS, 1024);
    assert_eq!(
        plugin.durable_route_max_waiters,
        crate::durable_route::DEFAULT_MAX_WAITERS
    );
    assert_eq!(
        plugin.durable_route_max_chain_steps,
        crate::durable_route::DEFAULT_MAX_CHAIN_STEPS
    );
    let set = HarvestPlugin::new()
        .durable_route_max_waiters(0)
        .durable_route_max_chain_steps(7);
    assert_eq!(set.durable_route_max_waiters, 0);
    assert_eq!(set.durable_route_max_chain_steps, 7);
    // Zero steps would answer pending for every run, so it counts as one.
    let floor = HarvestPlugin::new().durable_route_max_chain_steps(0);
    assert_eq!(floor.durable_route_max_chain_steps, 1);
    // SAC-20: the stream cap.
    assert_eq!(crate::durable_route::DEFAULT_MAX_STREAMS, 32);
    assert_eq!(
        plugin.durable_route_max_streams,
        crate::durable_route::DEFAULT_MAX_STREAMS
    );
    let none = HarvestPlugin::new().durable_route_max_streams(0);
    assert_eq!(none.durable_route_max_streams, 0);
}
