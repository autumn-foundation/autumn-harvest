//! HTTP integration tests for the TLS key exchange policy routes (issue
//! #2920).
//!
//! `GET`, `PUT` and `DELETE /admin/tls/key-exchange-policy` read, store and
//! reset the policy of the fleet. The tests drive the real router behind the
//! role and token layers, as a standalone mount in the `prod` profile.
//!
//! The acceptance lines of #2920 are here. A `PUT` reaches a second process
//! within one refresh. A write without the operator role returns 403, and
//! the policy does not change. The counters appear in `GET /admin/config`.
//!
//! A `PUT` also applies the policy to this test process. So the tests run
//! under one lock, and each one restores the config policy at its end.
//!
//! With `HARVEST_TEST_DATABASE_URL` set, each test creates and migrates its
//! own database on that server. Otherwise a testcontainers Postgres starts.

use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::RetentionConfig;
use autumn_harvest::builder::WorkerConfig;
use autumn_harvest::effective_config::{EffectiveConfigView, PayloadCapsView, PoolConfigView};
use autumn_harvest::pq_tls::store::{self, RevisionFence};
use autumn_harvest::pq_tls::testing::IsolatedPolicy;
use autumn_harvest::pq_tls::{self, KxPolicy};
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, StandaloneAdminAuth,
    harvest_api_router,
};
use autumn_harvest_plugin::roles::{HarvestRoles, ROLE_OPERATOR, ROLE_VIEWER, RoleGrant};
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::middleware::Next;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;
use uuid::Uuid;

#[path = "support/wire_contract.rs"]
mod wire_contract;

type App = axum::Router;

/// One caller of a refused write: its app, its headers and its name.
type Attempt<'a> = (&'a App, &'a [(&'a str, &'a str)], &'a str);

const ROUTE: &str = "/admin/tls/key-exchange-policy";
const ACTOR: &str = "ops-alice";
const OP_SET: &str = "tls.key_exchange_policy.set";
const OP_RESET: &str = "tls.key_exchange_policy.reset";

/// A `PUT` moves the policy of this process, so the tests run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Restore the config policy of this process when a test ends.
struct RestorePolicy;

impl Drop for RestorePolicy {
    fn drop(&mut self) {
        pq_tls::set_config_policy(KxPolicy::PreferHybrid);
    }
}

/// A migrated database. The container, if any, lives as long as the test.
async fn setup_database() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (fresh_database(&url).await, None);
    }
    let container = Postgres::default()
        .with_init_sql(autumn_harvest::test_init_sql().into_bytes())
        .with_tag("16")
        .start()
        .await
        .expect("postgres container should start");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

/// Create and migrate a new database next to the database at `url`.
async fn fresh_database(url: &str) -> String {
    let mut admin = AsyncPgConnection::establish(url).await.expect("connect");
    let (base, query) = url
        .split_once('?')
        .map_or((url, None), |(b, q)| (b, Some(q)));
    let prefix = base.rsplit_once('/').map_or(base, |(prefix, _)| prefix);
    let name = format!("harvest_tls_policy_{}", Uuid::new_v4().simple());
    diesel::sql_query(format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .expect("create database");
    let fresh = query.map_or_else(
        || format!("{prefix}/{name}"),
        |q| format!("{prefix}/{name}?{q}"),
    );
    let mut conn = AsyncPgConnection::establish(&fresh)
        .await
        .expect("connect fresh database");
    conn.batch_execute(&autumn_harvest::test_init_sql())
        .await
        .expect("migrate fresh database");
    fresh
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool should build")
}

fn api_state(pool: &DbPool) -> HarvestApiState {
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(
        HarvestApiRuntime::new(
            Arc::new(HandlerRegistry::new(vec![], vec![])),
            Arc::new(DagCatalog::default()),
            Arc::new(Vec::new()),
            Some("tls-policy-test".to_string()),
            vec!["default".to_string()],
            SchedulerMonitor::offline(),
            HarvestRetentionRuntime::disabled(RetentionConfig::default()),
            ShardRouter::single(),
        )
        .with_effective_config(effective_config()),
    );
    api_state
}

/// A snapshot for `GET /admin/config`. Its values are not under test.
fn effective_config() -> EffectiveConfigView {
    EffectiveConfigView::capture(
        &WorkerConfig::default(),
        PayloadCapsView::new(
            1024,
            1024,
            1024,
            1024,
            1024,
            None,
            None,
            None,
            Duration::from_secs(3600),
            100,
            false,
            1024,
        ),
        &ShardRouter::single(),
        PoolConfigView {
            worker_pool_max_connections: 4,
            shard_pool_count: 1,
        },
        Duration::from_millis(500),
        None,
        None,
    )
}

/// The router behind the role layer, in the `prod` profile with no auth
/// boundary. Host middleware grants `role` to each request.
fn role_app(state: &HarvestApiState, role: &'static str) -> App {
    let roles = HarvestRoles::builder()
        .builtin_roles()
        .build()
        .expect("valid roles");
    StandaloneAdminAuth::new()
        .with_deployment_profile("prod")
        .with_roles(roles)
        .mount(harvest_api_router(state.clone()), state)
        .layer(axum::middleware::from_fn(
            move |mut request: Request, next: Next| async move {
                request.extensions_mut().insert(RoleGrant::new([role]));
                next.run(request).await
            },
        ))
}

/// The embedder boundary plus the token layer. It mints tokens.
fn boundary_app(state: &HarvestApiState) -> App {
    StandaloneAdminAuth::new()
        .with_api_tokens()
        .with_admin_auth_boundary()
        .mount(harvest_api_router(state.clone()), state)
}

/// Tokens are the only auth.
fn token_app(state: &HarvestApiState) -> App {
    StandaloneAdminAuth::new()
        .with_api_tokens()
        .mount(harvest_api_router(state.clone()), state)
}

async fn send(
    app: &App,
    method: &str,
    uri: &str,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> (StatusCode, Value) {
    let mut builder = axum::http::Request::builder().method(method).uri(uri);
    // A header of the caller replaces the default actor.
    if !headers.iter().any(|(name, _)| *name == "x-harvest-actor") {
        builder = builder.header("x-harvest-actor", ACTOR);
    }
    if body.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let body = body.map_or_else(Body::empty, |body| Body::from(body.to_string()));
    let response = app
        .clone()
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("request failed");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let json = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
    (status, json)
}

/// Mint a token through the boundary app. Returns the secret.
async fn mint(app: &App, name: &str, scope: &str) -> String {
    let (status, body) = send(
        app,
        "POST",
        "/admin/tokens",
        Some(json!({ "name": name, "scope": scope })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "mint: {body}");
    body["secret"].as_str().expect("secret").to_owned()
}

#[derive(diesel::QueryableByName, Debug, PartialEq, Eq)]
struct AuditLogRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    operation: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    status: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    actor: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    route_or_command: String,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    error_summary: Option<String>,
}

/// The `harvest_audit_log` rows of the TLS policy, oldest first.
async fn audit_log(conn: &mut AsyncPgConnection) -> Vec<AuditLogRow> {
    diesel::sql_query(
        "SELECT operation, status, actor, route_or_command, error_summary \
         FROM harvest_audit_log \
         WHERE target_type = 'tls_policy' \
         ORDER BY occurred_at, id",
    )
    .load(conn)
    .await
    .expect("audit log rows")
}

/// AC: a `PUT` to `require-pq` reaches a second process within one
/// refresh, with no restart. A `DELETE` returns it to its config.
#[tokio::test]
async fn a_put_reaches_a_second_process_and_a_delete_returns_it_to_its_config() {
    let _serial = SERIAL.lock().await;
    let _restore = RestorePolicy;
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let operator = role_app(&api_state(&pool), ROLE_OPERATOR);
    let second = IsolatedPolicy::new(KxPolicy::PreferHybrid);
    let mut conn = pool.get().await.expect("connection");

    let (status, body) = send(
        &operator,
        "PUT",
        ROUTE,
        Some(json!({ "key_exchange": "require-pq" })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    wire_contract::tls_policy_change_shape(&body);
    assert_eq!(
        body,
        json!({ "old": null, "new": "require-pq", "revision": 1, "key_exchange": "require-pq" })
    );
    assert_eq!(pq_tls::policy(), KxPolicy::RequirePq, "the serving process");

    // One refresh of the second process applies the stored policy.
    assert_eq!(second.policy(), KxPolicy::PreferHybrid);
    second.refresh(&mut conn).await.expect("refresh");
    assert_eq!(second.policy(), KxPolicy::RequirePq);

    let (status, body) = send(&operator, "GET", ROUTE, None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    wire_contract::tls_policy_view_shape(&body);
    assert_eq!(body["key_exchange"], json!("require-pq"));
    assert_eq!(body["config"], json!("prefer-hybrid"));
    assert_eq!(body["stored"]["policy"], json!("require-pq"));
    assert_eq!(body["stored"]["revision"], json!(1));
    assert_eq!(body["stored"]["updated_by"], json!(ACTOR));

    let (status, body) = send(&operator, "DELETE", ROUTE, None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    wire_contract::tls_policy_change_shape(&body);
    assert_eq!(
        body,
        json!({ "old": "require-pq", "new": null, "revision": 2, "key_exchange": "prefer-hybrid" })
    );
    assert_eq!(pq_tls::policy(), KxPolicy::PreferHybrid);
    second.refresh(&mut conn).await.expect("refresh");
    assert_eq!(second.policy(), KxPolicy::PreferHybrid);

    assert_eq!(
        audit_log(&mut conn).await,
        vec![
            AuditLogRow {
                operation: OP_SET.to_owned(),
                status: "succeeded".to_owned(),
                actor: ACTOR.to_owned(),
                route_or_command: "PUT /admin/tls/key-exchange-policy".to_owned(),
                error_summary: Some("from config to require-pq, revision 1".to_owned()),
            },
            AuditLogRow {
                operation: OP_RESET.to_owned(),
                status: "succeeded".to_owned(),
                actor: ACTOR.to_owned(),
                route_or_command: "DELETE /admin/tls/key-exchange-policy".to_owned(),
                error_summary: Some("from require-pq to config, revision 2".to_owned()),
            },
        ]
    );
}

/// AC: a write without the operator role returns 403, and the policy does
/// not change.
#[tokio::test]
async fn a_viewer_or_a_read_token_cannot_change_the_policy() {
    let _serial = SERIAL.lock().await;
    let _restore = RestorePolicy;
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let state = api_state(&pool);
    let viewer = role_app(&state, ROLE_VIEWER);
    let read = mint(&boundary_app(&state), "dash", "read").await;
    let tokens = token_app(&state);
    let bearer = format!("Bearer {read}");
    let second = IsolatedPolicy::new(KxPolicy::PreferHybrid);
    let mut conn = pool.get().await.expect("connection");

    let attempts: [Attempt<'_>; 2] = [
        (&viewer, &[], "viewer role"),
        (&tokens, &[("authorization", bearer.as_str())], "read token"),
    ];
    for (app, headers, who) in attempts {
        let body = json!({ "key_exchange": "require-pq" });
        let (status, answer) = send(app, "PUT", ROUTE, Some(body), headers).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{who} PUT: {answer}");
        let (status, answer) = send(app, "DELETE", ROUTE, None, headers).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{who} DELETE: {answer}");
    }

    assert_eq!(pq_tls::policy(), KxPolicy::PreferHybrid);
    second.refresh(&mut conn).await.expect("refresh");
    assert_eq!(second.policy(), KxPolicy::PreferHybrid);
    let count: i64 = diesel::select(diesel::dsl::sql::<diesel::sql_types::BigInt>(
        "(SELECT COUNT(*) FROM harvest_tls_policy)",
    ))
    .get_result(&mut conn)
    .await
    .expect("count");
    assert_eq!(count, 0, "nothing is stored");
    assert_eq!(audit_log(&mut conn).await, vec![]);
}

/// A body that does not decode is an audited 400, and nothing is stored.
#[tokio::test]
async fn a_bad_body_is_an_audited_400() {
    let _serial = SERIAL.lock().await;
    let _restore = RestorePolicy;
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let operator = role_app(&api_state(&pool), ROLE_OPERATOR);

    for body in [
        json!({ "key_exchange": "classical" }),
        json!({ "key_exchange": "require-pq", "reason": "x" }),
        json!({}),
    ] {
        let (status, answer) = send(&operator, "PUT", ROUTE, Some(body.clone()), &[]).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}: {answer}");
    }
    assert_eq!(pq_tls::policy(), KxPolicy::PreferHybrid);

    let (status, body) = send(&operator, "GET", ROUTE, None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    wire_contract::tls_policy_view_shape(&body);
    assert_eq!(body["stored"], Value::Null);

    let mut conn = pool.get().await.expect("connection");
    let log = audit_log(&mut conn).await;
    assert_eq!(log.len(), 3, "{log:?}");
    assert!(
        log.iter()
            .all(|row| row.operation == OP_SET && row.status == "failed"),
        "{log:?}"
    );
}

/// AC: `GET /admin/config` carries the policy and the counters.
#[tokio::test]
async fn the_admin_config_carries_the_policy_and_the_counters() {
    let _serial = SERIAL.lock().await;
    let _restore = RestorePolicy;
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let operator = role_app(&api_state(&pool), ROLE_OPERATOR);

    let (status, body) = send(
        &operator,
        "PUT",
        ROUTE,
        Some(json!({ "key_exchange": "require-pq" })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) = send(&operator, "GET", "/admin/config", None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let tls = &body["tls"];
    wire_contract::tls_policy_view_shape(tls);
    assert_eq!(tls["key_exchange"], json!("require-pq"), "{body}");
    assert_eq!(tls["config"], json!("prefer-hybrid"));
    assert_eq!(tls["stored"]["revision"], json!(1));
    let counters = pq_tls::kx_stats();
    assert_eq!(
        tls["stats"],
        json!({
            "post_quantum": counters.post_quantum,
            "classical": counters.classical,
            "refused": counters.refused,
        })
    );
}

/// A blank actor is refused by the store with a 400. The refusal is
/// audited, and nothing is stored.
#[tokio::test]
async fn a_blank_actor_is_an_audited_400() {
    let _serial = SERIAL.lock().await;
    let _restore = RestorePolicy;
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let operator = role_app(&api_state(&pool), ROLE_OPERATOR);

    let (status, body) = send(
        &operator,
        "PUT",
        ROUTE,
        Some(json!({ "key_exchange": "require-pq" })),
        &[("x-harvest-actor", "  ")],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body.to_string()
            .contains("a TLS key exchange policy change needs an actor"),
        "{body}"
    );
    assert_eq!(pq_tls::policy(), KxPolicy::PreferHybrid);

    let mut conn = pool.get().await.expect("connection");
    assert_eq!(stored_rows(&mut conn).await, 0, "nothing is stored");
    let log = audit_log(&mut conn).await;
    assert_eq!(log.len(), 1, "{log:?}");
    assert_eq!(log[0].status, "failed", "{log:?}");
    assert!(
        log[0]
            .error_summary
            .as_deref()
            .is_some_and(|summary| summary.contains("needs an actor")),
        "{log:?}"
    );
}

/// The number of stored policy rows.
async fn stored_rows(conn: &mut AsyncPgConnection) -> i64 {
    diesel::select(diesel::dsl::sql::<diesel::sql_types::BigInt>(
        "(SELECT COUNT(*) FROM harvest_tls_policy)",
    ))
    .get_result(conn)
    .await
    .expect("count")
}

/// A change and its success audit row commit together. When the audit
/// insert fails, nothing is stored, this process keeps its policy, and the
/// failed attempt is audited.
#[tokio::test]
async fn a_failed_success_audit_leaves_no_stored_change() {
    let _serial = SERIAL.lock().await;
    let _restore = RestorePolicy;
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let operator = role_app(&api_state(&pool), ROLE_OPERATOR);
    let mut conn = pool.get().await.expect("connection");
    conn.batch_execute(
        "CREATE FUNCTION refuse_tls_success() RETURNS trigger AS $$ \
         BEGIN \
           IF NEW.target_type = 'tls_policy' AND NEW.status = 'succeeded' THEN \
             RAISE EXCEPTION 'the audit insert is refused'; \
           END IF; \
           RETURN NEW; \
         END $$ LANGUAGE plpgsql; \
         CREATE TRIGGER refuse_tls_success BEFORE INSERT ON harvest_audit_log \
           FOR EACH ROW EXECUTE FUNCTION refuse_tls_success();",
    )
    .await
    .expect("install the refusing trigger");

    let (status, body) = send(
        &operator,
        "PUT",
        ROUTE,
        Some(json!({ "key_exchange": "require-pq" })),
        &[],
    )
    .await;
    assert!(status.is_server_error(), "{status}: {body}");
    assert_eq!(pq_tls::policy(), KxPolicy::PreferHybrid);
    assert_eq!(stored_rows(&mut conn).await, 0, "the change rolled back");
    let log = audit_log(&mut conn).await;
    assert_eq!(log.len(), 1, "{log:?}");
    assert_eq!(log[0].operation, OP_SET, "{log:?}");
    assert_eq!(log[0].status, "failed", "{log:?}");
}

/// Two changes commit, and the refresh reads the second row first. The
/// handler of the first change then applies late, through the same fence.
/// The process keeps `require-pq` of the second row, and each later refresh
/// keeps it too. `a_late_change_never_undoes_a_newer_refresh` in
/// `sqlite/tls_policy.rs` is the SQLite twin.
#[tokio::test]
async fn a_late_change_never_undoes_a_newer_refresh() {
    let _serial = SERIAL.lock().await;
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.expect("connection");
    let process = IsolatedPolicy::new(KxPolicy::PreferHybrid);
    let fence = RevisionFence::default();

    let first = store::store(&mut conn, Some(KxPolicy::PreferHybrid), ACTOR)
        .await
        .expect("first");
    let second = store::store(&mut conn, Some(KxPolicy::RequirePq), ACTOR)
        .await
        .expect("second");
    assert_eq!((first.revision, second.revision), (1, 2));
    let refreshed = process.refresh_fenced(&mut conn, &fence).await;
    assert_eq!(refreshed.expect("refresh"), KxPolicy::RequirePq);

    assert!(
        !process.apply_change(&fence, &first),
        "the fence refuses the older revision"
    );
    assert_eq!(process.policy(), KxPolicy::RequirePq);
    for _ in 0..3 {
        let refreshed = process.refresh_fenced(&mut conn, &fence).await;
        assert_eq!(refreshed.expect("refresh"), KxPolicy::RequirePq);
    }

    assert!(
        process.apply_change(&fence, &second),
        "the handler of the newest change still applies"
    );
    assert_eq!(process.policy(), KxPolicy::RequirePq);
}
