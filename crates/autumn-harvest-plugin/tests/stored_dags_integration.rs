//! HTTP integration tests for the stored DAG routes on Postgres (issue
//! #3269).
//!
//! The routes check, publish, read, activate and roll back stored DAG
//! versions. The tests drive the real router behind the role and token
//! layers, as a standalone mount in the `prod` profile. The three writes
//! need the admin scope, and each one writes one audit row.
//!
//! With `HARVEST_TEST_DATABASE_URL` set, each test creates and migrates its
//! own database on that server. Otherwise a testcontainers Postgres starts.

use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::RetentionConfig;
use autumn_harvest::builder::WorkerConfig;
use autumn_harvest::effective_config::{EffectiveConfigView, PayloadCapsView, PoolConfigView};
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::stored_dag::ActivityCatalog;
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, StandaloneAdminAuth,
    harvest_api_router,
};
use autumn_harvest_plugin::roles::{
    HarvestRoles, ROLE_ADMIN, ROLE_OPERATOR, ROLE_VIEWER, RoleGrant,
};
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

type App = axum::Router;

const ACTOR: &str = "ops-alice";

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
    let name = format!("harvest_stored_dags_{}", Uuid::new_v4().simple());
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
    api_state.set_stored_dag_catalog(ActivityCatalog::from_names(["sweep_a", "sweep_b"]));
    api_state.install(
        HarvestApiRuntime::new(
            Arc::new(HandlerRegistry::new(
                vec![autumn_harvest::stored_dag::workflow_info()],
                vec![autumn_harvest::stored_dag::resolve_activity_info()],
            )),
            Arc::new(DagCatalog::default()),
            Arc::new(Vec::new()),
            Some("stored-dags-test".to_string()),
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
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    target_id: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    error_summary: Option<String>,
}

/// The `harvest_audit_log` rows of stored DAGs, oldest first.
async fn audit_log(pool: &DbPool) -> Vec<AuditLogRow> {
    let mut conn = pool.get().await.expect("connection");
    diesel::sql_query(
        "SELECT operation, status, target_id, error_summary \
         FROM harvest_audit_log \
         WHERE target_type = 'stored_dag' \
         ORDER BY occurred_at, id",
    )
    .load(&mut conn)
    .await
    .expect("audit log rows")
}

/// A document of the DAG `sweep` whose one node runs `activity`.
fn sweep(activity: &str) -> Value {
    json!({
        "harvest_dag": 1,
        "name": "sweep",
        "tasks": [{
            "activity": activity,
            "retry": {"max_attempts": 3, "initial_interval": "1s"},
            "timeout": "30s"
        }]
    })
}

/// AC: publish, activate, read, roll back. A stale expectation moves
/// nothing, and each write writes one audit row.
#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "one walk through the whole lifecycle"
)]
async fn publish_activate_and_roll_back_a_stored_dag() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let state = api_state(&pool);
    let admin = role_app(&state, ROLE_ADMIN);

    let (status, checked) = send(
        &admin,
        "POST",
        "/stored-dags/check",
        Some(sweep("sweep_a")),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{checked}");
    let v1 = checked["hash"].as_str().expect("hash").to_owned();
    assert_eq!(checked["name"], json!("sweep"));
    assert!(checked["warnings"].is_array());

    // The check wrote nothing.
    let (status, body) = send(&admin, "GET", "/stored-dags", None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({ "dags": [] }));

    let (status, body) = send(
        &admin,
        "POST",
        "/stored-dags",
        Some(json!({ "document": sweep("sweep_a"), "activate": true, "expected_active": null })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["hash"], json!(v1));
    assert_eq!(body["stored"], json!(true));
    assert_eq!(body["activation"]["to"], json!(v1));
    assert_eq!(body["activation"]["from"], Value::Null);

    // A second publish of the same document stores nothing.
    let (status, body) = send(
        &admin,
        "POST",
        "/stored-dags",
        Some(json!({ "document": sweep("sweep_a") })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["stored"], json!(false));
    assert_eq!(body["activation"], Value::Null);

    let (status, body) = send(
        &admin,
        "POST",
        "/stored-dags",
        Some(json!({ "document": sweep("sweep_b") })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let v2 = body["hash"].as_str().expect("hash").to_owned();
    assert_ne!(v1, v2);

    let (status, body) = send(&admin, "GET", "/stored-dags/sweep", None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["active"], json!(v1));
    let versions = body["versions"].as_array().expect("versions");
    assert_eq!(versions.len(), 2);
    assert_eq!(versions[0]["published_by"], json!(ACTOR));

    let (status, body) = send(
        &admin,
        "GET",
        &format!("/stored-dags/sweep/versions/{v2}"),
        None,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["active"], json!(false));
    assert_eq!(body["document"]["tasks"][0]["activity"], json!("sweep_b"));

    // A stale expectation moves nothing.
    let (status, body) = send(
        &admin,
        "POST",
        "/stored-dags/sweep/activate",
        Some(json!({ "hash": v2, "expected_active": null })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");

    let (status, body) = send(
        &admin,
        "POST",
        "/stored-dags/sweep/activate",
        Some(json!({ "hash": v2, "expected_active": v1 })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["from"], json!(v1));
    assert_eq!(body["to"], json!(v2));
    assert_eq!(body["changed"], json!(true));

    let (status, body) = send(&admin, "GET", "/stored-dags/sweep/activations", None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["activations"].as_array().map(Vec::len), Some(2));

    let (status, body) = send(&admin, "POST", "/stored-dags/sweep/rollback", None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["from"], json!(v2));
    assert_eq!(body["to"], json!(v1));

    let (status, body) = send(&admin, "GET", "/stored-dags", None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["dags"][0]["hash"], json!(v1));

    let rows = audit_log(&pool).await;
    let ops: Vec<(&str, &str)> = rows
        .iter()
        .map(|row| (row.operation.as_str(), row.status.as_str()))
        .collect();
    assert_eq!(
        ops,
        [
            ("stored_dag.publish", "succeeded"),
            ("stored_dag.publish", "succeeded"),
            ("stored_dag.publish", "succeeded"),
            ("stored_dag.activate", "failed"),
            ("stored_dag.activate", "succeeded"),
            ("stored_dag.rollback", "succeeded"),
        ]
    );
    assert!(
        rows.iter()
            .all(|row| row.target_id.as_deref() == Some("sweep"))
    );
    let first = rows[0].error_summary.as_deref().unwrap_or_default();
    assert!(
        first.contains(&v1) && first.contains("activated"),
        "{first}"
    );
}

/// AC: the three writes need the admin scope. A read needs only a read.
#[tokio::test]
async fn the_writes_need_the_admin_scope() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let state = api_state(&pool);
    let publish = json!({ "document": sweep("sweep_a") });

    let operator = role_app(&state, ROLE_OPERATOR);
    let (status, body) = send(
        &operator,
        "POST",
        "/stored-dags",
        Some(publish.clone()),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let viewer = role_app(&state, ROLE_VIEWER);
    let (status, body) = send(&viewer, "GET", "/stored-dags", None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(
        &viewer,
        "POST",
        "/stored-dags/check",
        Some(sweep("sweep_a")),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let boundary = boundary_app(&state);
    let mutate = mint(&boundary, "mutate", "mutate").await;
    let admin = mint(&boundary, "admin", "admin").await;
    let tokens = token_app(&state);
    let bearer = format!("Bearer {mutate}");
    let (status, body) = send(
        &tokens,
        "POST",
        "/stored-dags",
        Some(publish.clone()),
        &[("authorization", &bearer)],
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let bearer = format!("Bearer {admin}");
    let (status, body) = send(
        &tokens,
        "POST",
        "/stored-dags",
        Some(publish),
        &[("authorization", &bearer)],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// AC: a bad document, a missing expectation and an unknown version are
/// refused, and nothing changes.
#[tokio::test]
async fn bad_writes_are_refused() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let admin = role_app(&api_state(&pool), ROLE_ADMIN);

    let (status, body) = send(
        &admin,
        "POST",
        "/stored-dags/check",
        Some(sweep("no_such_step")),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    let (status, body) = send(
        &admin,
        "POST",
        "/stored-dags",
        Some(json!({ "document": sweep("no_such_step") })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    let (status, body) = send(
        &admin,
        "POST",
        "/stored-dags",
        Some(json!({ "document": sweep("sweep_a"), "activate": true })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (status, body) = send(
        &admin,
        "POST",
        "/stored-dags/sweep/activate",
        Some(json!({ "hash": "feed", "expected_active": null })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = send(&admin, "POST", "/stored-dags/sweep/rollback", None, &[]).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let (status, body) = send(&admin, "GET", "/stored-dags/sweep", None, &[]).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let (status, body) = send(&admin, "GET", "/stored-dags", None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({ "dags": [] }));
}

/// AC: the HTTP start route accepts a stored DAG name, served by the
/// trampoline workflow (issue #3265). The run keeps the full type.
#[tokio::test]
async fn the_start_route_accepts_a_stored_dag_name() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let admin = role_app(&api_state(&pool), ROLE_ADMIN);

    let (status, body) = send(
        &admin,
        "POST",
        "/workflows/harvest_stored_dag@sweep/start",
        Some(json!({ "input": {}, "workflow_id": "sweep-1" })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let exec = body["execution_id"]
        .as_str()
        .expect("execution id")
        .to_owned();
    let (status, body) = send(&admin, "GET", &format!("/workflows/{exec}"), None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["execution"]["workflow_name"],
        json!("harvest_stored_dag@sweep")
    );

    let (status, body) = send(
        &admin,
        "POST",
        "/workflows/not_registered@sweep/start",
        Some(json!({ "input": {} })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

/// AC: `wire` registers the trampoline, the resolve activity and the
/// source, and records the registered activities for uploads.
#[test]
fn wire_registers_stored_dags_on_a_builder() {
    use autumn_harvest::stored_dag::{RESOLVE_ACTIVITY, STORED_DAG_WORKFLOW, StoredDagSource};

    let state = HarvestApiState::new();
    let mut sweep = autumn_harvest::stored_dag::resolve_activity_info();
    sweep.name = "sweep_a";
    let builder = autumn_harvest::HarvestBuilder::default().activities(vec![sweep]);
    let builder = autumn_harvest_plugin::stored_dag_api::wire(builder, &state);
    assert!(
        builder
            .workflow_infos()
            .iter()
            .any(|info| info.name == STORED_DAG_WORKFLOW)
    );
    assert!(
        builder
            .activity_infos()
            .iter()
            .any(|info| info.name == RESOLVE_ACTIVITY)
    );
    assert!(builder.has_state::<StoredDagSource>());

    // A second wire registers nothing twice.
    let builder = autumn_harvest_plugin::stored_dag_api::wire(builder, &state);
    let trampolines = builder
        .workflow_infos()
        .iter()
        .filter(|info| info.name == STORED_DAG_WORKFLOW)
        .count();
    assert_eq!(trampolines, 1);
}

/// Vantage on the same state, behind the role layer, in the `prod` profile.
fn ui_app(state: &HarvestApiState, role: &'static str) -> App {
    let roles = HarvestRoles::builder()
        .builtin_roles()
        .build()
        .expect("valid roles");
    StandaloneAdminAuth::new()
        .with_deployment_profile("prod")
        .with_roles(roles)
        .mount(
            autumn_harvest_plugin::harvest_ui_router(state.clone()),
            state,
        )
        .layer(axum::middleware::from_fn(
            move |mut request: Request, next: Next| async move {
                request.extensions_mut().insert(RoleGrant::new([role]));
                next.run(request).await
            },
        ))
}

/// Encode form fields as a browser does.
fn form_body(fields: &[(&str, &str)]) -> String {
    let encode = |text: &str| {
        text.bytes()
            .map(|byte| {
                if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
                    (byte as char).to_string()
                } else {
                    format!("%{byte:02X}")
                }
            })
            .collect::<String>()
    };
    fields
        .iter()
        .map(|(name, value)| format!("{}={}", encode(name), encode(value)))
        .collect::<Vec<_>>()
        .join("&")
}

/// One page request. A form posts as a same-origin browser form. Returns
/// the status, the `Location` and the page text.
async fn page(app: &App, uri: &str, form: Option<&[(&str, &str)]>) -> (StatusCode, String, String) {
    let mut builder = axum::http::Request::builder()
        .uri(uri)
        .header("x-harvest-actor", ACTOR);
    let body = form.map_or_else(Body::empty, |fields| Body::from(form_body(fields)));
    if form.is_some() {
        builder = builder
            .method("POST")
            .header("content-type", "application/x-www-form-urlencoded")
            .header("sec-fetch-site", "same-origin");
    }
    let response = app
        .clone()
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("request failed");
    let status = response.status();
    let location = response
        .headers()
        .get("location")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (
        status,
        location,
        String::from_utf8_lossy(&bytes).into_owned(),
    )
}

/// The `source` of each stored DAG audit row, oldest first.
async fn audit_sources(pool: &DbPool) -> Vec<String> {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        source: String,
    }
    let mut conn = pool.get().await.expect("connection");
    let rows: Vec<Row> = diesel::sql_query(
        "SELECT source FROM harvest_audit_log WHERE target_type = 'stored_dag' \
         ORDER BY occurred_at, id",
    )
    .load(&mut conn)
    .await
    .expect("audit sources");
    rows.into_iter().map(|row| row.source).collect()
}

const SWEEP_YAML: &str = "\
harvest_dag: 1
name: sweep
tasks:
  - activity: sweep_a
  - activity: sweep_b
    upstream: [sweep_a]
";

/// AC (issue #3286): an admin checks a YAML upload, sees its graph,
/// publishes and activates it, activates another version, and rolls back,
/// all from Vantage. A stale page gets the conflict. Each write is audited
/// with the source `ui`.
#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "one walk through the whole page flow"
)]
async fn vantage_publishes_activates_and_rolls_back_a_stored_dag() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let state = api_state(&pool);
    let admin = ui_app(&state, ROLE_ADMIN);

    let (status, _, text) = page(&admin, "/stored-dags", None).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(
        text.contains("No stored DAG has an active version."),
        "{text}"
    );
    assert!(text.contains("Stored DAGs"), "{text}");

    let (status, _, text) = page(
        &admin,
        "/stored-dags/check",
        Some(&[("document", SWEEP_YAML)]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(
        text.contains("<svg"),
        "the check page draws the graph: {text}"
    );
    assert!(text.contains("2 nodes in 2 levels"), "{text}");
    let (_, checked) = send(
        &role_app(&state, ROLE_ADMIN),
        "POST",
        "/stored-dags/check",
        Some(json!({"harvest_dag": 1, "name": "sweep", "tasks": [
            {"activity": "sweep_a"},
            {"activity": "sweep_b", "upstream": ["sweep_a"]}
        ]})),
        &[],
    )
    .await;
    let v1 = checked["hash"].as_str().expect("hash").to_owned();
    assert!(text.contains(&v1), "the check page shows the hash");

    // The check wrote nothing.
    let (_, _, text) = page(&admin, "/stored-dags", None).await;
    assert!(
        text.contains("No stored DAG has an active version."),
        "{text}"
    );

    let (status, location, text) = page(
        &admin,
        "/stored-dags/publish",
        Some(&[
            ("document", SWEEP_YAML),
            ("activate", "on"),
            ("expected", ""),
        ]),
    )
    .await;
    assert_eq!(status, StatusCode::SEE_OTHER, "{text}");
    assert!(location.starts_with("dag/sweep?flash="), "{location}");

    let (status, _, text) = page(&admin, "/stored-dags/dag/sweep", None).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(text.contains("ACTIVE") && text.contains(&v1), "{text}");
    // The header links lead back to the Vantage root.
    assert!(text.contains("href=\"../../workflows\""), "{text}");

    // A second version, published but not active.
    let v2_doc = r#"{"harvest_dag":1,"name":"sweep","tasks":[{"activity":"sweep_b"}]}"#;
    let (status, _, text) = page(
        &admin,
        "/stored-dags/publish",
        Some(&[("document", v2_doc), ("expected", "")]),
    )
    .await;
    assert_eq!(status, StatusCode::SEE_OTHER, "{text}");
    let (_, versions) = send(
        &role_app(&state, ROLE_ADMIN),
        "GET",
        "/stored-dags/sweep",
        None,
        &[],
    )
    .await;
    assert_eq!(versions["active"], json!(v1));
    let v2 = versions["versions"]
        .as_array()
        .expect("versions")
        .iter()
        .map(|row| row["hash"].as_str().expect("hash").to_owned())
        .find(|hash| *hash != v1)
        .expect("a second version");

    // A page that read no active version is stale now.
    let (status, _, text) = page(
        &admin,
        "/stored-dags/dag/sweep/activate",
        Some(&[("hash", &v2), ("expected", "")]),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{text}");
    assert!(
        text.contains("not the one that the request expects"),
        "{text}"
    );

    let (status, location, text) = page(
        &admin,
        "/stored-dags/dag/sweep/activate",
        Some(&[("hash", &v2), ("expected", &v1)]),
    )
    .await;
    assert_eq!(status, StatusCode::SEE_OTHER, "{text}");
    assert!(location.starts_with("../sweep?flash="), "{location}");

    let (status, _, text) = page(
        &admin,
        &format!("/stored-dags/dag/sweep/versions/{v2}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(text.contains("sweep_b") && text.contains("<svg"), "{text}");
    assert!(text.contains("href=\"../../../../workflows\""), "{text}");

    let (status, _, text) = page(&admin, "/stored-dags/dag/sweep/rollback", Some(&[])).await;
    assert_eq!(status, StatusCode::SEE_OTHER, "{text}");
    let (_, versions) = send(
        &role_app(&state, ROLE_ADMIN),
        "GET",
        "/stored-dags/sweep",
        None,
        &[],
    )
    .await;
    assert_eq!(versions["active"], json!(v1));

    // Publish, publish, refused activate, activate, rollback.
    let sources = audit_sources(&pool).await;
    assert_eq!(sources.len(), 5, "{sources:?}");
    assert!(sources.iter().all(|source| source == "ui"), "{sources:?}");
}

/// A viewer reads the pages but cannot write.
#[tokio::test]
async fn vantage_writes_need_an_admin() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let state = api_state(&pool);
    let viewer = ui_app(&state, ROLE_VIEWER);

    let (status, _, text) = page(&viewer, "/stored-dags", None).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    let (status, _, _) = page(
        &viewer,
        "/stored-dags/publish",
        Some(&[
            ("document", SWEEP_YAML),
            ("activate", "on"),
            ("expected", ""),
        ]),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _, _) = page(&viewer, "/stored-dags/dag/sweep/rollback", Some(&[])).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(audit_sources(&pool).await, Vec::<String>::new());

    // An upload that is neither JSON nor YAML gets a page, not a write.
    let admin = ui_app(&state, ROLE_ADMIN);
    let (status, _, text) =
        page(&admin, "/stored-dags/check", Some(&[("document", "[1, 2")])).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");
    assert!(text.contains("neither JSON"), "{text}");
}

/// A DAG may have the name of a form route, such as `check`. Its pages
/// still open.
#[tokio::test]
async fn a_dag_named_like_a_form_keeps_its_pages() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let state = api_state(&pool);
    let admin = ui_app(&state, ROLE_ADMIN);
    for name in ["check", "publish"] {
        let document =
            json!({"harvest_dag": 1, "name": name, "tasks": [{"activity": "sweep_a"}]}).to_string();
        let (status, location, text) = page(
            &admin,
            "/stored-dags/publish",
            Some(&[
                ("document", &document),
                ("activate", "on"),
                ("expected", ""),
            ]),
        )
        .await;
        assert_eq!(status, StatusCode::SEE_OTHER, "{text}");
        assert!(
            location.starts_with(&format!("dag/{name}?flash=")),
            "{location}"
        );
        let (status, _, text) = page(&admin, &format!("/stored-dags/dag/{name}"), None).await;
        assert_eq!(status, StatusCode::OK, "{name}: {text}");
        assert!(text.contains("ACTIVE"), "{text}");
    }
    let (_, _, text) = page(&admin, "/stored-dags", None).await;
    assert!(text.contains("href=\"stored-dags/dag/check\""), "{text}");
}

/// AC (issue #3290): an admin creates a cron schedule of a stored DAG from
/// its Vantage page. The schedule targets `harvest_stored_dag@<name>`, and
/// its audit row has the source `ui`. A bad expression gets a page and no
/// schedule.
#[tokio::test]
async fn vantage_schedules_a_stored_dag() {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        source: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        status: String,
    }
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let state = api_state(&pool);
    let api = role_app(&state, ROLE_ADMIN);
    let (status, body) = send(
        &api,
        "POST",
        "/stored-dags",
        Some(json!({ "document": sweep("sweep_a"), "activate": true, "expected_active": null })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    let admin = ui_app(&state, ROLE_ADMIN);
    let (status, _, text) = page(&admin, "/stored-dags/dag/sweep", None).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(text.contains("action=\"sweep/schedule\""), "{text}");
    assert!(
        text.contains("href=\"../../schedules?target=harvest_stored_dag%40sweep\""),
        "{text}"
    );

    let (status, _, text) = page(
        &admin,
        "/stored-dags/dag/sweep/schedule",
        Some(&[
            ("schedule_expr", "not a cron"),
            ("timezone", "UTC"),
            ("input", "{}"),
        ]),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");

    let (status, location, text) = page(
        &admin,
        "/stored-dags/dag/sweep/schedule",
        Some(&[
            ("schedule_expr", "0 3 * * *"),
            ("timezone", "Europe/Berlin"),
            ("input", "days: 30"),
        ]),
    )
    .await;
    assert_eq!(status, StatusCode::SEE_OTHER, "{text}");
    assert!(
        location.starts_with("../sweep?flash=Scheduled"),
        "{location}"
    );

    let (status, schedules) = send(&api, "GET", "/admin/schedules", None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{schedules}");
    let text = schedules.to_string();
    assert!(text.contains("harvest_stored_dag@sweep"), "{schedules}");
    assert!(text.contains("Europe/Berlin"), "{schedules}");

    let mut conn = pool.get().await.expect("connection");
    let rows: Vec<Row> = diesel::sql_query(
        "SELECT source, status FROM harvest_audit_log WHERE operation = 'schedule.create' \
         ORDER BY occurred_at, id",
    )
    .load(&mut conn)
    .await
    .expect("audit rows");
    assert!(!rows.is_empty());
    assert!(rows.iter().all(|row| row.source == "ui"));
    assert_eq!(
        rows.last().map(|row| row.status.as_str()),
        Some("succeeded")
    );

    // A viewer cannot create one.
    let viewer = ui_app(&state, ROLE_VIEWER);
    let (status, _, _) = page(
        &viewer,
        "/stored-dags/dag/sweep/schedule",
        Some(&[("schedule_expr", "0 4 * * *")]),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

/// The schedule entry of `workflow` in a `GET /admin/schedules` answer.
fn schedule_of(list: &Value, workflow: &str) -> Option<Value> {
    match list {
        Value::Array(items) => items.iter().find_map(|item| schedule_of(item, workflow)),
        Value::Object(map) => {
            if map.get("name").and_then(Value::as_str) == Some(workflow) {
                return Some(list.clone());
            }
            map.values().find_map(|value| schedule_of(value, workflow))
        }
        _ => None,
    }
}

fn scheduled_sweep(activity: &str, schedule: &Value) -> Value {
    let mut document = sweep(activity);
    document["schedule"] = schedule.clone();
    document
}

/// AC: a document with a `schedule` sets the schedule of its name when it
/// becomes active. A publish, an activation and a rollback each apply the
/// settings of the version they make active. A version without a schedule
/// leaves the schedule as it is. A bad schedule fails the upload check.
#[tokio::test]
async fn activation_sets_the_schedule_of_the_document() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let state = api_state(&pool);
    let api = role_app(&state, ROLE_ADMIN);
    let workflow = "harvest_stored_dag@sweep";

    let (status, body) = send(
        &api,
        "POST",
        "/stored-dags/check",
        Some(json!({ "document": scheduled_sweep("sweep_a", &json!({"cron": "nope"})) })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    // A publish without activation sets no schedule.
    let v1 = scheduled_sweep(
        "sweep_a",
        &json!({"cron": "0 3 * * *", "timezone": "Europe/Berlin", "input": {"days": 30}}),
    );
    let (status, body) = send(
        &api,
        "POST",
        "/stored-dags",
        Some(json!({ "document": v1 })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let v1_hash = body["hash"].as_str().expect("hash").to_owned();
    assert!(body.get("schedule").is_none(), "{body}");
    let (_, list) = send(&api, "GET", "/admin/schedules", None, &[]).await;
    assert!(schedule_of(&list, workflow).is_none(), "{list}");

    // An activation sets it.
    let (status, body) = send(
        &api,
        "POST",
        "/stored-dags/sweep/activate",
        Some(json!({ "hash": v1_hash, "expected_active": null })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["schedule"]["name"], workflow, "{body}");
    let (_, list) = send(&api, "GET", "/admin/schedules", None, &[]).await;
    let entry = schedule_of(&list, workflow).expect("the schedule exists");
    let text = entry.to_string();
    assert!(
        text.contains("0 3 * * *") && text.contains("Europe/Berlin"),
        "{entry}"
    );

    // A publish with activation moves it to the new settings.
    let v2 = scheduled_sweep("sweep_b", &json!({"cron": "interval:600"}));
    let (status, body) = send(
        &api,
        "POST",
        "/stored-dags",
        Some(json!({ "document": v2, "activate": true, "expected_active": v1_hash })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (_, list) = send(&api, "GET", "/admin/schedules", None, &[]).await;
    let text = schedule_of(&list, workflow)
        .expect("the schedule")
        .to_string();
    assert!(text.contains("interval:600"), "{text}");

    // A rollback applies the settings of the version it restores.
    let (status, body) = send(&api, "POST", "/stored-dags/sweep/rollback", None, &[]).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (_, list) = send(&api, "GET", "/admin/schedules", None, &[]).await;
    let text = schedule_of(&list, workflow)
        .expect("the schedule")
        .to_string();
    assert!(text.contains("0 3 * * *"), "{text}");

    // A version without a schedule leaves it as it is.
    let (status, body) = send(
        &api,
        "POST",
        "/stored-dags",
        Some(json!({ "document": sweep("sweep_b"), "activate": true, "expected_active": v1_hash })),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(body.get("schedule").is_none(), "{body}");
    let (_, list) = send(&api, "GET", "/admin/schedules", None, &[]).await;
    let text = schedule_of(&list, workflow)
        .expect("the schedule")
        .to_string();
    assert!(text.contains("0 3 * * *"), "{text}");

    // Each schedule change wrote its own audit row.
    assert_eq!(succeeded_schedule_creates(&pool).await, 3);
}

/// Counts the audit rows of the schedule creates that succeeded.
async fn succeeded_schedule_creates(pool: &DbPool) -> i64 {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let mut conn = pool.get().await.expect("connection");
    let rows: Vec<Count> = diesel::sql_query(
        "SELECT count(*) AS n FROM harvest_audit_log \
         WHERE operation = 'schedule.create' AND status = 'succeeded'",
    )
    .load(&mut conn)
    .await
    .expect("audit rows");
    rows.first().map_or(0, |row| row.n)
}
