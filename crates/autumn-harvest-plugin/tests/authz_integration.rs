//! Integration tests for the admin token scope and the authorizer hook
//! (issue #1803).
//!
//! Tests run against a real Postgres. Set `HARVEST_TEST_DATABASE_URL` to a
//! migrated database and run with `--test-threads=1`. Otherwise a fresh
//! testcontainers Postgres starts with the full migration set.
//!
//! Coverage:
//!   - a `mutate` token gets 403 on token mint and revoke; an `admin` token
//!     gets through (the RED acceptance criterion)
//!   - a custom authorizer denies by tenant key and by shard
//!   - the shard comes from an execution id, a query parameter, or a start body
//!   - the authorizer cannot widen what a token scope allows
//!   - every deny writes an `authz.deny` audit row that the SIEM export claims
//!   - a cutover between the hook and the handler is fenced with `503`, and
//!     the handler touches nothing on the new shard
//!   - a cutover after an SSE stream opened ends the stream with an `error`
//!     frame, so the client reconnects and is checked on the new shard

#![allow(clippy::too_many_lines)]
#![allow(clippy::items_after_statements)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::WorkflowEvent;
use autumn_harvest::audit::RouteClass;
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::shard::{ShardRouter, ShardedDbPool};
use autumn_harvest::store;
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, StandaloneAdminAuth,
    harvest_api_router,
};
use autumn_harvest_plugin::api_token::TokenScope;
use autumn_harvest_plugin::authz::{
    AuthzDecision, AuthzFuture, AuthzPrincipal, AuthzRequest, HarvestAuthorizer,
};
use autumn_harvest_plugin::harvest_ui_router;
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use futures::StreamExt as _;
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;

type App = axum::Router;

async fn setup_database() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(autumn_harvest::test_init_sql().as_bytes().to_vec())
        .with_tag("16")
        .start()
        .await
        .expect("postgres container should start");
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool should build")
}

fn api_state(pool: &DbPool) -> HarvestApiState {
    api_state_with_router(pool, ShardRouter::default())
}

fn api_state_with_router(pool: &DbPool, router: ShardRouter) -> HarvestApiState {
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(vec![], vec![])),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("authz-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        router,
    ));
    api_state
}

/// The management router with Vantage nested at `/ui`, as `HarvestPlugin`
/// composes it.
fn composed_router(state: &HarvestApiState) -> axum::Router {
    harvest_api_router(state.clone()).nest("/ui", harvest_ui_router(state.clone()))
}

/// The embedder admin boundary plus the token layer. The boundary mints tokens.
fn boundary_app(pool: &DbPool) -> App {
    let state = api_state(pool);
    StandaloneAdminAuth::new()
        .with_api_tokens()
        .with_admin_auth_boundary()
        .mount(harvest_api_router(state.clone()), &state)
}

/// Tokens are the only auth. No embedder boundary exists.
fn standalone_app(pool: &DbPool) -> App {
    let state = api_state(pool);
    StandaloneAdminAuth::new()
        .with_api_tokens()
        .mount(harvest_api_router(state.clone()), &state)
}

/// The boundary app with an authorizer installed.
fn authorized_app<F>(pool: &DbPool, authorizer: F) -> App
where
    F: Fn(&AuthzRequest<'_>) -> AuthzDecision + Send + Sync + 'static,
{
    authorized_app_with_state(&api_state(pool), authorizer)
}

fn authorized_app_with_state<F>(state: &HarvestApiState, authorizer: F) -> App
where
    F: Fn(&AuthzRequest<'_>) -> AuthzDecision + Send + Sync + 'static,
{
    StandaloneAdminAuth::new()
        .with_api_tokens()
        .with_admin_auth_boundary()
        .with_authorizer(authorizer)
        .mount(composed_router(state), state)
}

/// A hook that denies shard 7 and allows everything else.
fn deny_shard_7(req: &AuthzRequest<'_>) -> AuthzDecision {
    if req.shard == Some(ShardId::new(7)) {
        AuthzDecision::deny("shard 7 is out of region")
    } else {
        AuthzDecision::Allow
    }
}

/// A hook that records the shard of every call and allows it.
fn recording_app(pool: &DbPool) -> (App, Arc<Mutex<Vec<Option<ShardId>>>>) {
    let seen: Arc<Mutex<Vec<Option<ShardId>>>> = Arc::default();
    let sink = seen.clone();
    let app = authorized_app(pool, move |req| {
        sink.lock().unwrap().push(req.shard);
        AuthzDecision::Allow
    });
    (app, seen)
}

async fn scrub(conn: &mut AsyncPgConnection) {
    for stmt in [
        "DELETE FROM harvest_api_tokens",
        "DELETE FROM harvest_audit_log",
        "DELETE FROM harvest_audit_export_cursor",
    ] {
        let _ = diesel::sql_query(stmt).execute(conn).await;
    }
}

struct Call<'a> {
    method: &'a str,
    uri: &'a str,
    body: Option<Value>,
    form: Option<&'a str>,
    bearer: Option<&'a str>,
    tenant: Option<&'a str>,
}

impl<'a> Call<'a> {
    const fn new(method: &'a str, uri: &'a str) -> Self {
        Self {
            method,
            uri,
            body: None,
            form: None,
            bearer: None,
            tenant: None,
        }
    }

    const fn form(mut self, form: &'a str) -> Self {
        self.form = Some(form);
        self
    }

    fn body(mut self, body: Value) -> Self {
        self.body = Some(body);
        self
    }

    const fn bearer(mut self, bearer: &'a str) -> Self {
        self.bearer = Some(bearer);
        self
    }

    const fn tenant(mut self, tenant: &'a str) -> Self {
        self.tenant = Some(tenant);
        self
    }
}

async fn send(app: &App, call: Call<'_>) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(call.method).uri(call.uri);
    if call.body.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    if call.form.is_some() {
        builder = builder.header("content-type", "application/x-www-form-urlencoded");
    }
    if let Some(b) = call.bearer {
        builder = builder.header("authorization", format!("Bearer {b}"));
    }
    if let Some(t) = call.tenant {
        builder = builder.header("x-harvest-tenant", t);
    }
    let body = match (call.body, call.form) {
        (Some(json), _) => Body::from(json.to_string()),
        (None, Some(form)) => Body::from(form.to_string()),
        (None, None) => Body::empty(),
    };
    let req = builder.body(body).unwrap();
    let response = app.clone().oneshot(req).await.expect("request");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).to_string()))
    };
    (status, json)
}

/// Mint a token through the boundary app. Returns `(id, secret)`.
async fn mint(app: &App, name: &str, scope: &str) -> (String, String) {
    let (status, resp) = send(
        app,
        Call::new("POST", "/admin/tokens").body(json!({ "name": name, "scope": scope })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "mint should 201: {resp:?}");
    (
        resp["id"].as_str().expect("id").to_string(),
        resp["secret"].as_str().expect("secret").to_string(),
    )
}

#[derive(diesel::QueryableByName, Debug)]
struct DenyRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    actor: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    status: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    route_or_command: String,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Text>)]
    error_summary: Option<String>,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Integer>)]
    shard_id: Option<i32>,
}

async fn count_tokens(conn: &mut AsyncPgConnection) -> i64 {
    #[derive(diesel::QueryableByName)]
    struct C {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    diesel::sql_query("SELECT COUNT(*) AS n FROM harvest_api_tokens")
        .get_result::<C>(conn)
        .await
        .unwrap()
        .n
}

async fn deny_rows(conn: &mut AsyncPgConnection) -> Vec<DenyRow> {
    diesel::sql_query(
        "SELECT actor, status, route_or_command, error_summary, shard_id \
         FROM harvest_audit_log WHERE operation = 'authz.deny' ORDER BY occurred_at",
    )
    .load(conn)
    .await
    .unwrap()
}

// ── Admin scope ───────────────────────────────────────────────────────────────

/// RED acceptance criterion: a `mutate` token cannot mint or revoke tokens.
#[tokio::test]
async fn mutate_token_cannot_mint_or_revoke_tokens() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let boundary = boundary_app(&pool);
    let standalone = standalone_app(&pool);

    let (mutate_id, mutate) = mint(&boundary, "ci", "mutate").await;
    let (victim_id, victim) = mint(&boundary, "victim", "read").await;
    let tokens_before = count_tokens(&mut conn).await;

    let (status, body) = send(
        &standalone,
        Call::new("POST", "/admin/tokens")
            .body(json!({ "name": "child", "scope": "mutate" }))
            .bearer(&mutate),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "mutate mint: {body:?}");

    let (status, body) = send(
        &standalone,
        Call::new("DELETE", &format!("/admin/tokens/{victim_id}")).bearer(&mutate),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "mutate revoke: {body:?}");

    // A deny has no side effect: no child token, and the victim still works.
    assert_eq!(count_tokens(&mut conn).await, tokens_before);
    let (status, _) = send(&standalone, Call::new("GET", "/workflows").bearer(&victim)).await;
    assert_ne!(
        status,
        StatusCode::UNAUTHORIZED,
        "the victim token is still live"
    );

    // A `mutate` token still reaches an ordinary mutation.
    let (status, _) = send(
        &standalone,
        Call::new("POST", "/workflows/some-wf/cancel")
            .body(json!({}))
            .bearer(&mutate),
    )
    .await;
    assert_ne!(status, StatusCode::UNAUTHORIZED);
    assert_ne!(status, StatusCode::FORBIDDEN);

    // Each deny is audited against the token, never the secret.
    let rows = deny_rows(&mut conn).await;
    assert_eq!(rows.len(), 2, "two denies must be audited: {rows:?}");
    for row in &rows {
        assert_eq!(row.actor, format!("token:{mutate_id}"));
        assert_eq!(row.status, "failed");
        assert!(!row.actor.contains(&mutate));
    }
    assert!(
        rows.iter()
            .any(|r| r.route_or_command == "POST /admin/tokens")
    );
    assert!(
        rows.iter()
            .any(|r| r.route_or_command == format!("DELETE /admin/tokens/{victim_id}"))
    );
}

/// An `admin` token mints and revokes with no embedder boundary.
#[tokio::test]
async fn admin_token_mints_and_revokes_tokens() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let boundary = boundary_app(&pool);
    let standalone = standalone_app(&pool);

    let (_, admin) = mint(&boundary, "root", "admin").await;

    let (status, child) = send(
        &standalone,
        Call::new("POST", "/admin/tokens")
            .body(json!({ "name": "child", "scope": "admin" }))
            .bearer(&admin),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "admin mint: {child:?}");
    assert_eq!(child["scope"], "admin");

    let child_id = child["id"].as_str().unwrap();
    let (status, body) = send(
        &standalone,
        Call::new("DELETE", &format!("/admin/tokens/{child_id}")).bearer(&admin),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "admin revoke: {body:?}");
    assert_eq!(body["revoked"], true);
    let rows = deny_rows(&mut conn).await;
    assert_eq!(rows.len(), 0, "{rows:?}");
}

/// A `read` token denied a mutation is audited too.
#[tokio::test]
async fn read_token_deny_is_audited() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let boundary = boundary_app(&pool);

    let (read_id, read) = mint(&boundary, "dash", "read").await;
    let (status, _) = send(
        &boundary,
        Call::new("POST", "/workflows/some-wf/cancel")
            .body(json!({}))
            .bearer(&read),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let rows = deny_rows(&mut conn).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].actor, format!("token:{read_id}"));
}

/// A refused reserved signal name writes one failed audit row (issue #2972).
///
/// The row has the operation, source and actor of the refusing ingress, and
/// the error code as its summary. An unreserved name writes no row.
#[tokio::test]
async fn a_reserved_signal_refusal_writes_one_failed_audit_row() {
    use autumn_harvest::audit::{
        AuditFilters, OP_WORKFLOW_SIGNAL, SOURCE_API, STATUS_FAILED, list_audit,
    };
    use autumn_harvest_plugin::api::{
        AnswerRouteForm, RESERVED_SIGNAL_NAMESPACE, RefusalAudit, refuse_reserved_signal,
    };

    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let state = api_state(&pool);
    let route = "POST /workflows/{id}/signal/{signal_name}";
    let mut audit = RefusalAudit::workflow(
        "token:forger",
        OP_WORKFLOW_SIGNAL,
        Some("wf-1"),
        route,
        SOURCE_API,
    );
    audit.idempotency_key = Some("k1");

    let unreserved =
        refuse_reserved_signal(&state, "order_event", AnswerRouteForm::Execution, &audit).await;
    assert!(unreserved.is_none());

    let refused = refuse_reserved_signal(
        &state,
        "tool_approval:0:0:c1",
        AnswerRouteForm::Execution,
        &audit,
    )
    .await
    .expect("a reserved name is refused");
    assert_eq!(refused.status(), StatusCode::FORBIDDEN);

    let rows = list_audit(&mut conn, &AuditFilters::default())
        .await
        .unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    let row = &rows[0];
    assert_eq!(row.actor, "token:forger");
    assert_eq!(row.operation, OP_WORKFLOW_SIGNAL);
    assert_eq!(row.status, STATUS_FAILED);
    assert_eq!(
        row.error_summary.as_deref(),
        Some(RESERVED_SIGNAL_NAMESPACE)
    );
    assert_eq!(row.target_id.as_deref(), Some("wf-1"));
    assert_eq!(row.route_or_command, route);
    assert_eq!(row.idempotency_key.as_deref(), Some("k1"));
    assert_eq!(row.source, SOURCE_API);
}

// ── Authorizer hook ───────────────────────────────────────────────────────────

/// A custom authorizer denies by tenant key.
#[tokio::test]
async fn authorizer_denies_by_tenant_key() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let app = authorized_app(&pool, |req| {
        if req.tenant_key == Some("globex") {
            AuthzDecision::deny("tenant globex is closed")
        } else {
            AuthzDecision::Allow
        }
    });

    let (status, body) = send(&app, Call::new("GET", "/workflows").tenant("globex")).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
    // The caller never sees the policy reason.
    assert!(!body.to_string().contains("closed"), "{body:?}");

    let (status, _) = send(&app, Call::new("GET", "/workflows").tenant("acme")).await;
    assert_ne!(status, StatusCode::FORBIDDEN);
    let (status, _) = send(&app, Call::new("GET", "/workflows")).await;
    assert_ne!(status, StatusCode::FORBIDDEN);

    let rows = deny_rows(&mut conn).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    let summary = rows[0].error_summary.as_deref().unwrap_or_default();
    assert!(summary.contains("tenant globex is closed"), "{summary}");
    assert!(summary.contains(r#"tenant="globex""#), "{summary}");
    assert_eq!(rows[0].route_or_command, "GET /workflows");
}

/// A tenant header that is too long is rejected before the authorizer runs.
#[tokio::test]
async fn oversized_tenant_header_is_400() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = authorized_app(&pool, |_| AuthzDecision::Allow);
    let long = "t".repeat(129);
    let (status, _) = send(&app, Call::new("GET", "/workflows").tenant(&long)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// Percent-encode the first character of an id, as a client may.
fn encode_first_char(id: &str) -> String {
    let mut chars = id.chars();
    let first = chars.next().expect("non-empty id");
    format!("%{:02X}{}", u32::from(first), chars.as_str())
}

/// A custom authorizer denies by shard. The shard comes from the execution id
/// in the path, a `shard_id` query parameter, or a start body.
#[tokio::test]
async fn authorizer_denies_by_shard() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let app = authorized_app(&pool, deny_shard_7);

    let on_7 = ExecutionId::new_for_shard(ShardId::new(7));
    let on_3 = ExecutionId::new_for_shard(ShardId::new(3));

    let (status, _) = send(&app, Call::new("GET", &format!("/workflows/{on_7}"))).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "exec id on shard 7");
    let (status, _) = send(&app, Call::new("GET", &format!("/workflows/{on_3}"))).await;
    assert_ne!(status, StatusCode::FORBIDDEN, "exec id on shard 3");

    // The handler decodes the path, so the hook must too.
    let encoded = encode_first_char(&on_7.to_string());
    let (status, _) = send(
        &app,
        Call::new("POST", &format!("/workflows/{encoded}/cancel")).body(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "percent-encoded exec id");

    // HEAD is served by the GET handler.
    let (status, _) = send(&app, Call::new("HEAD", &format!("/workflows/{on_7}"))).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "HEAD on shard 7");

    // A query shard on a route that scopes by it.
    let (status, _) = send(&app, Call::new("GET", "/admin/history/exports?shard_id=7")).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "query shard_id=7");
    let (status, _) = send(&app, Call::new("GET", "/admin/history/exports?shard_id=3")).await;
    assert_ne!(status, StatusCode::FORBIDDEN, "query shard_id=3");
    let (status, _) = send(
        &app,
        Call::new("GET", "/admin/external-handoffs?shard=3&shard=7"),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "every named shard is checked"
    );

    let (status, _) = send(
        &app,
        Call::new("POST", "/workflows/some-wf/start").body(json!({ "shard_id": 7 })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "start pinned to shard 7");
    // The handler gets the rebuilt body. A field of the wrong type proves it:
    // the handler's JSON extractor answers 422, where an empty body gives 400.
    let (status, body) = send(
        &app,
        Call::new("POST", "/workflows/some-wf/start")
            .body(json!({ "shard_id": 3, "reuse_policy": 5 })),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "the handler must see the start body: {body:?}"
    );

    // Ids of other kinds never decode to a shard.
    let (status, _) = send(&app, Call::new("DELETE", &format!("/admin/tokens/{on_7}"))).await;
    assert_ne!(
        status,
        StatusCode::FORBIDDEN,
        "a token id is not an exec id"
    );

    let rows = deny_rows(&mut conn).await;
    assert_eq!(rows.len(), 6, "{rows:?}");
    assert!(rows.iter().all(|r| r.shard_id == Some(7)), "{rows:?}");
}

/// Create and migrate a second database on the same server as `url`.
async fn second_database(url: &str) -> String {
    use diesel_async::{AsyncConnection, SimpleAsyncConnection};
    let db = format!("harvest_authz_live_{}", uuid::Uuid::new_v4().simple());
    let mut admin = AsyncPgConnection::establish(url)
        .await
        .expect("admin connect");
    diesel::sql_query(format!("CREATE DATABASE {db}"))
        .execute(&mut admin)
        .await
        .expect("create db");
    let (base, query) = url
        .split_once('?')
        .map_or((url, None), |(b, q)| (b, Some(q)));
    let prefix = base.rsplit_once('/').map_or(base, |(p, _)| p);
    let live = query.map_or_else(
        || format!("{prefix}/{db}"),
        |q| format!("{prefix}/{db}?{q}"),
    );
    let mut conn = AsyncPgConnection::establish(&live)
        .await
        .expect("db connect");
    conn.batch_execute(&autumn_harvest::test_init_sql())
        .await
        .expect("migrate db");
    live
}

/// A rebalanced execution is checked against the shard it lives on now, as
/// well as its entry shard. The handler follows the forward to the live shard.
#[tokio::test]
async fn rebalanced_execution_is_checked_on_its_live_shard() {
    let (url, _c) = setup_database().await;
    let entry_pool = build_pool(&url);
    let live_pool = build_pool(&second_database(&url).await);
    let mut conn = entry_pool.get().await.unwrap();
    scrub(&mut conn).await;

    // A sealed source row on shard 0 that forwards to shard 7.
    let exec = ExecutionId::new_for_shard(ShardId::new(0));
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions \
         (id, workflow_name, workflow_id, shard_id, input, state, migrated_to_shard, migrated_at) \
         VALUES ($1, 'wf', $2, 0, '{}'::jsonb, 'MIGRATED', 7, NOW())",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec.as_uuid())
    .bind::<diesel::sql_types::Text, _>(exec.to_string())
    .execute(&mut conn)
    .await
    .unwrap();

    let shards = vec![ShardId::new(0), ShardId::new(7)];
    let state = HarvestApiState::new();
    state.install_storage_pool(HarvestDbPool::from(ShardedDbPool::from_map(
        [
            (ShardId::new(0), entry_pool.clone()),
            (ShardId::new(7), live_pool),
        ]
        .into_iter()
        .collect(),
        ShardId::new(0),
    )));
    state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(vec![], vec![])),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("authz-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::new(shards.clone(), shards, ShardId::new(0)),
    ));
    let app = authorized_app_with_state(&state, deny_shard_7);

    let (status, _) = send(
        &app,
        Call::new("POST", &format!("/workflows/{exec}/cancel")).body(json!({})),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "live shard 7 must be checked"
    );
    let rows = deny_rows(&mut conn).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].shard_id, Some(7));
}

/// A two-shard app: shard 0 on `entry_pool`, shard 7 on `live_pool`, with a
/// hook that denies shard 7.
fn two_shard_app(entry_pool: &DbPool, live_pool: DbPool) -> App {
    let state = two_shard_state(entry_pool, live_pool);
    authorized_app_with_state(&state, deny_shard_7)
}

/// The state of a two-shard app: shard 0 on `entry_pool`, shard 7 on
/// `live_pool`. Shard 0 is the default shard.
fn two_shard_state(entry_pool: &DbPool, live_pool: DbPool) -> HarvestApiState {
    let shards = vec![ShardId::new(0), ShardId::new(7)];
    let state = HarvestApiState::new();
    state.install_storage_pool(HarvestDbPool::from(ShardedDbPool::from_map(
        [
            (ShardId::new(0), entry_pool.clone()),
            (ShardId::new(7), live_pool),
        ]
        .into_iter()
        .collect(),
        ShardId::new(0),
    )));
    state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(vec![], vec![])),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("authz-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::new(shards.clone(), shards, ShardId::new(0)),
    ));
    state
}

/// Insert a bare execution row.
async fn insert_execution(
    conn: &mut AsyncPgConnection,
    id: ExecutionId,
    state: &str,
    retry_of: Option<ExecutionId>,
    migrated_to: Option<i32>,
) {
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions \
         (id, workflow_name, workflow_id, shard_id, input, state, retry_of_exec_id, \
          migrated_to_shard, migrated_at) \
         VALUES ($1, 'wf', $2, 0, '{}'::jsonb, $3, $4, $5, \
                 CASE WHEN $5 IS NULL THEN NULL ELSE NOW() END)",
    )
    .bind::<diesel::sql_types::Uuid, _>(id.as_uuid())
    .bind::<diesel::sql_types::Text, _>(id.to_string())
    .bind::<diesel::sql_types::Text, _>(state)
    .bind::<diesel::sql_types::Nullable<diesel::sql_types::Uuid>, _>(retry_of.map(|r| r.as_uuid()))
    .bind::<diesel::sql_types::Nullable<diesel::sql_types::Integer>, _>(migrated_to)
    .execute(conn)
    .await
    .unwrap();
}

/// A handler that follows the retry chain can reach a later attempt on
/// another shard. The hook checks the shard of every attempt.
#[tokio::test]
async fn retry_chain_attempts_are_checked_on_their_shards() {
    let (url, _c) = setup_database().await;
    let entry_pool = build_pool(&url);
    let live_url = second_database(&url).await;
    let live_pool = build_pool(&live_url);
    let mut conn = entry_pool.get().await.unwrap();
    let mut live_conn = live_pool.get().await.unwrap();
    scrub(&mut conn).await;

    // Attempt 1 failed on shard 0. Attempt 2 was moved to shard 7.
    let first = ExecutionId::new_for_shard(ShardId::new(0));
    let second = ExecutionId::new_for_shard(ShardId::new(0));
    insert_execution(&mut conn, first, "FAILED", None, None).await;
    insert_execution(&mut conn, second, "MIGRATED", Some(first), Some(7)).await;
    insert_execution(&mut live_conn, second, "RUNNING", Some(first), None).await;

    let app = two_shard_app(&entry_pool, live_pool);
    let (status, _) = send(
        &app,
        Call::new("GET", &format!("/workflows/{first}/result")),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "attempt 2 lives on shard 7");
    let rows = deny_rows(&mut conn).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].shard_id, Some(7));

    // An exact-attempt route reads only attempt 1, so shard 7 is not checked.
    let (status, _) = send(
        &app,
        Call::new("GET", &format!("/workflows/{first}/history")),
    )
    .await;
    assert_ne!(
        status,
        StatusCode::FORBIDDEN,
        "history reads only attempt 1"
    );
    assert_eq!(deny_rows(&mut conn).await.len(), 1);
}

/// Record that `exec` continued as new into `successor`. The row of `exec`
/// must already be `CONTINUED_AS_NEW`.
async fn continue_as_new(conn: &mut AsyncPgConnection, exec: ExecutionId, successor: ExecutionId) {
    let events = [WorkflowEvent::WorkflowContinuedAsNew {
        new_exec_id: successor,
        input: json!({}),
        new_workflow_type: None,
    }];
    store::append_events(conn, exec, &events, 0)
        .await
        .expect("append the continued-as-new event");
}

/// A predecessor `first` on shard 0 that continued as new into `second`.
/// `second` was then moved to shard 7, where it completed.
async fn continued_as_new_onto_shard_7(
    conn: &mut AsyncPgConnection,
    live_conn: &mut AsyncPgConnection,
) -> (ExecutionId, ExecutionId) {
    let first = ExecutionId::new_for_shard(ShardId::new(0));
    let second = ExecutionId::new_for_shard(ShardId::new(0));
    insert_execution(conn, first, "CONTINUED_AS_NEW", None, None).await;
    continue_as_new(conn, first, second).await;
    insert_execution(conn, second, "MIGRATED", None, Some(7)).await;
    insert_execution(live_conn, second, "COMPLETED", None, None).await;
    (first, second)
}

/// `/result` follows a continued-as-new chain to its end. A successor on
/// another shard is checked on that shard.
#[tokio::test]
async fn continued_as_new_successor_is_checked_on_its_shard() {
    let (url, _c) = setup_database().await;
    let entry_pool = build_pool(&url);
    let live_pool = build_pool(&second_database(&url).await);
    let mut conn = entry_pool.get().await.unwrap();
    let mut live_conn = live_pool.get().await.unwrap();
    scrub(&mut conn).await;
    let (first, _second) = continued_as_new_onto_shard_7(&mut conn, &mut live_conn).await;
    drop(live_conn);

    let app = two_shard_app(&entry_pool, live_pool);
    let (status, body) = send(
        &app,
        Call::new("GET", &format!("/workflows/{first}/result")),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "the successor lives on shard 7: {body:?}"
    );
    let rows = deny_rows(&mut conn).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].shard_id, Some(7));
}

/// The shards of a continued-as-new successor are inside the fence. An
/// allowed `/result` reaches the successor and does not trip its own fence.
#[tokio::test]
async fn continued_as_new_successor_is_inside_the_fence() {
    let (url, _c) = setup_database().await;
    let entry_pool = build_pool(&url);
    let live_pool = build_pool(&second_database(&url).await);
    let mut conn = entry_pool.get().await.unwrap();
    let mut live_conn = live_pool.get().await.unwrap();
    scrub(&mut conn).await;
    let (first, _second) = continued_as_new_onto_shard_7(&mut conn, &mut live_conn).await;
    drop(live_conn);

    let state = two_shard_state(&entry_pool, live_pool);
    let app = authorized_app_with_state(&state, |_| AuthzDecision::Allow);
    let (status, body) = send(
        &app,
        Call::new("GET", &format!("/workflows/{first}/result")),
    )
    .await;
    assert_ne!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "the successor's shard is inside the fence: {body:?}"
    );
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body["state"], json!("completed"), "{body:?}");
    assert!(deny_rows(&mut conn).await.is_empty());
}

/// Move `exec` from shard 0 to shard 7 the way a rebalance cutover leaves it.
/// The entry database keeps a sealed `MIGRATED` row that forwards to shard 7.
/// The shard 7 database holds the live row.
///
/// Uses its own connections, so the app's pool for shard 7 stays untouched.
async fn cut_over_to_shard_7(entry_url: &str, live_url: &str, exec: ExecutionId) {
    use diesel_async::AsyncConnection;
    let mut entry = AsyncPgConnection::establish(entry_url)
        .await
        .expect("entry connect");
    let mut live = AsyncPgConnection::establish(live_url)
        .await
        .expect("live connect");
    insert_execution(&mut live, exec, "RUNNING", None, None).await;
    diesel::sql_query(
        "UPDATE harvest_workflow_executions \
         SET state = 'MIGRATED', migrated_to_shard = 7, migrated_at = NOW() \
         WHERE id = $1",
    )
    .bind::<diesel::sql_types::Uuid, _>(exec.as_uuid())
    .execute(&mut entry)
    .await
    .expect("seal entry row");
}

/// The state of `exec` on the database at `url`, if it has a row there.
async fn execution_state(url: &str, exec: ExecutionId) -> Option<String> {
    use diesel::OptionalExtension;
    use diesel_async::AsyncConnection;
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Text)]
        state: String,
    }
    let mut conn = AsyncPgConnection::establish(url).await.expect("connect");
    diesel::sql_query("SELECT state FROM harvest_workflow_executions WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(exec.as_uuid())
        .get_result::<Row>(&mut conn)
        .await
        .optional()
        .expect("read state")
        .map(|r| r.state)
}

/// A policy that allows shard 0 and denies shard 7. The first time it allows
/// shard 0 for `exec`, it also cuts `exec` over to shard 7. The hook has
/// already resolved and checked shard 0 at that point, and the handler has
/// not run yet. That is the window a concurrent rebalance cutover can hit.
struct CutoverAfterCheck {
    entry_url: String,
    live_url: String,
    exec: ExecutionId,
    cut: AtomicBool,
}

impl HarvestAuthorizer for CutoverAfterCheck {
    fn authorize<'a>(&'a self, request: &'a AuthzRequest<'a>) -> AuthzFuture<'a> {
        Box::pin(async move {
            match request.shard {
                Some(shard) if shard == ShardId::new(7) => {
                    AuthzDecision::deny("shard 7 is out of region")
                }
                Some(shard) if shard == ShardId::new(0) => {
                    if !self.cut.swap(true, Ordering::SeqCst) {
                        cut_over_to_shard_7(&self.entry_url, &self.live_url, self.exec).await;
                    }
                    AuthzDecision::Allow
                }
                _ => AuthzDecision::Allow,
            }
        })
    }
}

/// A cutover between the hook's check and the handler cannot lead the
/// handler onto a shard the policy denies. The handler gets `503`, reads and
/// writes nothing on the new shard, and the retry is checked on that shard.
#[tokio::test]
async fn cutover_between_hook_and_handler_is_fenced() {
    let (url, _c) = setup_database().await;
    let entry_pool = build_pool(&url);
    let live_url = second_database(&url).await;
    // The app's own pool for shard 7. The test never uses it, so its size
    // counts the handler's checkouts on shard 7 exactly.
    let live_pool = build_pool(&live_url);
    let mut conn = entry_pool.get().await.unwrap();
    scrub(&mut conn).await;

    let exec = ExecutionId::new_for_shard(ShardId::new(0));
    insert_execution(&mut conn, exec, "RUNNING", None, None).await;
    let state = two_shard_state(&entry_pool, live_pool.clone());
    let app = StandaloneAdminAuth::new()
        .with_api_tokens()
        .with_admin_auth_boundary()
        .with_authorizer(CutoverAfterCheck {
            entry_url: url.clone(),
            live_url: live_url.clone(),
            exec,
            cut: AtomicBool::new(false),
        })
        .mount(composed_router(&state), &state);

    // The hook checks shard 0. The policy allows it and cuts the run over to
    // shard 7. The handler then follows the forward onto shard 7.
    let (status, body) = send(
        &app,
        Call::new("POST", &format!("/workflows/{exec}/cancel")).body(json!({})),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "the fence must stop the handler: {body:?}"
    );
    let text = body.to_string();
    assert!(text.contains("retry"), "a retry hint: {text}");
    assert!(
        !text.contains("out of region"),
        "the deny reason stays out of the response: {text}"
    );
    assert_eq!(
        live_pool.status().size,
        0,
        "the handler checked out nothing on shard 7"
    );
    assert_eq!(
        execution_state(&live_url, exec).await.as_deref(),
        Some("RUNNING"),
        "the handler wrote nothing on shard 7"
    );
    assert!(
        deny_rows(&mut conn).await.is_empty(),
        "a fenced miss is not a policy deny"
    );

    // The retry is checked on the shard the run lives on now.
    let (status, _) = send(
        &app,
        Call::new("POST", &format!("/workflows/{exec}/cancel")).body(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "the retry sees shard 7");
    let rows = deny_rows(&mut conn).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].shard_id, Some(7));
    assert_eq!(
        execution_state(&live_url, exec).await.as_deref(),
        Some("RUNNING")
    );

    // The happy path: a run that stays on shard 0 is cancelled.
    let steady = ExecutionId::new_for_shard(ShardId::new(0));
    insert_execution(&mut conn, steady, "RUNNING", None, None).await;
    let (status, body) = send(
        &app,
        Call::new("POST", &format!("/workflows/{steady}/cancel")).body(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body:?}");
    assert_eq!(
        execution_state(&url, steady).await.as_deref(),
        Some("CANCELLED")
    );
    assert_eq!(deny_rows(&mut conn).await.len(), 1);
}

/// Open an SSE stream through `app` and return its body as a chunk stream.
async fn open_stream(app: &App, uri: &str) -> axum::body::BodyDataStream {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("stream request");
    assert_eq!(response.status(), StatusCode::OK, "the stream opens");
    response.into_body().into_data_stream()
}

/// The next chunk of `body`, or `None` once the body ends.
///
/// Panics when no chunk arrives within `wait`. A live stream pings at
/// least once per keepalive interval, so a silent body is a hang.
async fn next_chunk(body: &mut axum::body::BodyDataStream, wait: Duration) -> Option<String> {
    match tokio::time::timeout(wait, body.next()).await {
        Ok(Some(Ok(bytes))) => Some(String::from_utf8_lossy(&bytes).to_string()),
        Ok(Some(Err(e))) => panic!("stream body error: {e}"),
        Ok(None) => None,
        Err(elapsed) => panic!("no SSE chunk within {wait:?}: {elapsed}"),
    }
}

/// Read chunks until one contains `needle`, the body ends, or `deadline`
/// elapses. Returns every chunk read and whether `needle` was found.
async fn read_until(
    body: &mut axum::body::BodyDataStream,
    needle: &str,
    deadline: Duration,
) -> (Vec<String>, bool) {
    let start = std::time::Instant::now();
    let mut chunks = Vec::new();
    loop {
        let Some(left) = deadline.checked_sub(start.elapsed()) else {
            return (chunks, false);
        };
        match tokio::time::timeout(left, body.next()).await {
            Ok(Some(Ok(bytes))) => {
                let chunk = String::from_utf8_lossy(&bytes).to_string();
                let found = chunk.contains(needle);
                chunks.push(chunk);
                if found {
                    return (chunks, true);
                }
            }
            Ok(Some(Err(e))) => panic!("stream body error: {e}"),
            Ok(None) | Err(_) => return (chunks, false),
        }
    }
}

/// A rebalance cutover after an SSE stream opened moves the run to a shard
/// the policy never saw. The fenced producer cannot follow it. The stream
/// must end with an `error` frame instead of pinging on the old shard
/// forever. The client then reconnects, and the reconnect is checked on the
/// live shard. `uri` names the stream route for the execution.
async fn assert_cutover_ends_the_stream(uri: impl Fn(ExecutionId) -> String) {
    let (url, _c) = setup_database().await;
    let entry_pool = build_pool(&url);
    let live_url = second_database(&url).await;
    let live_pool = build_pool(&live_url);
    let mut conn = entry_pool.get().await.unwrap();
    scrub(&mut conn).await;

    let exec = ExecutionId::new_for_shard(ShardId::new(0));
    insert_execution(&mut conn, exec, "RUNNING", None, None).await;
    let state = two_shard_state(&entry_pool, live_pool);
    state.set_workflow_result_notification_database_urls([
        (ShardId::new(0), url.clone()),
        (ShardId::new(7), live_url.clone()),
    ]);
    state.set_sse_keepalive_interval(Duration::from_millis(200));
    let app = authorized_app_with_state(&state, |_| AuthzDecision::Allow);

    // The stream is live on shard 0: a keepalive ping arrives.
    let mut body = open_stream(&app, &uri(exec)).await;
    let (chunks, found) = read_until(&mut body, "ping", Duration::from_secs(3)).await;
    assert!(found, "a keepalive ping on the old shard: {chunks:?}");

    // The run moves to shard 7, which the policy never saw.
    cut_over_to_shard_7(&url, &live_url, exec).await;

    // The fenced producer ends the stream with an error frame.
    let (chunks, found) =
        read_until(&mut body, "outside_shard_fence", Duration::from_secs(3)).await;
    assert!(
        found,
        "the fenced stream must end with an error frame, not keep pinging: {chunks:?}"
    );
    let frame = chunks.last().unwrap();
    assert!(frame.contains("event: error"), "{frame}");
    assert!(frame.contains("\"retry\":true"), "{frame}");

    // The body ends, so the client reconnects. No ping follows the frame.
    let after = next_chunk(&mut body, Duration::from_secs(3)).await;
    assert_eq!(after, None, "the body ends after the error frame");
    assert!(
        deny_rows(&mut conn).await.is_empty(),
        "a fenced miss is not a policy deny"
    );
}

/// The progress stream, `GET /workflows/{id}/stream`.
#[tokio::test]
async fn cutover_mid_stream_ends_the_sse_stream() {
    assert_cutover_ends_the_stream(|exec| format!("/workflows/{exec}/stream")).await;
}

/// The execution event stream, `GET /executions/{exec_id}/events/stream`.
#[tokio::test]
async fn cutover_mid_stream_ends_the_event_stream() {
    assert_cutover_ends_the_stream(|exec| format!("/executions/{exec}/events/stream")).await;
}

/// With no authorizer, no fence is installed. The handler follows the
/// forward onto the new shard, as it did before the hook existed.
#[tokio::test]
async fn cutover_without_an_authorizer_is_followed() {
    let (url, _c) = setup_database().await;
    let entry_pool = build_pool(&url);
    let live_url = second_database(&url).await;
    let live_pool = build_pool(&live_url);
    let mut conn = entry_pool.get().await.unwrap();
    scrub(&mut conn).await;

    let exec = ExecutionId::new_for_shard(ShardId::new(0));
    insert_execution(&mut conn, exec, "RUNNING", None, None).await;
    cut_over_to_shard_7(&url, &live_url, exec).await;
    let state = two_shard_state(&entry_pool, live_pool.clone());
    let app = StandaloneAdminAuth::new()
        .with_api_tokens()
        .with_admin_auth_boundary()
        .mount(composed_router(&state), &state);

    let (status, body) = send(
        &app,
        Call::new("POST", &format!("/workflows/{exec}/cancel")).body(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body:?}");
    assert!(live_pool.status().size >= 1, "the handler reached shard 7");
    assert_eq!(
        execution_state(&live_url, exec).await.as_deref(),
        Some("CANCELLED")
    );
}

/// A lineage route reads, or erases, every shard for descendants, so the
/// hook also sees `None`. A shard-confining policy then fails closed.
#[tokio::test]
async fn lineage_fan_out_routes_also_check_none() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let (app, seen) = recording_app(&pool);
    let on_3 = ExecutionId::new_for_shard(ShardId::new(3));
    for (method, route, body) in [
        ("GET", "children", None),
        ("GET", "tree", None),
        ("POST", "erase-payloads", Some(json!({"reason": "drill"}))),
    ] {
        seen.lock().unwrap().clear();
        let uri = format!("/workflows/{on_3}/{route}");
        let mut call = Call::new(method, &uri);
        if let Some(body) = body {
            call = call.body(body);
        }
        let _ = send(&app, call).await;
        let calls = seen.lock().unwrap().clone();
        assert!(calls.contains(&None), "{route}: {calls:?}");
        assert!(calls.contains(&Some(ShardId::new(3))), "{route}: {calls:?}");
    }
    // A single-execution route does not fan out.
    seen.lock().unwrap().clear();
    let _ = send(&app, Call::new("GET", &format!("/workflows/{on_3}"))).await;
    assert!(!seen.lock().unwrap().contains(&None));
}

/// A query shard on a route that ignores it must not reach the hook. The
/// handler reads every shard, so the hook sees `None`.
#[tokio::test]
async fn query_shard_on_a_route_that_ignores_it_is_none() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let (app, seen) = recording_app(&pool);

    let (status, _) = send(&app, Call::new("GET", "/workflows?shard_id=7")).await;
    assert_ne!(status, StatusCode::FORBIDDEN);
    assert_eq!(seen.lock().unwrap().clone(), vec![None]);
}

/// The nested `/ui` routes carry the shard of their execution id.
#[tokio::test]
async fn ui_execution_routes_carry_the_shard() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let app = authorized_app(&pool, deny_shard_7);

    let on_7 = ExecutionId::new_for_shard(ShardId::new(7));
    let on_3 = ExecutionId::new_for_shard(ShardId::new(3));
    let (status, _) = send(
        &app,
        Call::new("POST", &format!("/ui/workflows/{on_7}/cancel")),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "UI cancel on shard 7");
    let (status, _) = send(&app, Call::new("GET", &format!("/ui/workflows/{on_7}"))).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "UI detail on shard 7");
    let (status, _) = send(
        &app,
        Call::new("POST", &format!("/ui/dags/nightly/runs/{on_7}/retry")),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "UI DAG retry on shard 7");
    let (status, _) = send(&app, Call::new("GET", &format!("/ui/workflows/{on_3}"))).await;
    assert_ne!(status, StatusCode::FORBIDDEN, "UI detail on shard 3");
    assert_eq!(deny_rows(&mut conn).await.len(), 3);
}

/// Mutations that name a shard in the body carry it to the hook.
#[tokio::test]
async fn body_shard_routes_carry_the_shard() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let app = authorized_app(&pool, deny_shard_7);

    for (uri, body) in [
        (
            "/admin/queues/q/pause",
            json!({ "shard_id": 7, "reason": "drill" }),
        ),
        (
            "/admin/queues/q/resume",
            json!({ "shard_id": 7, "reason": "drill" }),
        ),
        ("/dlq/redrive", json!({ "shard_id": 7 })),
        ("/dead-letters/replay", json!({ "shard_id": 7 })),
        ("/admin/audit-export/decommission", json!({ "shard": 7 })),
        ("/admin/audit-export/reactivate", json!({ "shard": 7 })),
        (
            "/admin/audit-export/redrive",
            json!({ "shard": 7, "to_seq": 0 }),
        ),
    ] {
        let (status, resp) = send(&app, Call::new("POST", uri).body(body)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {resp:?}");
    }
    // The bulk DLQ routes also take a form body.
    let (status, _) = send(
        &app,
        Call::new("POST", "/dead-letters/discard").form("shard_id=7&dry_run=true"),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "form shard_id=7");

    // No shard in the body means every shard, so the hook sees `None`.
    let (status, _) = send(
        &app,
        Call::new("POST", "/admin/queues/q/pause").body(json!({ "reason": "drill" })),
    )
    .await;
    assert_ne!(status, StatusCode::FORBIDDEN, "fleet-wide pause");
    assert_eq!(deny_rows(&mut conn).await.len(), 8);
}

/// A start body `residency_key` resolves through the shard router.
#[tokio::test]
async fn residency_key_start_resolves_the_shard() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let shards = vec![ShardId::new(0), ShardId::new(7)];
    let router = ShardRouter::new(shards.clone(), shards, ShardId::new(0))
        .with_residency_map([("eu".to_string(), ShardId::new(7))]);
    let app = authorized_app_with_state(&api_state_with_router(&pool, router), deny_shard_7);

    let (status, _) = send(
        &app,
        Call::new("POST", "/workflows/some-wf/start").body(json!({ "residency_key": " eu " })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "eu resolves to shard 7");
    let (status, _) = send(
        &app,
        Call::new("POST", "/workflows/some-wf/start").body(json!({ "residency_key": "us" })),
    )
    .await;
    assert_ne!(
        status,
        StatusCode::FORBIDDEN,
        "undeclared key: the handler decides"
    );
    let rows = deny_rows(&mut conn).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].shard_id, Some(7));
}

/// A hook that confines a caller to keys under `acme/`. It denies the rest,
/// and a missing key too.
fn acme_keys_only(req: &AuthzRequest<'_>) -> AuthzDecision {
    match req.workflow_id {
        Some(id) if id.starts_with("acme/") => AuthzDecision::Allow,
        Some(id) => AuthzDecision::deny(format!("key {id} is out of scope")),
        None => AuthzDecision::deny("no key"),
    }
}

/// The hook sees the body `workflow_id` on the three start routes
/// (issue #2081).
#[tokio::test]
async fn start_family_routes_carry_the_workflow_id() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let app = authorized_app(&pool, acme_keys_only);

    for (uri, mut body) in [
        ("/workflows/ent/start", json!({ "input": {} })),
        (
            "/workflows/ent/signal-with-start",
            json!({ "signal_name": "op", "start_input": {} }),
        ),
        (
            "/workflows/ent/update-with-start",
            json!({ "update_name": "op", "start_input": {} }),
        ),
    ] {
        body["workflow_id"] = json!("other/1");
        let (status, resp) = send(&app, Call::new("POST", uri).body(body.clone())).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {resp:?}");
        body["workflow_id"] = json!("acme/1");
        let (status, resp) = send(&app, Call::new("POST", uri).body(body)).await;
        assert_ne!(status, StatusCode::FORBIDDEN, "{uri}: {resp:?}");
        // The handler still reads the body the hook buffered.
        assert_ne!(status, StatusCode::UNPROCESSABLE_ENTITY, "{uri}: {resp:?}");
        assert_ne!(status, StatusCode::BAD_REQUEST, "{uri}: {resp:?}");
    }
    let rows = deny_rows(&mut conn).await;
    assert_eq!(rows.len(), 3, "{rows:?}");
}

/// A body the handler rejects, or an id hidden in the input, shows no key.
#[tokio::test]
async fn start_family_hook_sees_no_key_for_a_hidden_or_bad_one() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let app = authorized_app(&pool, acme_keys_only);

    for body in [
        // The only `acme/` key is nested in the input.
        json!({ "signal_name": "op", "start_input": { "workflow_id": "acme/1" } }),
        json!({ "signal_name": "op" }),
        json!({ "signal_name": "op", "workflow_id": 5 }),
    ] {
        let (status, resp) = send(
            &app,
            Call::new("POST", "/workflows/ent/signal-with-start").body(body),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{resp:?}");
    }
}

/// Other routes carry no key, and the hook sees the start input flag.
#[tokio::test]
async fn other_routes_carry_no_workflow_id() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    type Seen = Vec<(String, Option<String>, bool)>;
    let seen: Arc<Mutex<Seen>> = Arc::default();
    let sink = seen.clone();
    let app = authorized_app(&pool, move |req| {
        sink.lock().unwrap().push((
            req.path.to_string(),
            req.workflow_id.map(str::to_string),
            req.start_input_present,
        ));
        AuthzDecision::Allow
    });

    send(
        &app,
        Call::new("POST", "/workflows/by-id/ent/acme%2F1/signal/op")
            .body(json!({ "workflow_id": "acme/1", "start_input": {} })),
    )
    .await;
    send(&app, Call::new("GET", "/workflows")).await;
    send(
        &app,
        Call::new("POST", "/workflows/ent/signal-with-start").body(json!({
            "workflow_id": "acme/1", "signal_name": "op", "start_input": null
        })),
    )
    .await;
    send(
        &app,
        Call::new("POST", "/workflows/ent/start")
            .body(json!({ "workflow_id": "acme/2", "input": {} })),
    )
    .await;
    let seen = seen.lock().unwrap().clone();
    let by_path = |path: &str| seen.iter().find(|(p, _, _)| p == path).cloned().unwrap();
    assert_eq!(
        by_path("/workflows/by-id/ent/acme%2F1/signal/op"),
        (
            "/workflows/by-id/ent/acme%2F1/signal/op".into(),
            None,
            false
        )
    );
    assert_eq!(by_path("/workflows").1, None);
    // A null start input counts as absent.
    assert_eq!(
        by_path("/workflows/ent/signal-with-start").1,
        Some("acme/1".into())
    );
    assert!(!by_path("/workflows/ent/signal-with-start").2);
    assert_eq!(
        by_path("/workflows/ent/start"),
        ("/workflows/ent/start".into(), Some("acme/2".into()), true)
    );
}

/// Repeated or malformed tenant headers are rejected. OPTIONS skips the hook.
#[tokio::test]
async fn tenant_header_edge_cases() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let (app, seen) = recording_app(&pool);

    let req = Request::builder()
        .method("GET")
        .uri("/workflows")
        .header("x-harvest-tenant", "acme")
        .header("x-harvest-tenant", "globex")
        .body(Body::empty())
        .unwrap();
    let status = app.clone().oneshot(req).await.unwrap().status();
    assert_eq!(status, StatusCode::BAD_REQUEST, "two tenant headers");

    let (status, _) = send(&app, Call::new("GET", "/workflows").tenant("   ")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "blank tenant");
    let exact = "t".repeat(128);
    let (status, _) = send(&app, Call::new("GET", "/workflows").tenant(&exact)).await;
    assert_ne!(status, StatusCode::BAD_REQUEST, "128 bytes is accepted");

    let calls_before = seen.lock().unwrap().len();
    let (status, _) = send(&app, Call::new("OPTIONS", "/workflows").tenant("   ")).await;
    assert_ne!(status, StatusCode::BAD_REQUEST, "OPTIONS skips the hook");
    assert_eq!(seen.lock().unwrap().len(), calls_before);
}

/// With no audit store, a deny is still a deny.
#[tokio::test]
async fn deny_without_a_storage_pool_is_still_403() {
    let state = HarvestApiState::new();
    let app = StandaloneAdminAuth::new()
        .with_admin_auth_boundary()
        .with_authorizer(|_: &AuthzRequest<'_>| AuthzDecision::deny("closed"))
        .mount(harvest_api_router(state.clone()), &state);
    let (status, body) = send(&app, Call::new("GET", "/workflows")).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body:?}");
}

/// A body over the request limit is refused before the hook runs.
#[tokio::test]
async fn oversized_start_body_is_413() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let (app, seen) = recording_app(&pool);
    let big = json!({ "input": "x".repeat(2 * 1024 * 1024 + 1) });
    let (status, _) = send(
        &app,
        Call::new("POST", "/workflows/some-wf/start").body(big),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(seen.lock().unwrap().len(), 0);
}

/// A `mutate` token is denied exactly the admin-only routes. An `admin` token
/// is denied nothing.
#[tokio::test]
async fn mutate_token_403_exactly_on_admin_scope_routes() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let app = boundary_app(&pool);
    let (_, mutate) = mint(&app, "ci", "mutate").await;
    let (_, admin) = mint(&app, "root", "admin").await;

    for (template, _) in autumn_harvest::audit::CLASSIFIED_ROUTES {
        let Some((method, tmpl)) = template.split_once(' ') else {
            continue;
        };
        let path: String = tmpl
            .split('/')
            .map(|seg| {
                if seg.starts_with('{') && seg.ends_with('}') {
                    "x"
                } else {
                    seg
                }
            })
            .collect::<Vec<_>>()
            .join("/");
        let admin_only = autumn_harvest::audit::ADMIN_SCOPE_ROUTES.contains(template);
        let (status, _) = send(&app, Call::new(method, &path).bearer(&mutate)).await;
        assert_eq!(
            status == StatusCode::FORBIDDEN,
            admin_only,
            "mutate token on {template}: {status}"
        );
        let (status, _) = send(&app, Call::new(method, &path).bearer(&admin)).await;
        assert_ne!(status, StatusCode::FORBIDDEN, "admin token on {template}");
    }
}

/// The authorizer sees the verified token principal and the route class.
#[tokio::test]
async fn authorizer_sees_token_principal_and_route_class() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let boundary = boundary_app(&pool);
    let (read_id, read) = mint(&boundary, "dash", "read").await;

    let seen: Arc<Mutex<Vec<(AuthzPrincipal, RouteClass)>>> = Arc::default();
    let sink = seen.clone();
    let app = authorized_app(&pool, move |req| {
        sink.lock().unwrap().push((req.principal, req.route_class));
        AuthzDecision::Allow
    });

    let (status, _) = send(&app, Call::new("GET", "/workflows").bearer(&read)).await;
    assert_ne!(status, StatusCode::FORBIDDEN);
    let (status, _) = send(&app, Call::new("GET", "/workflows")).await;
    assert_ne!(status, StatusCode::FORBIDDEN);

    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 2, "{seen:?}");
    match seen[0].0 {
        AuthzPrincipal::Token { id, scope } => {
            assert_eq!(id.to_string(), read_id);
            assert_eq!(scope, TokenScope::Read);
        }
        other => panic!("expected a token principal, got {other:?}"),
    }
    assert_eq!(seen[0].1, RouteClass::ReadOnly);
    assert!(matches!(seen[1].0, AuthzPrincipal::Embedder));
}

/// An allow-all authorizer cannot widen a token scope.
#[tokio::test]
async fn authorizer_cannot_widen_a_token_scope() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let boundary = boundary_app(&pool);
    let (_, read) = mint(&boundary, "dash", "read").await;
    let (_, mutate) = mint(&boundary, "ci", "mutate").await;

    let app = authorized_app(&pool, |_| AuthzDecision::Allow);
    let (status, _) = send(
        &app,
        Call::new("POST", "/workflows/some-wf/cancel")
            .body(json!({}))
            .bearer(&read),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = send(
        &app,
        Call::new("POST", "/admin/tokens")
            .body(json!({ "name": "x", "scope": "read" }))
            .bearer(&mutate),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

/// Deny rows reach the SIEM export like any other audit row.
#[tokio::test]
async fn deny_rows_reach_the_siem_export() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = pool.get().await.unwrap();
    scrub(&mut conn).await;
    let app = authorized_app(&pool, |req| {
        if req.tenant_key == Some("globex") {
            AuthzDecision::deny("tenant globex is closed")
        } else {
            AuthzDecision::Allow
        }
    });
    let (status, _) = send(&app, Call::new("GET", "/workflows").tenant("globex")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    autumn_harvest::audit_export::ensure_cursor_row(&mut conn, 0)
        .await
        .expect("cursor row");
    let claim = autumn_harvest::audit_export::claim_shard(
        &mut conn,
        0,
        100,
        std::time::Duration::from_secs(60),
        jiff::Timestamp::now(),
    )
    .await
    .expect("claim")
    .expect("the deny row is exportable");
    let deny = claim
        .records
        .iter()
        .find(|r| r.operation == "authz.deny")
        .expect("the export batch carries the deny");
    assert_eq!(deny.status, "failed");
    let wire = autumn_harvest::audit_export::serialize_batch(&claim.records).expect("serialize");
    assert!(String::from_utf8_lossy(&wire).contains("authz.deny"));
}
