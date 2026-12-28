//! HTTP integration tests for `PATCH /tasks/{id}` against a real Postgres.
//!
//! Coverage:
//!   (a) A `PENDING` task takes the new priority, and the route writes an
//!       audit row with the actor.
//!   (b) A task in a terminal state answers `updated: false` and writes no
//!       audit row.
//!   (c) An unknown task is a 404. A bad id or a bad body is a 400.
//!   (d) Without the admin boundary, the route is a 401.
//!
//! `tests/sqlite_plugin/queue_admin_parity.rs` holds the SQLite twins.

#![allow(clippy::doc_markdown)]

use std::sync::Arc;

use autumn_harvest::audit::OP_TASK_REPRIORITIZE;
use autumn_harvest::models::NewWorkflowExecution;
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::schema::{harvest_task_queue, harvest_workflow_executions};
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, harvest_api_router,
};
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use diesel::{ExpressionMethods, QueryDsl};
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;
use uuid::Uuid;

type HarvestApiApp = axum::Router;

/// The actor of each call.
const TEST_ACTOR: &str = "alice@ops";

/// Swap the database name of a Postgres URL and keep any query string.
fn replace_db_name(url: &str, db: &str) -> String {
    let (base, query) = url
        .split_once('?')
        .map_or((url, None), |(b, q)| (b, Some(q)));
    let prefix = base.rsplit_once('/').map_or(base, |(p, _)| p);
    query.map_or_else(
        || format!("{prefix}/{db}"),
        |q| format!("{prefix}/{db}?{q}"),
    )
}

/// Make a new, migrated database for one test.
///
/// With `HARVEST_TEST_DATABASE_URL` set, the test makes a new database on that
/// server. Otherwise it starts a Postgres container, which needs Docker.
async fn setup_database() -> (String, Option<ContainerAsync<Postgres>>) {
    let (admin_url, container) = if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        (url, None)
    } else {
        let container = Postgres::default()
            .with_tag("16")
            .start()
            .await
            .expect("postgres container should start");
        let host = container.get_host().await.unwrap();
        let port = container.get_host_port_ipv4(5432).await.unwrap();
        (
            format!("postgres://postgres:postgres@{host}:{port}/postgres"),
            Some(container),
        )
    };

    let fresh_db = format!("harvest_taskprio_test_{}", Uuid::new_v4().simple());
    let mut admin_conn = <AsyncPgConnection as AsyncConnection>::establish(&admin_url)
        .await
        .expect("connect to admin database");
    diesel::sql_query(format!("CREATE DATABASE {fresh_db}"))
        .execute(&mut admin_conn)
        .await
        .expect("create fresh test database");

    let db_url = replace_db_name(&admin_url, &fresh_db);
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&db_url)
        .await
        .expect("connect to fresh test database");
    diesel_async::SimpleAsyncConnection::batch_execute(&mut conn, &autumn_harvest::test_init_sql())
        .await
        .expect("apply migrations to fresh test database");

    (db_url, container)
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool should build")
}

fn build_app(pool: &DbPool, admin_boundary: bool) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    if admin_boundary {
        api_state.set_admin_auth_boundary(true);
    }
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(vec![], vec![])),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("task-priority-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::default(),
    ));
    harvest_api_router(api_state)
}

async fn send(app: &HarvestApiApp, uri: &str, body: Body, json_body: bool) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method("PATCH")
        .uri(uri)
        .header("x-harvest-admin", "true")
        .header("x-harvest-actor", TEST_ACTOR);
    if json_body {
        builder = builder.header("content-type", "application/json");
    }
    let response = app
        .clone()
        .oneshot(builder.body(body).unwrap())
        .await
        .expect("request");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).to_string()));
    (status, json)
}

async fn patch(app: &HarvestApiApp, task_id: &str, body: &Value) -> (StatusCode, Value) {
    send(
        app,
        &format!("/tasks/{task_id}"),
        Body::from(body.to_string()),
        true,
    )
    .await
}

/// Add a run and one task row of it in `state`. Returns the task id.
async fn seed_task(pool: &DbPool, state: &str) -> Uuid {
    let mut conn = pool.get().await.expect("pooled conn");
    let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
    let workflow_id = format!("wf-{}", Uuid::new_v4());
    let row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name: "charge",
        workflow_id: &workflow_id,
        run_id: Uuid::new_v4(),
        shard_id: 0,
        input: json!({}).into(),
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        deadline_at: None,
        chain_execution_timeout: None,
        chain_deadline_at: None,
        memo: None,
        search_attrs: None,
        assigned_build_id: None,
        parent_close_policy: None,
        owner: None,
        runbook_url: None,
        severity: None,
        context_headers: None,
        sla: None,
        sla_deadline_at: None,
        schedule_id: None,
        scheduled_for: None,
        workflow_attempt: 1,
        workflow_retry_policy: None,
        retry_of_exec_id: None,
        origin: None,
        completion_callbacks: None,
        start_source: None,
        start_source_ref: None,
        started_by: None,
        tenant: None,
    };
    diesel::insert_into(harvest_workflow_executions::table)
        .values(&row)
        .execute(&mut conn)
        .await
        .expect("insert a run");
    let task_id = Uuid::new_v4();
    diesel::insert_into(harvest_task_queue::table)
        .values((
            harvest_task_queue::id.eq(task_id),
            harvest_task_queue::queue_name.eq("default"),
            harvest_task_queue::task_type.eq("activity"),
            harvest_task_queue::workflow_exec_id.eq(Some(exec_id.as_uuid())),
            harvest_task_queue::input.eq(json!({})),
            harvest_task_queue::state.eq(state),
        ))
        .execute(&mut conn)
        .await
        .expect("insert a task");
    task_id
}

async fn stored_priority(pool: &DbPool, task_id: Uuid) -> i32 {
    let mut conn = pool.get().await.expect("pooled conn");
    harvest_task_queue::table
        .filter(harvest_task_queue::id.eq(task_id))
        .select(harvest_task_queue::priority)
        .first(&mut conn)
        .await
        .expect("read the priority")
}

#[derive(diesel::QueryableByName, Debug)]
struct AuditRow {
    #[diesel(sql_type = diesel::sql_types::Text)]
    actor: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    target_type: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    target_id: String,
    #[diesel(sql_type = diesel::sql_types::Text)]
    route_or_command: String,
}

async fn audit_rows(pool: &DbPool) -> Vec<AuditRow> {
    let mut conn = pool.get().await.expect("pooled conn");
    diesel::sql_query(
        "SELECT actor, target_type, target_id, route_or_command \
         FROM harvest_audit_log WHERE operation = $1 ORDER BY occurred_at",
    )
    .bind::<diesel::sql_types::Text, _>(OP_TASK_REPRIORITIZE)
    .load::<AuditRow>(&mut conn)
    .await
    .expect("load audit rows")
}

// ── (a) ───────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_pending_task_takes_the_new_priority_with_audit() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool, true);
    let task_id = seed_task(&pool, "PENDING").await;

    let (status, body) = patch(&app, &task_id.to_string(), &json!({ "priority": "high" })).await;

    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(
        body,
        json!({ "task_id": task_id.to_string(), "priority": "high", "updated": true })
    );
    assert_eq!(stored_priority(&pool, task_id).await, 1);
    let rows = audit_rows(&pool).await;
    assert_eq!(rows.len(), 1, "one audit row: {rows:?}");
    assert_eq!(rows[0].actor, TEST_ACTOR);
    assert_eq!(rows[0].target_type, "task");
    assert_eq!(rows[0].target_id, task_id.to_string());
    assert_eq!(rows[0].route_or_command, "PATCH /tasks/{id}");
}

// ── (b) ───────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn a_terminal_task_answers_not_updated_without_audit() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool, true);
    let task_id = seed_task(&pool, "COMPLETED").await;

    let (status, body) = patch(
        &app,
        &task_id.to_string(),
        &json!({ "priority": "critical" }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["updated"], false);
    assert_eq!(body["priority"], "critical");
    assert_eq!(stored_priority(&pool, task_id).await, 0);
    assert_eq!(audit_rows(&pool).await.len(), 0);
}

// ── (c) ───────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn an_unknown_task_is_404_and_a_bad_request_is_400() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool, true);

    let unknown = Uuid::new_v4().to_string();
    let (status, _) = patch(&app, &unknown, &json!({ "priority": "low" })).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = patch(&app, "not-a-uuid", &json!({ "priority": "low" })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = patch(&app, &unknown, &json!({ "priority": "urgent" })).await;
    assert!(status.is_client_error(), "a bad priority: {status}");
    let (status, _) = send(&app, &format!("/tasks/{unknown}"), Body::empty(), false).await;
    assert!(status.is_client_error(), "no body: {status}");
}

// ── (d) ───────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn the_route_requires_admin() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool, false);
    let task_id = seed_task(&pool, "PENDING").await;

    let (status, _) = patch(&app, &task_id.to_string(), &json!({ "priority": "high" })).await;

    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(stored_priority(&pool, task_id).await, 0);
}
