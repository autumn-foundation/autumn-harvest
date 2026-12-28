//! The `succeeded` audit rows of the workflow write routes on Postgres.
//!
//! A start, a signal, a cancel, a signal-with-start and an update-with-start
//! each write one `succeeded` row on the run that they reach. These tests
//! read the rows that the handlers write: the action, status, target, route,
//! shard, key, actor and request id. The SQLite twins are in
//! `tests/sqlite_plugin/audit_parity.rs`.
//!
//! A start whose `succeeded` row fails to write answers `503`, although the
//! run exists. The SQLite twin is
//! `a_start_whose_succeeded_row_fails_answers_503`.
//!
//! Execution: with `HARVEST_TEST_DATABASE_URL` set to a migrated Postgres, the
//! suite runs directly against it. Otherwise it boots a fresh testcontainers
//! Postgres with the full migration bundle. Each test uses its own business
//! ids and request ids, so the tests share one database safely.

use std::pin::Pin;
use std::sync::Arc;

use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest::{WorkflowInfo, context::WorkflowContext};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, harvest_api_router,
};
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use diesel::sql_types::{Nullable, Text};
use diesel_async::RunQueryDsl;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;

/// The workflow type of every test.
const WF: &str = "write_audit_wf";

/// The actor of every request. The rows name it.
const ACTOR: &str = "carol@ops";

/// Honour `HARVEST_TEST_DATABASE_URL` for a local run; else boot testcontainers.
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
    let manager = AsyncDieselConnectionManager::<diesel_async::AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool should build")
}

fn parked_workflow<'a>(
    _ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move { Ok(Value::Null) })
}

fn info() -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name: WF,
        module: "tests",
        handler: parked_workflow,
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: None,
        max_input_bytes: None,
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

/// The API with no worker. So each run stays live, and a signal or a cancel
/// reaches it.
fn build_app(pool: &DbPool) -> axum::Router {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    let registry = HandlerRegistry::new(vec![info()], vec![]);
    api_state.install(HarvestApiRuntime::new(
        Arc::new(registry),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("write-audit-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::default(),
    ));
    harvest_api_router(api_state)
}

/// POST `body` to `uri` with the actor and `request_id`, and return the
/// status and the body.
async fn post(
    app: &axum::Router,
    uri: &str,
    request_id: &str,
    body: &Value,
) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json")
                .header("x-harvest-admin", "true")
                .header("x-harvest-actor", ACTOR)
                .header("x-request-id", request_id)
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .expect("POST request");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, body)
}

/// One stored audit row.
#[derive(Debug, diesel::QueryableByName)]
struct AuditRow {
    #[diesel(sql_type = Text)]
    operation: String,
    #[diesel(sql_type = Text)]
    status: String,
    #[diesel(sql_type = Text)]
    actor: String,
    #[diesel(sql_type = Text)]
    target_type: String,
    #[diesel(sql_type = Nullable<Text>)]
    target_id: Option<String>,
    #[diesel(sql_type = Text)]
    route_or_command: String,
    #[diesel(sql_type = Nullable<Text>)]
    idempotency_key: Option<String>,
    #[diesel(sql_type = Nullable<Text>)]
    error_summary: Option<String>,
    #[diesel(sql_type = Nullable<diesel::sql_types::Integer>)]
    shard_id: Option<i32>,
    #[diesel(sql_type = Text)]
    source: String,
}

/// The rows of one request, oldest first.
async fn rows_of(pool: &DbPool, request_id: &str) -> Vec<AuditRow> {
    let mut conn = pool.get().await.expect("pool conn");
    diesel::sql_query(
        "SELECT operation, status, actor, target_type, target_id, route_or_command, \
         idempotency_key, error_summary, shard_id, source \
         FROM harvest_audit_log WHERE request_id = $1 ORDER BY occurred_at, id",
    )
    .bind::<Text, _>(request_id)
    .load(&mut conn)
    .await
    .expect("load the audit rows")
}

/// The fields that one succeeded row must hold.
struct Expected<'a> {
    operation: &'a str,
    route: &'a str,
    target: &'a str,
    shard: Option<i32>,
    key: Option<&'a str>,
}

impl Expected<'_> {
    fn check(&self, row: &AuditRow) {
        assert_eq!(row.operation, self.operation, "{row:?}");
        assert_eq!(row.status, "succeeded", "{row:?}");
        assert_eq!(row.actor, ACTOR, "{row:?}");
        assert_eq!(row.target_type, "workflow", "{row:?}");
        assert_eq!(row.target_id.as_deref(), Some(self.target), "{row:?}");
        assert_eq!(row.route_or_command, self.route, "{row:?}");
        assert_eq!(row.idempotency_key.as_deref(), self.key, "{row:?}");
        assert_eq!(row.error_summary, None, "{row:?}");
        assert_eq!(row.shard_id, self.shard, "{row:?}");
        assert_eq!(row.source, "api", "{row:?}");
    }
}

/// The only row of one request.
async fn only_row(pool: &DbPool, request_id: &str) -> AuditRow {
    let mut rows = rows_of(pool, request_id).await;
    assert_eq!(rows.len(), 1, "one row for {request_id}: {rows:?}");
    rows.remove(0)
}

/// A unique id for one test, so the tests share one database.
fn unique(prefix: &str) -> String {
    format!("{prefix}-{}", uuid::Uuid::new_v4())
}

/// Start a run of `WF` with the business id `workflow_id`, and return its
/// execution id.
async fn start(app: &axum::Router, workflow_id: &str) -> String {
    let (status, body) = post(
        app,
        &format!("/workflows/{WF}/start"),
        &unique("req-setup"),
        &json!({ "workflow_id": workflow_id, "input": 1 }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    body["execution_id"].as_str().unwrap().to_owned()
}

/// The shard of a run on the default router.
fn shard_of(exec: &str) -> i32 {
    let exec: autumn_harvest::ExecutionId = exec.parse().expect("an execution id");
    exec.shard().as_i32()
}

/// A fresh start, an attach and a keyed start each write one succeeded row
/// on their run, on its shard.
#[tokio::test]
async fn a_start_writes_its_succeeded_row() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let route = "POST /workflows/{workflow_name}/start";
    let workflow_id = unique("wa-start");
    let uri = format!("/workflows/{WF}/start");
    let body = json!({ "workflow_id": workflow_id, "input": 1 });

    let fresh = unique("req-start");
    let (status, started) = post(&app, &uri, &fresh, &body).await;
    assert_eq!(status, StatusCode::CREATED, "{started}");
    let exec = started["execution_id"].as_str().unwrap().to_owned();
    let expected = Expected {
        operation: "workflow.start",
        route,
        target: &exec,
        shard: Some(shard_of(&exec)),
        key: None,
    };
    expected.check(&only_row(&pool, &fresh).await);

    let attach = unique("req-attach");
    let (status, attached) = post(&app, &uri, &attach, &body).await;
    assert_eq!(status, StatusCode::OK, "{attached}");
    expected.check(&only_row(&pool, &attach).await);

    let keyed = unique("req-keyed");
    let key = unique("key");
    let keyed_body =
        json!({ "workflow_id": unique("wa-keyed"), "input": 1, "idempotency_key": key });
    let (status, keyed_start) = post(&app, &uri, &keyed, &keyed_body).await;
    assert_eq!(status, StatusCode::CREATED, "{keyed_start}");
    let keyed_exec = keyed_start["execution_id"].as_str().unwrap().to_owned();
    Expected {
        target: &keyed_exec,
        shard: Some(shard_of(&keyed_exec)),
        key: Some(&key),
        ..expected
    }
    .check(&only_row(&pool, &keyed).await);
}

/// A signal writes one succeeded row on the run that took it, with its key
/// and no shard.
#[tokio::test]
async fn a_signal_writes_its_succeeded_row() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let exec = start(&app, &unique("wa-signal")).await;
    let request = unique("req-signal");
    let key = unique("sig");
    let (status, ack) = post(
        &app,
        &format!("/workflows/{exec}/signal/go?idempotency_key={key}"),
        &request,
        &json!("now"),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{ack}");
    Expected {
        operation: "workflow.signal",
        route: "POST /workflows/{id}/signal/{signal_name}",
        target: &exec,
        shard: None,
        key: Some(&key),
    }
    .check(&only_row(&pool, &request).await);
}

/// A cancel writes one succeeded row on the run that it cancelled.
#[tokio::test]
async fn a_cancel_writes_its_succeeded_row() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let exec = start(&app, &unique("wa-cancel")).await;
    let request = unique("req-cancel");
    let (status, ack) = post(
        &app,
        &format!("/workflows/{exec}/cancel"),
        &request,
        &json!({ "reason": "operator stop" }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{ack}");
    Expected {
        operation: "workflow.cancel",
        route: "POST /workflows/{id}/cancel",
        target: &exec,
        shard: None,
        key: None,
    }
    .check(&only_row(&pool, &request).await);
}

/// A signal-with-start writes one succeeded row on its run, on its shard,
/// with its key.
#[tokio::test]
async fn a_signal_with_start_writes_its_succeeded_row() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let request = unique("req-sws");
    let key = unique("sws");
    let (status, body) = post(
        &app,
        &format!("/workflows/{WF}/signal-with-start"),
        &request,
        &json!({
            "workflow_id": unique("wa-sws"),
            "start_input": 1,
            "signal_name": "go",
            "signal_payload": 1,
            "idempotency_key": key,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let exec = body["execution_id"].as_str().unwrap().to_owned();
    Expected {
        operation: "workflow.signal_with_start",
        route: "POST /workflows/{workflow_name}/signal-with-start",
        target: &exec,
        shard: Some(shard_of(&exec)),
        key: Some(&key),
    }
    .check(&only_row(&pool, &request).await);
}

/// An update-with-start writes one succeeded row on its run, on its shard,
/// with its key.
#[tokio::test]
async fn an_update_with_start_writes_its_succeeded_row() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let request = unique("req-uws");
    let key = unique("uws");
    let (status, body) = post(
        &app,
        &format!("/workflows/{WF}/update-with-start"),
        &request,
        &json!({
            "workflow_id": unique("wa-uws"),
            "start_input": 1,
            "update_name": "add",
            "update_args": 1,
            "idempotency_key": key,
            "wait_for_stage": "admitted",
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let exec = body["execution_id"].as_str().unwrap().to_owned();
    Expected {
        operation: "workflow.update_with_start",
        route: "POST /workflows/{workflow_name}/update-with-start",
        target: &exec,
        shard: Some(shard_of(&exec)),
        key: Some(&key),
    }
    .check(&only_row(&pool, &request).await);
}

/// One count.
#[derive(diesel::QueryableByName)]
struct Count {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    n: i64,
}

/// A start whose succeeded row fails to write answers `503`, and the run
/// exists. A trigger refuses the row of one request id only, so the other
/// tests that share the database are not touched.
#[tokio::test]
async fn a_start_whose_succeeded_row_fails_answers_503() {
    let (url, _c) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);
    let request = unique("req-refused");
    let name = request.replace('-', "_");
    let mut conn = pool.get().await.expect("pool conn");
    diesel::sql_query(format!(
        "CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN RAISE EXCEPTION 'the audit insert is refused'; END $$"
    ))
    .execute(&mut conn)
    .await
    .expect("create the refusing function");
    diesel::sql_query(format!(
        "CREATE TRIGGER {name} BEFORE INSERT ON harvest_audit_log FOR EACH ROW \
         WHEN (NEW.request_id = '{request}' AND NEW.status = 'succeeded') \
         EXECUTE FUNCTION {name}()"
    ))
    .execute(&mut conn)
    .await
    .expect("install the refusing trigger");

    let workflow_id = unique("wa-refused");
    let (status, body) = post(
        &app,
        &format!("/workflows/{WF}/start"),
        &request,
        &json!({ "workflow_id": workflow_id, "input": 1 }),
    )
    .await;
    for cleanup in [
        format!("DROP TRIGGER {name} ON harvest_audit_log"),
        format!("DROP FUNCTION {name}()"),
    ] {
        diesel::sql_query(cleanup)
            .execute(&mut conn)
            .await
            .expect("drop the refusing trigger");
    }
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.to_string().contains("audit insert failed"), "{body}");
    let runs: Count = diesel::sql_query(
        "SELECT count(*) AS n FROM harvest_workflow_executions WHERE workflow_id = $1",
    )
    .bind::<Text, _>(&workflow_id)
    .get_result(&mut conn)
    .await
    .expect("count the runs");
    assert_eq!(runs.n, 1, "the start took effect");
    let rows = rows_of(&pool, &request).await;
    assert_eq!(rows.len(), 0, "the refused row is not stored: {rows:?}");
}
