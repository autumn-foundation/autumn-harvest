//! HTTP integration tests for `POST /dlq/redrive` — issue #510.
//!
//! Drives the redrive endpoint through the real management router against a
//! Postgres container. It covers:
//!
//! - dry-run (no mutation);
//! - a real redrive that reactivates a FAILED execution and writes a
//!   `dlq.redrive` audit row;
//! - the empty-filter 400 and the admin guard;
//! - the `max` cap (matched vs redriven);
//! - a terminal (COMPLETED) owning execution as a per-row failure;
//! - a dead letter whose run is gone, as a `404` and as a per-row failure.

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::schema::harvest_audit_log;
use autumn_harvest::types::{ExecutionId, ShardId, WorkflowIdReusePolicy};
use autumn_harvest::worker::DbPool;
use autumn_harvest::{Priority, StartWorkflowParams, store};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{HarvestApiState, harvest_api_router};
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;

#[path = "support/wire_contract.rs"]
mod wire_contract;
use uuid::Uuid;

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

type HarvestApiApp = axum::Router;

/// Keeps the backing database alive for the test.
#[allow(dead_code)]
enum DbGuard {
    // Boxed to keep the enum small (clippy::large_enum_variant).
    Container(Box<ContainerAsync<Postgres>>),
    LocalPg,
}

/// Replace the database name (final path segment) in a Postgres URL.
fn with_db(base: &str, db: &str) -> String {
    let (before, _after) = base.rsplit_once('/').expect("url has a database segment");
    format!("{before}/{db}")
}

/// A fresh database. `HARVEST_TEST_DATABASE_URL` names a server that gets a
/// new uniquely named database. Without it, a Postgres 16 container starts.
async fn setup_test_database_url() -> (String, DbGuard) {
    if let Ok(admin_url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        let db_name = format!("harvest_redrive_{}", Uuid::new_v4().simple());
        let mut admin = connect(&admin_url).await;
        diesel::sql_query(format!("CREATE DATABASE \"{db_name}\""))
            .execute(&mut admin)
            .await
            .expect("create test database");
        let url = with_db(&admin_url, &db_name);
        let mut conn = connect(&url).await;
        diesel_async::SimpleAsyncConnection::batch_execute(
            &mut conn,
            &autumn_harvest::test_init_sql(),
        )
        .await
        .expect("run migrations");
        return (url, DbGuard::LocalPg);
    }
    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let database_url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (database_url, DbGuard::Container(Box::new(container)))
}

fn build_test_pool(database_url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(database_url);
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("failed to build test pool")
}

fn build_app(pool: DbPool) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::from(pool));
    harvest_api_router(api_state)
}

fn build_app_no_admin(pool: DbPool) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    // Issue #1802: set the opt-out, so the 401 comes from the admin gate and
    // not from the mutation gate.
    api_state.set_allow_unauthenticated_mutations(true);
    api_state.install_storage_pool(HarvestDbPool::from(pool));
    harvest_api_router(api_state)
}

async fn post_json(app: &HarvestApiApp, uri: &str, payload: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap(),
        )
        .await
        .expect("POST request failed");
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    let json = serde_json::from_slice(&body).unwrap_or(Value::Null);
    (status, json)
}

async fn connect(database_url: &str) -> AsyncPgConnection {
    <AsyncPgConnection as AsyncConnection>::establish(database_url)
        .await
        .expect("connect")
}

/// Seed a workflow execution sealed in `state` (history ends in `terminal`) plus
/// a matching workflow-task DLQ row. Returns `(exec_id, dlq_id)`.
async fn seed(
    conn: &mut AsyncPgConnection,
    workflow_id: &str,
    queue: &str,
    state: &str,
    terminal: WorkflowEvent,
    error: &str,
) -> (ExecutionId, Uuid) {
    let started = autumn_harvest::start_or_load_workflow_execution(
        conn,
        StartWorkflowParams {
            workflow_name: "redrive_http_wf",
            workflow_id,
            exec_id: ExecutionId::new_for_shard(ShardId::new(0)),
            input: json!({"k": "v"}).into(),
            parent_id: None,
            queue_name: queue,
            execution_timeout: None,
            memo: None,
            search_attrs: None,
            reuse_policy: WorkflowIdReusePolicy::default(),
            conflict_policy: autumn_harvest::types::WorkflowIdConflictPolicy::Unspecified,
            trace_context: None,
            max_execution_timeout_ceiling: None,
            chain_execution_timeout: None,
            max_workflow_chain_timeout_ceiling: None,
            inherited_chain_deadline_at: None,
            concurrency_key: None,
            concurrency_limit: None,
            concurrency_on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict::Defer,
            priority: Priority::default(),
            max_workflow_input_bytes: 0,
            start_at: None,
            delay: None,
            max_workflow_start_delay: None,
            owner: None,
            runbook_url: None,
            severity: None,
            context_headers: None,
            sla: None,
            schedule_id: None,
            scheduled_for: None,
            workflow_attempt: 1,
            workflow_retry_policy: None,
            workflow_retry_source: autumn_harvest::workflow_retry::RetryPolicySource::Type,
            retry_of_exec_id: None,
            max_workflow_attempts_ceiling: None,
            origin: None,
            completion_callbacks: None,
            start_source: autumn_harvest::StartSource::Api,
            start_source_ref: None,
            started_by: None,
            fairness_key: None,
            tenant: None,
        },
        None,
    )
    .await
    .expect("start workflow");
    let exec_id = started.exec_id;

    let history = store::load_history(conn, exec_id).await.expect("history");
    store::append_events(conn, exec_id, &[terminal], history.next_event_id)
        .await
        .expect("append terminal");
    diesel::sql_query(
        "UPDATE harvest_workflow_executions SET state=$1, completed_at=NOW() WHERE id=$2",
    )
    .bind::<diesel::sql_types::Text, _>(state)
    .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
    .execute(conn)
    .await
    .expect("seal");

    let dlq_id = autumn_harvest::dlq::dead_letter(
        conn,
        &autumn_harvest::dlq::NewDeadLetterEntry {
            original_task_id: Uuid::new_v4(),
            queue_name: queue.to_string(),
            task_type: "workflow".to_string(),
            workflow_exec_id: Some(exec_id.as_uuid()),
            activity_name: None,
            input: json!({"k": "v"}),
            error: error.to_string(),
            attempts: 3,
            owner: None,
            severity: None,
        },
    )
    .await
    .expect("dlq insert");

    (exec_id, dlq_id)
}

/// Seed a FAILED execution (history ends in `WorkflowFailed`) plus a DLQ row.
async fn seed_failed(
    conn: &mut AsyncPgConnection,
    workflow_id: &str,
    queue: &str,
    error: &str,
) -> (ExecutionId, Uuid) {
    seed(
        conn,
        workflow_id,
        queue,
        "FAILED",
        WorkflowEvent::workflow_failed(error.to_string()),
        error,
    )
    .await
}

async fn execution_state(conn: &mut AsyncPgConnection, exec_id: ExecutionId) -> String {
    #[derive(diesel::QueryableByName)]
    struct R {
        #[diesel(sql_type = diesel::sql_types::Text)]
        v: String,
    }
    diesel::sql_query("SELECT state AS v FROM harvest_workflow_executions WHERE id=$1")
        .bind::<diesel::sql_types::Uuid, _>(exec_id.as_uuid())
        .get_result::<R>(conn)
        .await
        .expect("state")
        .v
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn redrive_empty_filter_returns_400() {
    let (url, _c) = setup_test_database_url().await;
    let app = build_app(build_test_pool(&url));
    let (status, _body) = post_json(&app, "/dlq/redrive", json!({})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn redrive_requires_admin() {
    let (url, _c) = setup_test_database_url().await;
    let app = build_app_no_admin(build_test_pool(&url));
    let (status, _body) = post_json(&app, "/dlq/redrive", json!({"queue": "default"})).await;
    assert!(
        status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN,
        "redrive must be admin-guarded, got {status}"
    );
}

#[tokio::test]
async fn redrive_dry_run_previews_without_mutation() {
    let (url, _c) = setup_test_database_url().await;
    let mut conn = connect(&url).await;
    let (exec_id, _dlq) = seed_failed(&mut conn, "dry-1", "dryq", "boom").await;

    let app = build_app(build_test_pool(&url));
    let (status, body) = post_json(
        &app,
        "/dlq/redrive",
        json!({"queue": "dryq", "dry_run": true}),
    )
    .await;
    wire_contract::dlq_redrive_shape(&body);
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["dry_run"], true);
    assert_eq!(body["matched"], 1);
    assert_eq!(body["redriven"], 0);
    assert_eq!(body["ids"].as_array().unwrap().len(), 1);
    // Nothing mutated.
    assert_eq!(execution_state(&mut conn, exec_id).await, "FAILED");
}

#[tokio::test]
async fn redrive_real_reactivates_and_writes_audit() {
    let (url, _c) = setup_test_database_url().await;
    let mut conn = connect(&url).await;
    let (exec_id, _dlq) = seed_failed(&mut conn, "real-1", "realq", "connection refused").await;

    let app = build_app(build_test_pool(&url));
    let (status, body) = post_json(
        &app,
        "/dlq/redrive",
        json!({"error_contains": "connection", "reason": "fixed"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["redriven"], 1);
    assert_eq!(body["failed"], 0);

    assert_eq!(execution_state(&mut conn, exec_id).await, "RUNNING");

    // Exactly one dlq.redrive audit row.
    let audit_count: i64 = harvest_audit_log::table
        .filter(harvest_audit_log::operation.eq("dlq.redrive"))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count audit");
    assert_eq!(audit_count, 1);
}

#[tokio::test]
async fn redrive_max_caps_matched_vs_redriven() {
    let (url, _c) = setup_test_database_url().await;
    let mut conn = connect(&url).await;
    for i in 0..4 {
        seed_failed(&mut conn, &format!("cap-{i}"), "capq", "boom").await;
    }

    let app = build_app(build_test_pool(&url));
    let (status, body) = post_json(&app, "/dlq/redrive", json!({"queue": "capq", "max": 2})).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["matched"], 4);
    assert_eq!(body["redriven"], 2);
}

#[tokio::test]
async fn redrive_terminal_execution_surfaces_as_failure() {
    let (url, _c) = setup_test_database_url().await;
    let mut conn = connect(&url).await;
    // COMPLETED owning execution → not resurrectable.
    let (_exec, _dlq) = seed(
        &mut conn,
        "term-1",
        "termq",
        "COMPLETED",
        WorkflowEvent::WorkflowCompleted {
            output: json!({"ok": true}),
        },
        "boom",
    )
    .await;

    let app = build_app(build_test_pool(&url));
    let (status, body) = post_json(&app, "/dlq/redrive", json!({"queue": "termq"})).await;
    // redriven == 0 and a failure present → handler returns 500 (all-failed).
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "body: {body}");
    assert_eq!(body["redriven"], 0);
    assert_eq!(body["failed"], 1);
    assert!(
        body["failures"][0]["reason"]
            .as_str()
            .unwrap_or("")
            .to_lowercase()
            .contains("not resurrectable"),
        "body: {body}"
    );
}

// ── Redrive spread over HTTP (issue #1832) ───────────────────────────────────

/// Insert `n` activity dead letters with no owning execution on `queue`.
async fn seed_orphan_activity_rows(conn: &mut AsyncPgConnection, queue: &str, n: i32) {
    diesel::sql_query(
        "INSERT INTO harvest_dead_letters \
         (id, original_task_id, queue_name, task_type, activity_name, input, error, attempts, failed_at) \
         SELECT gen_random_uuid(), gen_random_uuid(), $1, 'activity', 'act', '{}'::jsonb, \
                'overloaded', 3, now() - make_interval(secs => g) \
         FROM generate_series(1, $2) AS g",
    )
    .bind::<diesel::sql_types::Text, _>(queue)
    .bind::<diesel::sql_types::Integer, _>(n)
    .execute(conn)
    .await
    .expect("seed dlq rows");
}

/// Seconds between the first and last `scheduled_at` on `queue`.
async fn scheduled_span_secs(conn: &mut AsyncPgConnection, queue: &str) -> f64 {
    #[derive(diesel::QueryableByName)]
    struct Span {
        #[diesel(sql_type = diesel::sql_types::Double)]
        secs: f64,
    }
    diesel::sql_query(
        "SELECT EXTRACT(EPOCH FROM max(scheduled_at) - min(scheduled_at))::float8 AS secs \
         FROM harvest_task_queue WHERE queue_name = $1",
    )
    .bind::<diesel::sql_types::Text, _>(queue)
    .get_result::<Span>(conn)
    .await
    .expect("scheduled span")
    .secs
}

// `spread_secs` in the body reaches each re-enqueued task's `scheduled_at`.
#[tokio::test]
async fn redrive_spread_secs_spreads_scheduled_at() {
    let (url, _c) = setup_test_database_url().await;
    let mut conn = connect(&url).await;
    seed_orphan_activity_rows(&mut conn, "spread_http_q", 50).await;
    let app = build_app(build_test_pool(&url));

    let (status, body) = post_json(
        &app,
        "/dlq/redrive",
        json!({"queue": "spread_http_q", "spread_secs": 60}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["redriven"], 50, "{body}");

    // 50 rows over 60 s: the last row is in the slot [58.8, 60).
    let span = scheduled_span_secs(&mut conn, "spread_http_q").await;
    assert!((50.0..60.0).contains(&span), "span {span} s");
}

#[tokio::test]
async fn bulk_replay_spread_secs_spreads_scheduled_at() {
    let (url, _c) = setup_test_database_url().await;
    let mut conn = connect(&url).await;
    seed_orphan_activity_rows(&mut conn, "spread_replay_q", 50).await;
    let app = build_app(build_test_pool(&url));

    let (status, body) = post_json(
        &app,
        "/dead-letters/replay",
        json!({"queue_name": "spread_replay_q", "spread_secs": 60}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["acted_on"], 50, "{body}");

    let span = scheduled_span_secs(&mut conn, "spread_replay_q").await;
    assert!((50.0..60.0).contains(&span), "span {span} s");
}

// `spread_secs: 0` keeps every task due at once.
#[tokio::test]
async fn redrive_zero_spread_is_due_at_once() {
    let (url, _c) = setup_test_database_url().await;
    let mut conn = connect(&url).await;
    seed_orphan_activity_rows(&mut conn, "spread_zero_q", 20).await;
    let app = build_app(build_test_pool(&url));

    let (status, body) = post_json(
        &app,
        "/dlq/redrive",
        json!({"queue": "spread_zero_q", "spread_secs": 0}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let span = scheduled_span_secs(&mut conn, "spread_zero_q").await;
    assert!(span < 5.0, "span {span} s");
}

// ── A dead letter whose run is gone ──────────────────────────────────────────

/// Insert a workflow dead letter on `queue` that names `exec`, a run that
/// does not exist. Return the dead-letter id.
async fn seed_dead_letter_of_gone_run(
    conn: &mut AsyncPgConnection,
    queue: &str,
    exec: Uuid,
) -> Uuid {
    let id = Uuid::new_v4();
    diesel::sql_query(
        "INSERT INTO harvest_dead_letters \
         (id, original_task_id, queue_name, task_type, workflow_exec_id, input, error, \
          attempts, failed_at) \
         VALUES ($1, gen_random_uuid(), $2, 'workflow', $3, '{}'::jsonb, 'boom', 3, now())",
    )
    .bind::<diesel::sql_types::Uuid, _>(id)
    .bind::<diesel::sql_types::Text, _>(queue)
    .bind::<diesel::sql_types::Uuid, _>(exec)
    .execute(conn)
    .await
    .expect("seed dead letter");
    id
}

/// The number of rows in `table`.
async fn row_count(conn: &mut AsyncPgConnection, table: &str) -> i64 {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    diesel::sql_query(format!("SELECT COUNT(*) AS n FROM {table}"))
        .get_result::<Count>(conn)
        .await
        .expect("count")
        .n
}

/// A replay of a dead letter whose run is gone answers `404` and names the
/// run, as SQLite does. The dead letter stays, and no task row appears.
#[tokio::test]
async fn a_single_replay_of_a_dead_letter_whose_run_is_gone_is_404() {
    let (url, _c) = setup_test_database_url().await;
    let mut conn = connect(&url).await;
    let gone = Uuid::new_v4();
    let id = seed_dead_letter_of_gone_run(&mut conn, "goneq", gone).await;
    let app = build_app(build_test_pool(&url));

    let (status, body) = post_json(&app, &format!("/dead-letters/{id}/replay"), json!({})).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(
        body["detail"],
        format!("execution not found: {gone}"),
        "body: {body}"
    );
    assert_eq!(row_count(&mut conn, "harvest_dead_letters").await, 1);
    assert_eq!(row_count(&mut conn, "harvest_task_queue").await, 0);
}

/// A bulk replay counts a dead letter whose run is gone as a failure that
/// names the run. The other rows go.
#[tokio::test]
async fn a_bulk_replay_counts_a_dead_letter_whose_run_is_gone_as_a_failure() {
    let (url, _c) = setup_test_database_url().await;
    let mut conn = connect(&url).await;
    let gone = Uuid::new_v4();
    let bad = seed_dead_letter_of_gone_run(&mut conn, "gonebulkq", gone).await;
    seed_orphan_activity_rows(&mut conn, "gonebulkq", 1).await;
    let app = build_app(build_test_pool(&url));

    let (status, body) = post_json(
        &app,
        "/dead-letters/replay",
        json!({"queue_name": "gonebulkq"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["matched"], 2, "body: {body}");
    assert_eq!(body["acted_on"], 1, "body: {body}");
    assert_eq!(body["skipped"], 0, "body: {body}");
    let failures = body["failures"].as_array().expect("failures");
    assert_eq!(failures.len(), 1, "body: {body}");
    assert_eq!(failures[0]["id"], bad.to_string());
    assert_eq!(
        failures[0]["reason"],
        format!("execution not found: {gone}"),
        "body: {body}"
    );
    assert_eq!(row_count(&mut conn, "harvest_dead_letters").await, 1);
}
