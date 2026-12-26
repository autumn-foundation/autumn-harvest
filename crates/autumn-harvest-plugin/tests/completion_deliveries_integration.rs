//! The completion-delivery routes on Postgres.
//!
//! `GET /workflows/{id}/completion-deliveries` lists the delivery rows of a
//! run. `POST /workflows/{id}/completion-deliveries/{delivery_id}/redrive`
//! resets one `FAILED` row and deletes its dead letter. The SQLite twins in
//! `tests/sqlite_plugin/completion_callback_parity.rs` call the same wire
//! checks.
//!
//! A redrive audit row records the real outcome. A `404` and a `200` with
//! `ok: false` each write a failed row, because nothing was redriven.
//!
//! Set `HARVEST_TEST_DATABASE_URL` to a Postgres admin URL to run each test
//! in a fresh database on that cluster. Otherwise each test starts a
//! testcontainers Postgres 16.

use std::sync::Arc;

use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, harvest_api_router,
};
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::Request;
use diesel::prelude::*;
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

use wire_contract::Reply;

/// The actor of each request. The audit rows name it.
const ACTOR: &str = "bob@ops";

/// The audit operation of a redrive.
const REDRIVE_OPERATION: &str = "completion_callback.redrive";

/// Keeps a test database alive: its container, if the test started one.
struct DbGuard {
    _container: Option<Box<ContainerAsync<Postgres>>>,
}

fn with_db(base: &str, db: &str) -> String {
    let (before, _after) = base.rsplit_once('/').expect("url has a database segment");
    format!("{before}/{db}")
}

/// A fresh database for one test.
async fn setup_database() -> (String, DbGuard) {
    if let Ok(admin_url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        let db_name = format!("harvest_cdel_{}", Uuid::new_v4().simple());
        let mut admin = AsyncPgConnection::establish(&admin_url)
            .await
            .expect("connect admin");
        diesel::sql_query(format!("CREATE DATABASE \"{db_name}\""))
            .execute(&mut admin)
            .await
            .expect("create test database");
        let url = with_db(&admin_url, &db_name);
        let mut conn = AsyncPgConnection::establish(&url)
            .await
            .expect("connect test db");
        conn.batch_execute(&autumn_harvest::test_init_sql())
            .await
            .expect("run migrations");
        return (url, DbGuard { _container: None });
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
    (
        url,
        DbGuard {
            _container: Some(Box::new(container)),
        },
    )
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool should build")
}

fn build_app(pool: &DbPool) -> axum::Router {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(vec![], vec![])),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("completion-deliveries-test".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        ShardRouter::default(),
    ));
    harvest_api_router(api_state)
}

async fn send(app: &axum::Router, method: &str, uri: &str) -> Reply {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .header("content-type", "application/json")
                .header("x-harvest-actor", ACTOR)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("request");
    let status = response.status().as_u16();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    Reply {
        status,
        retry_after: None,
        execution_id: None,
        body: if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
        },
    }
}

/// The redrive audit rows of `target`, oldest first.
async fn audit_rows(app: &axum::Router, target: &str) -> Vec<Value> {
    let rows = send(
        app,
        "GET",
        &format!("/admin/audit?operation={REDRIVE_OPERATION}"),
    )
    .await;
    assert_eq!(rows.status, 200, "{rows:?}");
    let mut rows: Vec<Value> = rows
        .body
        .as_array()
        .cloned()
        .expect("audit rows")
        .into_iter()
        .filter(|row| row["target_id"] == target)
        .collect();
    rows.reverse();
    rows
}

/// One seeded delivery row.
struct Seed<'a> {
    exec: Uuid,
    index: i32,
    url: &'a str,
    state: &'a str,
    attempt: i32,
    max_attempts: i32,
    last_status: Option<i32>,
    last_error: Option<&'a str>,
}

/// Seed one delivery row of `seed`. Returns its id.
async fn seed_delivery(conn: &mut AsyncPgConnection, seed: &Seed<'_>) -> Uuid {
    use autumn_harvest::schema::harvest_completion_deliveries as d;
    let id = Uuid::new_v4();
    diesel::insert_into(d::table)
        .values(autumn_harvest::models::NewCompletionDelivery {
            id,
            workflow_exec_id: seed.exec,
            shard_id: 0,
            callback_index: seed.index,
            workflow_name: "cdel_wf",
            workflow_id: "cdel-1",
            target_url: seed.url,
            event_filter: json!({ "type": "AnyTerminal" }),
            terminal_state: "COMPLETED",
            payload: json!({ "delivery_id": id, "state": "COMPLETED" }),
            max_attempts: seed.max_attempts,
            retry_policy: json!({
                "max_attempts": seed.max_attempts,
                "initial_interval": { "secs": 1, "nanos": 0 },
                "backoff_coefficient": 2.0,
                "max_interval": { "secs": 60, "nanos": 0 },
                "non_retryable_errors": [],
                "jitter": "None"
            }),
            next_attempt_at: jiff::Timestamp::now(),
        })
        .execute(conn)
        .await
        .expect("seed a delivery");
    diesel::update(d::table.find(id))
        .set((
            d::state.eq(seed.state),
            d::attempt.eq(seed.attempt),
            d::last_status.eq(seed.last_status),
            d::last_error.eq(seed.last_error),
        ))
        .execute(conn)
        .await
        .expect("set the delivery state");
    id
}

/// A `FAILED` row with one attempt of one, and its `CALLBACK` dead letter.
async fn seed_failed(conn: &mut AsyncPgConnection, exec: Uuid) -> Uuid {
    let id = seed_delivery(
        conn,
        &Seed {
            exec,
            index: 0,
            url: "https://hook.example/done",
            state: "FAILED",
            attempt: 1,
            max_attempts: 1,
            last_status: Some(503),
            last_error: Some("HTTP 503"),
        },
    )
    .await;
    autumn_harvest::dlq::dead_letter(
        conn,
        &autumn_harvest::dlq::NewDeadLetterEntry {
            original_task_id: id,
            queue_name: "completion-callback".to_string(),
            task_type: "CALLBACK".to_string(),
            workflow_exec_id: Some(exec),
            activity_name: None,
            input: json!({ "delivery_id": id }),
            error: "delivery exhausted 1 attempts".to_string(),
            attempts: 1,
            owner: None,
            severity: None,
        },
    )
    .await
    .expect("seed the dead letter");
    id
}

async fn dead_letters_of(conn: &mut AsyncPgConnection, delivery: Uuid) -> i64 {
    use autumn_harvest::schema::harvest_dead_letters as dl;
    dl::table
        .filter(dl::original_task_id.eq(delivery))
        .count()
        .get_result(conn)
        .await
        .expect("count dead letters")
}

/// The list holds each row of the run in `callback_index` order, with the
/// shared wire shape. It writes no audit row.
#[tokio::test]
async fn the_list_holds_the_rows_in_callback_index_order() {
    let (url, _guard) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();
    let exec = Uuid::new_v4();
    let base = Seed {
        exec,
        index: 1,
        url: "https://hook.example/other",
        state: "DELIVERED",
        attempt: 1,
        max_attempts: 3,
        last_status: Some(200),
        last_error: None,
    };
    let second = seed_delivery(&mut conn, &base).await;
    let first = seed_delivery(
        &mut conn,
        &Seed {
            index: 0,
            url: "https://hook.example/done",
            state: "PENDING",
            attempt: 0,
            last_status: None,
            ..base
        },
    )
    .await;
    let app = build_app(&pool);

    let listed = send(
        &app,
        "GET",
        &format!("/workflows/{exec}/completion-deliveries"),
    )
    .await;
    assert_eq!(listed.status, 200, "{listed:?}");
    let rows = listed.body.as_array().expect("a bare array");
    assert_eq!(rows.len(), 2, "{listed:?}");
    assert_eq!(
        wire_contract::completion_delivery_shape(&rows[0]),
        first.to_string()
    );
    assert_eq!(
        wire_contract::completion_delivery_shape(&rows[1]),
        second.to_string()
    );
    assert_eq!(rows[0]["callback_index"], 0);
    assert_eq!(rows[0]["target_url"], "https://hook.example/done");
    assert!(rows[0].get("last_status").is_none(), "{listed:?}");
    assert_eq!(rows[1]["last_status"], 200);
}

/// A run with no rows is an empty `200`, even an unknown run. A bad id is a
/// `400`.
#[tokio::test]
async fn the_list_of_an_unknown_run_is_an_empty_200() {
    let (url, _guard) = setup_database().await;
    let app = build_app(&build_pool(&url));
    let unknown = Uuid::new_v4();
    let listed = send(
        &app,
        "GET",
        &format!("/workflows/{unknown}/completion-deliveries"),
    )
    .await;
    assert_eq!(listed.status, 200, "{listed:?}");
    assert_eq!(listed.body, json!([]));
    let bad = send(&app, "GET", "/workflows/not-a-uuid/completion-deliveries").await;
    assert_eq!(bad.status, 400, "{bad:?}");
}

/// A redrive resets a `FAILED` row to `PENDING` and deletes its dead
/// letter. It raises the attempt cap and keeps the attempt. The audit row
/// succeeds.
#[tokio::test]
async fn a_redrive_resets_a_failed_row_and_clears_its_dead_letter() {
    let (url, _guard) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();
    let exec = Uuid::new_v4();
    let delivery = seed_failed(&mut conn, exec).await;
    assert_eq!(dead_letters_of(&mut conn, delivery).await, 1);
    let app = build_app(&pool);

    let redriven = send(
        &app,
        "POST",
        &format!("/workflows/{exec}/completion-deliveries/{delivery}/redrive"),
    )
    .await;
    wire_contract::redrive_response_shape(
        &redriven,
        &exec.to_string(),
        &delivery.to_string(),
        "redriven",
    );

    let listed = send(
        &app,
        "GET",
        &format!("/workflows/{exec}/completion-deliveries"),
    )
    .await;
    let row = &listed.body[0];
    wire_contract::completion_delivery_shape(row);
    assert_eq!(row["state"], "PENDING", "{row}");
    assert_eq!(row["attempt"], 1, "{row}");
    assert_eq!(row["max_attempts"], 2, "{row}");
    assert!(row.get("last_status").is_none(), "{row}");
    assert!(row.get("last_error").is_none(), "{row}");
    assert_eq!(dead_letters_of(&mut conn, delivery).await, 0);

    let rows = audit_rows(&app, &delivery.to_string()).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded", "{rows:?}");
    assert_eq!(rows[0]["actor"], ACTOR, "{rows:?}");
}

/// An unknown delivery id is a `404`. Nothing was redriven, so the audit
/// row fails.
#[tokio::test]
async fn a_redrive_of_an_unknown_delivery_is_a_404_with_a_failed_audit_row() {
    let (url, _guard) = setup_database().await;
    let app = build_app(&build_pool(&url));
    let exec = Uuid::new_v4();
    let delivery = Uuid::new_v4();
    let answer = send(
        &app,
        "POST",
        &format!("/workflows/{exec}/completion-deliveries/{delivery}/redrive"),
    )
    .await;
    wire_contract::redrive_unknown_delivery_shape(&answer, &delivery.to_string());
    let rows = audit_rows(&app, &delivery.to_string()).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed", "{rows:?}");
    assert_eq!(
        rows[0]["error_summary"],
        format!("unknown delivery_id: {delivery}"),
        "{rows:?}"
    );
}

/// A delivery of another run answers as an unknown one, and stays as it
/// is.
#[tokio::test]
async fn a_redrive_of_the_delivery_of_another_run_is_a_404() {
    let (url, _guard) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();
    let exec = Uuid::new_v4();
    let delivery = seed_failed(&mut conn, exec).await;
    let app = build_app(&pool);
    let other = Uuid::new_v4();
    let answer = send(
        &app,
        "POST",
        &format!("/workflows/{other}/completion-deliveries/{delivery}/redrive"),
    )
    .await;
    wire_contract::redrive_unknown_delivery_shape(&answer, &delivery.to_string());
    let listed = send(
        &app,
        "GET",
        &format!("/workflows/{exec}/completion-deliveries"),
    )
    .await;
    assert_eq!(listed.body[0]["state"], "FAILED", "{listed:?}");
    assert_eq!(dead_letters_of(&mut conn, delivery).await, 1);
    let rows = audit_rows(&app, &delivery.to_string()).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed", "{rows:?}");
}

/// A row that is not `FAILED` is a `200` with `ok: false` and its state.
/// Nothing was redriven, so the audit row fails.
#[tokio::test]
async fn a_redrive_of_a_delivery_that_is_not_failed_is_refused() {
    let (url, _guard) = setup_database().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.unwrap();
    let exec = Uuid::new_v4();
    let delivery = seed_delivery(
        &mut conn,
        &Seed {
            exec,
            index: 0,
            url: "https://hook.example/done",
            state: "DELIVERED",
            attempt: 1,
            max_attempts: 3,
            last_status: Some(200),
            last_error: None,
        },
    )
    .await;
    let app = build_app(&pool);
    let answer = send(
        &app,
        "POST",
        &format!("/workflows/{exec}/completion-deliveries/{delivery}/redrive"),
    )
    .await;
    wire_contract::redrive_response_shape(
        &answer,
        &exec.to_string(),
        &delivery.to_string(),
        "not_failed",
    );
    assert_eq!(answer.body["current_state"], "DELIVERED");
    let rows = audit_rows(&app, &delivery.to_string()).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed", "{rows:?}");
    assert_eq!(
        rows[0]["error_summary"],
        format!("completion delivery {delivery} is DELIVERED, not FAILED"),
        "{rows:?}"
    );
}

/// A delivery id that does not parse is a `404` with no audit row. A bad
/// run id is a `400`.
#[tokio::test]
async fn an_unparseable_delivery_id_is_a_404_with_no_audit_row() {
    let (url, _guard) = setup_database().await;
    let app = build_app(&build_pool(&url));
    let exec = Uuid::new_v4();
    let answer = send(
        &app,
        "POST",
        &format!("/workflows/{exec}/completion-deliveries/not-a-uuid/redrive"),
    )
    .await;
    wire_contract::redrive_unknown_delivery_shape(&answer, "not-a-uuid");
    assert_eq!(audit_rows(&app, "not-a-uuid").await, Vec::<Value>::new());
    let bad = send(
        &app,
        "POST",
        &format!(
            "/workflows/not-a-uuid/completion-deliveries/{}/redrive",
            Uuid::new_v4()
        ),
    )
    .await;
    assert_eq!(bad.status, 400, "{bad:?}");
}
