#![allow(clippy::similar_names)]
#![allow(clippy::too_many_lines)]
#![allow(clippy::items_after_statements)]
//! HTTP integration tests for TTL'd runtime pacing overrides (issue #945).
//!
//! They prove the success metric end to end, against the real
//! dispatch/admission primitives. Unit tests of the pure
//! `resolve_effective_rate_limit` helper already cover the math alone.
//!
//! - `POST /admin/rate-limits/{activity_name}/override` takes effect on the
//!   **existing** `claim_task` dispatch path with **no worker restart**. The
//!   next claim attempt on the same connection pool observes it.
//! - The override **self-expires** at its TTL with **no operator action**.
//!   Nothing clears the row. The `> NOW()` comparison inside
//!   `claim_task_query` stops matching once the deadline passes.
//! - `DELETE .../override` clears an override **before** its TTL, and that
//!   also takes effect immediately on the same dispatch path.
//! - The same `harvest_rate_limit_buckets` / `try_consume_rate_limit_token`
//!   mechanism gates the workflow-start throttle side
//!   (`POST /admin/start-throttle/{name}/override`). The tests drive it
//!   through the real `POST /workflows/{name}/start` admission path. That is
//!   the most literal reading of "one CLI call changes downstream behaviour
//!   with no restart".
//!
//! Tests run against a real Postgres. Set `HARVEST_TEST_DATABASE_URL` to a
//! migrated database to run directly with `--test-threads=1`. Otherwise a
//! fresh testcontainers Postgres boots with the full migration set.

use jiff_diesel::ToDiesel;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::info::{ActivityInfo, WorkflowInfo};
use autumn_harvest::queue::{self, EnqueueParams, TaskType, claim_task};
use autumn_harvest::retention::RetentionConfig;
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::shard::{ShardRouter, ShardedDbPool};
use autumn_harvest::throttle::ThrottlePolicy;
use autumn_harvest::types::ShardId;
use autumn_harvest::worker::{DbPool, HandlerRegistry};
use autumn_harvest::workers::register_worker;
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, harvest_api_router,
};
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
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

type HarvestApiApp = axum::Router;

/// Leak a UNIQUE `&'static str` name, so each test's activity/workflow and its
/// `harvest_rate_limit_buckets`/`harvest_start_throttle` rows stay isolated.
///
/// `HARVEST_TEST_DATABASE_URL` can point every test, and every past and future
/// `cargo test` run, at one shared database (mirrors `chain_timeout_tests.rs`).
fn leaked_name(prefix: &str) -> &'static str {
    Box::leak(format!("{prefix}_{}", Uuid::new_v4().simple()).into_boxed_str())
}

// ── DB + app setup ──────────────────────────────────────────────────────────

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

async fn setup_database() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(init_sql())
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

/// A pool pointed at an unreachable host -- every `get()`/query against it
/// fails immediately with a connection error. Mirrors the dead-port pattern
/// already used in `completion_triggers_integration.rs` for simulating one
/// down shard alongside one live shard (issue #945).
fn dead_pool() -> DbPool {
    build_pool("postgres://postgres:postgres@localhost:12345/non_existent")
}

fn shard_url(base_url: &str, dbname: &str) -> String {
    let (base, query) = match base_url.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (base_url, None),
    };
    let prefix = base.rsplit_once('/').map_or(base, |(prefix, _)| prefix);
    query.map_or_else(
        || format!("{prefix}/{dbname}"),
        |q| format!("{prefix}/{dbname}?{q}"),
    )
}

/// A single fresh, migrated shard database, the ONE *live* shard for the
/// shard-outage tests below. A [`dead_pool`] stands for the unreachable shard.
///
/// The guard is `None` under `HARVEST_TEST_DATABASE_URL`, and `Some` when a
/// fresh testcontainers Postgres backs it.
async fn setup_one_shard() -> (String, Option<ContainerAsync<Postgres>>) {
    let (admin_url, guard) = if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        (url, None)
    } else {
        let container = Postgres::default()
            .with_tag("16")
            .start()
            .await
            .expect("postgres container should start");
        let host = container.get_host().await.expect("host");
        let port = container.get_host_port_ipv4(5432).await.expect("port");
        let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
        (url, Some(container))
    };

    let db = format!("harvest_pacing_{}", Uuid::new_v4().simple());
    let mut admin = AsyncPgConnection::establish(&admin_url)
        .await
        .expect("admin connect");
    diesel::sql_query(format!("CREATE DATABASE {db}"))
        .execute(&mut admin)
        .await
        .expect("create db");

    let url = shard_url(&admin_url, &db);
    let mut conn = AsyncPgConnection::establish(&url)
        .await
        .expect("shard connect");
    conn.batch_execute(&autumn_harvest::test_init_sql())
        .await
        .expect("migrate shard");

    (url, guard)
}

/// A statically (non per-key) rate-limited activity that runs inline — no
/// real I/O needed since this test never dispatches the handler body.
fn rate_limited_activity_info(name: &'static str, rps: f64, burst: f64) -> ActivityInfo {
    ActivityInfo {
        name,
        module: "tests",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: Some("email-queue"),
        max_concurrent: None,
        concurrency_key: None,
        is_local: false,
        max_input_bytes: None,
        max_result_bytes: None,
        rate_limit_rps: Some(rps),
        rate_limit_burst: Some(burst),
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    }
}

/// A statically (non per-key) throttled workflow — a single global bucket
/// per workflow type, resolved via `throttle::bucket_key(name, "")`.
fn static_throttled_info(name: &'static str, rate: &str, burst: f64) -> WorkflowInfo {
    WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "tests",
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: Some(
            ThrottlePolicy::from_rate_str(rate, Some(burst), None, None).expect("valid rate"),
        ),
        quota: None,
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

fn build_app(
    pool: &DbPool,
    activities: Vec<ActivityInfo>,
    workflows: Vec<WorkflowInfo>,
) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));

    let registry = HandlerRegistry::new(workflows, activities);
    api_state.install(HarvestApiRuntime::new(
        Arc::new(registry),
        Arc::new(DagCatalog::new()),
        Arc::new(Vec::new()),
        Some("pacing-override-test".to_string()),
        vec!["default".to_string(), "email-queue".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(RetentionConfig::default()),
        ShardRouter::default(),
    ));

    harvest_api_router(api_state)
}

/// Sharded variant of [`build_app`] that installs any [`HarvestDbPool`].
///
/// A caller can pass a pool with an unreachable shard, built via
/// [`ShardedDbPool::from_map`]. This exercises the partial/total shard-outage
/// handling of `get_start_throttle_pacing_override` (issue #945). A status
/// read that turns a live override into `{"override_active": false}` on a
/// shard outage is worse than an explicit failure.
fn build_sharded_app(
    harvest_pool: HarvestDbPool,
    router: ShardRouter,
    activities: Vec<ActivityInfo>,
    workflows: Vec<WorkflowInfo>,
) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(harvest_pool);

    let registry = HandlerRegistry::new(workflows, activities);
    api_state.install(HarvestApiRuntime::new(
        Arc::new(registry),
        Arc::new(DagCatalog::new()),
        Arc::new(Vec::new()),
        Some("pacing-override-sharded-test".to_string()),
        vec!["default".to_string(), "email-queue".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(RetentionConfig::default()),
        router,
    ));

    harvest_api_router(api_state)
}

/// An app whose storage pool is installed but whose runtime is not.
///
/// Reproduces the plugin-startup window: `install_storage_pool` has run,
/// `install(runtime)` has not. `api_state.runtime()` then fails with
/// `HarvestError::Config("harvest runtime is not started")`, mapped to a
/// `400`. Every pacing-override mutation handler resolves `pool` and the
/// audit context before this call. The rejection therefore has everything
/// it needs to reach `reject_pacing_override!` too (issue #1229 review).
fn build_app_with_storage_pool_but_no_runtime(pool: &DbPool) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    harvest_api_router(api_state)
}

// ── HTTP helpers ─────────────────────────────────────────────────────────────

async fn json_request(
    app: &HarvestApiApp,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("x-harvest-admin", "true");
    let request = if let Some(b) = body {
        builder = builder.header("content-type", "application/json");
        builder.body(Body::from(b.to_string())).unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let response = app.clone().oneshot(request).await.expect("request");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, json)
}

async fn get_json(app: &HarvestApiApp, uri: &str) -> (StatusCode, Value) {
    json_request(app, "GET", uri, None).await
}

async fn post_json(app: &HarvestApiApp, uri: &str, body: Value) -> (StatusCode, Value) {
    json_request(app, "POST", uri, Some(body)).await
}

async fn delete_json(app: &HarvestApiApp, uri: &str) -> (StatusCode, Value) {
    json_request(app, "DELETE", uri, None).await
}

/// Asserts two RFC3339 timestamp strings describe the same instant to
/// within a generous tolerance, rather than requiring byte-identical
/// strings.
///
/// A pacing-override `expires_at` passes through two clocks in this suite.
/// The SET/CLEAR HTTP response reports the Rust-side
/// `jiff::Timestamp::now() + ttl` read (nanosecond precision). A later GET
/// reflects what Postgres persisted in the `TIMESTAMPTZ` column (microsecond
/// precision). Postgres truncates, it does not round. So the two values can
/// differ by up to ~1 microsecond for the same override. A raw string
/// comparison flags that truncation as a failure. Parsed instants with a
/// tolerance prove the two reads agree on the expiry.
fn assert_close_instant(a: Option<&str>, b: Option<&str>, msg: &str) {
    let parse = |s: &str| {
        s.parse::<jiff::Timestamp>()
            .unwrap_or_else(|e| panic!("{msg}: failed to parse {s:?}: {e}"))
    };
    match (a, b) {
        (Some(a), Some(b)) => {
            let (ta, tb) = (parse(a), parse(b));
            let delta_ms = autumn_harvest::time::num_milliseconds(ta - tb).abs();
            assert!(
                delta_ms < 1000,
                "{msg}: {a} and {b} differ by {delta_ms}ms (expected sub-second precision drift only)"
            );
        }
        (None, None) => {}
        _ => panic!("{msg}: one side is null and the other is not (a={a:?}, b={b:?})"),
    }
}

// ── Direct DB helpers (dispatch-path proof) ─────────────────────────────────

async fn set_bucket_tokens(conn: &mut AsyncPgConnection, key: &str, tokens: f64) {
    diesel::sql_query(
        "UPDATE harvest_rate_limit_buckets SET tokens=$2, last_refilled_at=NOW() WHERE key=$1",
    )
    .bind::<diesel::sql_types::Text, _>(key)
    .bind::<diesel::sql_types::Double, _>(tokens)
    .execute(conn)
    .await
    .expect("set tokens");
}

/// Directly writes every accrual-relevant column on a `harvest_rate_limit_buckets`
/// row.
///
/// It writes the baseline rate/burst, the current `tokens`, and
/// `last_refilled_at`, set `last_refilled_seconds_ago` seconds in the past.
/// When `override_expired_seconds_ago` is `Some`, the TTL'd override fields
/// expire that many seconds ago. This bypasses the insert-only
/// `ensure_rate_limit_bucket` and the `NOW() + ttl` / positive-rate checks of
/// the HTTP override route. So a test can build the phantom-refill case
/// deterministically (issue #945). In that case, an override expired PARTWAY
/// through the elapsed interval, and no write settled the bucket.
#[allow(clippy::too_many_arguments)]
async fn set_bucket_accrual_state(
    conn: &mut AsyncPgConnection,
    key: &str,
    refill_rate: f64,
    burst: f64,
    tokens: f64,
    last_refilled_seconds_ago: f64,
    override_refill_rate: Option<f64>,
    override_burst: Option<f64>,
    override_expired_seconds_ago: Option<f64>,
) {
    diesel::sql_query(
        "INSERT INTO harvest_rate_limit_buckets \
             (key, refill_rate, burst, tokens, last_refilled_at, \
              override_refill_rate, override_burst, override_expires_at) \
         VALUES ( \
             $1, $2, $3, $4, NOW() - make_interval(secs => $5), $6, $7, \
             CASE WHEN $8::DOUBLE PRECISION IS NULL THEN NULL \
                  ELSE NOW() - make_interval(secs => $8) END \
         ) \
         ON CONFLICT (key) DO UPDATE SET \
             refill_rate = EXCLUDED.refill_rate, \
             burst = EXCLUDED.burst, \
             tokens = EXCLUDED.tokens, \
             last_refilled_at = EXCLUDED.last_refilled_at, \
             override_refill_rate = EXCLUDED.override_refill_rate, \
             override_burst = EXCLUDED.override_burst, \
             override_expires_at = EXCLUDED.override_expires_at",
    )
    .bind::<diesel::sql_types::Text, _>(key)
    .bind::<diesel::sql_types::Double, _>(refill_rate)
    .bind::<diesel::sql_types::Double, _>(burst)
    .bind::<diesel::sql_types::Double, _>(tokens)
    .bind::<diesel::sql_types::Double, _>(last_refilled_seconds_ago)
    .bind::<diesel::sql_types::Nullable<diesel::sql_types::Double>, _>(override_refill_rate)
    .bind::<diesel::sql_types::Nullable<diesel::sql_types::Double>, _>(override_burst)
    .bind::<diesel::sql_types::Nullable<diesel::sql_types::Double>, _>(override_expired_seconds_ago)
    .execute(conn)
    .await
    .expect("set bucket accrual state");
}

/// Reads the LIVE numeric result of `queue::effective_available_tokens_expr`
/// on a real Postgres row (issue #945).
///
/// This proves that the rendered SQL, not just its string shape, computes the
/// correct piecewise accrual.
async fn read_available_tokens(conn: &mut AsyncPgConnection, key: &str) -> f64 {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Double)]
        available: f64,
    }
    let expr = queue::effective_available_tokens_expr("harvest_rate_limit_buckets");
    diesel::sql_query(format!(
        "SELECT {expr} AS available FROM harvest_rate_limit_buckets WHERE key = $1"
    ))
    .bind::<diesel::sql_types::Text, _>(key)
    .get_result::<Row>(conn)
    .await
    .expect("read available tokens")
    .available
}

async fn insert_execution(conn: &mut AsyncPgConnection) -> uuid::Uuid {
    let id = uuid::Uuid::new_v4();
    diesel::sql_query(
        "INSERT INTO harvest_workflow_executions (id, workflow_name, workflow_id, shard_id, input) \
         VALUES ($1, 'pacing-override-test', $2, 0, '{}'::jsonb)",
    )
    .bind::<diesel::sql_types::Uuid, _>(id)
    .bind::<diesel::sql_types::Text, _>(id.to_string())
    .execute(conn)
    .await
    .expect("insert execution");
    id
}

async fn enqueue_gated_activity(
    conn: &mut AsyncPgConnection,
    queue: &str,
    activity: &str,
) -> uuid::Uuid {
    let exec_id = insert_execution(conn).await;
    let mut params = EnqueueParams::new(queue, TaskType::Activity, json!({}));
    params.workflow_exec_id = Some(exec_id);
    params.activity_name = Some(activity.to_string());
    params.activity_id = Some(uuid::Uuid::new_v4());
    params.rate_limit_key = Some(activity.to_string());
    queue::enqueue(conn, &params).await.expect("enqueue")
}

const WORKER: &str = "worker-a";
const BUILD: &str = "";

async fn claim(conn: &mut AsyncPgConnection, queue: &str) -> Option<uuid::Uuid> {
    claim_task(conn, &[queue.to_string()], WORKER, BUILD, None, &[], &[])
        .await
        .expect("claim")
        .map(|t| t.id)
}

/// Delete a workflow's pending throttle backlog row(s), as if the scanner
/// (`throttle::fire_due_throttled_starts`) had drained it.
///
/// The FIFO fast-path guard in `reserve_or_defer` defers any NEW start for a
/// `bucket_key` with a pending backlog entry, even under an active override.
/// A test of "the override activates the next admission" must first clear the
/// backlog it made for the gated baseline, as a scanner tick would.
async fn clear_throttle_backlog(conn: &mut AsyncPgConnection, bucket_key: &str) {
    diesel::sql_query("DELETE FROM harvest_start_throttle WHERE bucket_key=$1")
        .bind::<diesel::sql_types::Text, _>(bucket_key)
        .execute(conn)
        .await
        .expect("clear throttle backlog");
}

// ── Rate-limit override: activation + TTL auto-revert, no restart ──────────

#[tokio::test]
async fn rate_limit_override_activates_immediately_and_reverts_at_ttl_with_no_restart() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("send_email");
    let queue = leaked_name("email-queue");
    // Baseline: a near-zero refill rate so a drained bucket stays gated for
    // the whole span of this test unless an override is active.
    let mut info = rate_limited_activity_info(name, 0.001, 1.0);
    info.default_queue = Some(queue);
    let app = build_app(&pool, vec![info], vec![]);

    // The declared bucket is registered exactly as worker startup would
    // (issue #699's static-limiter registration), then drained dry.
    {
        let mut conn = pool.get().await.expect("conn");
        queue::ensure_rate_limit_bucket(&mut conn, name, 0.001, 1.0)
            .await
            .expect("ensure bucket");
        set_bucket_tokens(&mut conn, name, 0.0).await;
    }

    // Sanity: at the declared baseline the task is NOT claimable.
    let task1 = {
        let mut conn = pool.get().await.expect("conn");
        let task = enqueue_gated_activity(&mut conn, queue, name).await;
        assert!(
            claim(&mut conn, queue).await.is_none(),
            "baseline rate limit should still gate the task"
        );
        task
    };

    // Set a TTL'd override with a much higher rate.
    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{name}/override"),
        json!({ "refill_rate": 1000.0, "burst": 1000.0, "ttl_secs": 2 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "override response: {body}");
    wire_contract::pacing_override_shape(&body);
    assert_eq!(body["override_active"], json!(true));
    assert_eq!(body["effective_refill_rate"], json!(1000.0));
    assert_eq!(body["effective_burst"], json!(1000.0));

    // Success metric: the VERY NEXT claim on the SAME pool sees the override.
    // No worker was restarted, no process was touched between the HTTP call
    // and this claim -- proving the override lands on the live dispatch path.
    {
        let mut conn = pool.get().await.expect("conn");
        let claimed = claim(&mut conn, queue).await;
        assert_eq!(
            claimed,
            Some(task1),
            "override must activate on the existing token-consumption path with no restart"
        );
    }

    // Let the TTL fully lapse with NO operator action (nothing calls
    // DELETE .../override here) BEFORE draining the bucket again. The
    // drain-to-zero must land strictly AFTER the override has expired. A
    // reset WHILE the override still counts down lets tokens re-accrue at the
    // override rate for the rest of its life. That is correct piecewise
    // accrual (issue #945), but not what this step proves. This step proves
    // the AC2-literal claim: a FRESH drain after `expires_at` follows only the
    // reverted baseline rate, with zero override residue.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    let task2 = {
        let mut conn = pool.get().await.expect("conn");
        set_bucket_tokens(&mut conn, name, 0.0).await;
        enqueue_gated_activity(&mut conn, queue, name).await
    };

    {
        let mut conn = pool.get().await.expect("conn");
        let claimed = claim(&mut conn, queue).await;
        assert!(
            claimed.is_none(),
            "override must self-expire at its TTL with no operator action, task2={task2}"
        );
    }

    // The read surface agrees with the reverted dispatch state.
    let (status, list) = get_json(&app, "/admin/rate-limits").await;
    assert_eq!(status, StatusCode::OK);
    let entry = list
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["key"] == json!(name))
        .unwrap_or_else(|| panic!("{name} bucket listed"));
    assert_eq!(entry["override_active"], json!(false));
    assert_eq!(entry["effective_refill_rate"], json!(0.001));
    assert_eq!(entry["effective_burst"], json!(1.0));
}

// ── A raised rate reaches a retry that the rate limit holds ─────────────────

/// The attempt count of the task `task`.
async fn task_attempt(conn: &mut AsyncPgConnection, task: uuid::Uuid) -> i32 {
    #[derive(diesel::QueryableByName)]
    struct Row {
        #[diesel(sql_type = diesel::sql_types::Integer)]
        attempt: i32,
    }
    diesel::sql_query("SELECT attempt FROM harvest_task_queue WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(task)
        .get_result::<Row>(conn)
        .await
        .expect("read attempt")
        .attempt
}

/// Enqueue a gated task, run its first attempt and fail it. The first
/// attempt takes the only token, so the due retry finds none. Returns the
/// task id.
async fn gated_retry(conn: &mut AsyncPgConnection, queue: &str, name: &str) -> uuid::Uuid {
    queue::ensure_rate_limit_bucket(conn, name, 0.001, 1.0)
        .await
        .expect("ensure bucket");
    set_bucket_tokens(conn, name, 1.0).await;
    let task = enqueue_gated_activity(conn, queue, name).await;
    assert_eq!(claim(conn, queue).await, Some(task), "the first attempt");
    queue::requeue_for_retry(
        conn,
        task,
        jiff::SignedDuration::ZERO,
        "the first attempt fails",
    )
    .await
    .expect("requeue the retry");
    assert!(task_attempt(conn, task).await > 0, "the task is a retry");
    assert!(
        claim(conn, queue).await.is_none(),
        "the declared rate holds the due retry"
    );
    task
}

/// The SQLite twin is `an_override_wakes_a_retry_the_rate_limit_holds`. A
/// claim checks the bucket at each poll and never moves the due time. So a
/// raised rate reaches a retry as it reaches a first attempt.
#[tokio::test]
async fn rate_limit_override_wakes_a_retry_the_rate_limit_holds() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("send_email");
    let queue = leaked_name("email-queue");
    let mut info = rate_limited_activity_info(name, 0.001, 1.0);
    info.default_queue = Some(queue);
    let app = build_app(&pool, vec![info], vec![]);
    let task = {
        let mut conn = pool.get().await.expect("conn");
        gated_retry(&mut conn, queue, name).await
    };

    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{name}/override"),
        json!({ "refill_rate": 1000.0, "burst": 1000.0, "ttl_secs": 300 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "override response: {body}");
    let mut conn = pool.get().await.expect("conn");
    assert_eq!(
        claim(&mut conn, queue).await,
        Some(task),
        "the override reaches the waiting retry at the next claim"
    );
}

/// The SQLite twin is `a_new_baseline_wakes_a_retry_the_rate_limit_holds`.
#[tokio::test]
async fn rate_limit_baseline_wakes_a_retry_the_rate_limit_holds() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("send_email");
    let queue = leaked_name("email-queue");
    let mut info = rate_limited_activity_info(name, 0.001, 1.0);
    info.default_queue = Some(queue);
    let app = build_app(&pool, vec![info], vec![]);
    let task = {
        let mut conn = pool.get().await.expect("conn");
        gated_retry(&mut conn, queue, name).await
    };

    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{name}"),
        json!({ "refill_rate": 1000.0, "burst": 1000.0 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "baseline response: {body}");
    let mut conn = pool.get().await.expect("conn");
    assert_eq!(
        claim(&mut conn, queue).await,
        Some(task),
        "the new baseline reaches the waiting retry at the next claim"
    );
}

// ── Rate-limit override: DELETE clears it early ─────────────────────────────

#[tokio::test]
async fn rate_limit_override_delete_reverts_immediately_before_ttl() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("send_email");
    let queue = leaked_name("email-queue");
    let mut info = rate_limited_activity_info(name, 0.001, 1.0);
    info.default_queue = Some(queue);
    let app = build_app(&pool, vec![info], vec![]);

    {
        let mut conn = pool.get().await.expect("conn");
        queue::ensure_rate_limit_bucket(&mut conn, name, 0.001, 1.0)
            .await
            .expect("ensure bucket");
    }

    // A long-lived override (5 minutes), so a TTL lapse cannot be the reason
    // dispatch reverts below. Only the explicit DELETE can explain it.
    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{name}/override"),
        json!({ "refill_rate": 1000.0, "burst": 1000.0, "ttl_secs": 300 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "override response: {body}");
    assert_eq!(body["override_active"], json!(true));

    {
        let mut conn = pool.get().await.expect("conn");
        set_bucket_tokens(&mut conn, name, 0.0).await;
        let task = enqueue_gated_activity(&mut conn, queue, name).await;
        assert_eq!(
            claim(&mut conn, queue).await,
            Some(task),
            "override should be active immediately"
        );
    }

    // Clear it early. The TTL has 4+ minutes left, so this can only be the
    // explicit DELETE taking effect.
    let (status, body) = delete_json(&app, &format!("/admin/rate-limits/{name}/override")).await;
    assert_eq!(status, StatusCode::OK, "clear response: {body}");
    wire_contract::pacing_override_shape(&body);
    assert_eq!(body["override_active"], json!(false));
    assert_eq!(body["effective_refill_rate"], json!(0.001));

    {
        let mut conn = pool.get().await.expect("conn");
        set_bucket_tokens(&mut conn, name, 0.0).await;
        let task = enqueue_gated_activity(&mut conn, queue, name).await;
        let claimed = claim(&mut conn, queue).await;
        assert!(
            claimed.is_none(),
            "DELETE .../override must revert to baseline immediately, before any TTL elapses, task={task}"
        );
    }
}

// ── Piecewise accrual across an override that expired                     ──
// ── mid-interval with no intervening write (issue #945)                   ──
//
// A naive `elapsed * effective_refill_rate` applies "whichever rate is
// effective RIGHT NOW" to the WHOLE elapsed interval. Suppose an override
// expired with no intervening debit/refund to settle the bucket. That formula
// then refills at the reverted baseline rate for the part of the interval that
// the override still throttled. The result is a phantom instant refill the
// moment the TTL lapses.
//
// Both tests below set the bucket's `last_refilled_at`/`override_expires_at`
// far in the past. They pin the override's own accrual rate to EXACTLY `0.0`.
// So segment 1 (the override-active part) contributes ZERO tokens, whatever
// wall-clock overhead the test adds. Only segment 2 (the short post-expiry
// tail, at the fast baseline rate) can accrue anything. The assertions are
// robust to CI timing jitter by construction, not by a narrow tolerance.

#[tokio::test]
async fn rate_limit_override_expiring_mid_interval_accrues_piecewise_not_the_reverted_baseline_across_the_whole_interval()
 {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("send_email");
    let mut conn = pool.get().await.expect("conn");

    // Baseline: a comparatively fast 1 token/sec. Override: fully paused
    // (0.0 tokens/sec) for the whole time it was active. The bucket was
    // last settled 10 DAYS ago, and the override expired only 1 second ago.
    // So the override was active for the ENTIRE ~10-day span minus that last
    // second. Baseline governs that second plus this test's own overhead.
    // This shape exercises the phantom-refill bug. Almost the WHOLE elapsed
    // interval was paused by the override, with only a sliver of post-expiry
    // baseline accrual.
    set_bucket_accrual_state(
        &mut conn,
        name,
        /* refill_rate */ 1.0,
        /* burst */ 1000.0,
        /* tokens */ 0.0,
        /* last_refilled_seconds_ago */ 10.0 * 86_400.0,
        /* override_refill_rate */ Some(0.0),
        /* override_burst */ Some(1000.0),
        /* override_expired_seconds_ago */ Some(1.0),
    )
    .await;

    let available = read_available_tokens(&mut conn, name).await;

    // BUGGY (pre-fix) shape: `elapsed_total(~10 days) * baseline_rate(1.0)`
    // is enormous and clamps to the burst ceiling. The bucket would read as
    // FULL (1000.0) the instant the TTL lapsed. Yet the override was paused for
    // all but the last second of that 10-day span.
    assert!(
        available < 1000.0,
        "must not clamp to the full burst via a phantom instant refill at \
         the reverted baseline rate applied across the WHOLE elapsed \
         interval; available={available}"
    );
    // CORRECT (piecewise) shape: segment 1, the ~10-day override-active span,
    // contributes EXACTLY zero at override_refill_rate=0.0. So only segment 2
    // can accrue, at the 1 token/sec baseline. That is the ~1-second
    // post-expiry tail plus this test's own overhead. The bound tolerates tens
    // of seconds of CI overhead and is still 10x below the buggy 1000.0.
    assert!(
        (0.0..100.0).contains(&available),
        "expected only the short post-expiry tail (~1s of accrual at \
         1 token/sec, plus test overhead) to have accrued, not a refill \
         proportional to the whole 10-day interval; available={available}"
    );
}

#[tokio::test]
async fn rate_limit_override_expiring_mid_interval_does_not_phantom_refill_the_dispatch_gate() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("send_email");
    let queue = leaked_name("email-queue");
    let mut conn = pool.get().await.expect("conn");

    // The same accrual shape as the pure-formula test above: the override
    // paused the WHOLE ~10-day span and expired only 1 second ago. Here the
    // REAL dispatch/claim path proves it, not a raw SELECT of the formula.
    // The baseline rate is much slower on purpose (0.01/s, not 1.0/s). So
    // even with seconds of test overhead between the write and the claim,
    // the correct segment-2 accrual stays under the 1.0-token dispatch
    // threshold. The buggy flat-rate shape applies 0.01/s across the whole
    // ~10-day interval. It is off by four orders of magnitude and clamps to
    // the burst ceiling.
    set_bucket_accrual_state(
        &mut conn,
        name,
        /* refill_rate */ 0.01,
        /* burst */ 1000.0,
        /* tokens */ 0.0,
        /* last_refilled_seconds_ago */ 10.0 * 86_400.0,
        /* override_refill_rate */ Some(0.0),
        /* override_burst */ Some(1000.0),
        /* override_expired_seconds_ago */ Some(1.0),
    )
    .await;

    let task = enqueue_gated_activity(&mut conn, queue, name).await;
    assert!(
        claim(&mut conn, queue).await.is_none(),
        "a task must NOT become claimable via a phantom instant refill the \
         moment a long-paused override's TTL lapses -- the bucket has only \
         accrued ~1 second's worth of tokens at the baseline rate, well \
         under the 1.0 needed to dispatch, task={task}"
    );
}

// ── The eligibility explainer must reuse the SAME piecewise accrual      ──
// ── formula the claim gate enforces, not re-derive it in Rust            ──
//
// `evaluate_eligibility_for_shard` is the `GET /admin/queues/{queue}/
// eligibility` handler behind issue #611's operator triage endpoint. It
// re-computed "tokens available right now" in Rust with a flat
// `elapsed_total * effective_refill_rate`. That applies the rate effective AT
// THE MOMENT OF THE READ to the WHOLE elapsed interval. It is the same class
// of bug that `queue::token_accrual_expr` fixes at the SQL layer for
// `claim_task` itself (issue #945; see the two tests immediately above).
// The diagnostic and the real gate used two different formulas. So an
// operator who polls this endpoint during an incident could see a task as
// dispatchable ("no impediment") while `claim_task` still refuses to claim
// it. That is the worst possible answer from a triage tool.
//
// This test reuses the accrual shape of the two piecewise tests above. The
// override paused the bucket for nearly the WHOLE ~10-day span and expired
// only 1 second ago. So the assertion is robust to CI timing jitter by
// construction. The buggy flat-rate shape clamps straight to the burst
// (1000.0) ceiling, whatever the overhead. The correct piecewise shape can
// accrue only the short post-expiry tail.
#[tokio::test]
async fn eligibility_endpoint_reports_the_saturation_claim_task_actually_enforces() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("send_email");
    let queue = leaked_name("email-queue");
    let worker_id = leaked_name("worker");
    let mut info = rate_limited_activity_info(name, 0.01, 1000.0);
    info.default_queue = Some(queue);
    let app = build_app(&pool, vec![info], vec![]);

    let mut conn = pool.get().await.expect("conn");

    // The same accrual shape as the second claim-path test above
    // (`..._does_not_phantom_refill_the_dispatch_gate`), with its SLOW 0.01/s
    // baseline. The bucket was last settled 10 DAYS ago. An override paused
    // it at EXACTLY 0.0 tokens/sec for nearly that whole span and expired
    // only 1 second ago.
    //
    // The slow baseline keeps the correct post-expiry accrual (~1s at 0.01/s)
    // under the 1.0-token dispatch threshold. That holds even with the test
    // overhead (worker registration + an HTTP round trip) before the
    // eligibility read. A FAST baseline such as 1.0/s would let that overhead
    // alone accrue >= 1.0 tokens and mask the bug. `claim_task` refuses this
    // task (see the test above), and the eligibility endpoint must agree.
    set_bucket_accrual_state(
        &mut conn,
        name,
        /* refill_rate */ 0.01,
        /* burst */ 1000.0,
        /* tokens */ 0.0,
        /* last_refilled_seconds_ago */ 10.0 * 86_400.0,
        /* override_refill_rate */ Some(0.0),
        /* override_burst */ Some(1000.0),
        /* override_expired_seconds_ago */ Some(1.0),
    )
    .await;

    enqueue_gated_activity(&mut conn, queue, name).await;

    // A worker that passes every other gate: right queue, right shard, fresh
    // heartbeat, no build/sticky/capability constraint. Only the rate-limit
    // bucket above can make it ineligible.
    register_worker(
        &mut conn,
        worker_id,
        &[queue.to_string()],
        &[0],
        10,
        "localhost",
        None,
        "",
        None,
        &std::collections::HashMap::new(),
        0,
        &[],
    )
    .await
    .expect("worker registration should succeed");

    let (status, body) = get_json(&app, &format!("/admin/queues/{queue}/eligibility")).await;
    assert_eq!(status, StatusCode::OK, "eligibility response: {body}");

    // BUGGY (pre-fix) shape: `elapsed_total(~10 days) * effective_refill_rate
    // (0.01, the reverted baseline)` is off by four orders of magnitude. It
    // clamps to the burst ceiling. The diagnostic would read the bucket as
    // FULL and report the worker ELIGIBLE, though `claim_task` refuses the
    // same task.
    //
    // CORRECT (piecewise) shape: segment 1, the ~10-day override-active span,
    // contributes EXACTLY zero at override_refill_rate=0.0. Only the short
    // post-expiry tail can accrue, well under the 1.0 needed at 0.01/s. So the
    // worker is INELIGIBLE with `rate_limit_exhausted`, like the claim gate.
    let ineligible = body["ineligible_workers"]
        .as_array()
        .unwrap_or_else(|| panic!("ineligible_workers must be an array: {body}"));
    let entry = ineligible
        .iter()
        .find(|w| w["worker_id"] == json!(worker_id))
        .unwrap_or_else(|| {
            panic!(
                "worker must be reported ineligible -- agreeing with the real \
                 claim gate, which refuses this task -- not eligible via a \
                 phantom instant refill applied across the whole ~10-day \
                 interval; full response: {body}"
            )
        });
    let reasons: Vec<&str> = entry["reason_codes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert!(
        reasons.contains(&"rate_limit_exhausted"),
        "expected rate_limit_exhausted, got {reasons:?}"
    );
}

// ── Workflow-start throttle: activation + TTL auto-revert via real /start ──

#[tokio::test]
async fn throttle_override_activates_immediately_and_reverts_at_ttl_via_real_start_route() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("onboard_user");
    // Very slow declared baseline: 1 token per hour, burst 1.
    let app = build_app(&pool, vec![], vec![static_throttled_info(name, "1/h", 1.0)]);

    let start_uri = format!("/workflows/{name}/start");
    let start = |workflow_id: &str| json!({ "workflow_id": workflow_id, "input": {} });

    // First start burns the sole declared token -> admitted immediately.
    let (status, body) = post_json(&app, &start_uri, start("job-1")).await;
    assert_eq!(status, StatusCode::CREATED, "first start: {body}");

    // Second start (fresh workflow_id, so no idempotent-retry bypass) finds
    // the bucket empty at the declared 1/h baseline -> deferred. This creates
    // a pending `harvest_start_throttle` backlog row for the bucket key.
    let (status, body) = post_json(&app, &start_uri, start("job-2")).await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "baseline should defer: {body}"
    );
    assert_eq!(body["throttled"], json!(true));

    // Override with a much higher rate.
    let (status, body) = post_json(
        &app,
        &format!("/admin/start-throttle/{name}/override"),
        json!({ "refill_per_sec": 1000.0, "burst": 1000.0, "ttl_secs": 2 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "override response: {body}");
    assert_eq!(body["override_active"], json!(true));
    assert_eq!(body["effective_refill_rate"], json!(1000.0));

    // Simulate a scanner tick clearing job-2's backlog.
    // `reserve_or_defer`'s FIFO fast-path guard defers any NEW start for a key
    // with a still-pending backlog entry, so that a burst cannot jump the
    // queue. That
    // guard would otherwise mask the override's effect on a *fresh*
    // admission below.
    let bucket_key = autumn_harvest::throttle::bucket_key(name, "");
    {
        let mut conn = pool.get().await.expect("conn");
        clear_throttle_backlog(&mut conn, &bucket_key).await;
    }

    // Success metric on the throttle side: the very next real start call
    // (same running app, no restart) is admitted immediately.
    let (status, body) = post_json(&app, &start_uri, start("job-3")).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "override must activate the very next /start call with no restart: {body}"
    );

    // Let the TTL fully lapse with no operator action (nothing calls
    // DELETE here) BEFORE draining the bucket back to zero. The drain
    // must land strictly AFTER the override has expired. The matching comment
    // on the rate-limit-side TTL test above explains why. A reset mid-override
    // re-accrues tokens at the still-active override rate.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    {
        let mut conn = pool.get().await.expect("conn");
        set_bucket_tokens(&mut conn, &bucket_key, 0.0).await;
    }

    let (status, body) = post_json(&app, &start_uri, start("job-4")).await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "override must self-expire at its TTL with no operator action: {body}"
    );
    assert_eq!(body["throttled"], json!(true));

    // GET /admin/start-throttle agrees with the reverted state.
    let (status, list) = get_json(&app, "/admin/start-throttle").await;
    assert_eq!(status, StatusCode::OK);
    let entry = list
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["workflow_name"] == json!(name))
        .unwrap_or_else(|| panic!("{name} backlog entry listed"));
    assert_eq!(entry["override_active"], json!(false));
}

// ── The SCANNER's candidate gate must honor an active override, not      ──
// ── just the claim/dispatch gate (issue #945)                            ──
//
// `throttle_override_activates_immediately_and_reverts_at_ttl_via_real_start_
// route` above proves that the *admission* path (`reserve_or_defer`) honors
// the override. It simulates a scanner tick by deleting the backlog row
// directly. It never drives `fire_due_throttled_starts`. This test closes
// that gap. It drives the REAL scanner against a backlog row that a
// BASELINE-only candidate gate leaves stranded for any realistic test window
// (an effectively-frozen 1/hour rate). It proves that the scanner's own
// pre-filter honors the override rate instead.

#[tokio::test]
async fn throttle_scanner_honors_active_override_in_its_candidate_gate() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("onboard_user");
    // Baseline: 1 token per HOUR, burst 1 (~0.000278/s). In this test's short
    // sleep window, the scanner's candidate pre-filter never selects a
    // drained bucket's backlog row unless the override rate governs it. At
    // 0.000278/s, a full second accrues under 0.0003 tokens. That is four
    // orders of magnitude below the 1.0 threshold.
    let app = build_app(&pool, vec![], vec![static_throttled_info(name, "1/h", 1.0)]);

    let start_uri = format!("/workflows/{name}/start");
    let start = |workflow_id: &str| json!({ "workflow_id": workflow_id, "input": {} });

    // First start burns the sole declared token -> admitted immediately.
    let (status, body) = post_json(&app, &start_uri, start("scan-job-1")).await;
    assert_eq!(status, StatusCode::CREATED, "first start: {body}");

    // Second start (fresh workflow_id) finds the bucket empty at the
    // effectively-frozen 1/hour baseline -> deferred, creating a pending
    // `harvest_start_throttle` backlog row for the bucket key.
    let (status, body) = post_json(&app, &start_uri, start("scan-job-2")).await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "baseline should defer: {body}"
    );
    assert_eq!(body["throttled"], json!(true));

    let bucket_key = autumn_harvest::throttle::bucket_key(name, "");

    // Override with a much higher rate.
    let (status, body) = post_json(
        &app,
        &format!("/admin/start-throttle/{name}/override"),
        json!({ "refill_per_sec": 1000.0, "burst": 1000.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "override response: {body}");
    assert_eq!(body["override_active"], json!(true));

    // Give the override rate a tiny, real window to accrue. At 1000 tokens/sec
    // it needs well under 1ms to reach 1.0. The sleep is only headroom against
    // CI scheduling jitter.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Drive the REAL scanner directly, not a manual row deletion. At the
    // frozen 1/hour baseline this row can NEVER become a scanner candidate
    // within any realistic test window. So a scanner that fires it here
    // honors the ACTIVE OVERRIDE in its own candidate pre-filter. That
    // pre-filter is the site under test.
    let fired_count = {
        let mut conn = pool.get().await.expect("conn");
        autumn_harvest::throttle::fire_due_throttled_starts(
            &mut conn,
            &None,
            &[],
            &autumn_harvest::NoOpMetrics,
        )
        .await
        .expect("scanner tick")
    };
    assert_eq!(
        fired_count, 1,
        "the scanner must fire the backlog row once the override makes tokens \
         available, even though the frozen baseline rate never would -- if \
         this is 0, the scanner's candidate gate is still baseline-only"
    );

    // The backlog row is gone -- the scanner actually claimed and fired it,
    // not merely counted it.
    {
        let mut conn = pool.get().await.expect("conn");
        #[derive(diesel::QueryableByName)]
        struct Count {
            #[diesel(sql_type = diesel::sql_types::BigInt)]
            n: i64,
        }
        let row: Count = diesel::sql_query(
            "SELECT COUNT(*) AS n FROM harvest_start_throttle WHERE bucket_key = $1",
        )
        .bind::<diesel::sql_types::Text, _>(&bucket_key)
        .get_result(&mut conn)
        .await
        .expect("count backlog rows");
        assert_eq!(
            row.n, 0,
            "the scanner-fired row must be deleted from the backlog, proving \
             it was actually claimed and processed, not just observed"
        );
    }
}

// ── Workflow-start throttle: DELETE clears it early ─────────────────────────

#[tokio::test]
async fn throttle_override_delete_reverts_immediately_before_ttl() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("onboard_user");
    let app = build_app(&pool, vec![], vec![static_throttled_info(name, "1/h", 1.0)]);

    let start_uri = format!("/workflows/{name}/start");
    let start = |workflow_id: &str| json!({ "workflow_id": workflow_id, "input": {} });

    let (status, body) = post_json(
        &app,
        &format!("/admin/start-throttle/{name}/override"),
        json!({ "refill_per_sec": 1000.0, "burst": 1000.0, "ttl_secs": 300 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "override response: {body}");
    assert_eq!(body["override_active"], json!(true));

    // Drain the bucket to zero BEFORE asserting job-1 is admitted. A new
    // bucket's baseline (burst 1.0) already allows one first start, with or
    // without the override. Without the drain, the assertion below would pass
    // even if the override did nothing. The drain makes admission depend on
    // the override's much higher rate/burst.
    let key = autumn_harvest::throttle::bucket_key(name, "");
    {
        let mut conn = pool.get().await.expect("conn");
        set_bucket_tokens(&mut conn, &key, 0.0).await;
    }

    let (status, body) = post_json(&app, &start_uri, start("job-1")).await;
    assert_eq!(status, StatusCode::CREATED, "override active: {body}");

    let (status, body) = delete_json(&app, &format!("/admin/start-throttle/{name}/override")).await;
    assert_eq!(status, StatusCode::OK, "clear response: {body}");
    assert_eq!(body["override_active"], json!(false));

    {
        let mut conn = pool.get().await.expect("conn");
        set_bucket_tokens(&mut conn, &key, 0.0).await;
    }

    let (status, body) = post_json(&app, &start_uri, start("job-2")).await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "DELETE .../override must revert to baseline immediately, before any TTL elapses: {body}"
    );
    assert_eq!(body["throttled"], json!(true));
}

// ── Validation edge cases (AC coverage, not new mechanism) ──────────────────

#[tokio::test]
async fn override_undeclared_rate_limit_activity_returns_404() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let declared = leaked_name("declared_but_ungated");
    let undeclared = leaked_name("never_registered");
    // `declared` is registered but has NO rate_limit_rps -- no declared
    // limit to override.
    let mut plain = rate_limited_activity_info(declared, 1.0, 1.0);
    plain.rate_limit_rps = None;
    plain.rate_limit_burst = None;
    let app = build_app(&pool, vec![plain], vec![]);

    let (status, _body) = post_json(
        &app,
        &format!("/admin/rate-limits/{declared}/override"),
        json!({ "refill_rate": 5.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "declared but no rate limit");

    let (status, _body) = post_json(
        &app,
        &format!("/admin/rate-limits/{undeclared}/override"),
        json!({ "refill_rate": 5.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "never registered");
}

#[tokio::test]
async fn override_dynamic_per_key_rate_limit_returns_409() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("send_email");
    let mut dynamic = rate_limited_activity_info(name, 5.0, 5.0);
    dynamic.rate_limit_key_expr = Some("input.tenant_id");
    let app = build_app(&pool, vec![dynamic], vec![]);

    let (status, _body) = post_json(
        &app,
        &format!("/admin/rate-limits/{name}/override"),
        json!({ "refill_rate": 5.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn override_invalid_ttl_and_rate_return_400() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("send_email");
    let app = build_app(
        &pool,
        vec![rate_limited_activity_info(name, 1.0, 1.0)],
        vec![],
    );
    let path = format!("/admin/rate-limits/{name}/override");

    let (status, _body) =
        post_json(&app, &path, json!({ "refill_rate": 5.0, "ttl_secs": 0 })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "zero TTL");

    let (status, _body) = post_json(
        &app,
        &path,
        json!({ "refill_rate": 5.0, "ttl_secs": 999_999_999 }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "TTL above server cap");

    let (status, _body) =
        post_json(&app, &path, json!({ "refill_rate": -1.0, "ttl_secs": 60 })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "non-positive refill_rate");

    let (status, _body) = post_json(&app, &path, json!({ "ttl_secs": 60 })).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "neither refill_rate nor burst set"
    );
}

// ── Throttle-side validation edge cases (mirrors the rate-limit side) ──────

#[tokio::test]
async fn override_undeclared_throttle_workflow_returns_404() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let declared = leaked_name("declared_but_unthrottled");
    let undeclared = leaked_name("never_registered_wf");
    // `declared` is registered but has NO throttle policy -- no declared
    // throttle to override.
    let mut plain = static_throttled_info(declared, "5/m", 5.0);
    plain.throttle = None;
    let app = build_app(&pool, vec![], vec![plain]);

    let (status, _body) = post_json(
        &app,
        &format!("/admin/start-throttle/{declared}/override"),
        json!({ "refill_per_sec": 5.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "declared but no throttle");

    let (status, _body) = post_json(
        &app,
        &format!("/admin/start-throttle/{undeclared}/override"),
        json!({ "refill_per_sec": 5.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "never registered");
}

#[tokio::test]
async fn override_dynamic_per_key_throttle_returns_409() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("onboard_user");
    let dynamic = WorkflowInfo {
        throttle: Some(
            ThrottlePolicy::from_rate_str("5/m", Some(5.0), Some("input.tenant_id"), None)
                .expect("valid rate"),
        ),
        ..static_throttled_info(name, "5/m", 5.0)
    };
    let app = build_app(&pool, vec![], vec![dynamic]);

    let (status, _body) = post_json(
        &app,
        &format!("/admin/start-throttle/{name}/override"),
        json!({ "refill_per_sec": 5.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn override_throttle_invalid_ttl_and_rate_return_400() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("onboard_user");
    let app = build_app(&pool, vec![], vec![static_throttled_info(name, "5/m", 5.0)]);
    let path = format!("/admin/start-throttle/{name}/override");

    let (status, _body) =
        post_json(&app, &path, json!({ "refill_per_sec": 5.0, "ttl_secs": 0 })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "zero TTL");

    let (status, _body) = post_json(
        &app,
        &path,
        json!({ "refill_per_sec": 5.0, "ttl_secs": 999_999_999 }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "TTL above server cap");

    let (status, _body) = post_json(
        &app,
        &path,
        json!({ "refill_per_sec": -1.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "non-positive refill_per_sec"
    );

    let (status, _body) = post_json(&app, &path, json!({ "ttl_secs": 60 })).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "neither refill_per_sec nor burst set"
    );
}

// ── burst boundary: must be >= 1.0 (both routes) ────────────────────────────

#[tokio::test]
async fn override_burst_boundary_rejects_below_one_accepts_at_one() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let rl_name = leaked_name("send_email");
    let wf_name = leaked_name("onboard_user");
    let app = build_app(
        &pool,
        vec![rate_limited_activity_info(rl_name, 1.0, 1.0)],
        vec![static_throttled_info(wf_name, "5/m", 5.0)],
    );

    // Just under the boundary -- rejected on both routes.
    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{rl_name}/override"),
        json!({ "burst": 0.999, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "rate-limit burst<1: {body}"
    );

    let (status, body) = post_json(
        &app,
        &format!("/admin/start-throttle/{wf_name}/override"),
        json!({ "burst": 0.999, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "throttle burst<1: {body}");

    // Exactly at the boundary -- accepted (inclusive) on both routes.
    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{rl_name}/override"),
        json!({ "burst": 1.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "rate-limit burst==1: {body}");
    assert_eq!(body["override_burst"], json!(1.0));

    let (status, body) = post_json(
        &app,
        &format!("/admin/start-throttle/{wf_name}/override"),
        json!({ "burst": 1.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "throttle burst==1: {body}");
    assert_eq!(body["override_burst"], json!(1.0));
}

// ── expires_at: reflects the TTL, clears to null on DELETE ─────────────────

#[tokio::test]
async fn override_expires_at_reflects_ttl_and_reverts_to_null_on_delete() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("send_email");
    let app = build_app(
        &pool,
        vec![rate_limited_activity_info(name, 1.0, 1.0)],
        vec![],
    );

    let before = jiff::Timestamp::now();
    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{name}/override"),
        json!({ "refill_rate": 5.0, "ttl_secs": 100 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "set: {body}");
    let expires_at: jiff::Timestamp = body["expires_at"]
        .as_str()
        .and_then(|s| s.parse::<jiff::Timestamp>().ok())
        .expect("expires_at must be a present, parseable RFC3339 timestamp");
    let delta = (expires_at - before).as_secs();
    assert!(
        (95..=105).contains(&delta),
        "expires_at should land ~100s after the SET call (was {delta}s), body={body}"
    );

    // The read surface (GET /admin/rate-limits) reports the same expires_at
    // as the SET response, compared as parsed instants, not raw strings. The
    // SET response reports the Rust-side `jiff::Timestamp::now()` read
    // (nanosecond precision). The list read reflects what Postgres persisted
    // (TIMESTAMPTZ, microsecond precision). So the strings differ in their
    // sub-microsecond digits for the same instant.
    let (status, list) = get_json(&app, "/admin/rate-limits").await;
    assert_eq!(status, StatusCode::OK);
    let entry = list
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["key"] == json!(name))
        .unwrap_or_else(|| panic!("{name} bucket listed"));
    assert_close_instant(
        entry["override_expires_at"].as_str(),
        body["expires_at"].as_str(),
        "the list read must agree with the SET response's expires_at",
    );

    // DELETE clears it back to null -- never a stale/lingering timestamp.
    let (status, body) = delete_json(&app, &format!("/admin/rate-limits/{name}/override")).await;
    assert_eq!(status, StatusCode::OK, "clear: {body}");
    assert_eq!(
        body["expires_at"],
        json!(null),
        "a cleared override must report expires_at: null, not a stale timestamp"
    );
}

// ── GET /admin/start-throttle/{workflow_name}/override — read-only lookup ──
//
// The read-only companion route closes a visibility gap. The backlog-driven
// `GET /admin/start-throttle` list shows a workflow only while it has pending
// deferred starts. An override on a quiet workflow, or one set before any
// admission pressure, would be invisible. These tests prove the route reports
// live override state from the bucket that `throttle::reserve_or_defer`
// reads, independent of the backlog.

#[tokio::test]
async fn get_start_throttle_override_reflects_live_state_across_set_and_delete() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("onboard_user");
    let app = build_app(&pool, vec![], vec![static_throttled_info(name, "5/m", 5.0)]);
    let uri = format!("/admin/start-throttle/{name}/override");

    // Before any admission pressure and before any override: the bucket row
    // does not exist yet. The route must still answer with the declared
    // baseline rather than 404 -- "no override configured" is a valid answer.
    let (status, body) = get_json(&app, &uri).await;
    assert_eq!(status, StatusCode::OK, "no bucket row yet: {body}");
    assert_eq!(body["override_active"], json!(false));
    assert_eq!(body["effective_refill_rate"], json!(5.0 / 60.0));
    assert_eq!(body["effective_burst"], json!(5.0));
    assert_eq!(body["expires_at"], json!(null));

    // Set an override -- GET reflects it immediately, with zero pending
    // deferred-start backlog anywhere in this test.
    let (status, set_body) = post_json(
        &app,
        &uri,
        json!({ "refill_per_sec": 1000.0, "burst": 1000.0, "ttl_secs": 300 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "set: {set_body}");

    let (status, body) = get_json(&app, &uri).await;
    assert_eq!(status, StatusCode::OK, "after set: {body}");
    assert_eq!(body["override_active"], json!(true));
    assert_eq!(body["effective_refill_rate"], json!(1000.0));
    assert_eq!(body["effective_burst"], json!(1000.0));
    // Same Rust-vs-Postgres sub-microsecond precision note as above -- the
    // GET read reflects the DB-persisted (microsecond-truncated) value,
    // the SET response reports the pre-write (nanosecond-precision) read.
    assert_close_instant(
        body["expires_at"].as_str(),
        set_body["expires_at"].as_str(),
        "GET must agree with the SET response's expires_at",
    );

    // Clear it -- GET reverts to the declared baseline immediately.
    let (status, _body) = delete_json(&app, &uri).await;
    assert_eq!(status, StatusCode::OK);

    let (status, body) = get_json(&app, &uri).await;
    assert_eq!(status, StatusCode::OK, "after clear: {body}");
    assert_eq!(body["override_active"], json!(false));
    assert_eq!(body["effective_refill_rate"], json!(5.0 / 60.0));
    assert_eq!(body["effective_burst"], json!(5.0));
    assert_eq!(body["expires_at"], json!(null));
}

#[tokio::test]
async fn get_start_throttle_override_undeclared_and_dynamic_key_errors() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let declared = leaked_name("declared_but_unthrottled");
    let undeclared = leaked_name("never_registered_wf");
    let dynamic_name = leaked_name("onboard_user");

    let mut plain = static_throttled_info(declared, "5/m", 5.0);
    plain.throttle = None;
    let dynamic = WorkflowInfo {
        throttle: Some(
            ThrottlePolicy::from_rate_str("5/m", Some(5.0), Some("input.tenant_id"), None)
                .expect("valid rate"),
        ),
        ..static_throttled_info(dynamic_name, "5/m", 5.0)
    };
    let app = build_app(&pool, vec![], vec![plain, dynamic]);

    let (status, _body) =
        get_json(&app, &format!("/admin/start-throttle/{declared}/override")).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "declared but no throttle");

    let (status, _body) = get_json(
        &app,
        &format!("/admin/start-throttle/{undeclared}/override"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "never registered");

    let (status, _body) = get_json(
        &app,
        &format!("/admin/start-throttle/{dynamic_name}/override"),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "dynamic per-key throttle");
}

// ── Audit trail: every SET/CLEAR writes a readable audit record ────────────
//
// AC4 requires "every set/clear writes an audit record". The prior tests
// proved only the mechanism, because the handler always calls
// `audit::insert_audit` before it returns. These tests read the record BACK
// through the real `GET /admin/audit` route after an HTTP SET/CLEAR call. So
// the row is shown to be queryable by an operator.

#[tokio::test]
async fn rate_limit_override_set_and_clear_record_audit_rows() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("send_email");
    let app = build_app(
        &pool,
        vec![rate_limited_activity_info(name, 1.0, 1.0)],
        vec![],
    );

    post_json(
        &app,
        &format!("/admin/rate-limits/{name}/override"),
        json!({ "refill_rate": 5.0, "ttl_secs": 60 }),
    )
    .await;
    delete_json(&app, &format!("/admin/rate-limits/{name}/override")).await;

    let (status, body) = get_json(
        &app,
        "/admin/audit?operation=rate_limit.pacing_override.set",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let records = body.as_array().expect("audit response is a raw array");
    let set_record = records
        .iter()
        .find(|r| r["target_id"] == json!(name))
        .unwrap_or_else(|| panic!("expected a SET audit record for {name}, got {records:?}"));
    assert_eq!(set_record["status"], json!("succeeded"));
    assert_eq!(
        set_record["route_or_command"],
        json!("POST /admin/rate-limits/{activity_name}/override")
    );
    // Issue #1229's new audit-on-rejection machinery must never double-fire
    // on a SUCCESSFUL request. `.find` above passes even on a duplicate row.
    assert_eq!(
        records
            .iter()
            .filter(|r| r["target_id"] == json!(name))
            .count(),
        1,
        "a successful SET must record exactly one audit row: {records:?}"
    );

    let (status, body) = get_json(
        &app,
        "/admin/audit?operation=rate_limit.pacing_override.clear",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let records = body.as_array().expect("audit response is a raw array");
    let clear_record = records
        .iter()
        .find(|r| r["target_id"] == json!(name))
        .unwrap_or_else(|| panic!("expected a CLEAR audit record for {name}, got {records:?}"));
    assert_eq!(clear_record["status"], json!("succeeded"));
    assert_eq!(
        clear_record["route_or_command"],
        json!("DELETE /admin/rate-limits/{activity_name}/override")
    );
    assert_eq!(
        records
            .iter()
            .filter(|r| r["target_id"] == json!(name))
            .count(),
        1,
        "a successful CLEAR must record exactly one audit row: {records:?}"
    );
}

#[tokio::test]
async fn throttle_override_set_and_clear_record_audit_rows() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("onboard_user");
    let app = build_app(&pool, vec![], vec![static_throttled_info(name, "5/m", 5.0)]);
    let key = autumn_harvest::throttle::bucket_key(name, "");

    post_json(
        &app,
        &format!("/admin/start-throttle/{name}/override"),
        json!({ "refill_per_sec": 5.0, "ttl_secs": 60 }),
    )
    .await;
    delete_json(&app, &format!("/admin/start-throttle/{name}/override")).await;

    let (status, body) = get_json(
        &app,
        "/admin/audit?operation=start_throttle.pacing_override.set",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let records = body.as_array().expect("audit response is a raw array");
    let set_record = records
        .iter()
        .find(|r| r["target_id"] == json!(key))
        .unwrap_or_else(|| panic!("expected a SET audit record for {key}, got {records:?}"));
    assert_eq!(set_record["status"], json!("succeeded"));
    assert_eq!(
        set_record["route_or_command"],
        json!("POST /admin/start-throttle/{workflow_name}/override")
    );
    // Issue #1229's new audit-on-rejection machinery must never double-fire
    // on a SUCCESSFUL request. `.find` above passes even on a duplicate row.
    assert_eq!(
        records
            .iter()
            .filter(|r| r["target_id"] == json!(key))
            .count(),
        1,
        "a successful SET must record exactly one audit row: {records:?}"
    );

    let (status, body) = get_json(
        &app,
        "/admin/audit?operation=start_throttle.pacing_override.clear",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let records = body.as_array().expect("audit response is a raw array");
    let clear_record = records
        .iter()
        .find(|r| r["target_id"] == json!(key))
        .unwrap_or_else(|| panic!("expected a CLEAR audit record for {key}, got {records:?}"));
    assert_eq!(clear_record["status"], json!("succeeded"));
    assert_eq!(
        clear_record["route_or_command"],
        json!("DELETE /admin/start-throttle/{workflow_name}/override")
    );
    assert_eq!(
        records
            .iter()
            .filter(|r| r["target_id"] == json!(key))
            .count(),
        1,
        "a successful CLEAR must record exactly one audit row: {records:?}"
    );
}

// ── issue #945: persisted baseline and shard outages ───────────────────────
//
// Two independent requirements:
//
// 1. `declared_*`/`effective_*` in every SET/CLEAR/GET response must reflect
//    the bucket's PERSISTED baseline, not the live registry declaration.
//    The separate, PERMANENT `POST /admin/rate-limits/{key}` route (issue
//    #332) can change a bucket's `refill_rate`/`burst` columns independently
//    of the registry. The dispatch/claim path
//    (`effective_refill_rate_expr`/`effective_burst_expr`) reads those
//    columns, not the registry.
// 2. `GET /admin/start-throttle/{workflow_name}/override` must not silently
//    misreport a shard outage as "no override configured". A total outage
//    must fail closed (`503`). A partial outage must surface `207` with the
//    unreachable shard(s) named, never a bare `200`.

#[tokio::test]
async fn rate_limit_override_reports_persisted_baseline_not_registry_after_legacy_permanent_change()
{
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("send_email");
    // Registered/declared baseline: 5.0/5.0. `rate_limit_key: None` on
    // `rate_limited_activity_info` means the bucket key IS `name`.
    let app = build_app(
        &pool,
        vec![rate_limited_activity_info(name, 5.0, 5.0)],
        vec![],
    );

    // Permanently change the persisted baseline via the pre-existing,
    // SEPARATE permanent route — never touches the registry's declared
    // 5.0/5.0.
    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{name}"),
        json!({ "refill_rate": 999.0, "burst": 999.0 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "legacy permanent set: {body}");

    // SET a TTL'd override that sets ONLY refill_rate. `declared_*` in the
    // response must be the PERSISTED 999.0/999.0, never the 5.0/5.0 of the
    // registry. The effective value of the omitted burst falls back to the
    // persisted 999.0, not 5.0.
    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{name}/override"),
        json!({ "refill_rate": 42.0, "ttl_secs": 300 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "set: {body}");
    assert_eq!(
        body["declared_refill_rate"],
        json!(999.0),
        "SET declared_refill_rate must be the persisted baseline: {body}"
    );
    assert_eq!(
        body["declared_burst"],
        json!(999.0),
        "SET declared_burst must be the persisted baseline: {body}"
    );
    assert_eq!(body["override_refill_rate"], json!(42.0));
    assert_eq!(body["override_burst"], json!(null));
    assert_eq!(body["effective_refill_rate"], json!(42.0));
    assert_eq!(
        body["effective_burst"],
        json!(999.0),
        "omitted burst must fall back to the PERSISTED baseline, not the \
         registry's declared 5.0: {body}"
    );

    // CLEAR — the reverted `declared_*`/`effective_*` must still be the
    // persisted 999.0/999.0, never the registry's 5.0/5.0.
    let (status, body) = delete_json(&app, &format!("/admin/rate-limits/{name}/override")).await;
    assert_eq!(status, StatusCode::OK, "clear: {body}");
    assert_eq!(
        body["declared_refill_rate"],
        json!(999.0),
        "CLEAR declared_refill_rate must be the persisted baseline: {body}"
    );
    assert_eq!(
        body["declared_burst"],
        json!(999.0),
        "CLEAR declared_burst must be the persisted baseline: {body}"
    );
    assert_eq!(body["effective_refill_rate"], json!(999.0));
    assert_eq!(body["effective_burst"], json!(999.0));
}

#[tokio::test]
async fn throttle_override_reports_persisted_baseline_not_registry_after_legacy_permanent_change() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("onboard_user");
    let app = build_app(&pool, vec![], vec![static_throttled_info(name, "5/m", 5.0)]);
    let key = autumn_harvest::throttle::bucket_key(name, "");

    // Permanently change the persisted baseline via the SAME shared-table
    // legacy route, addressed by the throttle's own bucket key. It never
    // touches the declared `5/m` (5.0/60.0 refill_rate) / 5.0 burst of the
    // registry.
    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{key}"),
        json!({ "refill_rate": 500.0, "burst": 500.0 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "legacy permanent set: {body}");

    let uri = format!("/admin/start-throttle/{name}/override");
    let (status, body) = post_json(
        &app,
        &uri,
        json!({ "refill_per_sec": 1.0, "ttl_secs": 300 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "set: {body}");
    assert_eq!(
        body["declared_refill_rate"],
        json!(500.0),
        "SET declared_refill_rate must be the persisted baseline: {body}"
    );
    assert_eq!(
        body["declared_burst"],
        json!(500.0),
        "SET declared_burst must be the persisted baseline: {body}"
    );
    assert_eq!(
        body["effective_burst"],
        json!(500.0),
        "omitted burst must fall back to the PERSISTED baseline, not the \
         registry's declared 5.0: {body}"
    );

    let (status, body) = get_json(&app, &uri).await;
    assert_eq!(status, StatusCode::OK, "get: {body}");
    assert_eq!(
        body["declared_refill_rate"],
        json!(500.0),
        "GET declared_refill_rate must be the persisted baseline: {body}"
    );
    assert_eq!(
        body["declared_burst"],
        json!(500.0),
        "GET declared_burst must be the persisted baseline: {body}"
    );

    let (status, body) = delete_json(&app, &uri).await;
    assert_eq!(status, StatusCode::OK, "clear: {body}");
    assert_eq!(
        body["declared_refill_rate"],
        json!(500.0),
        "CLEAR declared_refill_rate must be the persisted baseline: {body}"
    );
    assert_eq!(
        body["declared_burst"],
        json!(500.0),
        "CLEAR declared_burst must be the persisted baseline: {body}"
    );
    assert_eq!(body["effective_refill_rate"], json!(500.0));
    assert_eq!(body["effective_burst"], json!(500.0));
}

#[tokio::test]
async fn get_start_throttle_pacing_override_returns_503_on_total_shard_outage() {
    let name = leaked_name("onboard_user");
    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), dead_pool());
    let sharded_pool = ShardedDbPool::from_map(pools, ShardId::new(0));
    let router = ShardRouter::new(
        vec![ShardId::new(0)],
        vec![ShardId::new(0)],
        ShardId::new(0),
    );

    let app = build_sharded_app(
        HarvestDbPool::sharded(sharded_pool),
        router,
        vec![],
        vec![static_throttled_info(name, "5/m", 5.0)],
    );

    let (status, body) = get_json(&app, &format!("/admin/start-throttle/{name}/override")).await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "a total shard outage must fail closed, not silently report \
         override_active:false: {body}"
    );
    assert!(
        body.get("errors").is_some(),
        "503 body should name the unreachable shard(s): {body}"
    );
}

#[tokio::test]
async fn get_start_throttle_pacing_override_returns_207_on_partial_shard_outage_and_reflects_reachable_shard()
 {
    let (live_url, _container) = setup_one_shard().await;
    let live_pool = build_pool(&live_url);
    let name = leaked_name("onboard_user");
    let key = autumn_harvest::throttle::bucket_key(name, "");

    // Seed an ACTIVE override directly on the live shard, without the SET
    // route. So this test isolates the partial-outage handling of the GET
    // route from the partial-write behaviour of SET, covered separately.
    let expires_at = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(300);
    {
        let mut conn = live_pool.get().await.expect("live conn");
        diesel::sql_query(
            "INSERT INTO harvest_rate_limit_buckets \
             (key, refill_rate, burst, tokens, last_refilled_at, created_at, updated_at, \
              override_refill_rate, override_burst, override_expires_at) \
             VALUES ($1, $2, $2, $2, NOW(), NOW(), NOW(), $3, $3, $4)",
        )
        .bind::<diesel::sql_types::Text, _>(&key)
        .bind::<diesel::sql_types::Double, _>(5.0 / 60.0)
        .bind::<diesel::sql_types::Double, _>(1000.0)
        .bind::<diesel::sql_types::Timestamptz, _>(expires_at.to_diesel())
        .execute(&mut conn)
        .await
        .expect("seed row");
    }

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), live_pool);
    pools.insert(ShardId::new(1), dead_pool());
    let sharded_pool = ShardedDbPool::from_map(pools, ShardId::new(0));
    let router = ShardRouter::new(
        vec![ShardId::new(0), ShardId::new(1)],
        vec![ShardId::new(0), ShardId::new(1)],
        ShardId::new(0),
    );

    let app = build_sharded_app(
        HarvestDbPool::sharded(sharded_pool),
        router,
        vec![],
        vec![static_throttled_info(name, "5/m", 5.0)],
    );

    let (status, body) = get_json(&app, &format!("/admin/start-throttle/{name}/override")).await;
    assert_eq!(
        status,
        StatusCode::MULTI_STATUS,
        "one shard down must not silently report all-healthy: {body}"
    );
    assert!(
        body["shard_errors"]
            .as_array()
            .is_some_and(|e| !e.is_empty()),
        "207 body should name the unreachable shard(s): {body}"
    );
    let overridden = &body["override"];
    assert_eq!(
        overridden["override_active"],
        json!(true),
        "must still reflect the reachable shard's live override: {overridden}"
    );
    assert_eq!(overridden["override_refill_rate"], json!(1000.0));
    assert_eq!(overridden["override_burst"], json!(1000.0));
}

/// Two GENUINELY LIVE, fully reachable shards that DISAGREE on override
/// state (issue #945). Shard 0 carries a live ACTIVE override. Shard 1 has no
/// override at all (a cleared/never-set row).
///
/// This is deliberately NOT an outage scenario. Both shards answer their
/// query, so `shard_errors` must be empty. The pre-fix merge picked one
/// "representative" row across shards by raw `tokens` count alone
/// (`existing.tokens <= b.tokens => existing`). That count has nothing to do
/// with whether an override is active. The test seeds the ACTIVE shard with
/// MORE tokens than the INACTIVE shard. That reproduces the failure: a
/// fully-reachable GET silently returns `200 {"override_active": false}`
/// while a live override still governs dispatch on shard 0.
#[tokio::test]
async fn get_start_throttle_pacing_override_reports_disagreement_across_live_shards() {
    let (url_0, _container_0) = setup_one_shard().await;
    let (url_1, _container_1) = setup_one_shard().await;
    let pool_0 = build_pool(&url_0);
    let pool_1 = build_pool(&url_1);

    let name = leaked_name("onboard_user");
    let key = autumn_harvest::throttle::bucket_key(name, "");

    // Shard 0: a live ACTIVE override, seeded with MORE tokens than shard 1.
    // So the pre-fix "fewest tokens wins" merge picks the WRONG (inactive)
    // shard as the representative.
    let expires_at = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(300);
    {
        let mut conn = pool_0.get().await.expect("shard 0 conn");
        diesel::sql_query(
            "INSERT INTO harvest_rate_limit_buckets \
             (key, refill_rate, burst, tokens, last_refilled_at, created_at, updated_at, \
              override_refill_rate, override_burst, override_expires_at) \
             VALUES ($1, $2, $2, $3, NOW(), NOW(), NOW(), $4, $4, $5)",
        )
        .bind::<diesel::sql_types::Text, _>(&key)
        .bind::<diesel::sql_types::Double, _>(5.0 / 60.0)
        .bind::<diesel::sql_types::Double, _>(900.0)
        .bind::<diesel::sql_types::Double, _>(1000.0)
        .bind::<diesel::sql_types::Timestamptz, _>(expires_at.to_diesel())
        .execute(&mut conn)
        .await
        .expect("seed shard 0 (active)");
    }

    // Shard 1: no override at all (NULL override columns), seeded with
    // FEWER tokens than shard 0.
    {
        let mut conn = pool_1.get().await.expect("shard 1 conn");
        diesel::sql_query(
            "INSERT INTO harvest_rate_limit_buckets \
             (key, refill_rate, burst, tokens, last_refilled_at, created_at, updated_at, \
              override_refill_rate, override_burst, override_expires_at) \
             VALUES ($1, $2, $2, $3, NOW(), NOW(), NOW(), NULL, NULL, NULL)",
        )
        .bind::<diesel::sql_types::Text, _>(&key)
        .bind::<diesel::sql_types::Double, _>(5.0 / 60.0)
        .bind::<diesel::sql_types::Double, _>(5.0)
        .execute(&mut conn)
        .await
        .expect("seed shard 1 (inactive)");
    }

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), pool_0);
    pools.insert(ShardId::new(1), pool_1);
    let sharded_pool = ShardedDbPool::from_map(pools, ShardId::new(0));
    let router = ShardRouter::new(
        vec![ShardId::new(0), ShardId::new(1)],
        vec![ShardId::new(0), ShardId::new(1)],
        ShardId::new(0),
    );

    let app = build_sharded_app(
        HarvestDbPool::sharded(sharded_pool),
        router,
        vec![],
        vec![static_throttled_info(name, "5/m", 5.0)],
    );

    let (status, body) = get_json(&app, &format!("/admin/start-throttle/{name}/override")).await;

    // Both shards answered successfully -- this is a disagreement, not an
    // outage, so `shard_errors` must be empty even though the status is
    // 207.
    assert!(
        body["shard_errors"]
            .as_array()
            .is_some_and(std::vec::Vec::is_empty),
        "both shards are fully reachable -- shard_errors must be empty: {body}"
    );
    assert_eq!(
        status,
        StatusCode::MULTI_STATUS,
        "a genuine cross-shard override disagreement must not be silently \
         flattened into a plain 200: {body}"
    );
    assert_eq!(
        body["shard_disagreement"],
        json!(true),
        "the two shards disagree on override state and must say so: {body}"
    );

    let overridden = &body["override"];
    assert_eq!(
        overridden["override_active"],
        json!(true),
        "the SAFE answer -- a live override on ANY shard must never be \
         silently reported as inactive just because another shard has \
         fewer raw tokens: {overridden}"
    );
    assert_eq!(overridden["override_refill_rate"], json!(1000.0));
    assert_eq!(overridden["override_burst"], json!(1000.0));

    let shards = &body["shards"];
    assert_eq!(
        shards["0"]["override_active"],
        json!(true),
        "per-shard breakdown must show shard 0 as active: {shards}"
    );
    assert_eq!(
        shards["1"]["override_active"],
        json!(false),
        "per-shard breakdown must show shard 1 as inactive: {shards}"
    );
}

// ── Cross-shard disagreement beyond the single-key override read ──────────

/// Issue #945: `GET /admin/rate-limits` (the LIST endpoint) merged every key
/// down to the shard with the fewest raw `tokens`, and converted ONLY that
/// row. Take a fully reachable, genuinely disagreeing fleet: one shard
/// actively overridden, one not. It could report `override_active: false` for
/// a key that is still overridden on another live shard. The single-key
/// `get_start_throttle_pacing_override` read had the same class of bug. This
/// test proves that the fix also covers the plain rate-limit list.
#[tokio::test]
async fn list_rate_limits_reports_disagreement_across_live_shards() {
    let (url_0, _container_0) = setup_one_shard().await;
    let (url_1, _container_1) = setup_one_shard().await;
    let pool_0 = build_pool(&url_0);
    let pool_1 = build_pool(&url_1);

    let name = leaked_name("send_email");

    // Shard 0: a live ACTIVE override, seeded with MORE tokens than shard 1.
    // So the pre-fix "fewest tokens wins" merge picks the WRONG (inactive)
    // shard as the sole representative.
    let expires_at = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(300);
    {
        let mut conn = pool_0.get().await.expect("shard 0 conn");
        diesel::sql_query(
            "INSERT INTO harvest_rate_limit_buckets \
             (key, refill_rate, burst, tokens, last_refilled_at, created_at, updated_at, \
              override_refill_rate, override_burst, override_expires_at) \
             VALUES ($1, $2, $2, $3, NOW(), NOW(), NOW(), $4, $4, $5)",
        )
        .bind::<diesel::sql_types::Text, _>(name)
        .bind::<diesel::sql_types::Double, _>(0.001)
        .bind::<diesel::sql_types::Double, _>(1000.0)
        .bind::<diesel::sql_types::Double, _>(1000.0)
        .bind::<diesel::sql_types::Timestamptz, _>(expires_at.to_diesel())
        .execute(&mut conn)
        .await
        .expect("seed shard 0 (active)");
    }

    // Shard 1: no override at all (NULL override columns), seeded with
    // FEWER tokens than shard 0.
    {
        let mut conn = pool_1.get().await.expect("shard 1 conn");
        diesel::sql_query(
            "INSERT INTO harvest_rate_limit_buckets \
             (key, refill_rate, burst, tokens, last_refilled_at, created_at, updated_at, \
              override_refill_rate, override_burst, override_expires_at) \
             VALUES ($1, $2, $2, $3, NOW(), NOW(), NOW(), NULL, NULL, NULL)",
        )
        .bind::<diesel::sql_types::Text, _>(name)
        .bind::<diesel::sql_types::Double, _>(0.001)
        .bind::<diesel::sql_types::Double, _>(5.0)
        .execute(&mut conn)
        .await
        .expect("seed shard 1 (inactive)");
    }

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), pool_0);
    pools.insert(ShardId::new(1), pool_1);
    let sharded_pool = ShardedDbPool::from_map(pools, ShardId::new(0));
    let router = ShardRouter::new(
        vec![ShardId::new(0), ShardId::new(1)],
        vec![ShardId::new(0), ShardId::new(1)],
        ShardId::new(0),
    );

    let app = build_sharded_app(
        HarvestDbPool::sharded(sharded_pool),
        router,
        vec![rate_limited_activity_info(name, 0.001, 5.0)],
        vec![],
    );

    let (status, list) = get_json(&app, "/admin/rate-limits").await;
    assert_eq!(
        status,
        StatusCode::OK,
        "the list read itself never fails on a genuine disagreement, only surfaces it: {list}"
    );
    let entry = list
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["key"] == json!(name))
        .unwrap_or_else(|| panic!("{name} bucket listed: {list:?}"));

    assert_eq!(
        entry["override_active"],
        json!(true),
        "the SAFE answer -- a live override on ANY shard must never be \
         silently reported as inactive just because another shard has \
         fewer raw tokens (this is the exact pre-fix bug): {entry}"
    );
    assert_eq!(
        entry["shard_disagreement"],
        json!(true),
        "the two shards genuinely disagree on override state and the list \
         entry must say so: {entry}"
    );
}

/// Issue #1222: a shard with NO bucket row for a key is not "no policy" --
/// it is "un-overridden baseline policy, not yet materialized". The next
/// dispatch on that shard lazily creates a baseline-only bucket and enforces
/// a DIFFERENT effective rate than an active override on a sibling shard.
/// `list_rate_limits` must flag that as disagreement, not silently drop the
/// row-less shard from consideration.
#[tokio::test]
async fn list_rate_limits_reports_disagreement_when_a_shard_has_no_row() {
    let (url_0, _container_0) = setup_one_shard().await;
    let (url_1, _container_1) = setup_one_shard().await;
    let pool_0 = build_pool(&url_0);
    let pool_1 = build_pool(&url_1);

    let name = leaked_name("send_email");

    // Shard 0: a live ACTIVE override.
    let expires_at = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(300);
    {
        let mut conn = pool_0.get().await.expect("shard 0 conn");
        diesel::sql_query(
            "INSERT INTO harvest_rate_limit_buckets \
             (key, refill_rate, burst, tokens, last_refilled_at, created_at, updated_at, \
              override_refill_rate, override_burst, override_expires_at) \
             VALUES ($1, $2, $2, $3, NOW(), NOW(), NOW(), $4, $4, $5)",
        )
        .bind::<diesel::sql_types::Text, _>(name)
        .bind::<diesel::sql_types::Double, _>(0.001)
        .bind::<diesel::sql_types::Double, _>(1000.0)
        .bind::<diesel::sql_types::Double, _>(1000.0)
        .bind::<diesel::sql_types::Timestamptz, _>(expires_at.to_diesel())
        .execute(&mut conn)
        .await
        .expect("seed shard 0 (active)");
    }

    // Shard 1: NO row at all for this key -- not an inactive row, an absent
    // one. This is the exact repro shape from issue #1222.

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), pool_0);
    pools.insert(ShardId::new(1), pool_1);
    let sharded_pool = ShardedDbPool::from_map(pools, ShardId::new(0));
    let router = ShardRouter::new(
        vec![ShardId::new(0), ShardId::new(1)],
        vec![ShardId::new(0), ShardId::new(1)],
        ShardId::new(0),
    );

    let app = build_sharded_app(
        HarvestDbPool::sharded(sharded_pool),
        router,
        vec![rate_limited_activity_info(name, 0.001, 5.0)],
        vec![],
    );

    let (status, list) = get_json(&app, "/admin/rate-limits").await;
    assert_eq!(
        status,
        StatusCode::OK,
        "the list read itself never fails on a genuine disagreement, only surfaces it: {list}"
    );
    let entry = list
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["key"] == json!(name))
        .unwrap_or_else(|| panic!("{name} bucket listed: {list:?}"));

    assert_eq!(
        entry["shard_disagreement"],
        json!(true),
        "shard 1 has not materialized a bucket row yet, but its NEXT \
         dispatch will enforce the un-overridden baseline -- a genuinely \
         different effective rate than shard 0's active override. That \
         must count as disagreement even though only one row exists: {entry}"
    );
}

/// Issue #945: the cross-shard disagreement check of the single-key override
/// read compared only the RAW `override_refill_rate`/`override_burst` columns.
/// A partial legacy `POST /admin/rate-limits/{key}` fan-out (issue #332)
/// can leave shards with divergent persisted BASELINES. A later one-field
/// override (only `refill_rate` set, `burst` omitted) then writes
/// byte-IDENTICAL override columns to every shard. So the raw comparison
/// reports "no disagreement", but the *resolved effective* burst differs per
/// shard. Each omitted override field falls back to the diverged baseline
/// burst of its own shard.
#[tokio::test]
async fn get_start_throttle_pacing_override_detects_diverged_baseline_disagreement() {
    let (url_0, _container_0) = setup_one_shard().await;
    let (url_1, _container_1) = setup_one_shard().await;
    let pool_0 = build_pool(&url_0);
    let pool_1 = build_pool(&url_1);

    let name = leaked_name("onboard_user");
    let key = autumn_harvest::throttle::bucket_key(name, "");

    // Shard 0: baseline burst = 20.0, as after a fully successful legacy SET.
    // override_refill_rate = 5.0, and override_burst = NULL falls back to the
    // shard baseline of 20.0.
    let expires_at = jiff::Timestamp::now() + jiff::SignedDuration::from_secs(300);
    {
        let mut conn = pool_0.get().await.expect("shard 0 conn");
        diesel::sql_query(
            "INSERT INTO harvest_rate_limit_buckets \
             (key, refill_rate, burst, tokens, last_refilled_at, created_at, updated_at, \
              override_refill_rate, override_burst, override_expires_at) \
             VALUES ($1, $2, $3, $3, NOW(), NOW(), NOW(), $4, NULL, $5)",
        )
        .bind::<diesel::sql_types::Text, _>(&key)
        .bind::<diesel::sql_types::Double, _>(50.0)
        .bind::<diesel::sql_types::Double, _>(20.0)
        .bind::<diesel::sql_types::Double, _>(5.0)
        .bind::<diesel::sql_types::Timestamptz, _>(expires_at.to_diesel())
        .execute(&mut conn)
        .await
        .expect("seed shard 0");
    }

    // Shard 1: DIVERGED baseline burst = 30.0. A partial legacy
    // `POST /admin/rate-limits/{key}` may have reached only shard 0, or a
    // later fan-out changed shard 1 alone. The SAME override_refill_rate =
    // 5.0, and override_burst = NULL falls back to THIS shard's baseline of
    // 30.0. The raw override columns are byte-identical to shard 0's.
    {
        let mut conn = pool_1.get().await.expect("shard 1 conn");
        diesel::sql_query(
            "INSERT INTO harvest_rate_limit_buckets \
             (key, refill_rate, burst, tokens, last_refilled_at, created_at, updated_at, \
              override_refill_rate, override_burst, override_expires_at) \
             VALUES ($1, $2, $3, $3, NOW(), NOW(), NOW(), $4, NULL, $5)",
        )
        .bind::<diesel::sql_types::Text, _>(&key)
        .bind::<diesel::sql_types::Double, _>(100.0)
        .bind::<diesel::sql_types::Double, _>(30.0)
        .bind::<diesel::sql_types::Double, _>(5.0)
        .bind::<diesel::sql_types::Timestamptz, _>(expires_at.to_diesel())
        .execute(&mut conn)
        .await
        .expect("seed shard 1");
    }

    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), pool_0);
    pools.insert(ShardId::new(1), pool_1);
    let sharded_pool = ShardedDbPool::from_map(pools, ShardId::new(0));
    let router = ShardRouter::new(
        vec![ShardId::new(0), ShardId::new(1)],
        vec![ShardId::new(0), ShardId::new(1)],
        ShardId::new(0),
    );

    let app = build_sharded_app(
        HarvestDbPool::sharded(sharded_pool),
        router,
        vec![],
        vec![static_throttled_info(name, "5/m", 5.0)],
    );

    let (status, body) = get_json(&app, &format!("/admin/start-throttle/{name}/override")).await;

    assert!(
        body["shard_errors"]
            .as_array()
            .is_some_and(std::vec::Vec::is_empty),
        "both shards are fully reachable: {body}"
    );
    assert_eq!(
        status,
        StatusCode::MULTI_STATUS,
        "byte-identical override columns must not mask a genuine \
         effective-value disagreement caused by diverged persisted \
         baselines: {body}"
    );
    assert_eq!(
        body["shard_disagreement"],
        json!(true),
        "resolved effective burst differs (20.0 vs 30.0) even though the \
         raw override_refill_rate/override_burst columns are identical on \
         both shards: {body}"
    );

    let shards = &body["shards"];
    assert_eq!(
        shards["0"]["effective_burst"],
        json!(20.0),
        "shard 0's omitted override_burst falls back to ITS OWN baseline: {shards}"
    );
    assert_eq!(
        shards["1"]["effective_burst"],
        json!(30.0),
        "shard 1's omitted override_burst falls back to ITS OWN (diverged) baseline: {shards}"
    );
}

// ── issue #1229: fan-out completeness on the four mutation handlers ────────
//
// `get_start_throttle_pacing_override`'s partial-outage handling already
// fans out over every shard the ROUTER knows about. See
// `shard_fanout::expected_shards`'s own doc comment. It does not merely use
// every shard this process holds a live pool for. The four MUTATION
// handlers (SET/CLEAR, rate-limit and start-throttle) instead looped over
// `pool.iter_shards()` directly. A shard the router advertises mid a
// shard-add rollout can lack a pool on this process. That shard was dropped
// from the fan-out silently. It was not attempted, not counted in
// `shard_errors`, and the handler still returned a bare `200`.
//
// Each test below installs a pool for shard 0 only. Its router also
// advertises shard 1 as readable -- the exact mid-rollout state
// `expected_shards` exists to catch. Each test asserts the response
// degrades to `207` naming shard 1, instead of a silent `200`.

fn router_knows_shard_1_but_has_no_pool_for_it(live_pool: DbPool) -> HarvestDbPool {
    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), live_pool);
    HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0)))
}

fn router_readable_on_shards_0_and_1() -> ShardRouter {
    ShardRouter::new(
        vec![ShardId::new(0), ShardId::new(1)],
        vec![ShardId::new(0), ShardId::new(1)],
        ShardId::new(0),
    )
}

#[tokio::test]
async fn set_rate_limit_pacing_override_reports_router_known_shard_with_no_pool() {
    let (live_url, _container) = setup_one_shard().await;
    let live_pool = build_pool(&live_url);
    let name = leaked_name("send_email");

    let app = build_sharded_app(
        router_knows_shard_1_but_has_no_pool_for_it(live_pool),
        router_readable_on_shards_0_and_1(),
        vec![rate_limited_activity_info(name, 5.0, 5.0)],
        vec![],
    );

    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{name}/override"),
        json!({ "refill_rate": 42.0, "ttl_secs": 300 }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::MULTI_STATUS,
        "a router-known shard with no pool must not be silently omitted \
         from the fan-out -- shard 0's write succeeding must not paper over \
         shard 1 never having been attempted: {body}"
    );
    assert!(
        body["shard_errors"].as_array().is_some_and(|errs| errs
            .iter()
            .any(|e| e.as_str().is_some_and(|s| s.contains("shard 1")))),
        "shard 1 must be named as unreachable, not silently dropped: {body}"
    );
}

#[tokio::test]
async fn clear_rate_limit_pacing_override_reports_router_known_shard_with_no_pool() {
    let (live_url, _container) = setup_one_shard().await;
    let live_pool = build_pool(&live_url);
    let name = leaked_name("send_email");

    let app = build_sharded_app(
        router_knows_shard_1_but_has_no_pool_for_it(live_pool),
        router_readable_on_shards_0_and_1(),
        vec![rate_limited_activity_info(name, 5.0, 5.0)],
        vec![],
    );

    let (status, body) = delete_json(&app, &format!("/admin/rate-limits/{name}/override")).await;

    assert_eq!(
        status,
        StatusCode::MULTI_STATUS,
        "a router-known shard with no pool must not be silently omitted \
         from the fan-out: {body}"
    );
    assert!(
        body["shard_errors"].as_array().is_some_and(|errs| errs
            .iter()
            .any(|e| e.as_str().is_some_and(|s| s.contains("shard 1")))),
        "shard 1 must be named as unreachable, not silently dropped: {body}"
    );
}

#[tokio::test]
async fn set_start_throttle_pacing_override_reports_router_known_shard_with_no_pool() {
    let (live_url, _container) = setup_one_shard().await;
    let live_pool = build_pool(&live_url);
    let name = leaked_name("onboard_user");

    let app = build_sharded_app(
        router_knows_shard_1_but_has_no_pool_for_it(live_pool),
        router_readable_on_shards_0_and_1(),
        vec![],
        vec![static_throttled_info(name, "5/m", 5.0)],
    );

    let (status, body) = post_json(
        &app,
        &format!("/admin/start-throttle/{name}/override"),
        json!({ "refill_per_sec": 1.0, "ttl_secs": 300 }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::MULTI_STATUS,
        "a router-known shard with no pool must not be silently omitted \
         from the fan-out: {body}"
    );
    assert!(
        body["shard_errors"].as_array().is_some_and(|errs| errs
            .iter()
            .any(|e| e.as_str().is_some_and(|s| s.contains("shard 1")))),
        "shard 1 must be named as unreachable, not silently dropped: {body}"
    );
}

#[tokio::test]
async fn clear_start_throttle_pacing_override_reports_router_known_shard_with_no_pool() {
    let (live_url, _container) = setup_one_shard().await;
    let live_pool = build_pool(&live_url);
    let name = leaked_name("onboard_user");

    let app = build_sharded_app(
        router_knows_shard_1_but_has_no_pool_for_it(live_pool),
        router_readable_on_shards_0_and_1(),
        vec![],
        vec![static_throttled_info(name, "5/m", 5.0)],
    );

    let (status, body) = delete_json(&app, &format!("/admin/start-throttle/{name}/override")).await;

    assert_eq!(
        status,
        StatusCode::MULTI_STATUS,
        "a router-known shard with no pool must not be silently omitted \
         from the fan-out: {body}"
    );
    assert!(
        body["shard_errors"].as_array().is_some_and(|errs| errs
            .iter()
            .any(|e| e.as_str().is_some_and(|s| s.contains("shard 1")))),
        "shard 1 must be named as unreachable, not silently dropped: {body}"
    );
}

// A total outage (every expected shard unreachable) must still fail closed
// with a `503` naming the unreachable shard(s). That matches its behavior
// before the fan-out fix.
//
// These tests must NOT use an unreachable pool (a dead port) for the
// outage. `HarvestDbPool::default_pool()` is the pool the audit write below
// the shard loop uses. It resolves through the same `ShardedDbPool` the
// fan-out reads via `pools_by_shard`/`expected_shards` (`state.rs`). A
// single-shard fixture has only one pool. An unreachable pool kills the
// audit connection too. The handler then 503s on "audit DB connection
// unavailable". It never reaches the `{"errors": shard_errors}` branch that
// the fix of issue #1229 touches. An earlier version of these tests used
// `dead_pool()` and asserted only `body.get("errors").is_some()`. That
// wrong-branch response also satisfies this assertion. Its problem-details
// envelope carries an unrelated, always-present, empty `errors` field.
//
// Instead the fixture stays on ONE live, reachable connection, so the audit
// write still succeeds. It drops `harvest_rate_limit_buckets`, the table
// both the rate-limit and start-throttle bucket queries share (keyed by
// `throttle::bucket_key`). So only the shard WRITE query fails. That
// reaches the exact branch under test.

async fn single_shard_with_bucket_table_dropped()
-> (HarvestDbPool, ShardRouter, Option<ContainerAsync<Postgres>>) {
    let (url, container) = setup_one_shard().await;
    let pool = build_pool(&url);
    {
        let mut conn = pool.get().await.expect("pooled conn");
        diesel::sql_query("DROP TABLE harvest_rate_limit_buckets")
            .execute(&mut conn)
            .await
            .expect("drop the bucket table to fail the shard write, not the connection");
    }
    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), pool);
    let sharded_pool = ShardedDbPool::from_map(pools, ShardId::new(0));
    let router = ShardRouter::new(
        vec![ShardId::new(0)],
        vec![ShardId::new(0)],
        ShardId::new(0),
    );
    (HarvestDbPool::sharded(sharded_pool), router, container)
}

#[tokio::test]
async fn set_rate_limit_pacing_override_returns_503_on_total_shard_outage() {
    let name = leaked_name("send_email");
    let (pool, router, _container) = single_shard_with_bucket_table_dropped().await;
    let app = build_sharded_app(
        pool,
        router,
        vec![rate_limited_activity_info(name, 5.0, 5.0)],
        vec![],
    );

    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{name}/override"),
        json!({ "refill_rate": 42.0, "ttl_secs": 300 }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "a total shard outage must fail closed, not report a false success: {body}"
    );
    assert!(
        body["errors"]
            .as_array()
            .is_some_and(|errs| !errs.is_empty()),
        "503 body should name the unreachable shard(s): {body}"
    );
}

#[tokio::test]
async fn clear_rate_limit_pacing_override_returns_503_on_total_shard_outage() {
    let name = leaked_name("send_email");
    let (pool, router, _container) = single_shard_with_bucket_table_dropped().await;
    let app = build_sharded_app(
        pool,
        router,
        vec![rate_limited_activity_info(name, 5.0, 5.0)],
        vec![],
    );

    let (status, body) = delete_json(&app, &format!("/admin/rate-limits/{name}/override")).await;

    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "a total shard outage must fail closed, not report a false success: {body}"
    );
    assert!(
        body["errors"]
            .as_array()
            .is_some_and(|errs| !errs.is_empty()),
        "503 body should name the unreachable shard(s): {body}"
    );
}

#[tokio::test]
async fn set_start_throttle_pacing_override_returns_503_on_total_shard_outage() {
    let name = leaked_name("onboard_user");
    let (pool, router, _container) = single_shard_with_bucket_table_dropped().await;
    let app = build_sharded_app(
        pool,
        router,
        vec![],
        vec![static_throttled_info(name, "5/m", 5.0)],
    );

    let (status, body) = post_json(
        &app,
        &format!("/admin/start-throttle/{name}/override"),
        json!({ "refill_per_sec": 1.0, "ttl_secs": 300 }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "a total shard outage must fail closed, not report a false success: {body}"
    );
    assert!(
        body["errors"]
            .as_array()
            .is_some_and(|errs| !errs.is_empty()),
        "503 body should name the unreachable shard(s): {body}"
    );
}

#[tokio::test]
async fn clear_start_throttle_pacing_override_returns_503_on_total_shard_outage() {
    let name = leaked_name("onboard_user");
    let (pool, router, _container) = single_shard_with_bucket_table_dropped().await;
    let app = build_sharded_app(
        pool,
        router,
        vec![],
        vec![static_throttled_info(name, "5/m", 5.0)],
    );

    let (status, body) = delete_json(&app, &format!("/admin/start-throttle/{name}/override")).await;

    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "a total shard outage must fail closed, not report a false success: {body}"
    );
    assert!(
        body["errors"]
            .as_array()
            .is_some_and(|errs| !errs.is_empty()),
        "503 body should name the unreachable shard(s): {body}"
    );
}

// ── issue #1229: unknown JSON fields must be rejected, not silently dropped ─
//
// Neither request struct was annotated `#[serde(deny_unknown_fields)]`. A
// typo'd field (e.g. `brust` instead of `burst`) parsed successfully with
// the typo'd value silently discarded. The routes' own documented semantics
// replace the whole override, never merge it. So the field the caller MEANT
// to set then reverts to the declared baseline instead. An operator
// responding to an incident could believe, per the `200`, that a
// burst-focused mitigation took effect when it silently did not.

#[tokio::test]
async fn set_rate_limit_pacing_override_rejects_unknown_field() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("send_email");
    let app = build_app(
        &pool,
        vec![rate_limited_activity_info(name, 5.0, 5.0)],
        vec![],
    );

    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{name}/override"),
        json!({ "refill_rate": 50.0, "brust": 100.0, "ttl_secs": 300 }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "an unrecognized field must 400, not silently drop the typo'd value: {body}"
    );
}

#[tokio::test]
async fn set_start_throttle_pacing_override_rejects_unknown_field() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let name = leaked_name("onboard_user");
    let app = build_app(&pool, vec![], vec![static_throttled_info(name, "5/m", 5.0)]);

    let (status, body) = post_json(
        &app,
        &format!("/admin/start-throttle/{name}/override"),
        json!({ "refill_per_sec": 1.0, "brust": 100.0, "ttl_secs": 300 }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "an unrecognized field must 400, not silently drop the typo'd value: {body}"
    );
}

// ── issue #1229: semantic validation failures must be audited ──────────────
//
// `audit_context` was only called AFTER every early-return validation check
// in the SET handlers. The CLEAR handlers only called it after their own
// registry-lookup checks. So a rejected administrative attempt left zero
// trace in the audit log. That covers an invalid rate/burst, an empty
// override, an invalid TTL, an unknown JSON field, an undeclared
// activity/workflow, and a dynamic-key policy. Each test below drives every
// rejection branch through the real HTTP route. It then reads
// `GET /admin/audit` back to prove a `"failed"` row exists for each one.

#[tokio::test]
async fn set_rate_limit_pacing_override_audits_every_rejection_branch() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let declared_name = leaked_name("send_email");
    let dynamic_name = leaked_name("dynamic_email");
    let undeclared_name = leaked_name("never_registered_activity");
    let no_limit_name = leaked_name("no_limit_activity");

    let mut dynamic_activity = rate_limited_activity_info(dynamic_name, 5.0, 5.0);
    dynamic_activity.rate_limit_key_expr = Some("input.tenant_id");
    let mut no_limit_activity = rate_limited_activity_info(no_limit_name, 5.0, 5.0);
    no_limit_activity.rate_limit_rps = None;
    no_limit_activity.rate_limit_burst = None;

    let app = build_app(
        &pool,
        vec![
            rate_limited_activity_info(declared_name, 5.0, 5.0),
            dynamic_activity,
            no_limit_activity,
        ],
        vec![],
    );
    let path = format!("/admin/rate-limits/{declared_name}/override");

    let (status, body) =
        post_json(&app, &path, json!({ "refill_rate": -1.0, "ttl_secs": 60 })).await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "invalid refill_rate: {body}"
    );

    let (status, body) = post_json(&app, &path, json!({ "burst": 0.5, "ttl_secs": 60 })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "invalid burst: {body}");

    let (status, body) = post_json(&app, &path, json!({ "ttl_secs": 60 })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "empty override: {body}");

    let (status, body) = post_json(&app, &path, json!({ "refill_rate": 5.0, "ttl_secs": 0 })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "invalid ttl_secs: {body}");

    let (status, body) = post_json(
        &app,
        &path,
        json!({ "refill_rate": 5.0, "ttl_secs": 999_999_999 }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "ttl_secs above cap: {body}"
    );

    let (status, body) = post_json(
        &app,
        &path,
        json!({ "refill_rate": 5.0, "brust": 1.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "unknown field: {body}");

    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{undeclared_name}/override"),
        json!({ "refill_rate": 5.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "undeclared activity: {body}");

    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{no_limit_name}/override"),
        json!({ "refill_rate": 5.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "no declared rate limit: {body}"
    );

    let (status, body) = post_json(
        &app,
        &format!("/admin/rate-limits/{dynamic_name}/override"),
        json!({ "refill_rate": 5.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "dynamic per-key: {body}");

    let (status, body) = get_json(
        &app,
        "/admin/audit?operation=rate_limit.pacing_override.set",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let records = body.as_array().expect("audit response is a raw array");

    let declared_failures: Vec<&str> = records
        .iter()
        .filter(|r| r["target_id"] == json!(declared_name) && r["status"] == json!("failed"))
        .filter_map(|r| r["error_summary"].as_str())
        .collect();
    for expected_substring in [
        "refill_rate must be a finite number",
        "burst must be a finite number",
        "must override at least one of",
        "ttl_secs must be greater than zero",
        "ttl_secs must not exceed the server cap",
    ] {
        assert!(
            declared_failures
                .iter()
                .any(|s| s.contains(expected_substring)),
            "expected a failed audit row whose error_summary contains \
             {expected_substring:?}, got: {declared_failures:?}"
        );
    }
    // axum's `JsonRejection` catches this before the handler parses the
    // body. The audit row is still keyed by the path's `activity_name`,
    // same as every other pre-parse rejection.
    assert!(
        records
            .iter()
            .any(|r| r["target_id"] == json!(declared_name)
                && r["status"] == json!("failed")
                && r["error_summary"]
                    .as_str()
                    .is_some_and(|s| s.contains("brust") || s.to_lowercase().contains("unknown"))),
        "the unknown-field rejection must also be audited: {records:?}"
    );

    for (name, expected_substring) in [
        (undeclared_name, "is not registered"),
        (no_limit_name, "has no declared rate limit"),
        (dynamic_name, "dynamic per-key rate limit"),
    ] {
        assert!(
            records.iter().any(|r| r["target_id"] == json!(name)
                && r["status"] == json!("failed")
                && r["error_summary"]
                    .as_str()
                    .is_some_and(|s| s.contains(expected_substring))),
            "expected a failed audit row for {name} containing {expected_substring:?}: {records:?}"
        );
    }
}

#[tokio::test]
async fn clear_rate_limit_pacing_override_audits_every_rejection_branch() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let dynamic_name = leaked_name("dynamic_email");
    let undeclared_name = leaked_name("never_registered_activity");
    let no_limit_name = leaked_name("no_limit_activity");

    let mut dynamic_activity = rate_limited_activity_info(dynamic_name, 5.0, 5.0);
    dynamic_activity.rate_limit_key_expr = Some("input.tenant_id");
    let mut no_limit_activity = rate_limited_activity_info(no_limit_name, 5.0, 5.0);
    no_limit_activity.rate_limit_rps = None;
    no_limit_activity.rate_limit_burst = None;

    let app = build_app(&pool, vec![dynamic_activity, no_limit_activity], vec![]);

    let (status, body) = delete_json(
        &app,
        &format!("/admin/rate-limits/{undeclared_name}/override"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "undeclared activity: {body}");

    let (status, body) = delete_json(
        &app,
        &format!("/admin/rate-limits/{no_limit_name}/override"),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "no declared rate limit: {body}"
    );

    let (status, body) =
        delete_json(&app, &format!("/admin/rate-limits/{dynamic_name}/override")).await;
    assert_eq!(status, StatusCode::CONFLICT, "dynamic per-key: {body}");

    let (status, body) = get_json(
        &app,
        "/admin/audit?operation=rate_limit.pacing_override.clear",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let records = body.as_array().expect("audit response is a raw array");

    for (name, expected_substring) in [
        (undeclared_name, "is not registered"),
        (no_limit_name, "has no declared rate limit"),
        (dynamic_name, "dynamic per-key rate limit"),
    ] {
        assert!(
            records.iter().any(|r| r["target_id"] == json!(name)
                && r["status"] == json!("failed")
                && r["error_summary"]
                    .as_str()
                    .is_some_and(|s| s.contains(expected_substring))),
            "expected a failed audit row for {name} containing {expected_substring:?}: {records:?}"
        );
    }
}

#[tokio::test]
async fn set_start_throttle_pacing_override_audits_every_rejection_branch() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let declared_name = leaked_name("onboard_user");
    let dynamic_name = leaked_name("dynamic_onboard_user");
    let undeclared_name = leaked_name("never_registered_wf");
    let no_throttle_name = leaked_name("no_throttle_wf");

    let dynamic_wf = WorkflowInfo {
        throttle: Some(
            ThrottlePolicy::from_rate_str("5/m", Some(5.0), Some("input.tenant_id"), None)
                .expect("valid rate"),
        ),
        ..static_throttled_info(dynamic_name, "5/m", 5.0)
    };
    let mut no_throttle_wf = static_throttled_info(no_throttle_name, "5/m", 5.0);
    no_throttle_wf.throttle = None;

    let app = build_app(
        &pool,
        vec![],
        vec![
            static_throttled_info(declared_name, "5/m", 5.0),
            dynamic_wf,
            no_throttle_wf,
        ],
    );
    let path = format!("/admin/start-throttle/{declared_name}/override");

    let (status, body) = post_json(
        &app,
        &path,
        json!({ "refill_per_sec": -1.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "invalid refill_per_sec: {body}"
    );

    let (status, body) = post_json(&app, &path, json!({ "burst": 0.5, "ttl_secs": 60 })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "invalid burst: {body}");

    let (status, body) = post_json(&app, &path, json!({ "ttl_secs": 60 })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "empty override: {body}");

    let (status, body) =
        post_json(&app, &path, json!({ "refill_per_sec": 5.0, "ttl_secs": 0 })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "invalid ttl_secs: {body}");

    let (status, body) = post_json(
        &app,
        &path,
        json!({ "refill_per_sec": 5.0, "ttl_secs": 999_999_999 }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "ttl_secs above cap: {body}"
    );

    let (status, body) = post_json(
        &app,
        &path,
        json!({ "refill_per_sec": 5.0, "brust": 1.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "unknown field: {body}");

    let (status, body) = post_json(
        &app,
        &format!("/admin/start-throttle/{undeclared_name}/override"),
        json!({ "refill_per_sec": 5.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "undeclared workflow: {body}");

    let (status, body) = post_json(
        &app,
        &format!("/admin/start-throttle/{no_throttle_name}/override"),
        json!({ "refill_per_sec": 5.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "no declared throttle: {body}"
    );

    let (status, body) = post_json(
        &app,
        &format!("/admin/start-throttle/{dynamic_name}/override"),
        json!({ "refill_per_sec": 5.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "dynamic per-key: {body}");

    let (status, body) = get_json(
        &app,
        "/admin/audit?operation=start_throttle.pacing_override.set",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let records = body.as_array().expect("audit response is a raw array");

    let declared_failures: Vec<&str> = records
        .iter()
        .filter(|r| r["target_id"] == json!(declared_name) && r["status"] == json!("failed"))
        .filter_map(|r| r["error_summary"].as_str())
        .collect();
    for expected_substring in [
        "refill_per_sec must be a finite number",
        "burst must be a finite number",
        "must override at least one of",
        "ttl_secs must be greater than zero",
        "ttl_secs must not exceed the server cap",
    ] {
        assert!(
            declared_failures
                .iter()
                .any(|s| s.contains(expected_substring)),
            "expected a failed audit row whose error_summary contains \
             {expected_substring:?}, got: {declared_failures:?}"
        );
    }
    // axum's `JsonRejection` catches this before the handler parses the
    // body. The audit row is still keyed by the path's `workflow_name`,
    // same as every other pre-parse rejection.
    assert!(
        records
            .iter()
            .any(|r| r["target_id"] == json!(declared_name)
                && r["status"] == json!("failed")
                && r["error_summary"]
                    .as_str()
                    .is_some_and(|s| s.contains("brust") || s.to_lowercase().contains("unknown"))),
        "the unknown-field rejection must also be audited: {records:?}"
    );

    for (name, expected_substring) in [
        (undeclared_name, "is not registered"),
        (no_throttle_name, "has no declared start throttle"),
        (dynamic_name, "dynamic per-key start throttle"),
    ] {
        assert!(
            records.iter().any(|r| r["target_id"] == json!(name)
                && r["status"] == json!("failed")
                && r["error_summary"]
                    .as_str()
                    .is_some_and(|s| s.contains(expected_substring))),
            "expected a failed audit row for {name} containing {expected_substring:?}: {records:?}"
        );
    }
}

#[tokio::test]
async fn clear_start_throttle_pacing_override_audits_every_rejection_branch() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let dynamic_name = leaked_name("dynamic_onboard_user");
    let undeclared_name = leaked_name("never_registered_wf");
    let no_throttle_name = leaked_name("no_throttle_wf");

    let dynamic_wf = WorkflowInfo {
        throttle: Some(
            ThrottlePolicy::from_rate_str("5/m", Some(5.0), Some("input.tenant_id"), None)
                .expect("valid rate"),
        ),
        ..static_throttled_info(dynamic_name, "5/m", 5.0)
    };
    let mut no_throttle_wf = static_throttled_info(no_throttle_name, "5/m", 5.0);
    no_throttle_wf.throttle = None;

    let app = build_app(&pool, vec![], vec![dynamic_wf, no_throttle_wf]);

    let (status, body) = delete_json(
        &app,
        &format!("/admin/start-throttle/{undeclared_name}/override"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "undeclared workflow: {body}");

    let (status, body) = delete_json(
        &app,
        &format!("/admin/start-throttle/{no_throttle_name}/override"),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "no declared throttle: {body}"
    );

    let (status, body) = delete_json(
        &app,
        &format!("/admin/start-throttle/{dynamic_name}/override"),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "dynamic per-key: {body}");

    let (status, body) = get_json(
        &app,
        "/admin/audit?operation=start_throttle.pacing_override.clear",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let records = body.as_array().expect("audit response is a raw array");

    for (name, expected_substring) in [
        (undeclared_name, "is not registered"),
        (no_throttle_name, "has no declared start throttle"),
        (dynamic_name, "dynamic per-key start throttle"),
    ] {
        assert!(
            records.iter().any(|r| r["target_id"] == json!(name)
                && r["status"] == json!("failed")
                && r["error_summary"]
                    .as_str()
                    .is_some_and(|s| s.contains(expected_substring))),
            "expected a failed audit row for {name} containing {expected_substring:?}: {records:?}"
        );
    }
}

// ── Runtime-unavailable rejection is audited too (issue #1229 review) ──────
//
// `api_state.runtime()` fails independently of `api_state.storage_pool()`
// during the plugin-startup window (two separate `Mutex<Option<_>>` fields).
// Every mutation handler resolves `pool` and the audit context BEFORE this
// call. The four tests below prove the rejection reaches
// `reject_pacing_override!` too, not just the six-plus semantic-validation
// branches already covered above.

#[tokio::test]
async fn set_rate_limit_pacing_override_audits_runtime_unavailable_rejection() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let activity_name = leaked_name("send_email");
    let app = build_app_with_storage_pool_but_no_runtime(&pool);
    let path = format!("/admin/rate-limits/{activity_name}/override");

    let (status, body) =
        post_json(&app, &path, json!({ "refill_rate": 5.0, "ttl_secs": 60 })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    let (status, body) = get_json(
        &app,
        "/admin/audit?operation=rate_limit.pacing_override.set",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let records = body.as_array().expect("audit response is a raw array");
    assert!(
        records
            .iter()
            .any(|r| r["target_id"] == json!(activity_name)
                && r["status"] == json!("failed")
                && r["error_summary"]
                    .as_str()
                    .is_some_and(|s| s.contains("harvest runtime is not started"))),
        "the runtime-unavailable rejection must also be audited: {records:?}"
    );
}

#[tokio::test]
async fn clear_rate_limit_pacing_override_audits_runtime_unavailable_rejection() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let activity_name = leaked_name("send_email");
    let app = build_app_with_storage_pool_but_no_runtime(&pool);

    let (status, body) = delete_json(
        &app,
        &format!("/admin/rate-limits/{activity_name}/override"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    let (status, body) = get_json(
        &app,
        "/admin/audit?operation=rate_limit.pacing_override.clear",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let records = body.as_array().expect("audit response is a raw array");
    assert!(
        records
            .iter()
            .any(|r| r["target_id"] == json!(activity_name)
                && r["status"] == json!("failed")
                && r["error_summary"]
                    .as_str()
                    .is_some_and(|s| s.contains("harvest runtime is not started"))),
        "the runtime-unavailable rejection must also be audited: {records:?}"
    );
}

#[tokio::test]
async fn set_start_throttle_pacing_override_audits_runtime_unavailable_rejection() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let workflow_name = leaked_name("onboard_user");
    let app = build_app_with_storage_pool_but_no_runtime(&pool);
    let path = format!("/admin/start-throttle/{workflow_name}/override");

    let (status, body) = post_json(
        &app,
        &path,
        json!({ "refill_per_sec": 5.0, "ttl_secs": 60 }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    let (status, body) = get_json(
        &app,
        "/admin/audit?operation=start_throttle.pacing_override.set",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let records = body.as_array().expect("audit response is a raw array");
    assert!(
        records
            .iter()
            .any(|r| r["target_id"] == json!(workflow_name)
                && r["status"] == json!("failed")
                && r["error_summary"]
                    .as_str()
                    .is_some_and(|s| s.contains("harvest runtime is not started"))),
        "the runtime-unavailable rejection must also be audited: {records:?}"
    );
}

#[tokio::test]
async fn clear_start_throttle_pacing_override_audits_runtime_unavailable_rejection() {
    let (url, _container) = setup_database().await;
    let pool = build_pool(&url);
    let workflow_name = leaked_name("onboard_user");
    let app = build_app_with_storage_pool_but_no_runtime(&pool);

    let (status, body) = delete_json(
        &app,
        &format!("/admin/start-throttle/{workflow_name}/override"),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    let (status, body) = get_json(
        &app,
        "/admin/audit?operation=start_throttle.pacing_override.clear",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let records = body.as_array().expect("audit response is a raw array");
    assert!(
        records
            .iter()
            .any(|r| r["target_id"] == json!(workflow_name)
                && r["status"] == json!("failed")
                && r["error_summary"]
                    .as_str()
                    .is_some_and(|s| s.contains("harvest runtime is not started"))),
        "the runtime-unavailable rejection must also be audited: {records:?}"
    );
}
