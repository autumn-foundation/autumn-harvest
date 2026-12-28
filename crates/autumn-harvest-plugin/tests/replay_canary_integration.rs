//! `POST /admin/workflows/replay-canary` on Postgres.
//!
//! Dual-mode DB: set `HARVEST_TEST_DATABASE_URL` to a Postgres admin URL to
//! run each test in a fresh database on that cluster. The canary samples
//! every running run, so a shared database would mix the runs of other
//! tests. Otherwise each test starts a testcontainers Postgres 16.
//! `tests/sqlite_plugin/replay_canary_parity.rs` holds the SQLite twins.

use autumn_harvest::schema::harvest_workflow_executions_ext;
use autumn_harvest::table_split::Ext;
use autumn_web::reexports::axum;
use autumn_web::reexports::http;
use axum::body::Body;
use diesel::prelude::*;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use http::{Request, StatusCode};
use jiff_diesel::ToDiesel;
use serde_json::{Value, json};
use std::sync::Arc;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::types::{ActivityExecId, ExecutionId};
use autumn_harvest::worker::HandlerRegistry;
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, harvest_api_router,
};

#[path = "support/wire_contract.rs"]
mod wire_contract;

/// Keeps a test database alive: its container, if the test started one.
struct DbGuard {
    _container: Option<Box<ContainerAsync<Postgres>>>,
}

fn with_db(base: &str, db: &str) -> String {
    let (before, _after) = base.rsplit_once('/').expect("url has a database segment");
    format!("{before}/{db}")
}

async fn setup_database() -> (String, DbGuard) {
    if let Ok(admin_url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        let db_name = format!("harvest_canary_api_{}", uuid::Uuid::new_v4().simple());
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
        .with_init_sql(autumn_harvest::test_init_sql().into_bytes())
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

fn build_pool(url: &str) -> autumn_harvest::worker::DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool should build")
}

fn build_app(pool: &autumn_harvest::worker::DbPool) -> axum::Router {
    app_with(pool, HandlerRegistry::new(vec![], vec![]), &[])
}

/// An app over `pool` with `registry` and the classic DAG names `dags`.
fn app_with(
    pool: &autumn_harvest::worker::DbPool,
    registry: HandlerRegistry,
    dags: &[&str],
) -> axum::Router {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(
        HarvestApiRuntime::new(
            Arc::new(registry),
            Arc::new(DagCatalog::default()),
            Arc::new(Vec::new()),
            Some("canary-test".to_string()),
            vec!["default".to_string()],
            SchedulerMonitor::offline(),
            HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
            ShardRouter::default(),
        )
        .with_registered_dag_names(dags.iter().map(ToString::to_string)),
    );
    harvest_api_router(api_state)
}

/// Send one admin canary request with `body`, and return the status and body.
async fn post_canary(app: &axum::Router, body: &Value) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("POST")
        .uri("/admin/workflows/replay-canary")
        .header("content-type", "application/json")
        .header("x-harvest-admin", "true")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// The newest `workflow.replay_canary` audit row.
async fn canary_audit_row(app: &axum::Router) -> Value {
    let request = Request::builder()
        .method("GET")
        .uri("/admin/audit?operation=workflow.replay_canary")
        .header("x-harvest-admin", "true")
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let rows: Value = serde_json::from_slice(&bytes).unwrap();
    rows.as_array()
        .and_then(|rows| rows.first())
        .cloned()
        .expect("one canary audit row")
}

/// Seed one `RUNNING` run of `workflow_name` with `events`, stored under
/// `codecs`.
async fn seed_running(
    url: &str,
    workflow_name: &str,
    events: &[WorkflowEvent],
    codecs: &PayloadCodecs,
) -> ExecutionId {
    use autumn_harvest::schema::harvest_workflow_executions;
    use jiff::Timestamp;

    let mut conn = AsyncPgConnection::establish(url).await.unwrap();
    let exec_id = ExecutionId::new();
    diesel::insert_into(harvest_workflow_executions::table)
        .values((
            harvest_workflow_executions::id.eq(exec_id.as_uuid()),
            harvest_workflow_executions::workflow_name.eq(workflow_name.to_string()),
            harvest_workflow_executions::workflow_id.eq(exec_id.to_string()),
            Ext(harvest_workflow_executions_ext::run_id.eq(uuid::Uuid::new_v4())),
            harvest_workflow_executions::shard_id.eq(0),
            harvest_workflow_executions::state.eq("RUNNING".to_string()),
            harvest_workflow_executions::input.eq(json!("hi")),
            harvest_workflow_executions::queue_name.eq("default".to_string()),
            harvest_workflow_executions::started_at.eq(Timestamp::now().to_diesel()),
            harvest_workflow_executions::created_at.eq(Timestamp::now().to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .unwrap();
    autumn_harvest::store::append_events_with_codecs(&mut conn, exec_id, events, 0, codecs)
        .await
        .expect("seed history");
    exec_id
}

fn started(input: Value) -> WorkflowEvent {
    WorkflowEvent::WorkflowStarted {
        input,
        timestamp: jiff::Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }
}

fn scheduled(name: &str) -> WorkflowEvent {
    scheduled_with(name, json!("hi"))
}

fn scheduled_with(name: &str, input: Value) -> WorkflowEvent {
    WorkflowEvent::ActivityScheduled {
        activity_id: ActivityExecId::new(),
        name: name.to_string(),
        input,
        queue: "default".to_string(),
        result_cap: None,
    }
}

#[tokio::test]
async fn test_replay_canary_api_endpoint() {
    let (url, _db) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app(&pool);

    // An admin request reaches the route and gets a pass verdict report.
    let (status, report) = post_canary(&app, &json!({ "sample_size": 10 })).await;
    assert_eq!(status, StatusCode::OK);
    wire_contract::replay_canary_report_shape(&report);
    assert_eq!(report["verdict"], "pass");
    assert_eq!(report["sampled"], 0);
    assert_eq!(report["replay_succeeded"], 0);
    assert_eq!(report["replay_failed"], 0);
    assert_eq!(report["truncated"], false);
    wire_contract::replay_canary_audit_row(&canary_audit_row(&app).await, &report);
}

fn workflow_info(
    name: &'static str,
    handler: autumn_harvest::info::WorkflowHandlerFn,
) -> autumn_harvest::info::WorkflowInfo {
    autumn_harvest::info::WorkflowInfo {
        mcp_hints: autumn_harvest::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: module_path!(),
        handler,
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

fn activity_wf_info() -> autumn_harvest::info::WorkflowInfo {
    workflow_info("activity_wf", |ctx, input| {
        Box::pin(async move {
            let _ = ctx
                .execute_activity_raw("my_activity", input, "default")
                .await
                .map_err(|e| e.to_string())?;
            Ok(json!("done"))
        })
    })
}

/// Schedules `my_activity` only when the input is the plain string `"hi"`.
/// An input that the canary does not decode is a codec envelope, so the run
/// schedules `other_activity` and diverges.
fn input_branch_info() -> autumn_harvest::info::WorkflowInfo {
    workflow_info("input_branch_wf", |ctx, input| {
        Box::pin(async move {
            let name = if input == json!("hi") {
                "my_activity"
            } else {
                "other_activity"
            };
            let _ = ctx
                .execute_activity_raw(name, input, "default")
                .await
                .map_err(|e| e.to_string())?;
            Ok(json!("done"))
        })
    })
}

/// Schedules `checkpoint` when `ctx.should_continue_as_new()` fires, else
/// `keep_going`. The trigger reads the history policy of the replay.
fn policy_branch_info() -> autumn_harvest::info::WorkflowInfo {
    workflow_info("policy_branch_wf", |ctx, _input| {
        Box::pin(async move {
            let activity = if ctx.should_continue_as_new() {
                "checkpoint"
            } else {
                "keep_going"
            };
            ctx.execute_activity_raw(activity, Value::Null, "default")
                .await
                .map_err(|e| e.to_string())?;
            Ok(Value::Null)
        })
    })
}

fn build_app_with_wf(pool: &autumn_harvest::worker::DbPool) -> axum::Router {
    app_with(
        pool,
        HandlerRegistry::new(vec![activity_wf_info()], vec![]),
        &[],
    )
}

#[tokio::test]
async fn test_replay_canary_api_endpoint_fails_on_divergence() {
    let (url, _db) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app_with_wf(&pool);

    // The recorded activity name differs from the one the workflow schedules.
    seed_running(
        &url,
        "activity_wf",
        &[started(json!("hi")), scheduled("different_activity")],
        &PayloadCodecs::default(),
    )
    .await;

    let (status, report) = post_canary(&app, &json!({ "sample_size": 10 })).await;
    assert_eq!(status, StatusCode::OK);
    wire_contract::replay_canary_report_shape(&report);

    assert_eq!(report["verdict"], "fail");
    assert_eq!(report["sampled"], 1);
    assert_eq!(report["replay_succeeded"], 0);
    assert_eq!(report["replay_failed"], 1);
    assert_eq!(report["details"].as_array().unwrap().len(), 1);
    let error_detail = report["details"][0]["error"].as_str().unwrap();
    assert!(error_detail.contains("expected") && error_detail.contains("got"));
    wire_contract::replay_canary_audit_row(&canary_audit_row(&app).await, &report);
}

/// Byte-reversal "encryption", as in the read-path tests.
#[derive(Debug)]
struct ReverseCodec;

impl PayloadCodec for ReverseCodec {
    fn codec_id(&self) -> &'static str {
        "reverse"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut bytes = raw.to_vec();
        bytes.reverse();
        Ok(bytes)
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut bytes = encoded.to_vec();
        bytes.reverse();
        Ok(bytes)
    }
}

/// A run stored under the codec of the registry replays clean. The route
/// used to decode with the default codecs, so every such sample failed.
#[tokio::test]
async fn a_run_under_the_registry_codec_passes() {
    let (url, _db) = setup_database().await;
    let pool = build_pool(&url);
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    let registry =
        HandlerRegistry::new(vec![input_branch_info()], vec![]).with_payload_codecs(codecs.clone());
    let app = app_with(&pool, registry, &[]);
    seed_running(
        &url,
        "input_branch_wf",
        &[started(json!("hi")), scheduled("my_activity")],
        &codecs,
    )
    .await;

    let (status, report) = post_canary(&app, &json!({})).await;

    assert_eq!(status, StatusCode::OK, "{report}");
    wire_contract::replay_canary_report_shape(&report);
    assert_eq!(report["verdict"], "pass", "{report}");
    assert_eq!(report["sampled"], 1);
}

/// A run that branches on `ctx.should_continue_as_new()` replays under the
/// history policy of the registry. The route used to replay under the
/// default policy, so the run diverged.
#[tokio::test]
async fn a_run_that_reads_the_history_policy_passes() {
    let (url, _db) = setup_database().await;
    let pool = build_pool(&url);
    let policy =
        autumn_harvest::context::WorkflowHistoryPolicy::default().with_continue_as_new_threshold(2);
    let registry =
        HandlerRegistry::new(vec![policy_branch_info()], vec![]).with_history_policy(policy);
    let app = app_with(&pool, registry, &[]);
    let events = [
        started(json!({})),
        WorkflowEvent::SideEffectRecorded {
            kind: autumn_harvest::event::SideEffectKind::Custom,
            name: Some(autumn_harvest::CONTINUE_AS_NEW_SIDE_EFFECT_NAME.to_string()),
            value: json!(true),
        },
        scheduled_with("checkpoint", Value::Null),
    ];
    seed_running(&url, "policy_branch_wf", &events, &PayloadCodecs::default()).await;

    let (status, report) = post_canary(&app, &json!({})).await;

    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["verdict"], "pass", "{report}");
    assert_eq!(report["sampled"], 1);
}

/// A running classic DAG run has no handler to replay. The canary does not
/// sample it, as the diagnosis answers `not_replayable_dag`. It used to fail
/// the verdict as an unregistered workflow.
#[tokio::test]
async fn a_running_classic_dag_run_does_not_fail_the_verdict() {
    let (url, _db) = setup_database().await;
    let pool = build_pool(&url);
    let app = app_with(
        &pool,
        HandlerRegistry::new(vec![activity_wf_info()], vec![]),
        &["classic_dag"],
    );
    seed_running(
        &url,
        "classic_dag",
        &[started(json!("hi"))],
        &PayloadCodecs::default(),
    )
    .await;

    let (status, report) = post_canary(&app, &json!({})).await;

    assert_eq!(status, StatusCode::OK, "{report}");
    wire_contract::replay_canary_report_shape(&report);
    assert_eq!(report["verdict"], "pass", "{report}");
    assert_eq!(report["sampled"], 0);
    assert_eq!(report["replay_failed"], 0);
}

/// `sample_size` below the running runs sets `truncated`, and
/// `workflow_name` samples one type.
#[tokio::test]
async fn the_sample_size_and_the_workflow_name_narrow_the_sample() {
    let (url, _db) = setup_database().await;
    let pool = build_pool(&url);
    let app = build_app_with_wf(&pool);
    for _ in 0..3 {
        seed_running(
            &url,
            "activity_wf",
            &[started(json!("hi")), scheduled("my_activity")],
            &PayloadCodecs::default(),
        )
        .await;
    }

    let (status, report) = post_canary(&app, &json!({ "sample_size": 2 })).await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["sampled"], 2, "{report}");
    assert_eq!(report["truncated"], true, "{report}");

    let (_, other) = post_canary(&app, &json!({ "workflow_name": "other_wf" })).await;
    assert_eq!(other["sampled"], 0, "{other}");
    let (_, named) = post_canary(&app, &json!({ "workflow_name": "activity_wf" })).await;
    assert_eq!(named["sampled"], 3, "{named}");
    assert_eq!(named["truncated"], false, "{named}");
}

/// A non-admin request is refused before the route runs.
#[tokio::test]
async fn the_canary_requires_admin() {
    let (url, _db) = setup_database().await;
    let pool = build_pool(&url);
    // No admin boundary and no session: an unauthenticated caller is refused.
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    let app = harvest_api_router(api_state);
    let request = Request::builder()
        .method("POST")
        .uri("/admin/workflows/replay-canary")
        .header("content-type", "application/json")
        .body(Body::from("{}"))
        .unwrap();
    let response = app.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}
