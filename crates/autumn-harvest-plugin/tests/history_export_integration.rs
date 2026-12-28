//! The history export routes on Postgres.
//!
//! `tests/sqlite_plugin/history_export_parity.rs` holds the SQLite twins of
//! the batch tests. Both call the shared shape checks of
//! `support/wire_contract.rs`.

use autumn_harvest::time::sql::ToPgInterval;
use jiff_diesel::ToDiesel;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use autumn_harvest::WorkflowEvent;
use autumn_harvest::context::WorkflowContext;
use autumn_harvest::models::NewWorkflowExecution;
use autumn_harvest::policy::WorkflowSchedule;
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor};
use autumn_harvest::shard::{ShardRouter, ShardedDbPool};
use autumn_harvest::store;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::{ActivityExecId, ExecutionId, ShardId};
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
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;

#[path = "support/wire_contract.rs"]
mod wire_contract;

type HarvestApiApp = axum::Router;

fn billing_checkout_workflow<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.execute_activity_raw("charge_card", json!({ "amount": 42 }), "payments")
            .await
            .map_err(|error| error.to_string())?;
        Ok(json!({ "ok": true }))
    })
}

fn build_test_pool(database_url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(database_url);
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("failed to build test pool")
}

/// The admin URL of the test cluster, and the container that serves it.
///
/// Dual-mode DB: set `HARVEST_TEST_DATABASE_URL` to a Postgres admin URL to
/// run each test in fresh databases on that cluster. Otherwise each test
/// starts a testcontainers Postgres 16.
async fn admin_url() -> Option<(String, Option<ContainerAsync<Postgres>>)> {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return Some((url, None));
    }
    let container = match Postgres::default().with_tag("16").start().await {
        Ok(container) => container,
        Err(error) => {
            eprintln!(
                "skipping history export integration test; Postgres container unavailable: {error}"
            );
            return None;
        }
    };
    let host = container
        .get_host()
        .await
        .expect("failed to get container host");
    let port = container
        .get_host_port_ipv4(5432)
        .await
        .expect("failed to get container port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    Some((url, Some(container)))
}

/// `base` with its database segment replaced by `db`.
fn with_db(base: &str, db: &str) -> String {
    let (before, _after) = base.rsplit_once('/').expect("url has a database segment");
    format!("{before}/{db}")
}

/// Create `count` migrated databases on one cluster.
async fn setup_databases(count: usize) -> Option<(Vec<String>, Option<ContainerAsync<Postgres>>)> {
    let (admin_url, container) = admin_url().await?;
    let mut admin_conn = <AsyncPgConnection as AsyncConnection>::establish(&admin_url)
        .await
        .expect("failed to connect to admin database");
    let mut urls = Vec::with_capacity(count);
    for index in 0..count {
        let db = format!(
            "harvest_history_export_{index}_{}",
            uuid::Uuid::new_v4().simple()
        );
        diesel::sql_query(format!("CREATE DATABASE {db}"))
            .execute(&mut admin_conn)
            .await
            .expect("failed to create test database");
        let url = with_db(&admin_url, &db);
        autumn_web::migrate::run_pending(&url, autumn_harvest::MIGRATIONS)
            .expect("failed to run Harvest migrations");
        urls.push(url);
    }
    Some((urls, container))
}

async fn setup_database_url_with_migrations() -> Option<(String, Option<ContainerAsync<Postgres>>)>
{
    let (mut urls, container) = setup_databases(1).await?;
    Some((urls.remove(0), container))
}

async fn setup_two_shards_with_migrations()
-> Option<((String, String), Option<ContainerAsync<Postgres>>)> {
    let (mut urls, container) = setup_databases(2).await?;
    let shard1 = urls.remove(1);
    let shard0 = urls.remove(0);
    Some(((shard0, shard1), container))
}

fn build_api_app(pool: HarvestDbPool, router: ShardRouter) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    api_state.install_storage_pool(pool);
    api_state.install(HarvestApiRuntime::new(
        Arc::new(HandlerRegistry::new(vec![], vec![])),
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::<WorkflowSchedule>::new()),
        None,
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(autumn_harvest::RetentionConfig::default()),
        router,
    ));
    harvest_api_router(api_state)
}

fn build_two_shard_pool(shard0_url: &str, shard1_url: &str) -> HarvestDbPool {
    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_test_pool(shard0_url));
    pools.insert(ShardId::new(1), build_test_pool(shard1_url));
    HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0)))
}

fn two_shard_router() -> ShardRouter {
    ShardRouter::new(
        vec![ShardId::new(0), ShardId::new(1)],
        vec![ShardId::new(0), ShardId::new(1)],
        ShardId::new(0),
    )
}

async fn read_json_response(response: axum::response::Response) -> Value {
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("failed to read response body");
    serde_json::from_slice(&body).expect("response must be JSON")
}

async fn get_json(app: &HarvestApiApp, uri: impl Into<String>) -> (StatusCode, Value) {
    let uri = uri.into();
    let response = app
        .clone()
        .oneshot(Request::builder().uri(&uri).body(Body::empty()).unwrap())
        .await
        .expect("GET request failed");
    let status = response.status();
    let json = read_json_response(response).await;
    (status, json)
}

async fn insert_execution(
    database_url: &str,
    shard: ShardId,
    workflow_name: &str,
    workflow_id: &str,
    state: &str,
    events: Vec<WorkflowEvent>,
) -> ExecutionId {
    let exec_id = ExecutionId::new_for_shard(shard);
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(database_url)
        .await
        .expect("failed to connect to test database");
    let row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name,
        workflow_id,
        run_id: uuid::Uuid::new_v4(),
        shard_id: shard.as_i32(),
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
    diesel::insert_into(autumn_harvest::schema::harvest_workflow_executions::table)
        .values(&row)
        .execute(&mut conn)
        .await
        .expect("failed to insert workflow execution");

    let completed_at = if state == "RUNNING" {
        None
    } else {
        Some(Timestamp::now())
    };
    diesel::update(
        autumn_harvest::schema::harvest_workflow_executions::table.find(exec_id.as_uuid()),
    )
    .set((
        autumn_harvest::schema::harvest_workflow_executions::state.eq(state),
        autumn_harvest::schema::harvest_workflow_executions::completed_at
            .eq(completed_at.to_diesel()),
    ))
    .execute(&mut conn)
    .await
    .expect("failed to update workflow state");

    store::append_events(&mut conn, exec_id, &events, 0)
        .await
        .expect("failed to append history");
    exec_id
}

async fn set_execution_and_event_times(
    database_url: &str,
    exec_id: ExecutionId,
    row_time: jiff::Timestamp,
    event_time: jiff::Timestamp,
) {
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(database_url)
        .await
        .expect("failed to connect to test database");
    diesel::update(
        autumn_harvest::schema::harvest_workflow_executions::table.find(exec_id.as_uuid()),
    )
    .set((
        autumn_harvest::schema::harvest_workflow_executions::started_at.eq(row_time.to_diesel()),
        autumn_harvest::schema::harvest_workflow_executions::created_at.eq(row_time.to_diesel()),
        autumn_harvest::schema::harvest_workflow_executions::completed_at
            .eq(Some(row_time).to_diesel()),
    ))
    .execute(&mut conn)
    .await
    .expect("failed to backdate workflow execution row");

    autumn_harvest::append_only::with_guard_off(&mut conn, async |c| {
        diesel::update(
            autumn_harvest::schema::harvest_events::table.filter(
                autumn_harvest::schema::harvest_events::workflow_exec_id.eq(exec_id.as_uuid()),
            ),
        )
        .set(autumn_harvest::schema::harvest_events::timestamp.eq(event_time.to_diesel()))
        .execute(c)
        .await
    })
    .await
    .expect("failed to set history event timestamp");
}

async fn set_running_execution_and_event_times(
    database_url: &str,
    exec_id: ExecutionId,
    row_time: jiff::Timestamp,
    event_time: jiff::Timestamp,
) {
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(database_url)
        .await
        .expect("failed to connect to test database");
    diesel::update(
        autumn_harvest::schema::harvest_workflow_executions::table.find(exec_id.as_uuid()),
    )
    .set((
        autumn_harvest::schema::harvest_workflow_executions::state.eq("RUNNING"),
        autumn_harvest::schema::harvest_workflow_executions::started_at.eq(row_time.to_diesel()),
        autumn_harvest::schema::harvest_workflow_executions::created_at.eq(row_time.to_diesel()),
        autumn_harvest::schema::harvest_workflow_executions::completed_at
            .eq(None::<jiff_diesel::Timestamp>),
    ))
    .execute(&mut conn)
    .await
    .expect("failed to backdate running workflow execution row");

    autumn_harvest::append_only::with_guard_off(&mut conn, async |c| {
        diesel::update(
            autumn_harvest::schema::harvest_events::table.filter(
                autumn_harvest::schema::harvest_events::workflow_exec_id.eq(exec_id.as_uuid()),
            ),
        )
        .set(autumn_harvest::schema::harvest_events::timestamp.eq(event_time.to_diesel()))
        .execute(c)
        .await
    })
    .await
    .expect("failed to set history event timestamp");
}

#[tokio::test]
async fn single_full_history_export_returns_replay_fixture_shape() {
    let Some((database_url, _container)) = setup_database_url_with_migrations().await else {
        return;
    };
    let activity_id = ActivityExecId::new();
    let exec_id = insert_execution(
        &database_url,
        ShardId::new(0),
        "billing_checkout",
        "fixture-single",
        "COMPLETED",
        vec![
            WorkflowEvent::WorkflowStarted {
                input: json!({ "customer": "acme" }),
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::ActivityScheduled {
                activity_id,
                name: "charge_card".to_string(),
                input: json!({ "amount": 42 }),
                queue: "payments".to_string(),
                result_cap: None,
            },
            WorkflowEvent::ActivityCompleted {
                activity_id,
                output: json!({ "approved": true }),
            },
            WorkflowEvent::WorkflowCompleted {
                output: json!({ "ok": true }),
            },
        ],
    )
    .await;

    let app = build_api_app(
        HarvestDbPool::from(build_test_pool(&database_url)),
        ShardRouter::single(),
    );
    let (status, json) = get_json(
        &app,
        format!("/workflows/{exec_id}/history/export?payload_policy=full"),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["schema"], "autumn-harvest.history-export");
    assert_eq!(json["version"], 1);
    assert_eq!(json["workflow_name"], "billing_checkout");
    assert_eq!(json["execution_id"], exec_id.to_string());
    assert_eq!(json["shard_id"], 0);
    assert_eq!(json["event_count"], 4);
    assert_eq!(json["status"]["terminal"], true);
    assert_eq!(json["payload_policy"], "full");
    assert_eq!(json["events"][1]["data"]["input"]["amount"], 42);
    // The shared shape check that the SQLite suite runs too (issue #2468).
    wire_contract::history_export_shape(&json, 4);

    let fixture_path = std::env::temp_dir().join(format!("autumn-history-export-{exec_id}.json"));
    std::fs::write(
        &fixture_path,
        serde_json::to_string_pretty(&json).expect("fixture JSON should render"),
    )
    .expect("fixture should be written");
    let fixture_json = std::fs::read_to_string(&fixture_path).expect("fixture should be readable");
    let report = WorkflowReplayer::new()
        .register_fn("billing_checkout", billing_checkout_workflow)
        .replay_from_json(&fixture_json)
        .await
        .expect("full API export should parse as a replay fixture");
    let _ = std::fs::remove_file(&fixture_path);

    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "API-exported fixture must replay successfully: {report}"
    );
}

#[tokio::test]
async fn batch_redacted_history_export_filters_and_reports_shard_coverage() {
    let Some(((shard0_url, shard1_url), _container)) = setup_two_shards_with_migrations().await
    else {
        return;
    };
    insert_execution(
        &shard0_url,
        ShardId::new(0),
        "billing_checkout",
        "fixture-batch",
        "COMPLETED",
        vec![WorkflowEvent::WorkflowStarted {
            input: json!({ "authorization": "Bearer do-not-export" }),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
    )
    .await;
    insert_execution(
        &shard1_url,
        ShardId::new(1),
        "other_workflow",
        "fixture-other",
        "COMPLETED",
        vec![WorkflowEvent::WorkflowStarted {
            input: json!({ "not": "selected" }),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
    )
    .await;

    let app = build_api_app(
        build_two_shard_pool(&shard0_url, &shard1_url),
        two_shard_router(),
    );
    let (status, json) = get_json(
        &app,
        "/admin/history/exports?workflow_name=billing_checkout&state_group=terminal&limit=1000&payload_policy=redacted",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    wire_contract::history_batch_export_shape(&json);
    assert_eq!(json["status"], "complete");
    assert_eq!(json["payload_policy"], "redacted");
    assert_eq!(json["exports"].as_array().expect("exports array").len(), 1);
    assert_eq!(json["exports"][0]["workflow_name"], "billing_checkout");
    assert_eq!(
        json["exports"][0]["events"][0]["data"]["input"]["redacted"],
        true
    );
    assert!(
        !json.to_string().contains("Bearer do-not-export"),
        "redacted batch export must not expose raw payload"
    );
    assert_eq!(json["shard_coverage"]["inspected_shards"], json!([0, 1]));
    assert_eq!(json["shard_coverage"]["matched_shards"], json!([0]));
    assert_eq!(json["shard_coverage"]["unavailable_shards"], json!([]));
}

#[tokio::test]
async fn batch_limit_is_applied_after_global_history_timestamp_ordering() {
    let Some(((shard0_url, shard1_url), _container)) = setup_two_shards_with_migrations().await
    else {
        return;
    };
    let base = Timestamp::now() - autumn_harvest::time::days(7);
    let older_shard0 = insert_execution(
        &shard0_url,
        ShardId::new(0),
        "billing_checkout",
        "older-shard0",
        "COMPLETED",
        vec![WorkflowEvent::WorkflowStarted {
            input: json!({ "case": "older-shard0" }),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
    )
    .await;
    let newer_shard0 = insert_execution(
        &shard0_url,
        ShardId::new(0),
        "billing_checkout",
        "newer-shard0",
        "COMPLETED",
        vec![WorkflowEvent::WorkflowStarted {
            input: json!({ "case": "newer-shard0" }),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
    )
    .await;
    let newest_shard1 = insert_execution(
        &shard1_url,
        ShardId::new(1),
        "billing_checkout",
        "newest-shard1",
        "COMPLETED",
        vec![WorkflowEvent::WorkflowStarted {
            input: json!({ "case": "newest-shard1" }),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
    )
    .await;
    set_execution_and_event_times(&shard0_url, older_shard0, base, base).await;
    set_execution_and_event_times(
        &shard0_url,
        newer_shard0,
        base,
        base + SignedDuration::from_mins(1),
    )
    .await;
    set_execution_and_event_times(
        &shard1_url,
        newest_shard1,
        base,
        base + SignedDuration::from_mins(2),
    )
    .await;

    let app = build_api_app(
        build_two_shard_pool(&shard0_url, &shard1_url),
        two_shard_router(),
    );
    let (status, json) = get_json(
        &app,
        "/admin/history/exports?workflow_name=billing_checkout&state_group=terminal&limit=2&payload_policy=redacted",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    wire_contract::history_batch_export_shape(&json);
    let exported_ids = json["exports"]
        .as_array()
        .expect("exports array")
        .iter()
        .map(|export| {
            export["execution_id"]
                .as_str()
                .expect("execution id")
                .to_string()
        })
        .collect::<Vec<_>>();

    assert_eq!(
        exported_ids,
        vec![newest_shard1.to_string(), newer_shard0.to_string()]
    );
}

#[tokio::test]
async fn batch_export_carries_deadline_metadata_for_replay() {
    // Issue #772: a batch history export of a deadline-aware workflow must carry
    // `execution_timeout`/`deadline_at` at the top level, like the
    // single-execution export. The exported JSON then carries the
    // continue-as-new deadline budget into `replay_from_json` / `harvest-replay`.
    // The batch candidate query once omitted those columns, so they exported
    // as `None`. A replay then disabled the deadline branch and left the
    // `SideEffectRecorded{Now}` probe unconsumed. It reported false
    // non-determinism.
    let Some((database_url, _container)) = setup_database_url_with_migrations().await else {
        return;
    };

    // The recorded activity PINS the `should_continue_as_new()` decision.
    // `checkpoint_now` was scheduled because the deadline branch tripped
    // (27s of a 30s budget => 0.9 >= 0.8). A replay WITHOUT the deadline would
    // schedule `keep_working` and diverge. So a clean replay proves the export
    // carried the deadline metadata.
    let t0 = jiff::Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let recorded_now = t0 + SignedDuration::from_secs(27);
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: json!({ "cycle": 0 }),
            timestamp: t0,
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SideEffectRecorded {
            kind: autumn_harvest::SideEffectKind::Now,
            name: Some(autumn_harvest::DEADLINE_PROBE_SIDE_EFFECT_NAME.to_string()),
            value: json!(recorded_now.as_millisecond()),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "checkpoint_now".to_string(),
            input: Value::Null,
            queue: "default".to_string(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: json!("done"),
        },
    ];
    let exec_id = insert_execution(
        &database_url,
        ShardId::new(0),
        "deadline_branch_probe",
        "fixture-batch-deadline",
        "COMPLETED",
        events,
    )
    .await;
    // Stamp the deadline budget on the execution row: 30s timeout with a live
    // `deadline_at` at `t0 + 30s`. The batch export must carry BOTH.
    set_execution_deadline(
        &database_url,
        exec_id,
        SignedDuration::from_secs(30),
        t0 + SignedDuration::from_secs(30),
    )
    .await;

    let app = build_api_app(
        HarvestDbPool::from(build_test_pool(&database_url)),
        ShardRouter::single(),
    );
    let (status, json) = get_json(
        &app,
        "/admin/history/exports?workflow_name=deadline_branch_probe&state_group=terminal&limit=1000&payload_policy=full",
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    wire_contract::history_batch_export_shape(&json);
    let export = &json["exports"][0];
    assert_eq!(export["workflow_name"], "deadline_branch_probe");
    // The batch export must carry the deadline metadata at the top level.
    assert_eq!(
        export["execution_timeout"], 30_000_i64,
        "execution_timeout must serialise as top-level integer millis (30s = 30000ms)"
    );
    assert!(
        export["deadline_at"].is_string(),
        "batch export must carry the live deadline_at: {export}"
    );

    // Round-trip the exported document through the JSON replay path.
    let fixture_json = serde_json::to_string(export).expect("export renders");
    let report = WorkflowReplayer::new()
        .register_fn("deadline_branch_probe", deadline_branch_probe_workflow)
        .replay_from_json(&fixture_json)
        .await
        .expect("batch export should parse as a replay fixture");
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "a batch-exported deadline-aware history must replay successfully once the \
         export carries execution_timeout/deadline_at: {report}"
    );
}

/// Deadline-aware decision probe (issue #772). The `should_continue_as_new()`
/// outcome selects the scheduled activity. A *wrong* decision schedules the
/// other activity and diverges on replay. That makes the batch-export deadline
/// round-trip falsifiable.
fn deadline_branch_probe_workflow<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        let activity = if ctx.should_continue_as_new() {
            "checkpoint_now"
        } else {
            "keep_working"
        };
        ctx.execute_activity_raw(activity, Value::Null, "default")
            .await
            .map_err(|error| error.to_string())?;
        Ok(Value::Null)
    })
}

/// Stamps a deadline budget (`execution_timeout` + live `deadline_at`) onto an
/// existing execution row (issue #772).
async fn set_execution_deadline(
    database_url: &str,
    exec_id: ExecutionId,
    execution_timeout: SignedDuration,
    deadline_at: jiff::Timestamp,
) {
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(database_url)
        .await
        .expect("failed to connect to test database");
    diesel::update(
        autumn_harvest::schema::harvest_workflow_executions::table.find(exec_id.as_uuid()),
    )
    .set((
        autumn_harvest::schema::harvest_workflow_executions::execution_timeout
            .eq(Some(execution_timeout).to_pg_interval()),
        autumn_harvest::schema::harvest_workflow_executions::deadline_at
            .eq(Some(deadline_at).to_diesel()),
    ))
    .execute(&mut conn)
    .await
    .expect("failed to stamp execution deadline budget");
}

#[tokio::test]
async fn batch_updated_window_uses_latest_history_event_timestamp() {
    let Some((database_url, _container)) = setup_database_url_with_migrations().await else {
        return;
    };
    let old_row_time = Timestamp::now() - autumn_harvest::time::days(30);
    let recent_event_time = Timestamp::now();
    let exec_id = insert_execution(
        &database_url,
        ShardId::new(0),
        "billing_checkout",
        "recent-event-old-row",
        "RUNNING",
        vec![WorkflowEvent::WorkflowStarted {
            input: json!({ "case": "recent-event-old-row" }),
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
    )
    .await;
    set_running_execution_and_event_times(&database_url, exec_id, old_row_time, recent_event_time)
        .await;

    let app = build_api_app(
        HarvestDbPool::from(build_test_pool(&database_url)),
        ShardRouter::single(),
    );
    let updated_after = autumn_harvest::time::rfc3339_opts(
        recent_event_time - SignedDuration::from_hours(1),
        autumn_harvest::time::SecondsFormat::Millis,
        true,
    );
    let (status, json) = get_json(
        &app,
        format!(
            "/admin/history/exports?workflow_name=billing_checkout&state_group=active&updated_after={updated_after}&payload_policy=redacted"
        ),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    wire_contract::history_batch_export_shape(&json);
    let exported_ids = json["exports"]
        .as_array()
        .expect("exports array")
        .iter()
        .map(|export| {
            export["execution_id"]
                .as_str()
                .expect("execution id")
                .to_string()
        })
        .collect::<Vec<_>>();

    assert_eq!(exported_ids, vec![exec_id.to_string()]);
}

/// Two logical shards that share one database export each run once.
///
/// The candidate query reads every row of the database. Without a shard
/// predicate, each logical shard reads the rows of the other one too. Each
/// run then appears twice in the bundle.
#[tokio::test]
async fn two_logical_shards_sharing_one_database_do_not_double_count_in_the_batch_export() {
    let Some((database_url, _container)) = setup_database_url_with_migrations().await else {
        return;
    };
    let on_shard0 = insert_execution(
        &database_url,
        ShardId::new(0),
        "billing_checkout",
        "shared-0",
        "COMPLETED",
        vec![started_event("shared-0")],
    )
    .await;
    let on_shard1 = insert_execution(
        &database_url,
        ShardId::new(1),
        "billing_checkout",
        "shared-1",
        "COMPLETED",
        vec![started_event("shared-1")],
    )
    .await;

    // Both logical shards point at the same physical database.
    let app = build_api_app(
        build_two_shard_pool(&database_url, &database_url),
        two_shard_router(),
    );
    let (status, json) = get_json(&app, "/admin/history/exports?limit=1000").await;

    assert_eq!(status, StatusCode::OK, "{json}");
    wire_contract::history_batch_export_shape(&json);
    let mut ids = exported_ids(&json);
    ids.sort();
    let mut want = vec![on_shard0.to_string(), on_shard1.to_string()];
    want.sort();
    assert_eq!(
        ids, want,
        "each run once, not once per logical shard: {json}"
    );
    assert_eq!(json["shard_coverage"]["inspected_shards"], json!([0, 1]));
    assert_eq!(json["shard_coverage"]["matched_shards"], json!([0, 1]));
    for export in json["exports"].as_array().expect("exports") {
        let id: ExecutionId = export["execution_id"]
            .as_str()
            .expect("execution id")
            .parse()
            .expect("an execution id");
        let shard = i32::from(id != on_shard0);
        assert_eq!(export["shard_id"], json!(shard), "{export}");
    }
}

/// A shard that the router knows but that has no pool reads as unavailable.
///
/// A shard-add rollout widens the router before each process has the pool of
/// the new shard. A fan-out over the pools alone leaves that shard out, and
/// the status then reads `complete` over a shard it never read.
#[tokio::test]
async fn a_router_known_shard_with_no_pool_makes_the_batch_export_partial() {
    let Some((database_url, _container)) = setup_database_url_with_migrations().await else {
        return;
    };
    let exec_id = insert_execution(
        &database_url,
        ShardId::new(0),
        "billing_checkout",
        "pooled",
        "COMPLETED",
        vec![started_event("pooled")],
    )
    .await;

    // The pool holds shard 0 only. The router also knows shard 1.
    let app = build_api_app(
        HarvestDbPool::from(build_test_pool(&database_url)),
        two_shard_router(),
    );
    let (status, json) = get_json(&app, "/admin/history/exports?limit=1000").await;

    assert_eq!(status, StatusCode::OK, "{json}");
    wire_contract::history_batch_export_shape(&json);
    assert_eq!(exported_ids(&json), vec![exec_id.to_string()]);
    assert_eq!(json["status"], "partial", "{json}");
    assert_eq!(json["shard_coverage"]["inspected_shards"], json!([0]));
    assert_eq!(
        json["shard_coverage"]["unavailable_shards"],
        json!([{ "shard_id": 1, "reason": "shard pool is not configured" }]),
        "{json}"
    );
}

fn started_event(case: &str) -> WorkflowEvent {
    WorkflowEvent::WorkflowStarted {
        input: json!({ "case": case }),
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }
}

fn exported_ids(json: &Value) -> Vec<String> {
    json["exports"]
        .as_array()
        .expect("exports array")
        .iter()
        .map(|export| {
            export["execution_id"]
                .as_str()
                .expect("execution id")
                .to_string()
        })
        .collect()
}
