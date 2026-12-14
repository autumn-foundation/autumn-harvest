//! HTTP integration tests for `PATCH /admin/schedules/{id}` — issue #771.
//!
//! Covers in-place partial schedule update. The tests check that the
//! `schedule_id` stays the same and that #488 carryover survives an edit. A 400
//! leaves the row byte-for-byte unchanged. They also cover workflow-type
//! immutability, DAG-row rejection, the #350 fire-claim 409, audit rows, and
//! immediate list visibility.

use jiff_diesel::ToDiesel;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::builder::WorkerConfig;
use autumn_harvest::info::WorkflowInfo;
use autumn_harvest::models::HarvestSchedule;
use autumn_harvest::scheduler::{DagCatalog, SchedulerMonitor, tick_once};
use autumn_harvest::schema::{
    harvest_audit_log, harvest_events, harvest_schedules, harvest_workflow_executions,
};
use autumn_harvest::shard::ShardRouter;
use autumn_harvest::worker::{DbPool, HandlerRegistry, Worker, WorkerRuntimeConfig};
use autumn_harvest::{RetentionConfig, WorkflowContext};
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{
    HarvestApiRuntime, HarvestApiState, HarvestRetentionRuntime, harvest_api_router,
};
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use diesel::prelude::*;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::Timestamp;
use serde_json::{Value, json};
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use tower::ServiceExt;
use uuid::Uuid;

/// The full schema, without `harvest_start_throttle`.
///
/// The tick and `GET /admin/schedules` probe
/// `to_regclass('harvest_start_throttle')` and read a missing table as "no
/// pending throttled starts". The drop keeps that path under test. Other
/// throttle paths need the table, but this suite does not reach them.
/// The hand-rolled bundle this replaces drifted (issue #1799): it had no
/// `quota_key` column, so the worker never claimed a task.
fn init_sql() -> String {
    let mut sql = autumn_harvest::test_init_sql();
    sql.push_str("\nDROP TABLE harvest_start_throttle;\n");
    sql
}

type HarvestApiApp = axum::Router;

// ── Harness ───────────────────────────────────────────────────────────────────

async fn setup_test_database_url() -> (String, ContainerAsync<Postgres>) {
    let container = Postgres::default()
        .with_init_sql(init_sql().into_bytes())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    // The `to_regclass` path is under test only while the table is absent.
    let mut conn = connect(&url).await;
    let present: bool = diesel::select(diesel::dsl::sql::<diesel::sql_types::Bool>(
        "to_regclass('harvest_start_throttle') IS NOT NULL",
    ))
    .get_result(&mut conn)
    .await
    .expect("probe harvest_start_throttle");
    assert!(!present, "init_sql must drop harvest_start_throttle");
    (url, container)
}

fn build_test_pool(database_url: &str) -> DbPool {
    let manager =
        diesel_async::pooled_connection::AsyncDieselConnectionManager::<AsyncPgConnection>::new(
            database_url,
        );
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("failed to build test pool")
}

/// Incremental ETL workflow used by the carryover money test: reads the
/// previous run's cursor via `last_completion_result` (issue #488) and
/// increments it.
fn incremental_etl_handler<'a>(
    ctx: &'a WorkflowContext,
    _input: serde_json::Value,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<serde_json::Value, String>> + Send + 'a>,
> {
    Box::pin(async move {
        let prev: Option<Value> = ctx
            .last_completion_result::<Value>()
            .map_err(|e| e.to_string())?;
        let prev_value = prev
            .as_ref()
            .and_then(|v| v.get("value"))
            .and_then(Value::as_i64)
            .unwrap_or(0);
        Ok(json!({"value": prev_value + 1}))
    })
}

fn etl_registry(wf_name: &'static str) -> Arc<HandlerRegistry> {
    Arc::new(HandlerRegistry::new(
        vec![WorkflowInfo {
            mcp_hints: autumn_harvest::McpHints::DEFAULT,
            quota: None,
            declared_activities: None,
            declared_children: None,
            mcp: false,
            name: wf_name,
            module: "schedule_update_integration",
            handler: incremental_etl_handler,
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
        }],
        vec![],
    ))
}

fn build_app(pool: &DbPool, registry: Arc<HandlerRegistry>) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    // Issue #1802: set the opt-out. This test exercises the handler, not auth.
    api_state.set_allow_unauthenticated_mutations(true);
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(HarvestApiRuntime::new(
        registry,
        Arc::new(DagCatalog::default()),
        Arc::new(Vec::new()),
        Some("scheduler-only".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(RetentionConfig::default()),
        ShardRouter::single(),
    ));
    harvest_api_router(api_state)
}

async fn read_json_response(response: axum::response::Response) -> Value {
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("failed to read response body");
    serde_json::from_slice(&body).expect("response must be JSON")
}

async fn request_json(
    app: &HarvestApiApp,
    method: &str,
    uri: impl Into<String>,
    payload: Option<Value>,
) -> (StatusCode, Value) {
    let uri = uri.into();
    let mut builder = Request::builder().method(method).uri(&uri);
    if payload.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    let body = payload.map_or_else(Body::empty, |payload| Body::from(payload.to_string()));
    let response = app
        .clone()
        .oneshot(builder.body(body).unwrap())
        .await
        .expect("request failed");
    let status = response.status();
    let json = read_json_response(response).await;
    (status, json)
}

async fn get_json(app: &HarvestApiApp, uri: impl Into<String>) -> (StatusCode, Value) {
    request_json(app, "GET", uri, None).await
}

async fn post_json(
    app: &HarvestApiApp,
    uri: impl Into<String>,
    payload: Value,
) -> (StatusCode, Value) {
    request_json(app, "POST", uri, Some(payload)).await
}

async fn patch_json(
    app: &HarvestApiApp,
    uri: impl Into<String>,
    payload: Value,
) -> (StatusCode, Value) {
    request_json(app, "PATCH", uri, Some(payload)).await
}

async fn connect(url: &str) -> AsyncPgConnection {
    <AsyncPgConnection as AsyncConnection>::establish(url)
        .await
        .expect("connect")
}

/// Create a workflow schedule over HTTP and return its id.
async fn create_schedule(app: &HarvestApiApp, wf_name: &str, body_extra: Value) -> Uuid {
    let mut body = json!({
        "workflow_name": wf_name,
        "schedule_expr": "interval:60",
    });
    if let (Some(base), Some(extra)) = (body.as_object_mut(), body_extra.as_object()) {
        for (k, v) in extra {
            base.insert(k.clone(), v.clone());
        }
    }
    let (status, created) = post_json(app, "/admin/schedules/workflow", body).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "create must succeed: {created}"
    );
    created["id"]
        .as_str()
        .expect("created schedule must have an id")
        .parse()
        .expect("id must be a UUID")
}

async fn load_schedule_row(url: &str, id: Uuid) -> HarvestSchedule {
    let mut conn = connect(url).await;
    harvest_schedules::table
        .find(id)
        .select(HarvestSchedule::as_select())
        .first(&mut conn)
        .await
        .expect("load schedule row")
}

/// Arm the schedule's `next_run_at` `secs_ago` seconds in the past so the next
/// tick fires that slot (strictly decreasing values across calls, see #488).
async fn arm_slot(url: &str, id: Uuid, secs_ago: i64) {
    use harvest_schedules::dsl;
    let mut conn = connect(url).await;
    diesel::update(harvest_schedules::table.find(id))
        .set(
            dsl::next_run_at
                .eq((Timestamp::now() - jiff::SignedDuration::from_secs(secs_ago)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("arm slot");
}

fn make_worker(registry: Arc<HandlerRegistry>) -> Arc<Worker> {
    let mut runtime_config = WorkerRuntimeConfig::from(WorkerConfig::default());
    runtime_config.worker_id = "schedule-update-test-worker".to_string();
    runtime_config.poll_interval = Duration::from_millis(25);
    Arc::new(Worker::new(runtime_config, registry).expect("worker config should be valid"))
}

async fn wait_for_completed(url: &str, wf_name: &str, min_count: i64) -> Vec<Uuid> {
    tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let mut conn = connect(url).await;
            let rows: Vec<Uuid> = harvest_workflow_executions::table
                .filter(harvest_workflow_executions::dsl::workflow_name.eq(wf_name))
                .filter(harvest_workflow_executions::dsl::state.eq("COMPLETED"))
                .select(harvest_workflow_executions::dsl::id)
                .load(&mut conn)
                .await
                .unwrap_or_default();
            if i64::try_from(rows.len()).unwrap_or(i64::MAX) >= min_count {
                return rows;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("timed out waiting for completed executions")
}

async fn tick(pool: &DbPool, registry: &Arc<HandlerRegistry>) {
    tick_once(
        pool.clone(),
        registry.clone(),
        Arc::new(DagCatalog::default()),
        Arc::new(vec![]),
        SchedulerMonitor::offline(),
    )
    .await
    .expect("tick_once must succeed");
}

// ── Tests ─────────────────────────────────────────────────────────────────────

/// The AC11 money test: create → run once → PATCH cron+input. The id stays
/// the same, and #488 carryover from the pre-edit run resolves on the next
/// fire. The next fire uses the new cadence and the new input.
#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn patch_preserves_identity_and_carryover_across_the_edit() {
    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let wf_name = "sched_upd_etl_wf";
    let registry = etl_registry(wf_name);
    let app = build_app(&pool, registry.clone());

    let id = create_schedule(&app, wf_name, json!({"input": {"env": "A"}})).await;

    // ── Run 1 under the pre-edit spec ────────────────────────────────────────
    arm_slot(&url, id, 300).await;
    tick(&pool, &registry).await;

    let worker = make_worker(registry.clone());
    let pool_clone = pool.clone();
    let worker_clone = worker.clone();
    let handle = tokio::spawn(async move { worker_clone.run(&pool_clone).await });

    let run1_ids = wait_for_completed(&url, wf_name, 1).await;
    assert_eq!(run1_ids.len(), 1);

    // AC9 baseline: a PATCH must write nothing to harvest_events.
    let mut conn = connect(&url).await;
    let events_before_patch: i64 = harvest_events::table
        .count()
        .get_result(&mut conn)
        .await
        .expect("count events before patch");

    // ── PATCH cron + input ───────────────────────────────────────────────────
    let (status, patched) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"schedule_expr": "interval:120", "input": {"env": "B"}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "patch must succeed: {patched}");
    assert_eq!(
        patched["id"].as_str(),
        Some(id.to_string().as_str()),
        "schedule_id must never change (AC11a)"
    );
    assert_eq!(patched["schedule_expr"], "interval:120");

    // AC9: zero harvest_events writes across the PATCH.
    let events_after_patch: i64 = harvest_events::table
        .count()
        .get_result(&mut conn)
        .await
        .expect("count events after patch");
    assert_eq!(
        events_after_patch, events_before_patch,
        "a schedule PATCH must never write to harvest_events (AC9)"
    );

    // GET /admin/schedules reflects the update immediately (AC10): not just
    // the expression — the recomputed next_run_at and the new input too.
    let (list_status, list) = get_json(&app, "/admin/schedules").await;
    assert_eq!(list_status, StatusCode::OK);
    let entry = list
        .as_array()
        .expect("list must be an array")
        .iter()
        .find(|e| e["id"].as_str() == Some(id.to_string().as_str()))
        .cloned()
        .expect("edited schedule must be listed");
    assert_eq!(entry["schedule_expr"], "interval:120");
    assert!(
        !entry["next_run_at"].is_null(),
        "the list must reflect a recomputed next_run_at (AC10): {entry}"
    );
    assert_eq!(
        entry["next_run_at"], patched["next_run_at"],
        "the list must reflect the same recomputed next_run_at the PATCH returned (AC10)"
    );
    assert_eq!(
        entry["workflow_input"],
        json!({"env": "B"}),
        "the list must reflect the edited input (AC10)"
    );

    // ── Run 2 under the post-edit spec ───────────────────────────────────────
    let t_before_tick2 = Timestamp::now();
    arm_slot(&url, id, 200).await;
    tick(&pool, &registry).await;
    let completed_ids = wait_for_completed(&url, wf_name, 2).await;
    let run2_id = *completed_ids.iter().find(|r| **r != run1_ids[0]).unwrap();

    let (run2_input, run2_output, run2_workflow_id): (Value, Option<Value>, String) =
        harvest_workflow_executions::table
            .find(run2_id)
            .select((
                harvest_workflow_executions::dsl::input,
                harvest_workflow_executions::dsl::output,
                harvest_workflow_executions::dsl::workflow_id,
            ))
            .first(&mut conn)
            .await
            .expect("load run 2");
    assert_eq!(
        run2_input,
        json!({"env": "B"}),
        "the post-edit fire must use the new input (AC11c)"
    );
    assert_eq!(
        run2_output,
        Some(json!({"value": 2})),
        "#488 carryover from the pre-edit run must resolve on the next fire (AC11b)"
    );
    assert!(
        run2_workflow_id.starts_with(&format!("sched:{id}:")),
        "the post-edit run must stay in the sched:{{schedule_id}}: workflow-id \
         namespace (AC6), got {run2_workflow_id}"
    );

    // AC11c: the advanced `next_run_at` must reflect the NEW 120 s interval.
    // Non-catchup dispatch advances to `next_run_after(schedule, tick_now)`,
    // which is tick_now + 120, with tick_now >= t_before_tick2. The OLD 60 s
    // interval gives tick_now + 60, which is below t_before_tick2 + 120
    // because the tick starts immediately.
    let row_after_run2 = load_schedule_row(&url, id).await;
    let advanced = row_after_run2
        .next_run_at
        .expect("next_run_at must be advanced after the fire");
    assert!(
        advanced >= t_before_tick2 + jiff::SignedDuration::from_secs(120),
        "the advanced next_run_at must be driven by the NEW 120s interval \
         (got {advanced}, tick started {t_before_tick2})"
    );
    assert!(
        advanced <= Timestamp::now() + jiff::SignedDuration::from_secs(121),
        "the advanced next_run_at must be ~tick_now + 120s, got {advanced}"
    );

    worker.shutdown();
    let _ = handle.await;
}

/// An invalid-cron PATCH returns 400 and leaves the row byte-for-byte
/// unchanged (`AC11d`, validate-before-commit).
#[tokio::test]
async fn invalid_cron_patch_returns_400_and_leaves_row_unchanged() {
    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let registry = etl_registry("sched_upd_badcron_wf");
    let app = build_app(&pool, registry);

    let id = create_schedule(&app, "sched_upd_badcron_wf", json!({})).await;
    let before = load_schedule_row(&url, id).await;

    let (status, body) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"schedule_expr": "cron:not a cron", "input": {"should": "not persist"}}),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "invalid cron must 400: {body}"
    );
    assert!(
        body.to_string().contains("schedule_expr"),
        "error must name the invalid field: {body}"
    );

    let after = load_schedule_row(&url, id).await;
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&before).unwrap(),
        "a rejected patch must write nothing"
    );
}

/// The workflow type is not editable: a body containing `workflow_name`
/// returns 400.
#[tokio::test]
async fn workflow_name_in_body_is_rejected_with_400() {
    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let registry = etl_registry("sched_upd_immutable_wf");
    let app = build_app(&pool, registry);

    let id = create_schedule(&app, "sched_upd_immutable_wf", json!({})).await;
    let before = load_schedule_row(&url, id).await;

    let (status, body) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"workflow_name": "some_other_wf"}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body.to_string().contains("workflow_name"),
        "error must explain workflow_name is not editable: {body}"
    );

    let after = load_schedule_row(&url, id).await;
    assert_eq!(
        after.workflow_name.as_deref(),
        Some("sched_upd_immutable_wf"),
        "workflow_name must be unchanged"
    );
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&before).unwrap()
    );
}

/// An unknown calendar name is rejected with 400 (mirrors the create path)
/// and writes nothing.
#[tokio::test]
async fn unknown_calendar_is_rejected_with_400() {
    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let registry = etl_registry("sched_upd_calendar_wf");
    let app = build_app(&pool, registry);

    let id = create_schedule(&app, "sched_upd_calendar_wf", json!({})).await;
    let before = load_schedule_row(&url, id).await;

    let (status, body) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"calendar": "does-not-exist"}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body.to_string().contains("does-not-exist"),
        "error must name the unknown calendar: {body}"
    );

    let after = load_schedule_row(&url, id).await;
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&before).unwrap()
    );
}

/// `PATCH`ing an unknown schedule id returns 404; a malformed id returns 400.
#[tokio::test]
async fn unknown_or_malformed_id_is_rejected() {
    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let registry = etl_registry("sched_upd_404_wf");
    let app = build_app(&pool, registry);

    let unknown = Uuid::new_v4();
    let (status, _) = patch_json(
        &app,
        format!("/admin/schedules/{unknown}"),
        json!({"jitter_secs": 5}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, _) = patch_json(&app, "/admin/schedules/not-a-uuid", json!({})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// A DAG schedule row is owned by `PATCH /dags/{dag_name}` — this route
/// rejects it with 400.
#[tokio::test]
async fn dag_schedule_row_is_rejected_with_400() {
    use harvest_schedules::dsl;

    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let registry = etl_registry("sched_upd_dagrow_wf");
    let app = build_app(&pool, registry);

    let dag_row_id = Uuid::new_v4();
    let mut conn = connect(&url).await;
    diesel::insert_into(harvest_schedules::table)
        .values((
            dsl::id.eq(dag_row_id),
            dsl::dag_name.eq("some_dag"),
            dsl::schedule_expr.eq("interval:60"),
            dsl::timezone.eq("UTC"),
            dsl::catchup.eq(false),
            dsl::max_active_runs.eq(1),
            dsl::is_paused.eq(false),
            dsl::jitter_secs.eq(0_i64),
            dsl::overlap_policy.eq("skip"),
            dsl::buffered_runs.eq(json!([])),
            dsl::buffer_all_max.eq(100),
            dsl::skip_policy.eq("skip"),
        ))
        .execute(&mut conn)
        .await
        .expect("insert dag schedule row");

    let (status, body) = patch_json(
        &app,
        format!("/admin/schedules/{dag_row_id}"),
        json!({"jitter_secs": 5}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body.to_string().contains("/dags/"),
        "error must point at the DAG patch route: {body}"
    );
}

/// A live fire claim (issue #350) returns 409 so the edit never races an
/// in-flight fire; once the claim lease expires the edit proceeds.
#[tokio::test]
async fn live_fire_claim_returns_409_until_expired() {
    use harvest_schedules::dsl;

    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let registry = etl_registry("sched_upd_claim_wf");
    let app = build_app(&pool, registry);

    let id = create_schedule(&app, "sched_upd_claim_wf", json!({})).await;

    let mut conn = connect(&url).await;
    diesel::update(harvest_schedules::table.find(id))
        .set((
            dsl::fire_claim_token.eq(Some(Uuid::new_v4())),
            dsl::fire_claimed_until
                .eq(Some(Timestamp::now() + jiff::SignedDuration::from_secs(25)).to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .expect("seed live claim");

    let (status, body) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"jitter_secs": 5}),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body.to_string().contains("firing"),
        "409 body must explain the schedule is firing right now: {body}"
    );

    // Expire the claim — the edit proceeds.
    diesel::update(harvest_schedules::table.find(id))
        .set(
            dsl::fire_claimed_until
                .eq(Some(Timestamp::now() - jiff::SignedDuration::from_secs(5)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("expire claim");

    let (status, patched) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"jitter_secs": 5}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["jitter_secs"], 5);
}

/// A successful PATCH writes a `schedule.update` audit row; a rejected PATCH
/// writes a failed one.
#[tokio::test]
async fn patch_writes_schedule_update_audit_rows() {
    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let registry = etl_registry("sched_upd_audit_wf");
    let app = build_app(&pool, registry);

    let id = create_schedule(&app, "sched_upd_audit_wf", json!({})).await;

    let (status, _) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"max_active_runs": 3}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let mut conn = connect(&url).await;
    let rows: Vec<(String, Option<String>)> = harvest_audit_log::table
        .filter(harvest_audit_log::dsl::operation.eq("schedule.update"))
        .select((
            harvest_audit_log::dsl::status,
            harvest_audit_log::dsl::target_id,
        ))
        .load(&mut conn)
        .await
        .expect("load audit rows");
    assert!(
        rows.iter()
            .any(|(s, t)| s == "succeeded" && t.as_deref() == Some(id.to_string().as_str())),
        "a succeeded schedule.update audit row must be recorded: {rows:?}"
    );

    let (status, _) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"schedule_expr": "cron:bogus cron"}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let rows: Vec<String> = harvest_audit_log::table
        .filter(harvest_audit_log::dsl::operation.eq("schedule.update"))
        .filter(harvest_audit_log::dsl::status.eq("failed"))
        .select(harvest_audit_log::dsl::status)
        .load(&mut conn)
        .await
        .expect("load failed audit rows");
    assert!(
        !rows.is_empty(),
        "a failed schedule.update audit row must be recorded for the rejected patch"
    );
}

/// Tri-state semantics over HTTP: explicit JSON `null` clears a nullable
/// field; absence leaves it unchanged. An empty body is a valid no-op.
#[tokio::test]
async fn explicit_null_clears_and_absence_preserves_nullable_fields() {
    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let registry = etl_registry("sched_upd_tristate_wf");
    let app = build_app(&pool, registry);

    let id = create_schedule(
        &app,
        "sched_upd_tristate_wf",
        json!({"end_at": "2030-01-01T00:00:00Z", "max_runs": 9}),
    )
    .await;

    // Absent fields are unchanged by an unrelated patch.
    let (status, patched) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"jitter_secs": 3}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["max_runs"], 9);
    assert_eq!(patched["end_at"], "2030-01-01T00:00:00Z");

    // Explicit null clears them.
    let (status, patched) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"end_at": null, "max_runs": null}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert!(
        patched["max_runs"].is_null(),
        "max_runs must be cleared: {patched}"
    );
    assert!(
        patched["end_at"].is_null(),
        "end_at must be cleared: {patched}"
    );

    // An empty body is a valid no-op returning the current entry.
    let (status, patched) = patch_json(&app, format!("/admin/schedules/{id}"), json!({})).await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["jitter_secs"], 3);
    let _ = load_schedule_row(&url, id).await;
}

/// Write-path coverage for each remaining AC2 field. Each PATCH round-trips
/// through the row. So a field that the merge or changeset drops cannot hide
/// behind the response echo.
#[allow(clippy::too_many_lines)]
#[tokio::test]
async fn patch_covers_every_editable_field_write_path() {
    use harvest_schedules::dsl;

    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let registry = etl_registry("sched_upd_fields_wf");
    let app = build_app(&pool, registry);

    let id = create_schedule(
        &app,
        "sched_upd_fields_wf",
        json!({"schedule_expr": "0 3 * * *", "overlap_policy": "buffer_all"}),
    )
    .await;

    // buffer_all_max: seed three buffered slots, tighten the cap to 2 and
    // assert the stored buffer is trimmed with it (#241 trim interaction).
    let mut conn = connect(&url).await;
    diesel::update(harvest_schedules::table.find(id))
        .set(dsl::buffered_runs.eq(json!([
            "2026-01-01T00:00:00Z",
            "2026-01-01T01:00:00Z",
            "2026-01-01T02:00:00Z"
        ])))
        .execute(&mut conn)
        .await
        .expect("seed buffered runs");
    let (status, patched) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"buffer_all_max": 2}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["buffer_all_max"], 2);
    assert_eq!(
        patched["buffered_count"], 2,
        "tightening buffer_all_max must trim the stored buffer: {patched}"
    );
    let row = load_schedule_row(&url, id).await;
    assert_eq!(row.buffer_all_max, 2);
    assert_eq!(
        row.buffered_runs.as_array().map(Vec::len),
        Some(2),
        "the stored buffered_runs must be trimmed to the new cap"
    );

    let (status, patched) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"queue_name": "edited-queue"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    let row = load_schedule_row(&url, id).await;
    assert_eq!(row.queue_name.as_deref(), Some("edited-queue"));

    let (status, patched) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"skip_policy": "run_next_business_day"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["skip_policy"], "run_next_business_day");
    let row = load_schedule_row(&url, id).await;
    assert_eq!(row.skip_policy, "run_next_business_day");

    // Legacy catchup bool (no catchup_policy stored → the bool governs).
    let (status, patched) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"catchup": true}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["catchup"], true);
    let row = load_schedule_row(&url, id).await;
    assert!(row.catchup, "legacy catchup bool must be persisted");
    assert!(
        row.catchup_policy.is_none(),
        "a legacy-bool edit must not mint an explicit catchup policy"
    );

    let (status, patched) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"consecutive_failure_limit": 4}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["consecutive_failure_limit"], 4);
    let row = load_schedule_row(&url, id).await;
    assert_eq!(row.consecutive_failure_limit, Some(4));

    // retry_policy: set…
    let (status, patched) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"retry_policy": {
            "max_attempts": 3,
            "initial_interval": {"secs": 1, "nanos": 0},
            "backoff_coefficient": 2.0,
            "max_interval": {"secs": 60, "nanos": 0},
            "non_retryable_errors": []
        }}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["retry_policy"]["max_attempts"], 3);
    let row = load_schedule_row(&url, id).await;
    assert_eq!(
        row.retry_policy
            .as_ref()
            .and_then(|v| v.get("max_attempts"))
            .and_then(Value::as_i64),
        Some(3),
        "retry_policy must be persisted"
    );

    // …and clear (explicit JSON null).
    let (status, patched) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"retry_policy": null}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert!(patched["retry_policy"].is_null());
    let row = load_schedule_row(&url, id).await;
    assert!(row.retry_policy.is_none(), "retry_policy must be cleared");

    // timezone-only PATCH on a cron schedule: the stored expression becomes
    // cron_tz:… AND next_run_at is recomputed (the cadence changed).
    let before = load_schedule_row(&url, id).await;
    assert_eq!(before.schedule_expr.as_deref(), Some("cron:0 3 * * *"));
    let (status, patched) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"timezone": "America/New_York"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(
        patched["schedule_expr"], "cron_tz:America/New_York:0 3 * * *",
        "a timezone-only patch must re-anchor the stored cron expression"
    );
    let row = load_schedule_row(&url, id).await;
    assert_eq!(
        row.schedule_expr.as_deref(),
        Some("cron_tz:America/New_York:0 3 * * *")
    );
    assert_eq!(row.timezone, "America/New_York");
    assert_ne!(
        row.next_run_at, before.next_run_at,
        "re-anchoring the cron timezone changes the cadence and must recompute next_run_at"
    );
    assert!(
        row.next_run_at.is_some(),
        "the re-anchored cron must have a next slot"
    );
}

/// A timezone-only PATCH on an interval schedule is a no-op (the timezone is
/// meaningless for interval cadence), mirroring the create path's semantics.
#[tokio::test]
async fn timezone_only_patch_is_noop_for_interval_schedules() {
    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let registry = etl_registry("sched_upd_tz_interval_wf");
    let app = build_app(&pool, registry);

    let id = create_schedule(&app, "sched_upd_tz_interval_wf", json!({})).await;
    let before = load_schedule_row(&url, id).await;

    let (status, patched) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"timezone": "Europe/Berlin"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    let after = load_schedule_row(&url, id).await;
    assert_eq!(
        after.schedule_expr.as_deref(),
        Some("interval:60"),
        "the interval cadence must be untouched"
    );
    assert_eq!(
        after.next_run_at, before.next_run_at,
        "a timezone no-op must preserve the pending next_run_at"
    );
    assert_eq!(
        after.timezone, "UTC",
        "interval schedules always store UTC (the timezone is ignored)"
    );
}

/// A `catchup_window_secs`-only PATCH re-windows a stored `window` catchup
/// policy (and leaves the mode as `window`).
#[tokio::test]
async fn catchup_window_only_patch_rewindows_stored_window_policy() {
    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let registry = etl_registry("sched_upd_rewindow_wf");
    let app = build_app(&pool, registry);

    let id = create_schedule(
        &app,
        "sched_upd_rewindow_wf",
        json!({"catchup_policy": "window", "catchup_window_secs": 3600}),
    )
    .await;
    let before = load_schedule_row(&url, id).await;
    assert_eq!(before.catchup_policy.as_deref(), Some("window"));
    assert_eq!(before.catchup_window_secs, Some(3600));

    let (status, patched) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"catchup_window_secs": 7200}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["catchup_policy_effective"], "window");
    assert_eq!(patched["catchup_window_secs"], 7200);
    let row = load_schedule_row(&url, id).await;
    assert_eq!(row.catchup_policy.as_deref(), Some("window"));
    assert_eq!(row.catchup_window_secs, Some(7200));
}

/// Invalid overlap/skip/catchup policy values are rejected with 400 and the
/// row is byte-for-byte unchanged.
#[tokio::test]
async fn invalid_policy_values_are_rejected_with_400_and_write_nothing() {
    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let registry = etl_registry("sched_upd_badpolicy_wf");
    let app = build_app(&pool, registry);

    let id = create_schedule(&app, "sched_upd_badpolicy_wf", json!({})).await;
    let before = load_schedule_row(&url, id).await;

    for (field, body) in [
        ("overlap_policy", json!({"overlap_policy": "bogus"})),
        ("skip_policy", json!({"skip_policy": "bogus"})),
        ("catchup_policy", json!({"catchup_policy": "bogus"})),
    ] {
        let (status, resp) = patch_json(&app, format!("/admin/schedules/{id}"), body).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "invalid {field} must 400: {resp}"
        );
        assert!(
            resp.to_string().contains(field),
            "the 400 must name the invalid field {field}: {resp}"
        );
        let after = load_schedule_row(&url, id).await;
        assert_eq!(
            serde_json::to_value(&after).unwrap(),
            serde_json::to_value(&before).unwrap(),
            "a rejected {field} patch must write nothing"
        );
    }
}

/// `deny_unknown_fields`: a typo'd field name is rejected with 400 rather
/// than silently deserializing to an all-`None` no-op body that 200s with a
/// SUCCEEDED audit row.
#[tokio::test]
async fn unknown_body_field_is_rejected_with_400_not_silently_ignored() {
    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let registry = etl_registry("sched_upd_typo_wf");
    let app = build_app(&pool, registry);

    let id = create_schedule(&app, "sched_upd_typo_wf", json!({})).await;
    let before = load_schedule_row(&url, id).await;

    let (status, body) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"scheduleexpr": "interval:30"}),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "a typo'd field must be rejected, not ignored: {body}"
    );
    assert!(
        body.to_string().contains("unknown field"),
        "the 400 must explain the unknown field: {body}"
    );

    let after = load_schedule_row(&url, id).await;
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&before).unwrap(),
        "a rejected body must write nothing"
    );
}

/// A timezone-only PATCH on a row with an unparseable stored expression returns
/// 400. The caller repairs it by sending `schedule_expr` explicitly. The PATCH
/// does not coerce the row to `manual` and set `next_run_at` to `NULL`. A
/// stored `"manual"` expression remains a legitimate timezone no-op.
#[tokio::test]
async fn timezone_only_patch_on_unparseable_stored_expr_returns_400() {
    use harvest_schedules::dsl;

    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let registry = etl_registry("sched_upd_corrupt_expr_wf");
    let app = build_app(&pool, registry);

    let id = create_schedule(&app, "sched_upd_corrupt_expr_wf", json!({})).await;
    let mut conn = connect(&url).await;
    diesel::update(harvest_schedules::table.find(id))
        .set(dsl::schedule_expr.eq(Some("interval:not-a-number")))
        .execute(&mut conn)
        .await
        .expect("corrupt the stored expression");
    let before = load_schedule_row(&url, id).await;

    let (status, body) = patch_json(
        &app,
        format!("/admin/schedules/{id}"),
        json!({"timezone": "America/New_York"}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(
        body.to_string().contains("unparseable"),
        "the 400 must explain the stored expression is unparseable: {body}"
    );
    let after = load_schedule_row(&url, id).await;
    assert_eq!(
        serde_json::to_value(&after).unwrap(),
        serde_json::to_value(&before).unwrap(),
        "the corrupt row must be left untouched (no lenient manual coercion)"
    );

    // A stored "manual" expression is parseable-by-convention: the timezone
    // edit is a documented no-op for it.
    let manual_registry = etl_registry("sched_upd_manual_tz_wf");
    let manual_app = build_app(&pool, manual_registry);
    let manual_id = create_schedule(
        &manual_app,
        "sched_upd_manual_tz_wf",
        json!({"schedule_expr": "manual"}),
    )
    .await;
    let (status, patched) = patch_json(
        &manual_app,
        format!("/admin/schedules/{manual_id}"),
        json!({"timezone": "America/New_York"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["schedule_expr"], "manual");
}

// ── Code-declared schedules (issue #2386) ─────────────────────────────────────

fn build_app_with_code_schedules(
    pool: &DbPool,
    registry: Arc<HandlerRegistry>,
    code: Vec<autumn_harvest::policy::WorkflowSchedule>,
) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    // Issue #1802: set the opt-out. This test exercises the handler, not auth.
    api_state.set_allow_unauthenticated_mutations(true);
    api_state.install_storage_pool(HarvestDbPool::from(pool.clone()));
    api_state.install(HarvestApiRuntime::new(
        registry,
        Arc::new(DagCatalog::default()),
        Arc::new(code),
        Some("scheduler-only".to_string()),
        vec!["default".to_string()],
        SchedulerMonitor::offline(),
        HarvestRetentionRuntime::disabled(RetentionConfig::default()),
        ShardRouter::single(),
    ));
    harvest_api_router(api_state)
}

async fn tick_with_code(
    pool: &DbPool,
    registry: &Arc<HandlerRegistry>,
    code: &[autumn_harvest::policy::WorkflowSchedule],
) {
    tick_once(
        pool.clone(),
        registry.clone(),
        Arc::new(DagCatalog::default()),
        Arc::new(code.to_vec()),
        SchedulerMonitor::offline(),
    )
    .await
    .expect("tick_once must succeed");
}

async fn schedule_id_for(url: &str, wf_name: &str) -> Uuid {
    use harvest_schedules::dsl;
    let mut conn = connect(url).await;
    harvest_schedules::table
        .filter(dsl::workflow_name.eq(wf_name))
        .select(dsl::id)
        .first(&mut conn)
        .await
        .expect("schedule row")
}

async fn override_count(url: &str) -> i64 {
    let mut conn = connect(url).await;
    autumn_harvest::schema::harvest_schedule_overrides::table
        .count()
        .get_result(&mut conn)
        .await
        .expect("count overrides")
}

/// Issue #2386 AC1 to AC3 and AC5, over HTTP. A patch of a code-declared
/// schedule writes an override. The tick keeps it, and a clear restores code.
#[tokio::test]
async fn code_declared_schedule_patch_writes_an_override_that_the_tick_keeps() {
    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let wf_name = "sched_override_code_wf";
    let registry = etl_registry(wf_name);
    let code = vec![autumn_harvest::policy::WorkflowSchedule::new(
        wf_name,
        autumn_harvest::policy::Schedule::Interval(Duration::from_secs(3600)),
    )];
    let app = build_app_with_code_schedules(&pool, registry.clone(), code.clone());
    tick_with_code(&pool, &registry, &code).await;
    let id = schedule_id_for(&url, wf_name).await;
    let route = format!("/admin/schedules/{id}");

    let (status, body) = patch_json(
        &app,
        route.clone(),
        json!({ "schedule_expr": "interval:60", "reason": "incident" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["schedule_expr"], "interval:60");
    assert_eq!(override_count(&url).await, 1);

    for _ in 0..3 {
        tick_with_code(&pool, &registry, &code).await;
    }
    assert_eq!(
        load_schedule_row(&url, id).await.schedule_expr.as_deref(),
        Some("interval:60"),
        "the tick must keep the override"
    );

    for bad in [
        json!({ "schedule_expr": "interval:0" }),
        // A clear stands alone: `timezone` would resolve against the override.
        json!({ "clear_override": true, "timezone": "Europe/Berlin" }),
    ] {
        let (status, body) = patch_json(&app, route.clone(), bad.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad} -> {body}");
    }
    assert_eq!(
        load_schedule_row(&url, id).await.schedule_expr.as_deref(),
        Some("interval:60"),
        "a rejected patch must leave the override in force"
    );

    let (status, body) = patch_json(&app, route, json!({ "clear_override": true })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["schedule_expr"], "interval:3600");
    assert_eq!(override_count(&url).await, 0);
}

/// The `schedule.update` audit rows of schedule `id`, as `(status, error)`,
/// oldest first.
async fn schedule_audit_rows(url: &str, id: Uuid) -> Vec<(String, Option<String>)> {
    let mut conn = connect(url).await;
    harvest_audit_log::table
        .filter(harvest_audit_log::dsl::operation.eq("schedule.update"))
        .filter(harvest_audit_log::dsl::target_id.eq(id.to_string()))
        .order(harvest_audit_log::dsl::occurred_at.asc())
        .select((
            harvest_audit_log::dsl::status,
            harvest_audit_log::dsl::error_summary,
        ))
        .load(&mut conn)
        .await
        .expect("load audit rows")
}

/// The stored input of the override of workflow schedule `wf_name`.
async fn stored_override_input(url: &str, wf_name: &str) -> Option<Value> {
    use autumn_harvest::schema::harvest_schedule_overrides::dsl;
    let mut conn = connect(url).await;
    dsl::harvest_schedule_overrides
        .filter(dsl::kind.eq("workflow"))
        .filter(dsl::name.eq(wf_name))
        .select(dsl::workflow_input)
        .first::<Option<Value>>(&mut conn)
        .await
        .optional()
        .expect("load the override input")
        .flatten()
}

/// The input override of a code-declared schedule, over HTTP. The patch
/// takes the input, the tick keeps it, and a clear restores the code input.
/// Each change writes one audit row.
#[tokio::test]
async fn code_declared_schedule_takes_an_input_override() {
    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let wf_name = "sched_override_input_wf";
    let registry = etl_registry(wf_name);
    let mut code_schedule = autumn_harvest::policy::WorkflowSchedule::new(
        wf_name,
        autumn_harvest::policy::Schedule::Interval(Duration::from_secs(3600)),
    );
    code_schedule.input = json!({ "env": "A" });
    let code = vec![code_schedule];
    let app = build_app_with_code_schedules(&pool, registry.clone(), code.clone());
    tick_with_code(&pool, &registry, &code).await;
    let id = schedule_id_for(&url, wf_name).await;
    let route = format!("/admin/schedules/{id}");

    let (status, body) = patch_json(
        &app,
        route.clone(),
        json!({ "input": { "env": "B" }, "reason": "INC-4821" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["workflow_input"], json!({ "env": "B" }));
    assert_eq!(
        stored_override_input(&url, wf_name).await,
        Some(json!({ "env": "B" })),
        "the identity codec stores the input as it is"
    );

    for _ in 0..2 {
        tick_with_code(&pool, &registry, &code).await;
    }
    assert_eq!(
        load_schedule_row(&url, id).await.workflow_input,
        Some(json!({ "env": "B" })),
        "the tick keeps the override input"
    );

    // A JSON null is an absent field. It keeps the stored input.
    let (status, body) = patch_json(
        &app,
        route.clone(),
        json!({ "input": null, "max_active_runs": 2 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["workflow_input"], json!({ "env": "B" }));
    assert_eq!(body["max_active_runs"], 2);

    // A refused patch writes nothing, and its audit row holds no input.
    let (status, body) = patch_json(
        &app,
        route.clone(),
        json!({ "input": { "secret": "AUDIT-LEAK-PROBE" }, "schedule_expr": "interval:0" }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(
        stored_override_input(&url, wf_name).await,
        Some(json!({ "env": "B" })),
        "a refused patch keeps the stored input"
    );

    let (status, body) = patch_json(&app, route.clone(), json!({ "clear_override": true })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["workflow_input"], json!({ "env": "A" }));
    assert_eq!(override_count(&url).await, 0);
    assert_eq!(stored_override_input(&url, wf_name).await, None);

    let audit = schedule_audit_rows(&url, id).await;
    assert_eq!(
        audit
            .iter()
            .map(|(status, _)| status.as_str())
            .collect::<Vec<_>>(),
        vec!["succeeded", "succeeded", "failed", "succeeded"],
        "each change writes one audit row: {audit:?}"
    );
    assert!(
        audit
            .iter()
            .all(|(_, error)| !error.as_deref().unwrap_or("").contains("AUDIT-LEAK-PROBE")),
        "an audit row never holds the input: {audit:?}"
    );
}

/// Issue #2386 AC4: a schedule made through the API keeps the row edit.
#[tokio::test]
async fn api_created_schedule_patch_edits_the_row_with_no_override() {
    let (url, _container) = setup_test_database_url().await;
    let pool = build_test_pool(&url);
    let wf_name = "sched_override_api_wf";
    let registry = etl_registry(wf_name);
    let app = build_app(&pool, registry);
    let id = create_schedule(&app, wf_name, json!({})).await;
    let route = format!("/admin/schedules/{id}");

    let (status, body) = patch_json(&app, route.clone(), json!({ "max_active_runs": 3 })).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["max_active_runs"], 3);
    assert_eq!(override_count(&url).await, 0);

    for bad in [
        json!({ "clear_override": true }),
        json!({ "max_active_runs": 4, "reason": "incident" }),
    ] {
        let (status, body) = patch_json(&app, route.clone(), bad.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad} -> {body}");
    }
    assert_eq!(load_schedule_row(&url, id).await.max_active_runs, 3);
}
