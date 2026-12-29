//! Integration tests for `GET /admin/usage` (issue #596).
//!
//! Seeds workflow executions and hand-inserted `harvest_events` rows with
//! explicit timestamps. The tests assert that the endpoint:
//!
//! - aggregates workflow starts, terminal outcomes, activity
//!   executions/failures and activity compute-seconds correctly;
//! - honors both `group_by` modes, including the `"(unattributed)"` bucket;
//! - enforces the window ceiling and merges across shards;
//! - degrades gracefully (never a 500) when a shard is unreachable.

use jiff_diesel::ToDiesel;
use std::collections::BTreeMap;

use autumn_harvest::models::{NewHarvestEvent, NewWorkflowExecution};
use autumn_harvest::shard::ShardedDbPool;
use autumn_harvest::types::{ExecutionId, ShardId};
use autumn_harvest::worker::DbPool;
use autumn_harvest_plugin::HarvestDbPool;
use autumn_harvest_plugin::api::{HarvestApiState, harvest_api_router};
use autumn_web::reexports::axum;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use diesel::prelude::*;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use jiff::{SignedDuration, Timestamp};
use serde_json::Value;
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

/// Keeps the database of one test alive. A drop removes it.
struct TestDb {
    /// A testcontainers Postgres. Its drop stops the container.
    _container: Option<ContainerAsync<Postgres>>,
    /// The admin URL and the name of a database on the cluster of
    /// `HARVEST_TEST_DATABASE_URL`.
    cluster: Option<(String, String)>,
}

impl Drop for TestDb {
    fn drop(&mut self) {
        let Some((admin_url, name)) = self.cluster.take() else {
            return;
        };
        // A drop cannot await, and it can run on a runtime thread. So a new
        // thread with its own runtime removes the database. The removal is
        // best effort, and it never fails the test.
        let _ = std::thread::spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                return;
            };
            rt.block_on(async {
                if let Ok(mut admin) =
                    <AsyncPgConnection as AsyncConnection>::establish(&admin_url).await
                {
                    let _ =
                        diesel::sql_query(format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"))
                            .execute(&mut admin)
                            .await;
                }
            });
        })
        .join();
    }
}

/// A fresh migrated database for one test.
///
/// Set `HARVEST_TEST_DATABASE_URL` to a Postgres URL to create the database on
/// that cluster. The drop of the returned [`TestDb`] removes that database.
/// Otherwise the test starts a testcontainers Postgres 16.
async fn setup_single_shard() -> (String, TestDb) {
    if let Ok(base_url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        let db = format!("harvest_usage_{}", Uuid::new_v4().simple());
        let mut admin = <AsyncPgConnection as AsyncConnection>::establish(&base_url)
            .await
            .expect("admin connect");
        diesel::sql_query(format!("CREATE DATABASE {db}"))
            .execute(&mut admin)
            .await
            .expect("create db");
        // From here, a failed step still removes the database.
        let guard = TestDb {
            _container: None,
            cluster: Some((base_url.clone(), db.clone())),
        };
        let (prefix, _) = base_url.rsplit_once('/').expect("a database segment");
        let url = format!("{prefix}/{db}");
        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&url)
            .await
            .expect("connect test db");
        diesel_async::SimpleAsyncConnection::batch_execute(
            &mut conn,
            &autumn_harvest::test_init_sql(),
        )
        .await
        .expect("migrate test db");
        return (url, guard);
    }
    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    let guard = TestDb {
        _container: Some(container),
        cluster: None,
    };
    (url, guard)
}

async fn setup_two_shards() -> ((String, String), ContainerAsync<Postgres>) {
    let container = Postgres::default()
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let admin_url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    let s0 = format!("harvest_shard_{}", Uuid::new_v4().simple());
    let s1 = format!("harvest_shard_{}", Uuid::new_v4().simple());

    let mut admin = <AsyncPgConnection as AsyncConnection>::establish(&admin_url)
        .await
        .expect("admin connect");
    for db in [&s0, &s1] {
        diesel::sql_query(format!("CREATE DATABASE {db}"))
            .execute(&mut admin)
            .await
            .expect("create db");
    }
    let url0 = format!("postgres://postgres:postgres@{host}:{port}/{s0}");
    let url1 = format!("postgres://postgres:postgres@{host}:{port}/{s1}");
    for url in [&url0, &url1] {
        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(url)
            .await
            .expect("shard connect");
        diesel_async::SimpleAsyncConnection::batch_execute(
            &mut conn,
            &autumn_harvest::test_init_sql(),
        )
        .await
        .expect("migrate shard");
    }
    ((url0, url1), container)
}

fn build_pool(url: &str) -> DbPool {
    let manager =
        diesel_async::pooled_connection::AsyncDieselConnectionManager::<AsyncPgConnection>::new(
            url,
        );
    deadpool::managed::Pool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool")
}

fn build_app(storage: HarvestDbPool) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(storage);
    harvest_api_router(api_state)
}

fn build_app_with_max_groups(storage: HarvestDbPool, max_groups: usize) -> HarvestApiApp {
    let api_state = HarvestApiState::new();
    api_state.set_admin_auth_boundary(true);
    api_state.install_storage_pool(storage);
    api_state.set_usage_max_groups(max_groups);
    harvest_api_router(api_state)
}

fn single_app(url: &str) -> HarvestApiApp {
    build_app(HarvestDbPool::from(build_pool(url)))
}

fn two_shard_storage(url0: &str, url1: &str) -> HarvestDbPool {
    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(url0));
    pools.insert(ShardId::new(1), build_pool(url1));
    HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0)))
}

async fn get_json(app: &HarvestApiApp, uri: &str) -> (StatusCode, Value) {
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
        .expect("request");
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let json = serde_json::from_slice(&body).unwrap_or(Value::Null);
    (status, json)
}

/// Seed one workflow execution on `url`/`shard`, forcing `state`,
/// `started_at`/`completed_at`, and (optionally) `search_attrs`.
#[allow(clippy::too_many_arguments)]
async fn seed_execution(
    url: &str,
    shard: i32,
    workflow_name: &str,
    state: &str,
    started_at: Timestamp,
    completed_at: Option<Timestamp>,
    search_attrs: Option<Value>,
) -> Uuid {
    use autumn_harvest::schema::harvest_workflow_executions::dsl;

    let exec_id = ExecutionId::new_for_shard(ShardId::new(shard));
    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(url)
        .await
        .expect("connect");
    let wf_id = format!("{workflow_name}-{}", Uuid::new_v4().simple());
    let row = NewWorkflowExecution {
        quota_key: None,
        continued_from_exec_id: None,
        first_exec_id: None,
        id: exec_id.as_uuid(),
        workflow_name,
        workflow_id: &wf_id,
        run_id: Uuid::new_v4(),
        shard_id: shard,
        input: serde_json::json!({}).into(),
        parent_id: None,
        queue_name: "default",
        execution_timeout: None,
        deadline_at: None,
        chain_execution_timeout: None,
        chain_deadline_at: None,
        memo: None,
        search_attrs: search_attrs.clone(),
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
        .expect("insert");

    diesel::update(dsl::harvest_workflow_executions.filter(dsl::id.eq(exec_id.as_uuid())))
        .set((
            dsl::state.eq(state),
            dsl::started_at.eq(started_at.to_diesel()),
            dsl::completed_at.eq(completed_at.to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .expect("force state");
    exec_id.as_uuid()
}

/// Insert an `ActivityStarted`/`ActivityCompleted`/`ActivityFailed`/`ActivityTimedOut`
/// event on `exec_id` at an explicit `timestamp`, mirroring the adjacently-tagged
/// `WorkflowEvent` JSON shape (`{"type": .., "data": {"activity_id": ..}}`).
async fn seed_activity_event(
    url: &str,
    exec_id: Uuid,
    event_id: i32,
    event_type: &str,
    activity_id: Uuid,
    timestamp: Timestamp,
) {
    use autumn_harvest::schema::harvest_events::dsl;

    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(url)
        .await
        .expect("connect");
    let event_data = serde_json::json!({
        "type": event_type,
        "data": { "activity_id": activity_id.to_string() }
    });
    let row = NewHarvestEvent {
        workflow_exec_id: exec_id,
        event_id,
        event_type,
        event_data,
    };
    diesel::insert_into(autumn_harvest::schema::harvest_events::table)
        .values(&row)
        .execute(&mut conn)
        .await
        .expect("insert event");
    autumn_harvest::append_only::with_guard_off(&mut conn, async |c| {
        diesel::update(
            dsl::harvest_events
                .filter(dsl::workflow_exec_id.eq(exec_id))
                .filter(dsl::event_id.eq(event_id)),
        )
        .set(dsl::timestamp.eq(timestamp.to_diesel()))
        .execute(c)
        .await
    })
    .await
    .expect("force event timestamp");
}

#[tokio::test]
async fn empty_fleet_returns_complete_zero_groups() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();
    let (status, body) = get_json(
        &app,
        &format!(
            "/admin/usage?from={}&to={}",
            autumn_harvest::time::rfc3339_opts(
                now - SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now,
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    wire_contract::usage_shape(&body);
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "complete");
    assert_eq!(body["groups"].as_array().unwrap().len(), 0);
    assert_eq!(
        body["unavailable_shards"].as_array().unwrap().as_slice(),
        [] as [serde_json::Value; 0]
    );
}

#[tokio::test]
async fn missing_from_is_bad_request() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let (status, _) = get_json(&app, "/admin/usage?to=2026-01-01T00:00:00Z").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn window_wider_than_ceiling_is_bad_request_naming_ceiling() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let (status, body) = get_json(
        &app,
        "/admin/usage?from=2026-01-01T00:00:00Z&to=2026-06-01T00:00:00Z",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let msg = body.get("detail").and_then(Value::as_str).unwrap_or("");
    assert!(msg.contains("90"), "error should name the ceiling: {msg}");
}

/// Insert a `WorkflowCompleted`/`WorkflowFailed`/`WorkflowCancelled`/
/// `WorkflowExecutionTimedOut` event on `exec_id` at an explicit
/// `timestamp`, mirroring the adjacently-tagged `WorkflowEvent` JSON shape.
/// The usage query only inspects `event_type`, so a minimal empty `data`
/// object is sufficient.
async fn seed_terminal_event(
    url: &str,
    exec_id: Uuid,
    event_id: i32,
    event_type: &str,
    timestamp: Timestamp,
) {
    use autumn_harvest::schema::harvest_events::dsl;

    let mut conn = <AsyncPgConnection as AsyncConnection>::establish(url)
        .await
        .expect("connect");
    let event_data = serde_json::json!({
        "type": event_type,
        "data": {}
    });
    let row = NewHarvestEvent {
        workflow_exec_id: exec_id,
        event_id,
        event_type,
        event_data,
    };
    diesel::insert_into(autumn_harvest::schema::harvest_events::table)
        .values(&row)
        .execute(&mut conn)
        .await
        .expect("insert event");
    autumn_harvest::append_only::with_guard_off(&mut conn, async |c| {
        diesel::update(
            dsl::harvest_events
                .filter(dsl::workflow_exec_id.eq(exec_id))
                .filter(dsl::event_id.eq(event_id)),
        )
        .set(dsl::timestamp.eq(timestamp.to_diesel()))
        .execute(c)
        .await
    })
    .await
    .expect("force event timestamp");
}

#[tokio::test]
async fn default_group_by_is_workflow_name_and_counts_starts() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();

    seed_execution(&url, 0, "onboarding", "RUNNING", now, None, None).await;
    seed_execution(&url, 0, "onboarding", "RUNNING", now, None, None).await;
    seed_execution(&url, 0, "billing", "RUNNING", now, None, None).await;

    let (status, body) = get_json(
        &app,
        &format!(
            "/admin/usage?from={}&to={}",
            autumn_harvest::time::rfc3339_opts(
                now - SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now + SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let groups = body["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 2);
    let onboarding = groups.iter().find(|g| g["group"] == "onboarding").unwrap();
    assert_eq!(onboarding["workflow_starts"], 2);
}

#[tokio::test]
async fn terminal_outcomes_counted_by_durable_terminal_events() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();
    let started = now - SignedDuration::from_hours(2);

    let completed_id =
        seed_execution(&url, 0, "onboarding", "COMPLETED", started, Some(now), None).await;
    seed_terminal_event(&url, completed_id, 1, "WorkflowCompleted", now).await;

    let failed_id = seed_execution(&url, 0, "onboarding", "FAILED", started, Some(now), None).await;
    seed_terminal_event(&url, failed_id, 1, "WorkflowFailed", now).await;

    let cancelled_id =
        seed_execution(&url, 0, "onboarding", "CANCELLED", started, Some(now), None).await;
    seed_terminal_event(&url, cancelled_id, 1, "WorkflowCancelled", now).await;

    let timed_out_id =
        seed_execution(&url, 0, "onboarding", "TIMED_OUT", started, Some(now), None).await;
    seed_terminal_event(&url, timed_out_id, 1, "WorkflowExecutionTimedOut", now).await;

    let (status, body) = get_json(
        &app,
        &format!(
            "/admin/usage?from={}&to={}",
            autumn_harvest::time::rfc3339_opts(
                now - SignedDuration::from_mins(30),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now + SignedDuration::from_mins(30),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let groups = body["groups"].as_array().unwrap();
    let onboarding = groups.iter().find(|g| g["group"] == "onboarding").unwrap();
    assert_eq!(onboarding["completed"], 1);
    assert_eq!(onboarding["failed"], 1);
    assert_eq!(onboarding["cancelled"], 1);
    assert_eq!(onboarding["timed_out"], 1);
    // These executions started outside the query window, so they must not
    // be double-counted as workflow_starts.
    assert_eq!(onboarding["workflow_starts"], 0);
}

#[tokio::test]
async fn redriven_failure_still_counted_in_the_window_it_occurred() {
    // Locks in the PR #895 fix: usage-report terminal outcomes are
    // immutable historical facts derived from durable events, not mutable
    // row-state snapshots. A DLQ redrive (reactivate_failed_execution)
    // clears a FAILED row's state/completed_at. It never rewrites or removes
    // the original WorkflowFailed event. So a report re-run over the window of
    // the failure must still show it.
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();
    let started = now - SignedDuration::from_hours(2);

    let exec_id = seed_execution(&url, 0, "onboarding", "FAILED", started, Some(now), None).await;
    seed_terminal_event(&url, exec_id, 1, "WorkflowFailed", now).await;

    // Simulate a redrive as reactivate_failed_execution does it: the row flips
    // back to RUNNING and completed_at is cleared. The recorded WorkflowFailed
    // event stays untouched.
    {
        use autumn_harvest::schema::harvest_workflow_executions::dsl;
        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(&url)
            .await
            .expect("connect");
        diesel::update(dsl::harvest_workflow_executions.filter(dsl::id.eq(exec_id)))
            .set((
                dsl::state.eq("RUNNING"),
                dsl::completed_at.eq(None::<jiff_diesel::Timestamp>),
            ))
            .execute(&mut conn)
            .await
            .expect("simulate redrive");
    }

    let (status, body) = get_json(
        &app,
        &format!(
            "/admin/usage?from={}&to={}",
            autumn_harvest::time::rfc3339_opts(
                now - SignedDuration::from_mins(30),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now + SignedDuration::from_mins(30),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let groups = body["groups"].as_array().unwrap();
    let onboarding = groups.iter().find(|g| g["group"] == "onboarding").unwrap();
    assert_eq!(
        onboarding["failed"], 1,
        "the historical WorkflowFailed event must still be counted after redrive clears the row"
    );
}

#[tokio::test]
async fn terminated_execution_reusing_workflow_cancelled_event_is_not_counted_as_cancelled() {
    // terminate_workflow_execution (issue #504) reuses the same
    // WorkflowCancelled event type as a genuine cancel (no new event
    // variant) but seals the row to TERMINATED, not CANCELLED. The
    // `cancelled` counter must not conflate the two.
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();
    let started = now - SignedDuration::from_hours(2);

    let exec_id = seed_execution(
        &url,
        0,
        "onboarding",
        "TERMINATED",
        started,
        Some(now),
        None,
    )
    .await;
    seed_terminal_event(&url, exec_id, 1, "WorkflowCancelled", now).await;

    let (status, body) = get_json(
        &app,
        &format!(
            "/admin/usage?from={}&to={}",
            autumn_harvest::time::rfc3339_opts(
                now - SignedDuration::from_mins(30),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now + SignedDuration::from_mins(30),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let groups = body["groups"].as_array().unwrap();
    if let Some(onboarding) = groups.iter().find(|g| g["group"] == "onboarding") {
        assert_eq!(onboarding["cancelled"], 0);
    }
}

#[tokio::test]
async fn reset_terminated_cancelled_execution_still_counted_as_cancelled() {
    // PR #895: a DAG retry/reset with allow_terminal_source can seal a
    // CANCELLED source execution to TERMINATED (reset.rs's sealable_states).
    // That reset also appends WorkflowResetTerminated on the source execution.
    // A genuine terminate never does. So the cancelled counter must keep
    // counting the original WorkflowCancelled event after the row leaves
    // CANCELLED.
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();
    let started = now - SignedDuration::from_hours(2);

    let exec_id = seed_execution(
        &url,
        0,
        "onboarding",
        "TERMINATED",
        started,
        Some(now),
        None,
    )
    .await;
    seed_terminal_event(&url, exec_id, 1, "WorkflowCancelled", now).await;
    seed_terminal_event(
        &url,
        exec_id,
        2,
        "WorkflowResetTerminated",
        now + SignedDuration::from_mins(5),
    )
    .await;

    let (status, body) = get_json(
        &app,
        &format!(
            "/admin/usage?from={}&to={}",
            autumn_harvest::time::rfc3339_opts(
                now - SignedDuration::from_mins(30),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now + SignedDuration::from_mins(30),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let groups = body["groups"].as_array().unwrap();
    let onboarding = groups.iter().find(|g| g["group"] == "onboarding").unwrap();
    assert_eq!(
        onboarding["cancelled"], 1,
        "the historical cancellation must survive the later reset seal"
    );
}

#[tokio::test]
async fn external_activity_timeout_without_a_start_is_not_counted_as_failed() {
    // PR #895: enforce_external_task_timeouts appends ActivityTimedOut for
    // external activities that never emit ActivityStarted. They are dispatched
    // via ActivityAwaitingExternal, and no worker claims them.
    // activity_executions_failed must require a matching start, as
    // activity_compute_seconds already does.
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();
    let started = now - SignedDuration::from_hours(1);

    let exec_id = seed_execution(&url, 0, "onboarding", "RUNNING", started, None, None).await;
    let activity_id = Uuid::new_v4();
    seed_activity_event(
        &url,
        exec_id,
        1,
        "ActivityTimedOut",
        activity_id,
        started + SignedDuration::from_mins(10),
    )
    .await;

    let (status, body) = get_json(
        &app,
        &format!(
            "/admin/usage?from={}&to={}",
            autumn_harvest::time::rfc3339_opts(
                started - SignedDuration::from_mins(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now + SignedDuration::from_mins(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let groups = body["groups"].as_array().unwrap();
    let onboarding = groups.iter().find(|g| g["group"] == "onboarding").unwrap();
    assert_eq!(
        onboarding["activity_executions_failed"], 0,
        "an ActivityTimedOut with no matching ActivityStarted must not be counted as a failure"
    );
    assert_eq!(onboarding["activity_compute_seconds"], 0.0);
}

#[tokio::test]
async fn search_attr_group_by_buckets_missing_key_as_unattributed() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();

    seed_execution(
        &url,
        0,
        "onboarding",
        "RUNNING",
        now,
        None,
        Some(serde_json::json!({"tenant_id": "acme"})),
    )
    .await;
    seed_execution(
        &url,
        0,
        "onboarding",
        "RUNNING",
        now,
        None,
        Some(serde_json::json!({"tenant_id": "acme"})),
    )
    .await;
    seed_execution(&url, 0, "onboarding", "RUNNING", now, None, None).await;

    let (status, body) = get_json(
        &app,
        &format!(
            "/admin/usage?from={}&to={}&group_by=search_attr:tenant_id",
            autumn_harvest::time::rfc3339_opts(
                now - SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now + SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let groups = body["groups"].as_array().unwrap();
    let acme = groups.iter().find(|g| g["group"] == "acme").unwrap();
    assert_eq!(acme["workflow_starts"], 2);
    let unattributed = groups
        .iter()
        .find(|g| g["group"] == "(unattributed)")
        .unwrap();
    assert_eq!(unattributed["workflow_starts"], 1);
}

#[tokio::test]
async fn retried_activity_counts_two_executions_one_failure_final_attempt_compute() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();
    let started = now - SignedDuration::from_hours(1);

    let exec_id = seed_execution(&url, 0, "onboarding", "RUNNING", started, None, None).await;
    let activity_id = Uuid::new_v4();

    // Attempt 1: starts, then fails without a terminal event (mid-retry —
    // the engine does not append ActivityFailed for a non-final attempt).
    let attempt1_start = started + SignedDuration::from_mins(1);
    seed_activity_event(
        &url,
        exec_id,
        1,
        "ActivityStarted",
        activity_id,
        attempt1_start,
    )
    .await;

    // Attempt 2 (final, retries exhausted): starts, then a terminal
    // ActivityFailed 10 seconds later.
    let attempt2_start = started + SignedDuration::from_mins(5);
    let attempt2_terminal = attempt2_start + SignedDuration::from_secs(10);
    seed_activity_event(
        &url,
        exec_id,
        2,
        "ActivityStarted",
        activity_id,
        attempt2_start,
    )
    .await;
    seed_activity_event(
        &url,
        exec_id,
        3,
        "ActivityFailed",
        activity_id,
        attempt2_terminal,
    )
    .await;

    let (status, body) = get_json(
        &app,
        &format!(
            "/admin/usage?from={}&to={}",
            autumn_harvest::time::rfc3339_opts(
                started - SignedDuration::from_mins(5),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now + SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let groups = body["groups"].as_array().unwrap();
    let onboarding = groups.iter().find(|g| g["group"] == "onboarding").unwrap();
    assert_eq!(
        onboarding["activity_executions"], 2,
        "two ActivityStarted events (one per attempt)"
    );
    assert_eq!(
        onboarding["activity_executions_failed"], 1,
        "only the terminal ActivityFailed counts"
    );
    let compute_seconds = onboarding["activity_compute_seconds"].as_f64().unwrap();
    assert!(
        (compute_seconds - 10.0).abs() < 0.01,
        "compute-seconds should reflect only the final attempt's 10s span, got {compute_seconds}"
    );
}

#[tokio::test]
async fn completed_activity_contributes_compute_seconds_but_not_failure_count() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();
    let started = now - SignedDuration::from_hours(1);

    let exec_id = seed_execution(&url, 0, "onboarding", "RUNNING", started, None, None).await;
    let activity_id = Uuid::new_v4();
    let start_ts = started + SignedDuration::from_mins(1);
    let terminal_ts = start_ts + SignedDuration::from_secs(5);
    seed_activity_event(&url, exec_id, 1, "ActivityStarted", activity_id, start_ts).await;
    seed_activity_event(
        &url,
        exec_id,
        2,
        "ActivityCompleted",
        activity_id,
        terminal_ts,
    )
    .await;

    let (status, body) = get_json(
        &app,
        &format!(
            "/admin/usage?from={}&to={}",
            autumn_harvest::time::rfc3339_opts(
                started - SignedDuration::from_mins(5),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now + SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let groups = body["groups"].as_array().unwrap();
    let onboarding = groups.iter().find(|g| g["group"] == "onboarding").unwrap();
    assert_eq!(onboarding["activity_executions"], 1);
    assert_eq!(onboarding["activity_executions_failed"], 0);
    let compute_seconds = onboarding["activity_compute_seconds"].as_f64().unwrap();
    assert!((compute_seconds - 5.0).abs() < 0.01);
}

#[tokio::test]
async fn merges_across_shards() {
    let ((url0, url1), _c) = setup_two_shards().await;
    let app = build_app(two_shard_storage(&url0, &url1));
    let now = Timestamp::now();

    seed_execution(&url0, 0, "onboarding", "RUNNING", now, None, None).await;
    seed_execution(&url1, 1, "onboarding", "RUNNING", now, None, None).await;

    let (status, body) = get_json(
        &app,
        &format!(
            "/admin/usage?from={}&to={}",
            autumn_harvest::time::rfc3339_opts(
                now - SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now + SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "complete");
    let groups = body["groups"].as_array().unwrap();
    let onboarding = groups.iter().find(|g| g["group"] == "onboarding").unwrap();
    assert_eq!(
        onboarding["workflow_starts"], 2,
        "summed across both shards"
    );
}

#[tokio::test]
async fn one_shard_down_is_partial_not_500() {
    let ((url0, url1), _c) = setup_two_shards().await;
    let now = Timestamp::now();
    seed_execution(&url0, 0, "onboarding", "RUNNING", now, None, None).await;

    // Point shard 1 at a database that does not exist so its pool fails.
    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(
        ShardId::new(1),
        build_pool(&url1.replace("harvest_shard_", "missing_db_")),
    );
    let storage = HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0)));
    let app_partial = build_app(storage);

    let (status, body) = get_json(
        &app_partial,
        &format!(
            "/admin/usage?from={}&to={}",
            autumn_harvest::time::rfc3339_opts(
                now - SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now + SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "a down shard must not 500");
    assert_eq!(body["status"], "partial");
    let groups = body["groups"].as_array().unwrap();
    let onboarding = groups.iter().find(|g| g["group"] == "onboarding").unwrap();
    assert_eq!(
        onboarding["workflow_starts"], 1,
        "healthy shard still flows through"
    );
    let unavailable = body["unavailable_shards"].as_array().unwrap();
    assert_eq!(unavailable.len(), 1);
    assert_eq!(unavailable[0]["shard_id"], 1);
    assert_ne!(unavailable[0]["reason"].as_str().unwrap(), "");
}

#[tokio::test]
async fn search_attr_value_literally_unattributed_merges_with_missing_key() {
    // Locks in the documented limitation (issue #596). A search_attrs value
    // that literally equals the "(unattributed)" sentinel looks the same as a
    // missing key. Both merge into the same group. This is an accepted,
    // documented limitation, not a defect (see the module doc in
    // crates/autumn-harvest/src/usage.rs).
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();

    seed_execution(&url, 0, "onboarding", "RUNNING", now, None, None).await;
    seed_execution(
        &url,
        0,
        "onboarding",
        "RUNNING",
        now,
        None,
        Some(serde_json::json!({"tenant_id": "(unattributed)"})),
    )
    .await;

    let (status, body) = get_json(
        &app,
        &format!(
            "/admin/usage?from={}&to={}&group_by=search_attr:tenant_id",
            autumn_harvest::time::rfc3339_opts(
                now - SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now + SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let groups = body["groups"].as_array().unwrap();
    assert_eq!(
        groups.len(),
        1,
        "the missing-key execution and the literal-'(unattributed)'-value execution merge into one group"
    );
    let unattributed = groups
        .iter()
        .find(|g| g["group"] == "(unattributed)")
        .unwrap();
    assert_eq!(unattributed["workflow_starts"], 2);
}

#[tokio::test]
async fn group_count_over_cap_is_413_naming_the_cap() {
    let (url, _c) = setup_single_shard().await;
    let now = Timestamp::now();

    for i in 0..3 {
        seed_execution(&url, 0, &format!("wf_{i}"), "RUNNING", now, None, None).await;
    }

    let app = build_app_with_max_groups(HarvestDbPool::from(build_pool(&url)), 2);
    let (status, body) = get_json(
        &app,
        &format!(
            "/admin/usage?from={}&to={}",
            autumn_harvest::time::rfc3339_opts(
                now - SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now + SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let detail = body.get("detail").and_then(Value::as_str).unwrap_or("");
    assert!(detail.contains('2'), "error should name the cap: {detail}");
    assert!(
        detail.contains('3'),
        "error should name the group count: {detail}"
    );
}

#[tokio::test]
async fn group_count_far_over_cap_is_still_413_via_bounded_shard_query() {
    // PR #895: the 413 cap must bound the shard query itself with a LIMIT,
    // not just the merged response. A shard with far more distinct groups
    // than the cap must not materialize them all before the check runs.
    // Seeds well over cap+1 groups on one shard. The report must still fail
    // loudly, not succeed silently or hang.
    let (url, _c) = setup_single_shard().await;
    let now = Timestamp::now();

    for i in 0..10 {
        seed_execution(&url, 0, &format!("wf_{i}"), "RUNNING", now, None, None).await;
    }

    let app = build_app_with_max_groups(HarvestDbPool::from(build_pool(&url)), 2);
    let (status, body) = get_json(
        &app,
        &format!(
            "/admin/usage?from={}&to={}",
            autumn_harvest::time::rfc3339_opts(
                now - SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                now + SignedDuration::from_hours(1),
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let detail = body.get("detail").and_then(Value::as_str).unwrap_or("");
    assert!(detail.contains('2'), "error should name the cap: {detail}");
}

/// Real-worker twins of the SQLite usage tests in
/// `sqlite_plugin/admin_read_parity.rs`. A worker runs each activity, so the
/// engine writes each event. No test hand-inserts a row.
// The `#[activity]` macro reads its unused input through an underscore binding.
#[allow(clippy::used_underscore_binding)]
mod real_worker {
    use std::sync::Arc;
    use std::time::Duration;

    use autumn_harvest::builder::WorkerConfig;
    use autumn_harvest::policy::RetryPolicy;
    use autumn_harvest::prelude::*;
    use autumn_harvest::types::{ExecutionId, ShardId};
    use autumn_harvest::worker::{HandlerRegistry, Worker, WorkerRuntimeConfig};
    use autumn_harvest::{StartWorkflowParams, start_or_load_workflow_execution};
    use diesel::prelude::*;
    use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
    use jiff::{SignedDuration, Timestamp};
    use serde_json::{Value, json};

    use super::{build_pool, get_json, setup_single_shard, single_app};

    /// Sleeps 50 ms, then returns its input. The sleep gives the attempt a
    /// measurable span.
    #[activity]
    async fn pause_briefly(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
        tokio::time::sleep(Duration::from_millis(50)).await;
        Ok(n)
    }

    /// Sleeps 20 ms, then fails on each of its two attempts.
    #[activity(retry = RetryPolicy::fixed(2, Duration::from_millis(10)).with_jitter(autumn_harvest::policy::JitterPolicy::None))]
    async fn always_refuse(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
        tokio::time::sleep(Duration::from_millis(20)).await;
        Err("the downstream refuses".to_owned())
    }

    /// Runs `pause_briefly` once, then completes.
    #[workflow]
    async fn metered_run(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
        ctx.execute_activity(&pause_briefly_info(), n)
            .await
            .map_err(|error| error.to_string())
    }

    /// Runs `always_refuse` until its retries run out, then fails.
    #[workflow]
    async fn doomed_run(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
        ctx.execute_activity(&always_refuse_info(), n)
            .await
            .map_err(|error| error.to_string())
    }

    /// Start `name` on `url`, run a worker until the run is `state`, and stop
    /// the worker.
    async fn run_to_state(url: &str, name: &'static str, state: &str) {
        let registry = Arc::new(HandlerRegistry::new(
            workflows![metered_run, doomed_run],
            activities![pause_briefly, always_refuse],
        ));
        let mut config = WorkerRuntimeConfig::from(WorkerConfig::default());
        "usage-worker".clone_into(&mut config.worker_id);
        config.poll_interval = Duration::from_millis(25);
        config.shard_assignments = vec![ShardId::new(0)];
        let worker = Arc::new(Worker::new(config, registry).expect("a valid worker"));
        let pool = build_pool(url);
        let task = tokio::spawn({
            let worker = Arc::clone(&worker);
            async move { worker.run(&pool).await }
        });

        let mut conn = <AsyncPgConnection as AsyncConnection>::establish(url)
            .await
            .expect("connect");
        let exec_id = ExecutionId::new_for_shard(ShardId::new(0));
        start_or_load_workflow_execution(
            &mut conn,
            StartWorkflowParams::new(name, name, exec_id, json!(1), "default"),
            None,
        )
        .await
        .expect("start");

        let reached = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let current: String = autumn_harvest::schema::harvest_workflow_executions::table
                    .find(exec_id.as_uuid())
                    .select(autumn_harvest::schema::harvest_workflow_executions::state)
                    .first(&mut conn)
                    .await
                    .expect("load state");
                if current == state {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        worker.shutdown();
        let _ = task.await;
        reached.unwrap_or_else(|_| panic!("{name} did not reach {state}"));
    }

    /// The usage group `name` of the window from one hour ago to one hour
    /// ahead.
    async fn usage_group(url: &str, name: &str) -> Value {
        let now = Timestamp::now();
        let at = |t: Timestamp| {
            autumn_harvest::time::rfc3339_opts(t, autumn_harvest::time::SecondsFormat::Secs, true)
        };
        let (status, body) = get_json(
            &single_app(url),
            &format!(
                "/admin/usage?from={}&to={}",
                at(now - SignedDuration::from_hours(1)),
                at(now + SignedDuration::from_hours(1))
            ),
        )
        .await;
        assert_eq!(status, super::StatusCode::OK, "{body}");
        body["groups"]
            .as_array()
            .expect("groups")
            .iter()
            .find(|group| group["group"] == name)
            .cloned()
            .unwrap_or_else(|| panic!("no group {name}: {body}"))
    }

    /// One completed attempt counts one execution and no failure. Its compute
    /// time covers the 50 ms sleep of the body.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_real_completed_activity_counts_one_execution_and_its_span() {
        let (url, _c) = setup_single_shard().await;
        run_to_state(&url, "metered_run", "COMPLETED").await;

        let group = usage_group(&url, "metered_run").await;
        assert_eq!(group["completed"], json!(1), "{group}");
        assert_eq!(group["activity_executions"], json!(1), "{group}");
        assert_eq!(group["activity_executions_failed"], json!(0), "{group}");
        let seconds = group["activity_compute_seconds"]
            .as_f64()
            .unwrap_or_default();
        assert!(seconds >= 0.05, "the span covers the sleep: {group}");
    }

    /// Each of the two attempts counts one execution. Only the terminal
    /// failure counts as failed, and its span covers the sleep of the final
    /// attempt.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_real_retried_failing_activity_counts_each_attempt_and_one_failure() {
        let (url, _c) = setup_single_shard().await;
        run_to_state(&url, "doomed_run", "FAILED").await;

        let group = usage_group(&url, "doomed_run").await;
        assert_eq!(group["failed"], json!(1), "{group}");
        assert_eq!(group["activity_executions"], json!(2), "{group}");
        assert_eq!(group["activity_executions_failed"], json!(1), "{group}");
        let seconds = group["activity_compute_seconds"]
            .as_f64()
            .unwrap_or_default();
        assert!(seconds >= 0.02, "the span covers the final sleep: {group}");
    }
}
