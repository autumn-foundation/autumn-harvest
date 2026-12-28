//! Integration tests for `GET /workflows/count` (issue #544).
//!
//! The suite seeds executions across states and workflow types. The endpoint
//! groups by `state`/`workflow_name` with a real per-shard SQL `GROUP BY`. It
//! applies filters before grouping and caps cardinality with an `other` rollup.
//! It merges across shards and degrades gracefully (never a 500) when a shard is
//! unreachable.

#[path = "support/test_postgres.rs"]
mod test_postgres;
use jiff_diesel::ToDiesel;
use std::collections::BTreeMap;
use test_postgres::TestPg;

use autumn_harvest::models::NewWorkflowExecution;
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
use tower::ServiceExt;
use uuid::Uuid;

#[path = "support/wire_contract.rs"]
mod wire_contract;

type HarvestApiApp = axum::Router;

async fn setup_single_shard() -> (String, TestPg) {
    let db = TestPg::migrated("workflow_count_integration").await;
    let url = db.url().to_owned();
    (url, db)
}

async fn setup_two_shards() -> ((String, String), TestPg) {
    let container = TestPg::empty("workflow_count").await;
    let url0 = container.migrated_sibling("workflow_count_0").await;
    let url1 = container
        .migrated_sibling("harvest_shard_workflow_count_1")
        .await;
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

/// Seed one workflow execution on `url`/`shard` and force its `state`/`started_at`.
async fn seed_execution(
    url: &str,
    shard: i32,
    workflow_name: &str,
    state: &str,
    started_at: Timestamp,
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
        .expect("insert");

    let completed_at = if state == "RUNNING" {
        None
    } else {
        Some(started_at + SignedDuration::from_secs(5))
    };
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

#[tokio::test]
async fn empty_fleet_returns_complete_zero_total() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let (status, body) = get_json(&app, "/workflows/count").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "complete");
    assert_eq!(body["total"], 0);
    assert_eq!(body["groups"].as_array().unwrap().len(), 0);
    assert!(body["as_of"].is_string());
}

#[tokio::test]
async fn default_group_by_is_state() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();

    seed_execution(&url, 0, "onboarding", "RUNNING", now).await;
    seed_execution(&url, 0, "onboarding", "RUNNING", now).await;
    seed_execution(&url, 0, "billing", "FAILED", now).await;

    let (status, body) = get_json(&app, "/workflows/count").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["total"], 3);
    let groups = body["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 2, "grouped by state only: RUNNING + FAILED");
    for g in groups {
        assert!(
            g.get("workflow_name").is_none(),
            "workflow_name omitted when not grouped by it"
        );
    }
    let running = groups.iter().find(|g| g["state"] == "RUNNING").unwrap();
    assert_eq!(running["count"], 2);
}

#[tokio::test]
async fn group_by_state_and_workflow_name() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();

    seed_execution(&url, 0, "onboarding", "RUNNING", now).await;
    seed_execution(&url, 0, "onboarding", "RUNNING", now).await;
    seed_execution(&url, 0, "billing", "FAILED", now).await;

    let (status, body) = get_json(&app, "/workflows/count?group_by=state,workflow_name").await;
    assert_eq!(status, StatusCode::OK);
    let groups = body["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 2);
    let onboarding = groups
        .iter()
        .find(|g| g["workflow_name"] == "onboarding")
        .unwrap();
    assert_eq!(onboarding["state"], "RUNNING");
    assert_eq!(onboarding["count"], 2);
    // The shared shape check that the SQLite suite runs too (issue #2468).
    wire_contract::count_shape(&body);
    assert_eq!(
        wire_contract::count_of(&body, Some("RUNNING"), Some("onboarding")),
        2
    );
}

#[tokio::test]
async fn filters_apply_before_grouping() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();

    seed_execution(&url, 0, "onboarding", "RUNNING", now).await;
    seed_execution(&url, 0, "billing", "RUNNING", now).await;
    seed_execution(&url, 0, "billing", "FAILED", now).await;

    let (status, body) = get_json(
        &app,
        "/workflows/count?workflow_name=billing&group_by=state",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["total"], 2, "only billing executions counted");
    let groups = body["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 2);
}

#[tokio::test]
async fn state_filter_narrows_before_grouping() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();

    seed_execution(&url, 0, "onboarding", "RUNNING", now).await;
    seed_execution(&url, 0, "onboarding", "FAILED", now).await;
    seed_execution(&url, 0, "onboarding", "COMPLETED", now).await;

    let (status, body) = get_json(&app, "/workflows/count?state=RUNNING,FAILED").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["total"], 2);
}

#[tokio::test]
async fn started_after_and_before_bound_the_window() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let base = Timestamp::now() - SignedDuration::from_hours(3);

    seed_execution(&url, 0, "onboarding", "RUNNING", base).await;
    seed_execution(
        &url,
        0,
        "onboarding",
        "RUNNING",
        base + SignedDuration::from_hours(1),
    )
    .await;
    seed_execution(
        &url,
        0,
        "onboarding",
        "RUNNING",
        base + SignedDuration::from_hours(2),
    )
    .await;

    let after = base + SignedDuration::from_mins(30);
    let before = base + SignedDuration::from_hours(1) + SignedDuration::from_mins(30);
    let (status, body) = get_json(
        &app,
        &format!(
            "/workflows/count?started_after={}&started_before={}",
            autumn_harvest::time::rfc3339_opts(
                after,
                autumn_harvest::time::SecondsFormat::Secs,
                true
            ),
            autumn_harvest::time::rfc3339_opts(
                before,
                autumn_harvest::time::SecondsFormat::Secs,
                true
            )
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["total"], 1, "only the middle execution is in-window");
}

#[tokio::test]
async fn invalid_group_by_is_bad_request() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let (status, _) = get_json(&app, "/workflows/count?group_by=queue_name").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn invalid_state_filter_is_bad_request() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let (status, _) = get_json(&app, "/workflows/count?state=BOGUS").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn bounded_cardinality_rolls_long_tail_into_other() {
    let (url, _c) = setup_single_shard().await;
    let app = single_app(&url);
    let now = Timestamp::now();

    for i in 0..5 {
        seed_execution(&url, 0, &format!("wf_{i}"), "RUNNING", now).await;
    }

    let (status, body) = get_json(
        &app,
        "/workflows/count?group_by=workflow_name&limit_groups=2",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["truncated"], true);
    let groups = body["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 3, "top 2 + one other rollup");
    let other = groups.iter().find(|g| g["other"] == true).unwrap();
    assert_eq!(other["count"], 3, "remaining 3 rolled up");
    let sum: i64 = groups.iter().map(|g| g["count"].as_i64().unwrap()).sum();
    assert_eq!(
        sum,
        body["total"].as_i64().unwrap(),
        "groups reconcile to total"
    );
}

#[tokio::test]
async fn merges_across_shards() {
    let ((url0, url1), _c) = setup_two_shards().await;
    let app = build_app(two_shard_storage(&url0, &url1));
    let now = Timestamp::now();

    seed_execution(&url0, 0, "onboarding", "RUNNING", now).await;
    seed_execution(&url1, 1, "onboarding", "RUNNING", now).await;
    seed_execution(&url1, 1, "onboarding", "FAILED", now).await;

    let (status, body) = get_json(&app, "/workflows/count").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["status"], "complete");
    assert_eq!(body["total"], 3);
    let groups = body["groups"].as_array().unwrap();
    let running = groups.iter().find(|g| g["state"] == "RUNNING").unwrap();
    assert_eq!(running["count"], 2, "summed across both shards");
}

#[tokio::test]
async fn one_shard_down_is_partial_not_500() {
    let ((url0, url1), _c) = setup_two_shards().await;
    seed_execution(&url0, 0, "onboarding", "RUNNING", Timestamp::now()).await;

    // Point shard 1 at a database that does not exist so its pool fails.
    let mut pools = BTreeMap::new();
    pools.insert(ShardId::new(0), build_pool(&url0));
    pools.insert(
        ShardId::new(1),
        build_pool(&url1.replace("harvest_shard_", "missing_db_")),
    );
    let storage = HarvestDbPool::sharded(ShardedDbPool::from_map(pools, ShardId::new(0)));
    let app_partial = build_app(storage);

    let (status, body) = get_json(&app_partial, "/workflows/count").await;
    assert_eq!(status, StatusCode::OK, "a down shard must not 500");
    assert_eq!(body["status"], "partial");
    // The healthy shard's data still flows through.
    assert_eq!(body["total"], 1);
    let unavailable = body["unavailable_shards"].as_array().unwrap();
    assert_eq!(
        unavailable.len(),
        1,
        "the down shard is named in the report"
    );
    assert_eq!(unavailable[0]["shard_id"], 1);
    assert_ne!(unavailable[0]["reason"].as_str().unwrap(), "");
}
