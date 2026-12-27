//! `GET /admin/shards/health` on one SQLite file.
//!
//! One Harvest file is the one shard of the app, as one Postgres database
//! is shard `0`. The report has one row in the Postgres single-shard shape.
//! The worker coverage reads the worker registry on the control database.
//! The driver of the file claims the tasks of each queue of the file, so a
//! live driver covers each required queue.

// The `#[workflow]` macro reads the unused `_input` through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::builder::WorkerConfig;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::config::{AutumnConfig, DatabaseConfig};
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

use super::wire_contract as contract;

/// Runs on the `email` queue, so the app requires a worker of that queue.
#[activity(queue = "email")]
async fn health_send(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Calls [`health_send`] once.
#[workflow]
async fn health_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity(&health_send_info(), input)
        .await
        .map_err(|error| error.to_string())
}

/// The heartbeat interval of each app. The stale window is twice as long.
const BEAT: Duration = Duration::from_millis(250);

fn control_pool(
    path: &Path,
) -> diesel_async::pooled_connection::deadpool::Pool<autumn_web::db::RuntimeConnection> {
    autumn_web::db::create_pool(&DatabaseConfig {
        url: Some(format!("sqlite://{}", path.display())),
        ..DatabaseConfig::default()
    })
    .expect("control pool")
    .expect("a url gives a pool")
}

/// Boot an app on `dir` with a control database and a short heartbeat.
fn app(dir: &Path) -> TestClient {
    let control_db = dir.join("control.db");
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", control_db.display()));
    TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(control_pool(&control_db))
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![health_flow])
                .activities(activities![health_send])
                .worker(WorkerConfig {
                    worker_heartbeat_interval: BEAT,
                    ..WorkerConfig::default()
                })
                .sqlite_path(dir.join("app.harvest.db"))
                .api("/harvest"),
        )
        .build()
}

/// Poll `path` until `done` accepts a `200` body, or fail after 15 s.
async fn wait_for(client: &TestClient, path: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let response = client.get(path).send().await;
        let status = response.status.as_u16();
        let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
        if status == 200 && done(&body) {
            return body;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting on {path}: {status} {body}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// The row of `shard_id` in a health report.
fn find_shard(body: &Value, shard_id: i64) -> &Value {
    body["shards"]
        .as_array()
        .expect("shards should be an array")
        .iter()
        .find(|row| row["shard_id"] == shard_id)
        .unwrap_or_else(|| panic!("missing shard {shard_id}: {body}"))
}

/// The text items of the array `field` of `row`.
fn texts(row: &Value, field: &str) -> Vec<String> {
    row[field]
        .as_array()
        .unwrap_or_else(|| panic!("{field} should be an array: {row}"))
        .iter()
        .map(|item| item.as_str().expect("a string").to_owned())
        .collect()
}

/// Twin of `shard_health_integration::single_shard_ready_state_uses_shard_zero_response_shape`.
///
/// The app requires the `default` and `email` queues. Its driver serves
/// both, so the one shard is ready.
#[tokio::test(flavor = "multi_thread")]
async fn single_shard_ready_state_uses_shard_zero_response_shape() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let response = client
        .post("/harvest/workflows/health_flow/start")
        .json(&json!({ "workflow_id": "health-1", "input": { "to": "ops" } }))
        .send()
        .await;
    response.assert_status(201);
    let started: Value = response.json();
    let exec = started["execution_id"].as_str().expect("an id").to_owned();
    wait_for(&client, &format!("/harvest/workflows/{exec}"), |body| {
        body["execution"]["state"] == "COMPLETED"
    })
    .await;

    let body = wait_for(&client, "/harvest/admin/shards/health", |body| {
        body["shards"][0]["last_health_sample_time"].is_string()
    })
    .await;
    contract::shard_health_shape(&body);
    assert_eq!(body["overall_readiness"], "ready", "{body}");
    assert_eq!(body["candidate_shard"], Value::Null, "{body}");
    assert_eq!(body["shards"].as_array().map(Vec::len), Some(1), "{body}");
    let shard = find_shard(&body, 0);
    assert_eq!(shard["readiness"], "ready", "{shard}");
    assert_eq!(shard["reachable"], true, "{shard}");
    assert_eq!(shard["schema"]["ready"], true, "{shard}");
    assert_eq!(shard["queue_depth"]["total_pending"], 0, "{shard}");
    assert_eq!(shard["dlq"]["count"], 0, "{shard}");
    assert_eq!(
        texts(shard, "roles"),
        vec!["readable", "writable", "default"],
        "{shard}"
    );
    let covered: Vec<&str> = shard["worker_coverage"]
        .as_array()
        .expect("a coverage list")
        .iter()
        .filter(|queue| queue["ready"] == true)
        .filter_map(|queue| queue["queue"].as_str())
        .collect();
    assert_eq!(covered, vec!["default", "email"], "{shard}");
    assert_eq!(shard["active_worker_count"], 1, "{shard}");

    let harvest = (*client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the control Harvest"))
    .clone();
    let events = harvest
        .history(exec.parse().expect("an execution id"))
        .await
        .expect("history");
    let report = WorkflowReplayer::new()
        .register(vec![health_flow_info()])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// A candidate shard that no file serves is a missing, unavailable row.
/// The candidate is gated, so the whole report is unavailable. Twin of the
/// Postgres `candidate_shard_missing` row.
#[tokio::test(flavor = "multi_thread")]
async fn a_candidate_that_no_file_serves_is_missing() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let body = wait_for(
        &client,
        "/harvest/admin/shards/health?candidate_shard=1",
        |body| {
            body["shards"]
                .as_array()
                .is_some_and(|rows| rows.len() == 2)
        },
    )
    .await;
    contract::shard_health_shape(&body);
    assert_eq!(body["candidate_shard"], 1, "{body}");
    assert_eq!(body["overall_readiness"], "unavailable", "{body}");
    let candidate = find_shard(&body, 1);
    assert_eq!(candidate["candidate"], true, "{candidate}");
    assert_eq!(candidate["reachable"], false, "{candidate}");
    assert_eq!(candidate["readiness"], "unavailable", "{candidate}");
    assert_eq!(
        texts(candidate, "reason_codes"),
        vec!["candidate_shard_missing"],
        "{candidate}"
    );
    assert_eq!(find_shard(&body, 0)["candidate"], false, "{body}");
}

/// A drained worker is not live. The one shard then lacks coverage of
/// each required queue. Twin of
/// `shard_health_integration::writable_shard_reports_degraded_codes_and_worker_counts`.
#[tokio::test(flavor = "multi_thread")]
async fn a_drained_driver_leaves_each_queue_uncovered() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let rows = wait_for(&client, "/harvest/workers", |body| {
        body.as_array().is_some_and(|rows| !rows.is_empty())
    })
    .await;
    let id = rows[0]["worker_id"].as_str().expect("an id").to_owned();
    let deadline = (jiff::Timestamp::now() + jiff::SignedDuration::from_secs(3600)).to_string();
    let response = client
        .post(&format!("/harvest/workers/{id}/drain"))
        .json(&json!({ "deadline_at": deadline }))
        .send()
        .await;
    response.assert_ok();

    let body = wait_for(&client, "/harvest/admin/shards/health", |body| {
        body["overall_readiness"] == "degraded"
    })
    .await;
    let shard = find_shard(&body, 0);
    assert_eq!(shard["readiness"], "degraded", "{shard}");
    assert_eq!(shard["active_worker_count"], 0, "{shard}");
    assert!(
        texts(shard, "reason_codes").contains(&"worker_queue_uncovered".to_owned()),
        "{shard}"
    );
    assert!(
        texts(shard, "blocking_reasons")
            .iter()
            .any(|reason| reason.contains("required queue 'email'")),
        "{shard}"
    );
    let email = shard["worker_coverage"]
        .as_array()
        .expect("a coverage list")
        .iter()
        .find(|queue| queue["queue"] == "email")
        .expect("the email queue");
    assert_eq!(email["draining"], 1, "{email}");
    assert_eq!(email["healthy_active"], 0, "{email}");
}
