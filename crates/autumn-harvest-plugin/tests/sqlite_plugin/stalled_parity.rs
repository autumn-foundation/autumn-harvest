//! `GET /workflows?no_progress_minutes=N` on SQLite.
//!
//! Each test is the twin of a test of `stalled_workflow_tests.rs`. The
//! Postgres suite seeds rows. Here a real run makes each shape:
//!
//! - A body that sleeps on a long timer is a sleeping run.
//! - A body that waits for a signal that nobody sent has no pending work.
//! - A body that calls an activity that no app registers keeps a task
//!   pending.
//!
//! The fixture moves the events of a run two hours back, so the run has
//! made no progress for that long.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// Sleeps for a day on a durable timer.
#[workflow]
async fn st_napper(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.timer("long_sleep", 86_400)
        .await
        .map_err(|e| e.to_string())?;
    Ok(Value::Null)
}

/// Waits for a signal that no test sends.
#[workflow]
async fn st_waiter(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.wait_for_signal("approval")
        .await
        .map_err(|e| e.to_string())
}

/// Calls `charge_card`, which no app registers, so its task stays pending.
#[workflow]
async fn st_ghost(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.execute_activity_raw("charge_card", json!(n), "payments")
        .await
        .map_err(|e| e.to_string())
}

fn app(dir: &Path) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![st_napper, st_waiter, st_ghost])
                .api("/harvest"),
        )
        .build()
}

fn raw(dir: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn
}

/// Start `workflow` with the business id `id`, and return the execution id.
async fn start(client: &TestClient, workflow: &str, id: &str) -> String {
    let response = client
        .post(&format!("/harvest/workflows/{workflow}/start"))
        .json(&json!({ "workflow_id": id, "input": 1 }))
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    body["execution_id"].as_str().unwrap().to_owned()
}

/// Wait until the diagnosis of `exec` names the wait `kind`, so the body
/// has parked.
async fn parked(client: &TestClient, exec: &str, kind: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let response = client
            .get(&format!("/harvest/workflows/{exec}/diagnose"))
            .send()
            .await;
        let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
        if body["blocked_on"]["type"] == kind {
            return;
        }
        assert!(Instant::now() < deadline, "timed out: {body}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Move each event of `exec` back by `hours`. The guard of the event log
/// refuses an update, so the fixture turns it off for one transaction.
fn age(dir: &Path, exec: &str, hours: i64) {
    let shift = hours * 3_600 * 1_000_000;
    autumn_harvest_sqlite::append_only::with_guard_off(&mut raw(dir), |tx| {
        tx.execute(
            "UPDATE harvest_events SET recorded_at = recorded_at - ?2 WHERE exec_id = ?1",
            rusqlite::params![exec, shift],
        )
    })
    .unwrap();
}

/// A parked run of `workflow` whose events are two hours old.
async fn stalled(dir: &Path, client: &TestClient, workflow: &str, id: &str, kind: &str) {
    let exec = start(client, workflow, id).await;
    parked(client, &exec, kind).await;
    age(dir, &exec, 2);
}

async fn get(client: &TestClient, path: &str) -> (u16, Value) {
    let response = client.get(&format!("/harvest{path}")).send().await;
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (response.status.as_u16(), body)
}

fn workflow_ids(body: &Value) -> Vec<&str> {
    body.as_array()
        .expect("a bare array")
        .iter()
        .map(|row| row["workflow_id"].as_str().expect("workflow_id"))
        .collect()
}

fn row<'a>(body: &'a Value, id: &str) -> &'a Value {
    body.as_array()
        .expect("a bare array")
        .iter()
        .find(|row| row["workflow_id"] == id)
        .unwrap_or_else(|| panic!("no row {id} in {body}"))
}

/// Twin of `test_no_pending_work_workflow_is_returned`.
#[tokio::test(flavor = "multi_thread")]
async fn no_pending_work_workflow_is_returned() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    stalled(
        dir.path(),
        &client,
        "st_waiter",
        "wf-no-pending",
        "awaiting_signal",
    )
    .await;

    let (status, body) = get(&client, "/workflows?no_progress_minutes=30").await;
    assert_eq!(status, 200, "{body}");
    let found = row(&body, "wf-no-pending");
    assert_eq!(found["stall_reason"], "no_pending_work", "{found}");
    assert!(found["last_event_at"].is_string(), "{found}");
    let age = found["last_event_age_seconds"].as_f64().unwrap_or(0.0);
    assert!(age > 1800.0, "{found}");
    assert_eq!(found["state"], "RUNNING", "{found}");
}

/// Twin of `test_sleeping_workflow_excluded_by_default`.
#[tokio::test(flavor = "multi_thread")]
async fn sleeping_workflow_excluded_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    stalled(
        dir.path(),
        &client,
        "st_napper",
        "wf-sleeping",
        "sleeping_timer",
    )
    .await;

    let (status, body) = get(&client, "/workflows?no_progress_minutes=30").await;
    assert_eq!(status, 200, "{body}");
    assert!(!workflow_ids(&body).contains(&"wf-sleeping"), "{body}");
}

/// Twin of `test_sleeping_workflow_included_with_flag`.
#[tokio::test(flavor = "multi_thread")]
async fn sleeping_workflow_included_with_flag() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    stalled(
        dir.path(),
        &client,
        "st_napper",
        "wf-sleeping-inc",
        "sleeping_timer",
    )
    .await;

    let (status, body) = get(
        &client,
        "/workflows?no_progress_minutes=30&include_sleeping=true",
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        row(&body, "wf-sleeping-inc")["stall_reason"],
        "sleeping_timer",
        "{body}"
    );
}

/// Twin of `test_healthy_workflow_excluded`.
#[tokio::test(flavor = "multi_thread")]
async fn healthy_workflow_excluded() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "st_waiter", "wf-healthy").await;
    parked(&client, &exec, "awaiting_signal").await;

    let (status, body) = get(&client, "/workflows?no_progress_minutes=30").await;
    assert_eq!(status, 200, "{body}");
    assert!(!workflow_ids(&body).contains(&"wf-healthy"), "{body}");
}

/// Twin of `test_stuck_pending_activity_returned`.
#[tokio::test(flavor = "multi_thread")]
async fn stuck_pending_activity_returned() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    stalled(
        dir.path(),
        &client,
        "st_ghost",
        "wf-pending-act",
        "activity_no_worker",
    )
    .await;

    let (status, body) = get(&client, "/workflows?no_progress_minutes=30").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        row(&body, "wf-pending-act")["stall_reason"],
        "pending_activity",
        "{body}"
    );
}

/// Twin of `test_no_pending_work_always_returned_regardless_of_include_sleeping`.
#[tokio::test(flavor = "multi_thread")]
async fn no_pending_work_always_returned_regardless_of_include_sleeping() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    stalled(
        dir.path(),
        &client,
        "st_waiter",
        "wf-always-no-pending",
        "awaiting_signal",
    )
    .await;

    let (status, body) = get(
        &client,
        "/workflows?no_progress_minutes=30&include_sleeping=false",
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert!(
        workflow_ids(&body).contains(&"wf-always-no-pending"),
        "{body}"
    );
}

/// Twin of `test_invalid_no_progress_minutes_returns_400`, with the
/// refusal of the two discovery paths in one request.
#[tokio::test(flavor = "multi_thread")]
async fn invalid_no_progress_minutes_returns_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    for query in [
        "no_progress_minutes=0",
        "no_progress_minutes=-5",
        "no_progress_minutes=abc",
    ] {
        let (status, body) = get(&client, &format!("/workflows?{query}")).await;
        assert_eq!(status, 400, "{query}: {body}");
    }
}
