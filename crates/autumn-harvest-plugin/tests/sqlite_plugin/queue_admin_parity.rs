//! The queue admin routes on SQLite: coverage, scaling and fairness weights.
//!
//! Each case is the twin of a Postgres integration test. The app has a
//! control database, so a test can add the worker row of another process.
//! A test adds a task row to the Harvest file with no run behind it, as a
//! Postgres test adds one to `harvest_task_queue`. No driver claims it.

// The `#[workflow]` macro reads the unused `_input` through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::builder::WorkerConfig;
use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::config::{AutumnConfig, DatabaseConfig};
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// A workflow that the app registers. No test starts it.
#[workflow]
async fn queue_admin_idle(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Ok(Value::Null)
}

/// The heartbeat interval of each app. The stale window is twice as long.
const BEAT: Duration = Duration::from_millis(250);

/// The actor of each call.
const ACTOR: &str = "ops@example.com";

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

/// Boot an app on `dir` with a control database, the `profile` and the
/// declared `queues`.
fn app_with(dir: &Path, profile: &str, queues: &[&str]) -> TestClient {
    let control_db = dir.join("control.db");
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", control_db.display()));
    TestApp::new()
        .config(config)
        .profile(profile)
        .with_db(control_pool(&control_db))
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![queue_admin_idle])
                .worker(
                    WorkerConfig {
                        worker_heartbeat_interval: BEAT,
                        ..WorkerConfig::default()
                    }
                    .with_queues(queues.iter().copied()),
                )
                .sqlite_path(dir.join("app.harvest.db"))
                .api("/harvest"),
        )
        .build()
}

/// Boot an app with the `dev` profile and the `default` queue.
fn app(dir: &Path) -> TestClient {
    app_with(dir, "dev", &["default"])
}

/// A connection to the database file `name` of `dir`.
fn open(dir: &Path, name: &str) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(dir.join(name)).expect("database");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

/// The time now, in epoch milliseconds.
fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

/// Add the worker row of another process with a fresh heartbeat.
fn seed_worker(dir: &Path, worker_id: &str, queues: &[&str], shards: &[i32], status: &str) {
    open(dir, "control.db")
        .execute(
            "INSERT INTO harvest_fleet_workers \
             (worker_id, started_at, last_heartbeat_at, queues, shard_assignments, \
              max_concurrency, in_flight_count, host, version, status, build_id, labels, \
              max_concurrent_sessions, in_use_sessions, owner, pid, beat) \
             VALUES (?1, ?2, ?2, ?3, ?4, 4, 0, 'elsewhere', '0.0.0', ?5, '', '{}', 0, 0, \
              'elsewhere', 1, 1)",
            rusqlite::params![
                worker_id,
                now_ms(),
                json!(queues).to_string(),
                json!(shards).to_string(),
                status
            ],
        )
        .expect("seed a worker row");
}

/// Mark the worker row of this process `Stopped`. Its heartbeat keeps the
/// status, so the row covers no queue from now on.
fn stop_own_row(dir: &Path, worker_id: &str) {
    open(dir, "control.db")
        .execute(
            "UPDATE harvest_fleet_workers SET status = 'Stopped' WHERE worker_id = ?1",
            [worker_id],
        )
        .expect("stop the own row");
}

/// Mark the worker row of this process `Stopped` once it exists.
async fn stop_own(client: &TestClient, dir: &Path) {
    let own = own_worker_id(client).await;
    stop_own_row(dir, &own);
}

/// Add one task row on `queue` in `state` to the Harvest file. Its run
/// does not exist, so no driver claims it. Returns the task id and the run
/// id.
fn seed_task(dir: &Path, queue: &str, state: &str) -> (String, String) {
    let task_id = uuid::Uuid::new_v4().to_string();
    let exec_id = uuid::Uuid::new_v4().to_string();
    let at = now_ms() - 5_000;
    open(dir, "app.harvest.db")
        .execute(
            "INSERT INTO harvest_tasks \
             (task_id, exec_id, activity_id, name, input_json, queue, state, attempt, run_at, \
              seq, scheduled_at) \
             VALUES (?1, ?2, 'a-1', 'charge', 'null', ?3, ?4, 0, ?5, \
              (SELECT coalesce(max(seq), 0) + 1 FROM harvest_tasks), ?5)",
            rusqlite::params![task_id, exec_id, queue, state, at],
        )
        .expect("seed a task row");
    (task_id, exec_id)
}

async fn send(client: &TestClient, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let uri = format!("/harvest{path}");
    let request = match method {
        "GET" => client.get(&uri),
        "POST" => client.post(&uri),
        "DELETE" => client.delete(&uri),
        "PATCH" => client.patch(&uri),
        other => panic!("no method {other}"),
    };
    let request = request.header("x-harvest-actor", ACTOR);
    let request = match body {
        Some(body) => request.json(&body),
        None => request,
    };
    let response = request.send().await;
    let status = response.status.as_u16();
    (
        status,
        serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    )
}

async fn get(client: &TestClient, path: &str) -> (u16, Value) {
    send(client, "GET", path, None).await
}

/// The worker id of this process, once its first heartbeat lands.
async fn own_worker_id(client: &TestClient) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (status, rows) = get(client, "/workers").await;
        if status == 200
            && let Some(id) = rows
                .as_array()
                .and_then(|rows| rows.first())
                .and_then(|row| row["worker_id"].as_str())
        {
            return id.to_owned();
        }
        assert!(Instant::now() < deadline, "no worker row: {status} {rows}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Poll `path` until `done` accepts the body, or fail after 10 s.
async fn wait_for(client: &TestClient, path: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (status, body) = get(client, path).await;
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

/// The audit rows of `operation`, oldest first.
async fn audit_rows(client: &TestClient, operation: &str) -> Vec<Value> {
    let (status, rows) = get(client, &format!("/admin/audit?operation={operation}")).await;
    assert_eq!(status, 200, "{rows}");
    let mut rows = rows.as_array().cloned().expect("audit rows");
    rows.reverse();
    rows
}

// ── Queue coverage ───────────────────────────────────────────────────────────

/// Twin of `queue_coverage_integration::fully_covered_queue_reports_no_uncovered_items`.
#[tokio::test(flavor = "multi_thread")]
async fn fully_covered_queue_reports_no_uncovered_items() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    own_worker_id(&client).await;
    seed_task(dir.path(), "email-workers", "PENDING");
    seed_worker(dir.path(), "worker-1", &["email-workers"], &[0], "Active");

    let (status, report) = get(&client, "/admin/queue-coverage").await;
    super::wire_contract::queue_coverage_shape(&report);
    assert_eq!(status, 200, "{report}");
    assert_eq!(report["status"], "complete", "{report}");
    assert_eq!(report["uncovered"], false, "{report}");
    assert_eq!(report["total_uncovered_queues"], 0, "{report}");
    assert_eq!(report["items"], json!([]), "{report}");
    assert_eq!(
        report["shards"],
        json!([{ "shard_id": 0, "status": "inspected", "error": null }]),
        "{report}"
    );
}

/// Twin of `queue_coverage_integration::queue_with_no_workers_is_reported_uncovered`.
#[tokio::test(flavor = "multi_thread")]
async fn a_queue_with_no_worker_is_reported_uncovered() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    // The driver of this app claims each queue, so it would cover each
    // queue. The twin counts only the seeded rows, as the Postgres test does.
    stop_own(&client, dir.path()).await;
    // A row of another process polls the declared queue in its place.
    seed_worker(dir.path(), "default-tier", &["default"], &[0], "Active");
    let (task_id, exec_id) = seed_task(dir.path(), "typo_queue", "PENDING");

    let (status, report) = get(&client, "/admin/queue-coverage").await;
    assert_eq!(status, 200, "{report}");
    assert_eq!(report["uncovered"], true, "{report}");
    assert_eq!(report["total_uncovered_queues"], 1, "{report}");
    let item = &report["items"][0];
    assert_eq!(item["queue_name"], "typo_queue", "{report}");
    assert_eq!(item["pending_count"], 1, "{report}");
    assert_eq!(item["sample_task_ids"], json!([task_id]), "{report}");
    assert_eq!(item["sample_execution_ids"], json!([exec_id]), "{report}");
    assert_eq!(
        item["shard_breakdown"],
        json!([{ "shard_id": 0, "pending_count": 1 }]),
        "{report}"
    );
    // The declared queue has the seeded poller.
    assert_eq!(report["unpolled_declared_queues"], json!([]), "{report}");
    assert_eq!(report["excluded_paused_queues"], json!([]), "{report}");

    let (_, filtered) = get(&client, "/admin/queue-coverage?queue_name=other").await;
    assert_eq!(filtered["uncovered"], false, "{filtered}");
    assert_eq!(filtered["filter"], "other", "{filtered}");
    let (status, _) = get(&client, "/admin/queue-coverage?queue_name=%FF").await;
    assert_eq!(status, 400);
}

/// Twin of `queue_coverage_integration::a_declared_queue_with_no_poller_is_named_unpolled`.
#[tokio::test(flavor = "multi_thread")]
async fn a_declared_queue_with_no_poller_is_named_unpolled() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_with(dir.path(), "dev", &["default", "priority", "bulk"]);
    let own = own_worker_id(&client).await;
    stop_own_row(dir.path(), &own);
    seed_worker(dir.path(), "priority-tier", &["priority"], &[0], "Active");
    seed_worker(dir.path(), "stopped-tier", &["bulk"], &[0], "Stopped");

    let report = wait_for(&client, "/admin/queue-coverage", |report| {
        report["unpolled_declared_queues"] == json!(["bulk", "default"])
    })
    .await;
    assert_eq!(report["uncovered"], false, "{report}");

    let (_, filtered) = get(&client, "/admin/queue-coverage?queue_name=priority").await;
    assert_eq!(
        filtered["unpolled_declared_queues"],
        json!([]),
        "{filtered}"
    );
    let (_, filtered) = get(&client, "/admin/queue-coverage?queue_name=bulk").await;
    assert_eq!(
        filtered["unpolled_declared_queues"],
        json!(["bulk"]),
        "{filtered}"
    );
}

/// Twin of `queue_coverage_integration::draining_worker_still_covers_the_queue`
/// and `stopped_worker_does_not_cover_the_queue`.
#[tokio::test(flavor = "multi_thread")]
async fn draining_worker_still_covers_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    // The driver of this app claims each queue, so it would cover each
    // queue. The twin counts only the seeded rows, as the Postgres test does.
    stop_own(&client, dir.path()).await;
    seed_task(dir.path(), "email-workers", "PENDING");
    seed_task(dir.path(), "bulk-workers", "PENDING");
    seed_worker(dir.path(), "worker-1", &["email-workers"], &[0], "Draining");
    seed_worker(dir.path(), "worker-2", &["bulk-workers"], &[0], "Stopped");

    let (status, report) = get(&client, "/admin/queue-coverage").await;
    assert_eq!(status, 200, "{report}");
    let names: Vec<&str> = report["items"]
        .as_array()
        .expect("items")
        .iter()
        .filter_map(|item| item["queue_name"].as_str())
        .collect();
    assert_eq!(names, ["bulk-workers"], "{report}");
}

/// A paused queue with no poller is excluded from `items` and named in
/// `excluded_paused_queues`, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_paused_queue_is_excluded_and_named() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    // The driver of this app claims each queue, so it would cover each
    // queue. The twin counts only the seeded rows, as the Postgres test does.
    stop_own(&client, dir.path()).await;
    seed_task(dir.path(), "payments", "PENDING");
    let (status, body) = send(
        &client,
        "POST",
        "/admin/queues/payments/pause",
        Some(json!({ "reason": "outage" })),
    )
    .await;
    assert_eq!(status, 200, "{body}");

    let (_, report) = get(&client, "/admin/queue-coverage").await;
    assert_eq!(report["uncovered"], false, "{report}");
    assert_eq!(
        report["excluded_paused_queues"],
        json!(["payments"]),
        "{report}"
    );
}

/// A driver with no task market and a queue list from the code claims each
/// queue of its files. Its row lists only the declared queues, so the report
/// counts its flag as a cover of an undeclared queue. Postgres has no such
/// driver: each Postgres worker polls only the queues that it lists.
#[tokio::test(flavor = "multi_thread")]
async fn a_driver_that_claims_each_queue_covers_an_undeclared_queue() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    own_worker_id(&client).await;
    seed_task(dir.path(), "typo_queue", "PENDING");

    let (status, report) = get(&client, "/admin/queue-coverage").await;
    assert_eq!(status, 200, "{report}");
    assert_eq!(report["uncovered"], false, "{report}");
    assert_eq!(report["items"], json!([]), "{report}");

    let (status, body) = get(&client, "/admin/queues/scaling").await;
    assert_eq!(status, 200, "{body}");
    let typo = body
        .as_array()
        .expect("signals")
        .iter()
        .find(|signal| signal["queue"] == "typo_queue")
        .cloned()
        .unwrap_or_default();
    assert_eq!(typo["backlog"], 1, "{body}");
    assert_eq!(typo["active_workers"], 1, "{body}");
}

/// A stopped driver that claims each queue covers nothing, so the queue of
/// no worker is uncovered again.
#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_driver_that_claims_each_queue_covers_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    stop_own(&client, dir.path()).await;
    seed_task(dir.path(), "typo_queue", "PENDING");

    let report = wait_for(&client, "/admin/queue-coverage", |report| {
        report["uncovered"] == true
    })
    .await;
    assert_eq!(report["items"][0]["queue_name"], "typo_queue", "{report}");
}

// ── Scaling signals ──────────────────────────────────────────────────────────

/// Twin of `scaling_api_tests::scaling_signals_count_tasks_and_live_workers`:
/// the counts of each queue and the healthy `Active` workers that poll it, in
/// JSON and in the Prometheus form.
#[tokio::test(flavor = "multi_thread")]
async fn scaling_signals_count_tasks_and_live_workers() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    // The driver of this app claims each queue, so it would cover each
    // queue. The twin counts only the seeded rows, as the Postgres test does.
    stop_own(&client, dir.path()).await;
    // A row of another process polls the declared queue in its place.
    seed_worker(dir.path(), "default-tier", &["default"], &[0], "Active");
    seed_task(dir.path(), "queue-a", "PENDING");
    seed_task(dir.path(), "queue-a", "PENDING");
    seed_task(dir.path(), "queue-a", "RUNNING");
    seed_worker(dir.path(), "worker-a", &["queue-a"], &[0], "Active");
    seed_worker(dir.path(), "worker-drain", &["queue-a"], &[0], "Draining");

    let (status, body) = get(&client, "/admin/queues/scaling").await;
    super::wire_contract::scaling_shape(&body);
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body,
        json!([
            { "queue": "default", "backlog": 0, "in_flight": 0, "scheduled": 0,
              "active_workers": 1 },
            { "queue": "queue-a", "backlog": 2, "in_flight": 1, "scheduled": 0,
              "active_workers": 1 },
        ]),
        "{body}"
    );

    let response = client
        .get("/harvest/admin/queues/scaling?format=prometheus")
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 200);
    let text = String::from_utf8_lossy(&response.body);
    assert!(
        text.contains("harvest_queue_backlog{queue=\"queue-a\"} 2"),
        "{text}"
    );
    assert!(
        text.contains("harvest_queue_active_workers{queue=\"queue-a\"} 1"),
        "{text}"
    );
}

/// `GET /admin/metrics` reads the worker registry, as the scaling route
/// does. A queue with tasks and no live worker has no active worker.
#[tokio::test(flavor = "multi_thread")]
async fn admin_metrics_count_the_workers_of_the_registry() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    stop_own(&client, dir.path()).await;
    seed_task(dir.path(), "queue-a", "PENDING");
    seed_task(dir.path(), "queue-b", "PENDING");
    seed_worker(dir.path(), "worker-a", &["queue-a"], &[0], "Active");
    seed_worker(dir.path(), "worker-b", &["queue-a"], &[0], "Active");

    let response = client.get("/harvest/admin/metrics").send().await;
    assert_eq!(response.status.as_u16(), 200);
    let text = String::from_utf8_lossy(&response.body);
    for expected in [
        "harvest_queue_backlog{queue=\"queue-a\"} 1",
        "harvest_queue_active_workers{queue=\"queue-a\"} 2",
        "harvest_queue_backlog{queue=\"queue-b\"} 1",
        "harvest_queue_active_workers{queue=\"queue-b\"} 0",
    ] {
        assert!(text.contains(expected), "missing `{expected}` in:\n{text}");
    }
}

// ── Fairness weights ─────────────────────────────────────────────────────────

const SET_ROUTE: &str = "POST /admin/queues/{queue_name}/fairness/{fairness_key}";
const CLEAR_ROUTE: &str = "DELETE /admin/queues/{queue_name}/fairness/{fairness_key}";

/// Twin of `fairness_weights_integration::set_show_clear_round_trip_with_audit`.
#[tokio::test(flavor = "multi_thread")]
async fn set_show_clear_round_trip_with_audit() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let path = "/admin/queues/email-workers/fairness/tenant-a";

    let (status, body) = send(&client, "POST", path, Some(json!({ "weight": 4.0 }))).await;
    super::wire_contract::fairness_set_shape(&body);
    assert_eq!(status, 200, "set body: {body}");
    assert_eq!(body["queue_name"], "email-workers");
    assert_eq!(body["fairness_key"], "tenant-a");
    assert_eq!(body["weight"], 4.0);
    assert_eq!(body["updated_by"], ACTOR, "{body}");
    assert!(body["updated_at"].is_string(), "{body}");
    assert_eq!(body["ok"], true);
    assert_eq!(body["status"], "complete");
    assert!(body.get("partial_failures").is_none(), "{body}");

    let (status, body) = send(&client, "POST", path, Some(json!({ "weight": 2.5 }))).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["weight"], 2.5);

    let (status, body) = get(&client, "/admin/queues/email-workers/fairness").await;
    super::wire_contract::fairness_view_shape(&body);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["queue_name"], "email-workers");
    assert_eq!(body["status"], "complete");
    assert_eq!(body["weights_uniform"], true);
    assert_eq!(body["unavailable_shards"], json!([]), "{body}");
    let weights = body["weights"].as_array().expect("weights");
    assert_eq!(weights.len(), 1, "{body}");
    assert_eq!(weights[0]["fairness_key"], "tenant-a");
    assert_eq!(weights[0]["weight"], 2.5);
    assert_eq!(weights[0]["updated_by"], ACTOR);
    assert_eq!(body["state"], json!([]), "no claim ran: {body}");

    let (_, other) = get(&client, "/admin/queues/other/fairness").await;
    assert_eq!(other["weights"], json!([]), "{other}");

    let (status, body) = send(&client, "DELETE", path, None).await;
    super::wire_contract::fairness_clear_shape(&body);
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["queue_name"], "email-workers");
    assert_eq!(body["fairness_key"], "tenant-a");
    assert_eq!(body["cleared"], true);
    assert_eq!(body["ok"], true);
    assert_eq!(body["status"], "complete");
    let (_, body) = get(&client, "/admin/queues/email-workers/fairness").await;
    assert_eq!(body["weights"], json!([]), "{body}");
    let (status, body) = send(&client, "DELETE", path, None).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["cleared"], false);

    let sets = audit_rows(&client, "fairness.weight.set").await;
    assert_eq!(sets.len(), 2, "{sets:?}");
    for row in &sets {
        assert_eq!(row["actor"], ACTOR);
        assert_eq!(row["target_type"], "queue");
        assert_eq!(row["target_id"], "email-workers");
        assert_eq!(row["status"], "succeeded");
        assert_eq!(row["route_or_command"], SET_ROUTE);
    }
    let context = sets[0]["error_summary"].as_str().unwrap_or_default();
    assert!(
        context.contains("tenant-a") && context.contains("weight: 4"),
        "{context}"
    );
    let clears = audit_rows(&client, "fairness.weight.clear").await;
    assert_eq!(clears.len(), 2, "{clears:?}");
    for row in &clears {
        assert_eq!(row["status"], "succeeded");
        assert_eq!(row["route_or_command"], CLEAR_ROUTE);
    }
}

/// Twin of `fairness_weights_integration::invalid_weight_key_or_body_is_rejected_400_and_audited`.
#[tokio::test(flavor = "multi_thread")]
async fn an_invalid_weight_key_or_body_is_refused_and_audited() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    for (path, body) in [
        (
            "/admin/queues/q/fairness/tenant-a",
            Some(json!({ "weight": 0.0 })),
        ),
        (
            "/admin/queues/q/fairness/tenant-a",
            Some(json!({ "weight": 5000.0 })),
        ),
        (
            "/admin/queues/q/fairness/tenant-a",
            Some(json!({ "weight": 1.0, "extra": 1 })),
        ),
        (
            "/admin/queues/q/fairness/%20padded",
            Some(json!({ "weight": 1.0 })),
        ),
    ] {
        let (status, reply) = send(&client, "POST", path, body).await;
        assert_eq!(status, 400, "{path}: {reply}");
    }
    let sets = audit_rows(&client, "fairness.weight.set").await;
    assert_eq!(sets.len(), 4, "{sets:?}");
    assert!(sets.iter().all(|row| row["status"] == "failed"), "{sets:?}");
    let (status, _) = get(&client, "/admin/queues/%20bad/fairness").await;
    assert_eq!(status, 400);
}

/// Twin of `fairness_weights_integration::all_three_routes_require_admin`.
#[tokio::test(flavor = "multi_thread")]
async fn all_three_fairness_routes_require_admin() {
    let dir = tempfile::tempdir().unwrap();
    // `test` is not `dev`, so no admin boundary is open.
    let client = app_with(dir.path(), "test", &["default"]);
    let path = "/admin/queues/q/fairness/tenant-a";
    let (status, _) = get(&client, "/admin/queues/q/fairness").await;
    assert_eq!(status, 401);
    let (status, _) = send(&client, "POST", path, Some(json!({ "weight": 2.0 }))).await;
    assert_eq!(status, 401);
    let (status, _) = send(&client, "DELETE", path, None).await;
    assert_eq!(status, 401);
    let (status, _) = get(&client, "/admin/queue-coverage").await;
    assert_eq!(status, 401);
}

// ── Task priority ────────────────────────────────────────────────────────────

/// The priority of the task row `task_id` in the Harvest file.
fn stored_priority(dir: &Path, task_id: &str) -> i64 {
    open(dir, "app.harvest.db")
        .query_row(
            "SELECT priority FROM harvest_tasks WHERE task_id = ?1",
            [task_id],
            |r| r.get(0),
        )
        .expect("read the priority")
}

/// Twin of `task_priority_integration::a_pending_task_takes_the_new_priority_with_audit`.
#[tokio::test(flavor = "multi_thread")]
async fn a_pending_task_takes_the_new_priority_with_audit() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    // The queue has no poller, so the task stays `PENDING`.
    let (task_id, _) = seed_task(dir.path(), "unpolled", "PENDING");

    let path = format!("/tasks/{task_id}");
    let (status, body) = send(&client, "PATCH", &path, Some(json!({ "priority": "high" }))).await;

    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body,
        json!({ "task_id": task_id, "priority": "high", "updated": true })
    );
    assert_eq!(stored_priority(dir.path(), &task_id), 1);
    let rows = audit_rows(&client, "task.reprioritize").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["actor"], ACTOR);
    assert_eq!(rows[0]["target_type"], "task");
    assert_eq!(rows[0]["target_id"], task_id);
    assert_eq!(rows[0]["route_or_command"], "PATCH /tasks/{id}");
}

/// Twin of `task_priority_integration::a_terminal_task_answers_not_updated_without_audit`.
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_task_answers_not_updated_without_audit() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let (task_id, _) = seed_task(dir.path(), "unpolled", "COMPLETED");

    let path = format!("/tasks/{task_id}");
    let (status, body) = send(
        &client,
        "PATCH",
        &path,
        Some(json!({ "priority": "critical" })),
    )
    .await;

    assert_eq!(status, 200, "{body}");
    assert_eq!(body["updated"], false);
    assert_eq!(body["priority"], "critical");
    assert_eq!(stored_priority(dir.path(), &task_id), 0);
    assert_eq!(audit_rows(&client, "task.reprioritize").await.len(), 0);
}

/// Twin of `task_priority_integration::an_unknown_task_is_404_and_a_bad_request_is_400`.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_task_is_404_and_a_bad_request_is_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let unknown = format!("/tasks/{}", uuid::Uuid::new_v4());

    let (status, _) = send(
        &client,
        "PATCH",
        &unknown,
        Some(json!({ "priority": "low" })),
    )
    .await;
    assert_eq!(status, 404);
    let (status, _) = send(
        &client,
        "PATCH",
        "/tasks/not-a-uuid",
        Some(json!({ "priority": "low" })),
    )
    .await;
    assert_eq!(status, 400);
    let (status, _) = send(
        &client,
        "PATCH",
        &unknown,
        Some(json!({ "priority": "urgent" })),
    )
    .await;
    assert!((400..500).contains(&status), "a bad priority: {status}");
    let (status, _) = send(&client, "PATCH", &unknown, None).await;
    assert!((400..500).contains(&status), "no body: {status}");
}

/// Twin of `task_priority_integration::the_route_requires_admin`.
#[tokio::test(flavor = "multi_thread")]
async fn the_task_priority_route_requires_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_with(dir.path(), "test", &["default"]);
    let (task_id, _) = seed_task(dir.path(), "unpolled", "PENDING");

    let path = format!("/tasks/{task_id}");
    let (status, _) = send(&client, "PATCH", &path, Some(json!({ "priority": "high" }))).await;

    assert_eq!(status, 401);
    assert_eq!(stored_priority(dir.path(), &task_id), 0);
}

/// Twin of `fairness_weights_integration::show_reports_the_claim_state_of_each_key`.
/// The fair state of a key lives in the task market on the control database.
///
/// The market sweep forgets the fair state of a queue with no `PENDING`
/// row, as the Postgres idle rule does. So each queue gets a backlog row
/// first, for a file that no driver here drives.
#[tokio::test(flavor = "multi_thread")]
async fn show_reports_the_claim_state_of_each_key() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let conn = open(dir.path(), "control.db");
    let has_market = |conn: &rusqlite::Connection| {
        conn.query_row(
            "SELECT count(*) FROM sqlite_master WHERE name = 'harvest_fleet_tasks'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .is_ok_and(|count| count == 1)
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !has_market(&conn) {
        assert!(
            std::time::Instant::now() < deadline,
            "the market makes its table"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for queue in ["email-workers", "other"] {
        conn.execute(
            "INSERT INTO harvest_fleet_tasks (target_key, task_id, attempt, reclaims, name, \
             queue, task, state, kind, posted_at, updated_at) \
             VALUES ('elsewhere', ?1, 0, 0, 'charge', ?2, '{}', 'PENDING', 'activity', ?3, ?3)",
            rusqlite::params![format!("backlog-{queue}"), queue, now_ms()],
        )
        .expect("seed a backlog row");
    }
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS harvest_fleet_fairness (
             queue TEXT NOT NULL, fairness_key TEXT NOT NULL,
             pass DOUBLE PRECISION NOT NULL, last_start DOUBLE PRECISION NOT NULL,
             updated_at BIGINT NOT NULL, PRIMARY KEY (queue, fairness_key));",
    )
    .expect("the fair state table");
    conn.execute(
        "INSERT INTO harvest_fleet_fairness (queue, fairness_key, pass, last_start, updated_at) \
         VALUES ('email-workers', 'tenant-a', 10.0, 9.0, ?1), \
                ('email-workers', 'tenant-b', 9.5, 8.0, ?1), \
                ('other', 'tenant-a', 1.0, 1.0, ?1)",
        [now_ms()],
    )
    .expect("seed the fair state");

    let (status, body) = get(&client, "/admin/queues/email-workers/fairness").await;

    assert_eq!(status, 200, "{body}");
    let state = body["state"].as_array().expect("state array");
    assert_eq!(state.len(), 2, "only the rows of this queue: {body}");
    // The clock V is 9. tenant-b has lag 0.5 and tenant-a has lag 1.
    assert_eq!(state[0]["fairness_key"], "tenant-b", "smallest lag first");
    assert_eq!(state[0]["lag"], 0.5);
    assert_eq!(state[1]["fairness_key"], "tenant-a");
    assert_eq!(state[1]["lag"], 1.0);
    for row in state {
        assert_eq!(row["shard_id"], 0, "each row names its shard: {row}");
        assert_eq!(row["queue_name"], "email-workers");
    }
}
