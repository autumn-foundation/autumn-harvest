//! The worker registry and the `/workers` routes on SQLite.
//!
//! Each process writes one row to `harvest_fleet_workers` on the control
//! database, and a heartbeat task refreshes it. The routes read that table
//! and answer with the Postgres wire types. A row is stale only on two
//! signs. Its heartbeat is old on the clock of the reader. Its beat counter
//! stayed the same for one stale window. So a step of a wall clock does not
//! flag a live worker. Each case boots an app with a control database and a short
//! heartbeat interval.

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

use super::wire_contract as contract;

/// Waits for `go`, so its run stays live.
#[workflow]
async fn worker_parked(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    let go = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!({ "go": go }))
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

/// Boot an app on `dir` with a control database.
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
                .workflows(workflows![worker_parked])
                .worker(WorkerConfig {
                    worker_heartbeat_interval: BEAT,
                    ..WorkerConfig::default()
                })
                .sqlite_path(dir.join("app.harvest.db"))
                .api("/harvest"),
        )
        .build()
}

/// A connection to the control database of `dir`.
fn control(dir: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(dir.join("control.db")).expect("control database");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

/// The time now, in epoch milliseconds.
fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

/// Add a worker row of another process. Its heartbeat is `age` old.
fn seed(dir: &Path, worker_id: &str, age: Duration, shards: &str) {
    let at = now_ms() - i64::try_from(age.as_millis()).expect("an age");
    control(dir)
        .execute(
            "INSERT INTO harvest_fleet_workers \
             (worker_id, started_at, last_heartbeat_at, queues, shard_assignments, \
              max_concurrency, in_flight_count, host, version, status, build_id, labels, \
              max_concurrent_sessions, in_use_sessions, owner, pid, beat) \
             VALUES (?1, ?2, ?2, '[\"default\"]', ?3, 4, 0, 'elsewhere', '0.0.0', 'Active', \
              '', '{}', 0, 0, 'elsewhere', 1, 1)",
            rusqlite::params![worker_id, at, shards],
        )
        .expect("seed a worker row");
}

/// Add one to the beat of the row `worker_id`, and leave its heartbeat.
fn bump(dir: &Path, worker_id: &str) {
    control(dir)
        .execute(
            "UPDATE harvest_fleet_workers SET beat = beat + 1 WHERE worker_id = ?1",
            [worker_id],
        )
        .expect("bump the beat");
}

async fn get(client: &TestClient, path: &str) -> (u16, Value) {
    let response = client.get(path).send().await;
    let status = response.status.as_u16();
    (
        status,
        serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    )
}

async fn post(client: &TestClient, path: &str, body: &Value) -> (u16, Value) {
    let response = client.post(path).json(body).send().await;
    let status = response.status.as_u16();
    (
        status,
        serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    )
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

/// The row of this process, once its first heartbeat lands.
async fn own_row(client: &TestClient) -> Value {
    let rows = wait_for(client, "/harvest/workers", |body| {
        body.as_array().is_some_and(|rows| !rows.is_empty())
    })
    .await;
    rows[0].clone()
}

/// The row of `worker_id` in a bare list.
fn row_of<'a>(rows: &'a Value, worker_id: &str) -> Option<&'a Value> {
    rows.as_array()?
        .iter()
        .find(|row| row["worker_id"] == worker_id)
}

/// Twin of `fanout_degradation_integration::get_workers_partial_names_down_shard`
/// for one file: a complete read is a bare array of Postgres rows.
#[tokio::test(flavor = "multi_thread")]
async fn get_workers_returns_the_postgres_shape() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let row = own_row(&client).await;
    contract::worker_row_shape(&row);
    assert_eq!(row["status"], "Active", "{row}");
    assert_eq!(row["health"], "healthy", "{row}");
    assert_eq!(row["queues"], json!(["default"]), "{row}");
    assert_eq!(row["shard_assignments"], json!([0]), "{row}");
    assert_eq!(row["active_task_ids"], json!([]), "{row}");
    let id = row["worker_id"].as_str().expect("an id").to_owned();

    let (status, detail) = get(&client, &format!("/harvest/workers/{id}")).await;
    assert_eq!(status, 200, "{detail}");
    contract::worker_row_shape(&detail);
    assert_eq!(detail["worker_id"], id);

    let (status, _) = get(&client, "/harvest/workers/no-such-worker").await;
    assert_eq!(status, 404);
    let (status, _) = get(&client, "/harvest/workers?status=Asleep").await;
    assert_eq!(status, 400);
    let (status, body) = get(&client, "/harvest/workers?queue=other").await;
    assert_eq!((status, body), (200, json!([])));
}

/// Twin of the Postgres registration and heartbeat, which merge the codec
/// capability of the process into the labels of its row. An activation of
/// a codec key reads it. The operator labels stay.
#[tokio::test(flavor = "multi_thread")]
async fn the_worker_row_advertises_the_codec_capability() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let row = own_row(&client).await;
    assert_eq!(row["labels"]["codec_envelope_version"], json!(2), "{row}");
    assert_eq!(
        row["labels"]["codec_registered_key_ids"],
        json!([]),
        "{row}"
    );
}

/// Twin of `ui_integration::ui_workers_stale_rows_flagged`.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_worker_is_flagged() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    own_row(&client).await;
    seed(dir.path(), "ghost", Duration::from_secs(3600), "[0]");
    let stale = wait_for(&client, "/harvest/workers?health=stale", |body| {
        row_of(body, "ghost").is_some()
    })
    .await;
    assert_eq!(stale.as_array().map(Vec::len), Some(1), "{stale}");
    let healthy = wait_for(&client, "/harvest/workers?health=healthy", |_| true).await;
    assert!(row_of(&healthy, "ghost").is_none(), "{healthy}");
    assert_eq!(healthy.as_array().map(Vec::len), Some(1), "{healthy}");
}

/// Twin of `ui_integration::ui_workers_banner_degraded_stale`, on the
/// health route.
#[tokio::test(flavor = "multi_thread")]
async fn workers_health_reports_degraded_when_stale() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    own_row(&client).await;
    seed(dir.path(), "ghost", Duration::from_secs(3600), "[0]");
    let body = wait_for(&client, "/harvest/workers/health", |body| {
        body["stale"] == 1
    })
    .await;
    contract::fleet_health_shape(&body);
    assert_eq!(body["healthy"], 1, "{body}");
    assert_eq!(body["draining"], 0, "{body}");
    assert_eq!(body["by_queue"], json!({ "default": 2 }), "{body}");
    assert_eq!(body["by_shard"], json!({ "0": 2 }), "{body}");
    assert_eq!(body["status"], "complete", "{body}");
    assert_eq!(body["unavailable_shards"], json!([]), "{body}");
}

/// A row whose heartbeat looks old but whose beat moves stays healthy. A
/// wall clock step on the writer or the reader moves the heartbeat time,
/// and the beat counter does not care.
#[tokio::test(flavor = "multi_thread")]
async fn a_clock_step_does_not_kill_a_live_worker() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    own_row(&client).await;
    seed(dir.path(), "stepped", Duration::from_secs(3600), "[0]");
    let until = Instant::now() + BEAT * 10;
    while Instant::now() < until {
        bump(dir.path(), "stepped");
        let (status, row) = get(&client, "/harvest/workers/stepped").await;
        assert_eq!(status, 200, "{row}");
        assert_eq!(row["health"], "healthy", "a live beat is not stale: {row}");
        tokio::time::sleep(BEAT / 2).await;
    }
    // The beat stops, so the next window flags the row.
    wait_for(&client, "/harvest/workers/stepped", |row| {
        row["health"] == "stale"
    })
    .await;
}

/// The drain routes keep the Postgres outcomes, and each drain writes an
/// audit row.
#[tokio::test(flavor = "multi_thread")]
async fn a_drain_marks_the_worker_and_answers_as_on_postgres() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let id = own_row(&client).await["worker_id"]
        .as_str()
        .expect("an id")
        .to_owned();

    let (status, preview) = get(&client, "/harvest/workers/drain-preview").await;
    assert_eq!(status, 200, "{preview}");
    let items = preview.as_array().expect("a preview list");
    assert_eq!(items.len(), 1, "{preview}");
    items.iter().for_each(contract::drain_preview_item_shape);

    let (status, bad) = post(
        &client,
        &format!("/harvest/workers/{id}/drain"),
        &json!({ "deadline_at": "soon" }),
    )
    .await;
    assert_eq!(status, 400, "{bad}");

    let (status, body) = post(&client, &format!("/harvest/workers/{id}/drain"), &json!({})).await;
    assert_eq!(status, 200, "{body}");
    contract::drain_response_shape(&body);
    assert_eq!(body["outcome"], "accepted", "{body}");
    assert_eq!(body["shard_ids"], json!([0]), "{body}");
    assert!(body["drain_deadline_at"].is_string(), "{body}");

    let (_, again) = post(&client, &format!("/harvest/workers/{id}/drain"), &json!({})).await;
    assert_eq!(again["outcome"], "already_draining", "{again}");
    assert_eq!(
        again["drain_deadline_at"], body["drain_deadline_at"],
        "a default re-drain keeps the stored deadline: {again}"
    );

    let (_, row) = get(&client, &format!("/harvest/workers/{id}")).await;
    assert_eq!(row["status"], "Draining", "{row}");
    let (_, preview) = get(&client, "/harvest/workers/drain-preview").await;
    assert_eq!(
        preview,
        json!([]),
        "a drained worker leaves the default preview"
    );
    let (_, preview) = get(&client, "/harvest/workers/drain-preview?status=Draining").await;
    assert_eq!(preview.as_array().map(Vec::len), Some(1), "{preview}");

    let (status, _) = post(&client, "/harvest/workers/no-such-worker/drain", &json!({})).await;
    assert_eq!(status, 404);

    let audit = wait_for(
        &client,
        "/harvest/admin/audit?operation=worker.drain",
        |body| {
            body["rows"]
                .as_array()
                .or_else(|| body.as_array())
                .is_some_and(|rows| rows.len() >= 3)
        },
    )
    .await;
    assert!(audit.to_string().contains(&id), "{audit}");
}

/// A stale worker takes the drain as `stale_worker`, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_drain_of_a_stale_worker_is_stale_worker() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    own_row(&client).await;
    seed(dir.path(), "ghost", Duration::from_secs(3600), "[]");
    wait_for(&client, "/harvest/workers/ghost", |row| {
        row["health"] == "stale"
    })
    .await;
    let (status, body) = post(&client, "/harvest/workers/ghost/drain", &json!({})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["outcome"], "stale_worker", "{body}");
}

/// The driver of a file holds each live run of it, so its pinned list
/// names them.
#[tokio::test(flavor = "multi_thread")]
async fn pinned_lists_the_runs_of_the_file_that_a_worker_drives() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let id = own_row(&client).await["worker_id"]
        .as_str()
        .expect("an id")
        .to_owned();
    let (status, started) = post(
        &client,
        "/harvest/workflows/worker_parked/start",
        &json!({ "workflow_id": "pinned-1", "input": null }),
    )
    .await;
    assert_eq!(status, 201, "{started}");
    let exec = started["execution_id"].as_str().expect("an id").to_owned();

    let pinned = wait_for(&client, &format!("/harvest/workers/{id}/pinned"), |body| {
        body.as_array().is_some_and(|rows| !rows.is_empty())
    })
    .await;
    let rows = pinned.as_array().expect("a list");
    assert_eq!(rows.len(), 1, "{pinned}");
    contract::pinned_row_shape(&rows[0]);
    assert_eq!(rows[0]["execution_id"], exec.as_str());
    assert_eq!(rows[0]["workflow_name"], "worker_parked");
    assert_eq!(rows[0]["workflow_id"], "pinned-1");
    assert_eq!(rows[0]["state"], "RUNNING");
    assert_eq!(rows[0]["queue_name"], "default");

    let (status, none) = get(&client, "/harvest/workers/no-such-worker/pinned").await;
    assert_eq!((status, none), (200, json!([])));
}

/// The heartbeat time of `row`, as the route writes it.
fn heartbeat_of(row: &Value) -> jiff::Timestamp {
    row["last_heartbeat_at"]
        .as_str()
        .and_then(|at| at.parse().ok())
        .unwrap_or_else(|| panic!("a heartbeat time: {row}"))
}

/// The host clock of a live worker runs one hour behind the clock of the
/// reader. Its beat moves, so the worker still drives its file. Its pinned
/// list keeps its run, pinned past the time of the read, as its detail
/// keeps the task of the run.
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_host_clock_keeps_the_pinned_runs() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let id = own_row(&client).await["worker_id"]
        .as_str()
        .expect("an id")
        .to_owned();
    let (status, started) = post(
        &client,
        "/harvest/workflows/worker_parked/start",
        &json!({ "workflow_id": "pinned-slow-clock", "input": null }),
    )
    .await;
    assert_eq!(status, 201, "{started}");
    wait_for(&client, &format!("/harvest/workers/{id}/pinned"), |body| {
        body.as_array().is_some_and(|rows| !rows.is_empty())
    })
    .await;

    // Each beat now writes a heartbeat time one hour behind.
    control(dir.path())
        .execute_batch(
            "CREATE TRIGGER slow_clock AFTER UPDATE OF beat ON harvest_fleet_workers \
             BEGIN \
               UPDATE harvest_fleet_workers \
               SET last_heartbeat_at = NEW.last_heartbeat_at - 3600000 \
               WHERE worker_id = NEW.worker_id; \
             END;",
        )
        .expect("the trigger");
    let half_hour = jiff::SignedDuration::from_secs(1800);
    wait_for(&client, &format!("/harvest/workers/{id}"), |row| {
        heartbeat_of(row) < jiff::Timestamp::now() - half_hour
    })
    .await;

    let until = Instant::now() + BEAT * 8;
    while Instant::now() < until {
        let (status, row) = get(&client, &format!("/harvest/workers/{id}")).await;
        assert_eq!(status, 200, "{row}");
        assert_eq!(row["health"], "healthy", "a live beat is not stale: {row}");
        let asked = jiff::Timestamp::now();
        let (status, pinned) = get(&client, &format!("/harvest/workers/{id}/pinned")).await;
        assert_eq!(status, 200, "{pinned}");
        let rows = pinned.as_array().expect("a list");
        assert_eq!(rows.len(), 1, "the live worker lost its run: {pinned}");
        assert_eq!(rows[0]["workflow_id"], "pinned-slow-clock");
        let sticky: jiff::Timestamp = rows[0]["sticky_until"]
            .as_str()
            .and_then(|at| at.parse().ok())
            .expect("a sticky time");
        assert!(sticky > asked, "{pinned}");
        tokio::time::sleep(BEAT / 2).await;
    }
}
