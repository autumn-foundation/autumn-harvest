//! `GET /admin/status` on one SQLite file.
//!
//! Each test is the twin of a test of `status_summary_integration.rs` or a
//! phase of `status_summary_localpg.rs`. The Postgres suites seed rows.
//! Here a real run makes each shape, and a fixture stores a dead letter in
//! the Harvest file, as the Postgres tests insert one.
//!
//! One Harvest file is the one shard of the app: shard `0`. The workers
//! block reads the worker registry on the control database. The shards
//! block is the report of `GET /admin/shards/health`.

// The `#[workflow]` macro reads the unused `_input` through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::builder::WorkerConfig;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_harvest_plugin::status_summary::StatusThresholds;
use autumn_web::config::{AutumnConfig, DatabaseConfig};
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

use super::wire_contract as contract;

/// Echoes its input.
#[activity]
async fn status_send(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Calls [`status_send`] once, then completes.
#[workflow]
async fn status_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity(&status_send_info(), input)
        .await
        .map_err(|error| error.to_string())
}

/// Waits for a signal that no test sends, so it has no pending work.
#[workflow]
async fn status_waiter(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("approval")
        .await
        .map_err(|error| error.to_string())
}

/// Sleeps for a day on a durable timer, so it sleeps correctly.
#[workflow]
async fn status_napper(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.timer("long_sleep", 86_400)
        .await
        .map_err(|error| error.to_string())?;
    Ok(Value::Null)
}

/// Echoes its input. Only the restart of the backlog test registers it.
#[activity]
async fn charge_card(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Calls `charge_card`, which the first app does not register, so its task
/// stays pending.
#[workflow]
async fn status_ghost(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity_raw("charge_card", input, "payments")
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

/// The plugin of each app, with a short heartbeat.
fn plugin(dir: &Path) -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![
            status_flow,
            status_waiter,
            status_napper,
            status_ghost
        ])
        .activities(activities![status_send])
        .worker(WorkerConfig {
            worker_heartbeat_interval: BEAT,
            ..WorkerConfig::default()
        })
        .sqlite_path(dir.join("app.harvest.db"))
        .api("/harvest")
}

/// Boot `plugin` on `dir` with a control database, in `profile`.
fn boot(dir: &Path, profile: &str, plugin: HarvestPlugin) -> TestClient {
    let control_db = dir.join("control.db");
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", control_db.display()));
    TestApp::new()
        .config(config)
        .profile(profile)
        .with_db(control_pool(&control_db))
        .plugin(plugin)
        .build()
}

/// Boot the app of `dir` in the `dev` profile.
fn app(dir: &Path) -> TestClient {
    boot(dir, "dev", plugin(dir))
}

/// Start `workflow` with the business id `id`. Return the execution id.
async fn start(client: &TestClient, workflow: &str, id: &str) -> String {
    let response = client
        .post(&format!("/harvest/workflows/{workflow}/start"))
        .json(&json!({ "workflow_id": id, "input": { "to": "ops" } }))
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    body["execution_id"].as_str().expect("an id").to_owned()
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

/// The status report once `done` accepts it. Each report keeps the wire
/// contract.
async fn status_until(client: &TestClient, done: impl Fn(&Value) -> bool) -> Value {
    let body = wait_for(client, "/harvest/admin/status", done).await;
    contract::admin_status_shape(&body);
    body
}

/// The block of the subsystem `name`.
fn subsystem<'a>(body: &'a Value, name: &str) -> &'a Value {
    body["subsystems"]
        .as_array()
        .expect("subsystems is a list")
        .iter()
        .find(|block| block["name"] == name)
        .unwrap_or_else(|| panic!("no {name} subsystem: {body}"))
}

/// The reason codes of a block.
fn codes(block: &Value) -> Vec<&str> {
    block["reason_codes"]
        .as_array()
        .expect("reason_codes is a list")
        .iter()
        .filter_map(Value::as_str)
        .collect()
}

/// Wait until the run `exec` is in `state`.
async fn wait_state(client: &TestClient, exec: &str, state: &str) {
    wait_for(client, &format!("/harvest/workflows/{exec}"), |body| {
        body["execution"]["state"] == state
    })
    .await;
}

/// Wait until the diagnosis of `exec` names the wait `kind`, so the body
/// has parked.
async fn parked(client: &TestClient, exec: &str, kind: &str) {
    wait_for(
        client,
        &format!("/harvest/workflows/{exec}/diagnose"),
        |body| body["blocked_on"]["type"] == kind,
    )
    .await;
}

/// A connection to the Harvest file of `dir`.
fn raw(dir: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(dir.join("app.harvest.db")).expect("the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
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
    .expect("age the events");
}

/// Make each timer of the run `exec` due now, so the driver fires it.
fn wake_timers(dir: &Path, exec: &str) {
    raw(dir)
        .execute(
            "UPDATE harvest_timers SET fire_at = 0 WHERE exec_id = ?1",
            rusqlite::params![exec],
        )
        .expect("wake the timers");
}

/// Store a dead letter of the run `exec` that failed `age_secs` ago.
fn store_dead_letter(dir: &Path, exec: &str, age_secs: i64) {
    let failed_at = jiff::Timestamp::now().as_microsecond() - age_secs * 1_000_000;
    raw(dir)
        .execute(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
                input_json, error, attempts, failed_at, owner, severity, workflow_name, \
                quota_key) \
             SELECT ?1, ?2, 'default', 'ACTIVITY', ?3, NULL, '{}', 'boom', 3, ?4, \
                    NULL, NULL, \
                    (SELECT workflow_name FROM harvest_executions WHERE exec_id = ?3), NULL",
            rusqlite::params![
                uuid::Uuid::new_v4().to_string(),
                uuid::Uuid::new_v4().to_string(),
                exec,
                failed_at,
            ],
        )
        .expect("store a dead letter");
}

/// A completed run of [`status_flow`], so the file and its driver are up.
async fn completed_run(client: &TestClient, id: &str) -> String {
    let exec = start(client, "status_flow", id).await;
    wait_state(client, &exec, "COMPLETED").await;
    exec
}

/// The history of `exec` replays on the core replayer.
async fn assert_replays(client: &TestClient, exec: &str, workflow: WorkflowInfo) {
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
        .register(vec![workflow])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// Twin of `status_summary_integration::healthy_fleet_reports_healthy_with_five_subsystems`.
///
/// A live driver covers each queue of the one file, and no run is stalled.
#[tokio::test(flavor = "multi_thread")]
async fn healthy_fleet_reports_healthy_with_five_subsystems() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = completed_run(&client, "healthy-1").await;

    let body = status_until(&client, |body| body["status"] == "healthy").await;
    assert_eq!(body["unavailable_shards"], json!([]), "{body}");
    let workers = subsystem(&body, "workers");
    assert_eq!(workers["active"], 1, "{workers}");
    assert_eq!(workers["total"], 1, "{workers}");
    assert_eq!(workers["outliers"], json!([]), "{workers}");
    let shards = subsystem(&body, "shards");
    assert_eq!(shards["ready"], 1, "{shards}");
    assert_eq!(shards["unavailable"], 0, "{shards}");
    assert_eq!(subsystem(&body, "dead_letters")["total"], 0, "{body}");
    assert_eq!(subsystem(&body, "queues")["max_backlog"], 0, "{body}");
    assert_eq!(subsystem(&body, "stalled_workflows")["count"], 0, "{body}");

    assert_replays(&client, &exec, status_flow_info()).await;
}

/// Twin of `status_summary_integration::seeded_dead_letters_make_dead_letters_subsystem_non_healthy`.
///
/// A fresh dead letter is an active failure, so the block is critical and
/// the overall verdict follows it.
#[tokio::test(flavor = "multi_thread")]
async fn seeded_dead_letters_make_dead_letters_subsystem_non_healthy() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = completed_run(&client, "dead-1").await;
    store_dead_letter(dir.path(), &exec, 0);

    let body = status_until(&client, |body| {
        subsystem(body, "dead_letters")["total"] == 1
    })
    .await;
    let dead = subsystem(&body, "dead_letters");
    assert_eq!(dead["status"], "critical", "{dead}");
    assert_eq!(dead["drill_down"], "/dead-letters/aggregate", "{dead}");
    assert_eq!(
        codes(dead),
        vec!["dlq_backlog", "dlq_recent_entry"],
        "{dead}"
    );
    assert_eq!(body["status"], "critical", "{body}");
}

/// Twin of `status_summary_integration::admin_status_requires_admin`.
#[tokio::test(flavor = "multi_thread")]
async fn admin_status_requires_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "test", plugin(dir.path()));
    let response = client.get("/harvest/admin/status").send().await;
    response.assert_status(401);
}

/// The workers block reads the registry, the shards block the shard health
/// report, and the dead-letter block the rows of the file. An old dead
/// letter is a backlog, not an active failure, so the block is degraded.
#[tokio::test(flavor = "multi_thread")]
async fn status_aggregates_workers_shards_and_dead_letters() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = completed_run(&client, "agg-1").await;
    store_dead_letter(dir.path(), &exec, 3_600);
    store_dead_letter(dir.path(), &exec, 7_200);

    let body = status_until(&client, |body| {
        subsystem(body, "shards")["ready"] == 1 && subsystem(body, "workers")["active"] == 1
    })
    .await;
    let workers = subsystem(&body, "workers");
    assert_eq!(workers["status"], "healthy", "{workers}");
    assert_eq!(workers["draining"], 0, "{workers}");
    assert_eq!(workers["unhealthy"], 0, "{workers}");
    assert_eq!(workers["outliers_total"], 0, "{workers}");
    let dead = subsystem(&body, "dead_letters");
    assert_eq!(dead["total"], 2, "{dead}");
    assert_eq!(dead["status"], "degraded", "{dead}");
    assert_eq!(codes(dead), vec!["dlq_backlog"], "{dead}");
    let age = dead["newest_entry_age_secs"].as_i64().expect("an age");
    assert!(
        (3_600..3_700).contains(&age),
        "the newest row is 1 h old: {dead}"
    );
    assert_eq!(body["status"], "degraded", "{body}");
}

/// Add the registry row of another live process that publishes the task
/// statistics `stats` in the cohort `cohort`.
fn seed_worker_with_stats(dir: &Path, worker_id: &str, cohort: &str, stats: &Value) {
    let conn = rusqlite::Connection::open(dir.join("control.db")).expect("control database");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    let now = jiff::Timestamp::now().as_millisecond();
    conn.execute(
        "INSERT INTO harvest_fleet_workers \
         (worker_id, started_at, last_heartbeat_at, queues, shard_assignments, \
          max_concurrency, in_flight_count, host, version, status, build_id, labels, \
          max_concurrent_sessions, in_use_sessions, owner, pid, beat, task_stats) \
         VALUES (?1, ?2, ?2, '[\"default\"]', '[0]', 4, 0, 'elsewhere', '0.0.0', 'Active', \
          '', '{}', 0, 0, 'elsewhere', 1, 1, ?3)",
        rusqlite::params![
            worker_id,
            now,
            json!({ "cohort": cohort, "stats": stats }).to_string()
        ],
    )
    .expect("seed a worker row");
}

/// Twin of the outlier phase of `status_summary_localpg`. Each process
/// publishes the outcomes of its recent tasks on its registry row. A live
/// row that fails far more often than its peers of one cohort is an outlier.
/// A row of another cohort is no peer.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_that_fails_more_than_its_peers_is_an_outlier() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    status_until(&client, |body| subsystem(body, "workers")["active"] == 1).await;
    let good = json!({ "tasks": 40, "failures": 0, "p99_latency_ms": 20 });
    seed_worker_with_stats(dir.path(), "peer-a", "c1", &good);
    seed_worker_with_stats(dir.path(), "peer-b", "c1", &good);
    seed_worker_with_stats(
        dir.path(),
        "flaky",
        "c1",
        &json!({ "tasks": 40, "failures": 30, "p99_latency_ms": 20 }),
    );
    seed_worker_with_stats(
        dir.path(),
        "alone",
        "c2",
        &json!({ "tasks": 40, "failures": 40, "p99_latency_ms": 20 }),
    );

    let body = status_until(&client, |body| {
        subsystem(body, "workers")["outliers_total"] == 1
    })
    .await;
    let workers = subsystem(&body, "workers");
    let outliers = workers["outliers"].as_array().expect("outliers");
    assert_eq!(outliers.len(), 1, "{workers}");
    assert_eq!(outliers[0]["worker_id"], "flaky", "{workers}");
    assert_eq!(outliers[0]["stats"]["failures"], 30, "{workers}");
}

/// Twin of phases (e) and (f) of `status_summary_localpg`. A run with no
/// pending work and no recent event is stalled. A run that sleeps on a
/// future timer is not.
#[tokio::test(flavor = "multi_thread")]
async fn a_stalled_run_counts_and_a_sleeper_does_not() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let napper = start(&client, "status_napper", "nap-1").await;
    parked(&client, &napper, "sleeping_timer").await;
    age(dir.path(), &napper, 2);

    let body = status_until(&client, |body| subsystem(body, "shards")["ready"] == 1).await;
    let stalled = subsystem(&body, "stalled_workflows");
    assert_eq!(stalled["count"], 0, "a sleeper is not stalled: {stalled}");
    assert_eq!(stalled["status"], "healthy", "{stalled}");

    let waiter = start(&client, "status_waiter", "wait-1").await;
    parked(&client, &waiter, "awaiting_signal").await;
    age(dir.path(), &waiter, 2);
    let body = status_until(&client, |body| {
        subsystem(body, "stalled_workflows")["count"] == 1
    })
    .await;
    let stalled = subsystem(&body, "stalled_workflows");
    assert_eq!(stalled["status"], "degraded", "{stalled}");
    assert_eq!(codes(stalled), vec!["stalled_workflows"], "{stalled}");
    assert_eq!(
        stalled["drill_down"], "/workflows?no_progress_minutes=60",
        "{stalled}"
    );

    wake_timers(dir.path(), &napper);
    wait_state(&client, &napper, "COMPLETED").await;
    assert_replays(&client, &napper, status_napper_info()).await;
    let response = client
        .post(&format!("/harvest/workflows/{waiter}/signal/approval"))
        .json(&json!({ "decision": "ok" }))
        .send()
        .await;
    response.assert_status(202);
    wait_state(&client, &waiter, "COMPLETED").await;
    assert_replays(&client, &waiter, status_waiter_info()).await;
}

/// A claimable task with no worker that can claim it is critical, as the
/// Postgres capacity check rules. A drain leaves the row `Draining`, so no
/// worker can claim the pending task. A restart that registers the activity
/// then completes the run.
#[tokio::test(flavor = "multi_thread")]
async fn a_backlog_with_only_a_draining_worker_is_critical() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let ghost = start(&client, "status_ghost", "ghost-1").await;
    let body = status_until(&client, |body| {
        subsystem(body, "queues")["max_backlog"] == 1
    })
    .await;
    let queues = subsystem(&body, "queues");
    assert_eq!(queues["max_backlog_queue"], "payments", "{queues}");
    assert_eq!(queues["status"], "healthy", "{queues}");
    assert_eq!(subsystem(&body, "workers")["status"], "healthy", "{body}");

    let workers = wait_for(&client, "/harvest/workers", |body| {
        body.as_array().is_some_and(|rows| !rows.is_empty())
    })
    .await;
    let id = workers[0]["worker_id"].as_str().expect("an id");
    let deadline = (jiff::Timestamp::now() + jiff::SignedDuration::from_hours(1)).to_string();
    let response = client
        .post(&format!("/harvest/workers/{id}/drain"))
        .json(&json!({ "deadline_at": deadline }))
        .send()
        .await;
    response.assert_status(200);

    let body = status_until(&client, |body| subsystem(body, "workers")["draining"] == 1).await;
    let workers = subsystem(&body, "workers");
    assert_eq!(workers["active"], 0, "{workers}");
    assert_eq!(workers["status"], "critical", "{workers}");
    assert_eq!(codes(workers), vec!["worker_no_active"], "{workers}");
    assert_eq!(workers["drill_down"], "/workers/health", "{workers}");
    assert_eq!(body["status"], "critical", "{body}");

    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the Harvest");
    handle.shutdown().await.expect("stop the driver");
    let restarted = boot(
        dir.path(),
        "dev",
        plugin(dir.path()).activities(activities![charge_card]),
    );
    wait_state(&restarted, &ghost, "COMPLETED").await;
    assert_replays(&restarted, &ghost, status_ghost_info()).await;
}

/// `HarvestPlugin::with_status_thresholds` sets the thresholds of the
/// verdict, as on Postgres. Two old dead letters stay under a degraded
/// total of five.
#[tokio::test(flavor = "multi_thread")]
async fn the_status_thresholds_of_the_plugin_apply() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(
        dir.path(),
        "dev",
        plugin(dir.path()).with_status_thresholds(StatusThresholds {
            dlq_degraded_total: 5,
            ..StatusThresholds::default()
        }),
    );
    let exec = completed_run(&client, "thr-1").await;
    store_dead_letter(dir.path(), &exec, 3_600);
    store_dead_letter(dir.path(), &exec, 3_600);

    let body = status_until(&client, |body| {
        subsystem(body, "dead_letters")["total"] == 2
    })
    .await;
    let dead = subsystem(&body, "dead_letters");
    assert_eq!(dead["status"], "healthy", "{dead}");
    assert_eq!(dead["drill_down"], Value::Null, "{dead}");
}
