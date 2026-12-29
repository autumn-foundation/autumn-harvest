//! `GET /workflows/{id}/diagnose` on SQLite.
//!
//! Each test is the twin of a test of `stall_diagnosis_integration.rs`. The
//! Postgres suite seeds task rows and worker rows. Here one driver is the
//! only worker of the file, so a test makes each shape with a real run:
//!
//! - An activity that the app does not register has no worker.
//! - A body that sleeps keeps its row `RUNNING` and the driver busy.
//! - A retry backoff, a rate limit or a concurrency cap keeps a row waiting.
//! - The admin routes force a breaker open and hold a queue or an activity.
//! - A second app on the same file is a restart. It changes the worker id,
//!   the labels and the registered code.
//!
//! Some facts take a real run too long to make: an old event, an overdue
//! timer or a replay divergence. An update of a row makes each of them. Every
//! answer runs the shared check of `support/wire_contract.rs`.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::ParentClosePolicy;
use autumn_harvest::builder::WorkerConfig;
use autumn_harvest::context::SessionOptions;
use autumn_harvest::policy::{CircuitBreakerPolicy, JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::AppState;
use autumn_web::test::{TestApp, TestClient, TestResponse};
use serde_json::{Value, json};

use super::wire_contract::{self as contract, Reply};

// ── Activities ──────────────────────────────────────────────────────────────

/// How long a holding body keeps the driver.
const HOLD: Duration = Duration::from_secs(120);

/// Keeps its row `RUNNING`. The driver runs the body, so it is busy too.
#[activity]
async fn hold(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    tokio::time::sleep(HOLD).await;
    Ok(n)
}

/// Runs only on a worker with the label `gpu = true`.
#[activity(requires = "gpu = true")]
async fn gpu_job(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    tokio::time::sleep(HOLD).await;
    Ok(n)
}

/// A session member. It holds the driver as [`hold`] does.
#[activity]
async fn session_activity(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    tokio::time::sleep(HOLD).await;
    Ok(n)
}

/// A breaker that trips at three failures in a minute and cools for 30 s.
#[activity(circuit_breaker = CircuitBreakerPolicy::new(
    3,
    Duration::from_secs(60),
    Duration::from_secs(30)
))]
async fn charge_breaker(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Always fails. Its retries follow at once, so the breaker trips.
#[activity(
    circuit_breaker = CircuitBreakerPolicy::new(
        3,
        Duration::from_secs(60),
        Duration::from_secs(30)
    ),
    retry = RetryPolicy {
        max_attempts: 20,
        initial_interval: Duration::from_millis(10),
        backoff_coefficient: 1.0,
        max_interval: Duration::from_millis(10),
        non_retryable_errors: Vec::new(),
        jitter: JitterPolicy::None,
    }
)]
async fn trips(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    Err("gateway 503".to_owned())
}

/// Always fails. Its retry waits one hour.
#[activity(retry = RetryPolicy::fixed(3, Duration::from_secs(3600)).with_jitter(autumn_harvest::policy::JitterPolicy::None))]
async fn flaky(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    Err("connection reset".to_owned())
}

/// One token per thousand seconds, so a second call waits.
#[activity(
    rate_limit_rps = 0.001,
    rate_limit_burst = 1.0,
    rate_limit_key = "tenant:acme"
)]
async fn send_paced(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// One at a time under the key `tenant:acme`. Each call holds the driver.
#[activity(max_concurrent = 1, concurrency_key = "tenant:acme")]
async fn capped(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    tokio::time::sleep(HOLD).await;
    Ok(n)
}

#[activity]
async fn send_email(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

// ── Workflows ───────────────────────────────────────────────────────────────

/// Calls `charge_card` on `payments`. No app registers `charge_card`.
#[workflow]
async fn ghost_call(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.execute_activity_raw("charge_card", json!(n), "payments")
        .await
        .map_err(|e| e.to_string())
}

/// Calls `activity` on `queue`, by name.
async fn call(ctx: &WorkflowContext, activity: &str, queue: &str) -> Result<Value, String> {
    ctx.execute_activity_raw(activity, json!(1), queue)
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn held(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    call(ctx, "hold", "payments").await
}

#[workflow]
async fn gated(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    call(ctx, "gpu_job", "payments").await
}

#[workflow]
async fn breaker_wf(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    call(ctx, "charge_breaker", "payments").await
}

#[workflow]
async fn tripping(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&trips_info(), n)
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn backing_off(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&flaky_info(), n)
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn paced_twice(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let first: i64 = ctx
        .execute_activity(&send_paced_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    ctx.execute_activity(&send_paced_info(), first + 1)
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn capped_pair(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let info = capped_info();
    let (a, b) = futures::join!(
        ctx.execute_activity::<i64, i64>(&info, n),
        ctx.execute_activity::<i64, i64>(&info, n + 1)
    );
    Ok(a.map_err(|e| e.to_string())? + b.map_err(|e| e.to_string())?)
}

#[workflow]
async fn emailer(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    call(ctx, "send_email", "email").await
}

/// Three holding slots on `payments` and one slot with no worker.
#[workflow]
async fn fan(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let (a, b, c, d) = futures::join!(
        call(ctx, "hold", "payments"),
        call(ctx, "hold", "payments"),
        call(ctx, "hold", "payments"),
        call(ctx, "charge_card", "typo-queue")
    );
    Ok(json!([a?, b?, c?, d?]))
}

/// A held `send_email` slot and a `charge_card` slot with no worker.
#[workflow]
async fn mixed(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let (a, b) = futures::join!(
        call(ctx, "send_email", "email"),
        call(ctx, "charge_card", "payments")
    );
    Ok(json!([a?, b?]))
}

#[workflow]
async fn napper(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.timer("long_sleep", 86_400)
        .await
        .map_err(|e| e.to_string())?;
    Ok(Value::Null)
}

#[workflow]
async fn waiter(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.wait_for_signal("approval")
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn kid(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

#[workflow]
async fn awaiting_parent(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("kid", json!(1))
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn detaching_parent(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_detached_raw("kid", json!(2), ParentClosePolicy::Abandon)
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("approval")
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn bridge(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.execute_activity_external("await_partner", json!({}), "default", 3600)
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn completes(_ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    Ok(json!(n))
}

#[workflow]
async fn fails(_ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    Err("boom".to_owned())
}

#[workflow]
async fn pinned(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let session = ctx
        .create_session(SessionOptions::new("gpu"))
        .await
        .map_err(|e| e.to_string())?;
    session
        .execute_activity_raw("session_activity", json!(1), "gpu")
        .await
        .map_err(|e| e.to_string())
}

// ── App ─────────────────────────────────────────────────────────────────────

/// The app code, before the activities and the labels.
fn base() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![
            ghost_call,
            held,
            gated,
            breaker_wf,
            tripping,
            backing_off,
            paced_twice,
            capped_pair,
            emailer,
            fan,
            mixed,
            napper,
            waiter,
            kid,
            awaiting_parent,
            detaching_parent,
            bridge,
            completes,
            fails,
            pinned
        ])
        .api("/harvest")
}

/// Every activity, on a worker with no labels.
fn plugin() -> HarvestPlugin {
    base().activities(activities![
        hold,
        gpu_job,
        session_activity,
        charge_breaker,
        trips,
        flaky,
        send_paced,
        capped,
        send_email
    ])
}

/// Every activity, on a worker with the label `gpu = true`.
fn gpu_plugin() -> HarvestPlugin {
    plugin().worker(WorkerConfig {
        labels: HashMap::from([("gpu".to_owned(), "true".to_owned())]),
        ..WorkerConfig::default()
    })
}

/// `plugin` on a worker that hosts sessions. The default worker hosts none.
fn sessions(plugin: HarvestPlugin) -> HarvestPlugin {
    plugin.worker(WorkerConfig {
        max_concurrent_sessions: 4,
        ..WorkerConfig::default()
    })
}

/// Waits until the member row of the `pinned` run names its host.
async fn wait_for_the_pin(dir: &Path, exec: &str) {
    wait_rows(
        dir,
        exec,
        "SELECT COUNT(*) FROM harvest_tasks WHERE exec_id = ?1 \
         AND name = 'session_activity' AND session_worker_id IS NOT NULL",
    )
    .await;
}

fn app_of(dir: &Path, profile: &str, plugin: HarvestPlugin) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin)
        .build()
}

fn app(dir: &Path) -> TestClient {
    app_of(dir, "dev", plugin())
}

/// Stop the driver as the shutdown hook would. The app keeps serving reads.
async fn stop_driver(client: &TestClient) {
    let state: &AppState = client.state();
    state
        .extension::<HarvestSqlite>()
        .expect("the SQLite handle")
        .shutdown()
        .await
        .expect("the driver stops");
}

/// A raw connection on the Harvest file of `dir`.
fn raw(dir: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn
}

fn reply(response: &TestResponse) -> Reply {
    Reply {
        status: response.status.as_u16(),
        retry_after: None,
        execution_id: None,
        body: if response.body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&response.body).unwrap_or(Value::Null)
        },
    }
}

async fn get(client: &TestClient, path: &str) -> Reply {
    reply(&client.get(&format!("/harvest{path}")).send().await)
}

async fn post(client: &TestClient, path: &str, body: &Value) -> Reply {
    reply(
        &client
            .post(&format!("/harvest{path}"))
            .json(body)
            .send()
            .await,
    )
}

async fn start(client: &TestClient, workflow: &str) -> String {
    let answer = post(
        client,
        &format!("/workflows/{workflow}/start"),
        &json!({ "input": 1 }),
    )
    .await;
    assert_eq!(answer.status, 201, "{answer:?}");
    answer.body["execution_id"].as_str().unwrap().to_owned()
}

/// One diagnosis of `exec`. It must answer `200` in the shared shape.
async fn diagnose(client: &TestClient, exec: &str) -> Value {
    let answer = get(client, &format!("/workflows/{exec}/diagnose")).await;
    assert_eq!(answer.status, 200, "{answer:?}");
    contract::diagnose_response_shape(&answer.body);
    answer.body
}

/// Diagnose `exec` until `done` accepts the answer, or fail after 15 s.
///
/// The driver makes each shape in its own time, so a test waits for it.
async fn diagnose_until(client: &TestClient, exec: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let body = diagnose(client, exec).await;
        if done(&body) {
            return body;
        }
        assert!(Instant::now() < deadline, "timed out on {exec}: {body}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Diagnose `exec` until its verdict is `kind`.
async fn diagnose_kind(client: &TestClient, exec: &str, kind: &str) -> Value {
    diagnose_until(client, exec, |body| self::kind(body) == kind).await
}

/// The `blocked_on.type` discriminator, or `terminal`.
fn kind(body: &Value) -> &str {
    body["blocked_on"]["type"].as_str().unwrap_or("terminal")
}

fn reasons(body: &Value) -> Vec<&str> {
    body["contributing_reason_codes"]
        .as_array()
        .expect("reason codes")
        .iter()
        .filter_map(Value::as_str)
        .collect()
}

/// Wait until the stored rows of `exec` satisfy `sql`, a count query.
async fn wait_rows(dir: &Path, exec: &str, sql: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let count: i64 = raw(dir).query_row(sql, [exec], |row| row.get(0)).unwrap();
        if count > 0 {
            return;
        }
        assert!(Instant::now() < deadline, "timed out on {sql}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

// ── AC3: no live worker ─────────────────────────────────────────────────────

/// Twin of `ac3_pending_activity_with_no_live_worker_is_stalled_and_names_the_queue`.
#[tokio::test(flavor = "multi_thread")]
async fn ac3_pending_activity_with_no_live_worker_is_stalled_and_names_the_queue() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "ghost_call").await;

    let body = diagnose_kind(&client, &exec, "activity_no_worker").await;
    assert_eq!(body["blocked_on"]["queue"], "payments", "{body}");
    assert_eq!(body["health"], "stalled", "{body}");
    assert!(reasons(&body).contains(&"no_live_worker"), "{body}");
}

/// Twin of `ac3_control_live_worker_removes_the_no_worker_verdict`. The
/// driver serves the row, so the verdict is not `activity_no_worker`.
#[tokio::test(flavor = "multi_thread")]
async fn ac3_control_live_worker_removes_the_no_worker_verdict() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "held").await;

    let body = diagnose_kind(&client, &exec, "healthy_in_progress").await;
    assert_eq!(body["health"], "healthy", "{body}");
}

/// A stopped driver serves no row, so each row has no live worker.
#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_driver_leaves_no_live_worker() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "backing_off").await;
    diagnose_kind(&client, &exec, "activity_retrying").await;
    stop_driver(&client).await;

    let body = diagnose(&client, &exec).await;
    assert_eq!(kind(&body), "activity_no_worker", "{body}");
    assert_eq!(body["health"], "stalled", "{body}");
}

// ── AC4: a long durable sleep is not a stall ────────────────────────────────

/// Twin of `ac4_future_timer_is_healthy_regardless_of_event_age`.
#[tokio::test(flavor = "multi_thread")]
async fn ac4_future_timer_is_healthy_regardless_of_event_age() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "napper").await;
    diagnose_kind(&client, &exec, "sleeping_timer").await;
    // Two years old: the guard of the event log refuses an update, so the
    // fixture turns it off for one transaction.
    let two_years_us = 730 * 86_400 * 1_000_000_i64;
    autumn_harvest_sqlite::append_only::with_guard_off(&mut raw(dir.path()), |tx| {
        tx.execute(
            "UPDATE harvest_events SET recorded_at = recorded_at - ?2 WHERE exec_id = ?1",
            rusqlite::params![exec, two_years_us],
        )
    })
    .unwrap();

    let body = diagnose(&client, &exec).await;
    assert_eq!(kind(&body), "sleeping_timer", "{body}");
    assert_eq!(body["health"], "healthy", "{body}");
    assert!(body["blocked_on"]["fires_at"].is_string(), "{body}");
    let age = body["last_event_age_seconds"].as_f64().expect("an age");
    assert!(age > 86_400.0 * 365.0, "the fixture is old: {age}");
}

// ── AC5: circuit open, and retry backoff ────────────────────────────────────

/// Twin of `ac5_forced_open_circuit_reports_circuit_open_without_a_cooldown`.
#[tokio::test(flavor = "multi_thread")]
async fn ac5_forced_open_circuit_reports_circuit_open_without_a_cooldown() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let forced = post(
        &client,
        "/admin/circuits/charge_breaker/force-open",
        &json!({}),
    )
    .await;
    assert_eq!(forced.status, 200, "{forced:?}");
    let exec = start(&client, "breaker_wf").await;

    let body = diagnose_kind(&client, &exec, "activity_circuit_open").await;
    assert_eq!(body["blocked_on"]["activity_name"], "charge_breaker");
    assert_eq!(body["health"], "stalled", "{body}");
    assert!(reasons(&body).contains(&"circuit_open"), "{body}");
    assert!(body["blocked_on"].get("cooldown_until").is_none(), "{body}");
    assert_eq!(body["blocked_on"]["forced_open"], true, "{body}");
}

/// Twin of `ac5_organically_tripped_circuit_reports_a_derived_cooldown_until`.
/// Three real failures trip the breaker, which holds the next retry.
#[tokio::test(flavor = "multi_thread")]
async fn ac5_organically_tripped_circuit_reports_a_derived_cooldown_until() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let before = jiff::Timestamp::now();
    let exec = start(&client, "tripping").await;

    let body = diagnose_kind(&client, &exec, "activity_circuit_open").await;
    assert_eq!(body["health"], "degraded", "{body}");
    assert_eq!(body["blocked_on"]["forced_open"], false, "{body}");
    let cooldown: jiff::Timestamp = body["blocked_on"]["cooldown_until"]
        .as_str()
        .unwrap_or_else(|| panic!("an organic trip has a cooldown: {body}"))
        .parse()
        .unwrap();
    assert!(
        cooldown > before
            && cooldown <= jiff::Timestamp::now() + jiff::SignedDuration::from_secs(31),
        "the cooldown lands inside the 30 s window: {cooldown} vs {before}"
    );
}

/// Twin of `ac5_backing_off_task_reports_retrying_with_attempt_error_and_next_attempt`.
#[tokio::test(flavor = "multi_thread")]
async fn ac5_backing_off_task_reports_retrying_with_attempt_error_and_next_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "backing_off").await;

    let body = diagnose_kind(&client, &exec, "activity_retrying").await;
    assert_eq!(body["blocked_on"]["activity_name"], "flaky");
    assert!(body["blocked_on"]["attempt"].as_i64().is_some(), "{body}");
    assert_eq!(body["blocked_on"]["last_error"], "connection reset");
    assert!(body["blocked_on"]["next_attempt_at"].is_string(), "{body}");
    assert_eq!(body["health"], "healthy", "{body}");
}

/// Twin of `ac2_not_due_task_without_an_error_reports_deferred_not_retrying`.
/// A row that waits with no recorded error is a deferral.
#[tokio::test(flavor = "multi_thread")]
async fn ac2_not_due_task_without_an_error_reports_deferred_not_retrying() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "backing_off").await;
    diagnose_kind(&client, &exec, "activity_retrying").await;
    raw(dir.path())
        .execute(
            "UPDATE harvest_tasks SET last_error = NULL WHERE exec_id = ?1",
            [&exec],
        )
        .unwrap();

    let body = diagnose(&client, &exec).await;
    assert_eq!(kind(&body), "activity_deferred", "{body}");
    assert_eq!(body["blocked_on"]["activity_name"], "flaky");
    assert!(body["blocked_on"]["next_attempt_at"].is_string(), "{body}");
    assert_eq!(body["health"], "healthy", "{body}");
    assert!(body["blocked_on"]["last_error"].is_null(), "{body}");
}

// ── AC6: no pending work of any kind ────────────────────────────────────────

/// Twin of `ac6_running_with_no_pending_work_is_stalled`. A run that waits
/// on no row and that no drive is due for has no pending work.
#[tokio::test(flavor = "multi_thread")]
async fn ac6_running_with_no_pending_work_is_stalled() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "completes").await;
    diagnose_kind(&client, &exec, "terminal").await;
    stop_driver(&client).await;
    // The run opens again with its start event only, as the Postgres
    // fixture seeds it. A replay then finds no wait.
    let conn = raw(dir.path());
    conn.execute(
        "UPDATE harvest_executions SET state = 'RUNNING', output_json = NULL, \
         closed_at = NULL WHERE exec_id = ?1",
        [&exec],
    )
    .unwrap();
    conn.execute(
        "DELETE FROM harvest_events WHERE exec_id = ?1 \
         AND json_extract(event_json, '$.type') <> 'WorkflowStarted'",
        [&exec],
    )
    .unwrap();

    let body = diagnose(&client, &exec).await;
    assert_eq!(kind(&body), "no_pending_work", "{body}");
    assert_eq!(body["health"], "stalled", "{body}");
    assert!(reasons(&body).is_empty(), "{body}");
}

/// A run that a drive has work for is not `no_pending_work`. Here no worker
/// can drive it, because the app no longer registers its workflow.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_due_for_a_drive_is_not_reported_as_no_pending_work() {
    let dir = tempfile::tempdir().unwrap();
    let exec = {
        let client = app(dir.path());
        let exec = start(&client, "waiter").await;
        diagnose_kind(&client, &exec, "awaiting_signal").await;
        stop_driver(&client).await;
        exec
    };
    // A buffered signal makes the run due for its next drive.
    raw(dir.path())
        .execute(
            "INSERT INTO harvest_signals (exec_id, name, payload_json, received_at) \
             VALUES (?1, 'approval', 'true', ?2)",
            rusqlite::params![exec, now_ms()],
        )
        .unwrap();
    let client = app_of(dir.path(), "dev", HarvestPlugin::new().api("/harvest"));

    let body = diagnose(&client, &exec).await;
    assert_ne!(kind(&body), "no_pending_work", "{body}");
    assert_eq!(kind(&body), "workflow_no_worker", "{body}");
    assert_eq!(body["health"], "stalled", "{body}");
}

/// Twin of `pending_workflow_task_with_no_live_worker_reports_workflow_no_worker`.
/// The run takes its decisions on its own queue, so the verdict names it.
/// No app registers its workflow after the restart, so no worker drives it.
#[tokio::test(flavor = "multi_thread")]
async fn pending_workflow_task_with_no_live_worker_reports_workflow_no_worker() {
    let dir = tempfile::tempdir().unwrap();
    let exec = {
        let client = app(dir.path());
        let answer = post(
            &client,
            "/workflows/waiter/start",
            &json!({ "input": 1, "queue": "orphan-queue" }),
        )
        .await;
        assert_eq!(answer.status, 201, "{answer:?}");
        let exec = answer.body["execution_id"].as_str().unwrap().to_owned();
        diagnose_kind(&client, &exec, "awaiting_signal").await;
        stop_driver(&client).await;
        exec
    };
    raw(dir.path())
        .execute(
            "INSERT INTO harvest_signals (exec_id, name, payload_json, received_at) \
             VALUES (?1, 'approval', 'true', ?2)",
            rusqlite::params![exec, now_ms()],
        )
        .unwrap();
    let client = app_of(dir.path(), "dev", HarvestPlugin::new().api("/harvest"));

    let body = diagnose(&client, &exec).await;
    assert_eq!(kind(&body), "workflow_no_worker", "{body}");
    assert_eq!(body["blocked_on"]["queue"], "orphan-queue", "{body}");
    assert_eq!(body["health"], "stalled", "{body}");
}

// ── AC7: terminal, 404, and zero writes ─────────────────────────────────────

/// Twin of `ac7_terminal_execution_reports_terminal_outcome_and_no_blocked_on`.
#[tokio::test(flavor = "multi_thread")]
async fn ac7_terminal_execution_reports_terminal_outcome_and_no_blocked_on() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "fails").await;

    let body = diagnose_until(&client, &exec, |body| body["health"] == "terminal").await;
    assert!(body.get("blocked_on").is_none(), "{body}");
    assert_eq!(body["terminal_outcome"]["state"], "FAILED");
    assert!(
        body["terminal_outcome"]["error"]
            .as_str()
            .is_some_and(|error| error.contains("boom")),
        "{body}"
    );
    assert!(
        body["terminal_outcome"]["completed_at"].is_string(),
        "{body}"
    );
    assert_eq!(body["wait_set"], "not_consulted", "{body}");
}

/// Twin of `ac7_unknown_id_returns_404_and_malformed_id_returns_400`.
#[tokio::test(flavor = "multi_thread")]
async fn ac7_unknown_id_returns_404_and_malformed_id_returns_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let missing = ExecutionId::new();
    let answer = get(&client, &format!("/workflows/{missing}/diagnose")).await;
    assert_eq!(answer.status, 404, "{answer:?}");
    assert!(
        answer.body.to_string().contains(&format!(
            "workflow execution {missing} not found (classic DAG runs are not on the \
             execution path)"
        )),
        "the Postgres message: {answer:?}"
    );
    let answer = get(&client, "/workflows/not-a-uuid/diagnose").await;
    assert_eq!(answer.status, 400, "{answer:?}");
    // The probe id of the route parity guard is unknown too.
    let probe = get(
        &client,
        "/workflows/00000000-0000-4000-8000-000000000001/diagnose",
    )
    .await;
    assert_eq!(probe.status, 404, "{probe:?}");
}

/// The rows a write would have to move: the event count, the run row and
/// each task row.
fn fingerprint(dir: &Path, exec: &str) -> (i64, String, String) {
    let conn = raw(dir);
    let events = conn
        .query_row(
            "SELECT COUNT(*) FROM harvest_events WHERE exec_id = ?1",
            [exec],
            |row| row.get(0),
        )
        .unwrap();
    let run = conn
        .query_row(
            "SELECT state || '|' || IFNULL(local_retry_at, '') || '|' || start_pending \
             FROM harvest_executions WHERE exec_id = ?1",
            [exec],
            |row| row.get(0),
        )
        .unwrap();
    let tasks = conn
        .query_row(
            "SELECT IFNULL(GROUP_CONCAT(task_id || ':' || state || ':' || attempt || ':' || \
             run_at || ':' || parked, ','), '') FROM harvest_tasks WHERE exec_id = ?1",
            [exec],
            |row| row.get(0),
        )
        .unwrap();
    (events, run, tasks)
}

/// Twin of `ac7_diagnosis_performs_no_writes_and_never_advances_a_breaker`.
#[tokio::test(flavor = "multi_thread")]
async fn ac7_diagnosis_performs_no_writes_and_never_advances_a_breaker() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "ghost_call").await;
    diagnose_kind(&client, &exec, "activity_no_worker").await;

    let before = fingerprint(dir.path(), &exec);
    let phase_before = get(&client, "/admin/circuits/charge_breaker").await;
    let first = diagnose(&client, &exec).await;
    let second = diagnose(&client, &exec).await;
    let third = diagnose(&client, &exec).await;

    assert_eq!(before, fingerprint(dir.path(), &exec), "no write");
    let phase_after = get(&client, "/admin/circuits/charge_breaker").await;
    assert_eq!(phase_before.body["state"], phase_after.body["state"]);
    assert_eq!(kind(&first), kind(&second));
    assert_eq!(kind(&second), kind(&third));
}

// ── AC2: the remaining verdicts ─────────────────────────────────────────────

/// Twin of `ac2_awaited_unsent_signal_is_named_via_the_replay_drive`.
#[tokio::test(flavor = "multi_thread")]
async fn ac2_awaited_unsent_signal_is_named_via_the_replay_drive() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "waiter").await;

    let body = diagnose_kind(&client, &exec, "awaiting_signal").await;
    assert_eq!(body["blocked_on"]["signal_name"], "approval");
    assert_eq!(body["health"], "blocked_external", "{body}");
    assert_eq!(body["wait_set"], "replayed", "{body}");
}

/// Twin of `ac2_pending_child_reports_child_exec_id_and_state`.
#[tokio::test(flavor = "multi_thread")]
async fn ac2_pending_child_reports_child_exec_id_and_state() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "awaiting_parent").await;

    let body = diagnose_kind(&client, &exec, "pending_child").await;
    let child = body["blocked_on"]["child_exec_id"].as_str().unwrap();
    let parent_of: String = raw(dir.path())
        .query_row(
            "SELECT parent_exec_id FROM harvest_executions WHERE exec_id = ?1",
            [child],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(parent_of, exec, "{body}");
    assert_eq!(body["blocked_on"]["child_state"], "RUNNING");
    assert_eq!(body["health"], "healthy", "{body}");
    assert_eq!(body["wait_set"], "not_consulted", "{body}");
}

/// Twin of `ac2_paused_execution_reports_paused_with_actor_and_since`.
#[tokio::test(flavor = "multi_thread")]
async fn ac2_paused_execution_reports_paused_with_actor_and_since() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "ghost_call").await;
    diagnose_kind(&client, &exec, "activity_no_worker").await;
    let paused = post(
        &client,
        &format!("/workflows/{exec}/pause"),
        &json!({ "reason": "incident" }),
    )
    .await;
    assert_eq!(paused.status, 200, "{paused:?}");

    let body = diagnose(&client, &exec).await;
    assert_eq!(kind(&body), "paused", "{body}");
    assert!(body["blocked_on"]["actor"].is_string(), "{body}");
    assert!(body["blocked_on"]["since"].is_string(), "{body}");
    assert_eq!(body["health"], "blocked_external", "{body}");
}

/// Twin of `ac2_fan_out_reports_the_worst_slot_not_the_healthy_majority`.
#[tokio::test(flavor = "multi_thread")]
async fn ac2_fan_out_reports_the_worst_slot_not_the_healthy_majority() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "fan").await;
    wait_rows(
        dir.path(),
        &exec,
        "SELECT COUNT(*) FROM harvest_tasks WHERE exec_id = ?1 AND state = 'RUNNING'",
    )
    .await;

    let body = diagnose(&client, &exec).await;
    assert_eq!(kind(&body), "activity_no_worker", "{body}");
    assert_eq!(body["blocked_on"]["queue"], "typo-queue", "{body}");
    assert_eq!(body["health"], "stalled", "{body}");
}

/// Twin of `diagnose_requires_admin`.
#[tokio::test(flavor = "multi_thread")]
async fn diagnose_requires_admin() {
    let dir = tempfile::tempdir().unwrap();
    // `test` is not `dev`, so no admin boundary is open.
    let client = app_of(dir.path(), "test", plugin());
    let answer = get(
        &client,
        &format!("/workflows/{}/diagnose", ExecutionId::new()),
    )
    .await;
    assert_eq!(answer.status, 401, "{answer:?}");
}

/// Twin of `ac2_saturated_rate_limit_bucket_reports_activity_rate_limited`.
///
/// The first call takes the one token. The gate then moves the second row to
/// the refill time, so the row is not due. That is a deferral, with the
/// drained bucket as its reason.
#[tokio::test(flavor = "multi_thread")]
async fn ac2_saturated_rate_limit_bucket_reports_activity_rate_limited() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "paced_twice").await;
    let body = diagnose_kind(&client, &exec, "activity_deferred").await;
    assert!(reasons(&body).contains(&"rate_limit_exhausted"), "{body}");

    // A body of another run keeps the driver busy, so no claim moves the
    // row again. The row is then due while its bucket is still empty.
    let held = start(&client, "held").await;
    wait_rows(
        dir.path(),
        &held,
        "SELECT COUNT(*) FROM harvest_tasks WHERE exec_id = ?1 AND state = 'RUNNING'",
    )
    .await;
    raw(dir.path())
        .execute(
            "UPDATE harvest_tasks SET run_at = ?2 WHERE exec_id = ?1 \
             AND state = 'PENDING' AND name = 'send_paced'",
            rusqlite::params![exec, now_ms() - 1_000],
        )
        .unwrap();

    let body = diagnose(&client, &exec).await;
    assert_eq!(kind(&body), "activity_rate_limited", "{body}");
    assert_eq!(body["blocked_on"]["key"], "tenant:acme", "{body}");
    assert_eq!(body["health"], "healthy", "a bucket refills: {body}");
    assert!(reasons(&body).contains(&"rate_limit_exhausted"), "{body}");
}

/// Twin of `ac2_saturated_concurrency_key_reports_activity_concurrency_deferred`.
/// The first slot holds the one place of the key.
#[tokio::test(flavor = "multi_thread")]
async fn ac2_saturated_concurrency_key_reports_activity_concurrency_deferred() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "capped_pair").await;

    let body = diagnose_kind(&client, &exec, "activity_concurrency_deferred").await;
    assert_eq!(body["blocked_on"]["key"], "tenant:acme", "{body}");
    assert_eq!(body["health"], "healthy", "siblings finish: {body}");
}

/// Twin of `ac2_paused_activity_type_reports_activity_paused`.
#[tokio::test(flavor = "multi_thread")]
async fn ac2_paused_activity_type_reports_activity_paused() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let paused = post(
        &client,
        "/activities/send_email/pause",
        &json!({ "reason": "incident-99" }),
    )
    .await;
    assert_eq!(paused.status, 200, "{paused:?}");
    let exec = start(&client, "emailer").await;

    let body = diagnose_kind(&client, &exec, "activity_paused").await;
    assert_eq!(body["blocked_on"]["activity_name"], "send_email");
    assert_eq!(body["health"], "blocked_external", "{body}");
    assert!(reasons(&body).contains(&"activity_paused"), "{body}");
}

/// Twin of `ac2_paused_queue_reports_activity_queue_paused`.
#[tokio::test(flavor = "multi_thread")]
async fn ac2_paused_queue_reports_activity_queue_paused() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let paused = post(
        &client,
        "/admin/queues/email/pause",
        &json!({ "reason": "incident-42" }),
    )
    .await;
    assert_eq!(paused.status, 200, "{paused:?}");
    let exec = start(&client, "emailer").await;

    let body = diagnose_kind(&client, &exec, "activity_queue_paused").await;
    assert_eq!(body["blocked_on"]["queue"], "email");
    assert_eq!(body["health"], "blocked_external", "{body}");
}

/// Twin of `sleeping_timer_on_a_paused_workflow_queue_reports_queue_paused`.
/// A hold on the queue of the run holds its decision cycles, so a run that a
/// drive has work for waits for the resume. A drive has no row for a future
/// timer, so a buffered signal makes the run due here.
#[tokio::test(flavor = "multi_thread")]
async fn a_due_run_on_a_paused_workflow_queue_reports_queue_paused() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let started = post(
        &client,
        "/workflows/waiter/start",
        &json!({ "input": 1, "queue": "fast" }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    let exec = started.body["execution_id"].as_str().unwrap().to_owned();
    diagnose_kind(&client, &exec, "awaiting_signal").await;
    let paused = post(
        &client,
        "/admin/queues/fast/pause",
        &json!({ "reason": "incident-99" }),
    )
    .await;
    assert_eq!(paused.status, 200, "{paused:?}");
    let signalled = post(
        &client,
        &format!("/workflows/{exec}/signal/approval"),
        &json!(true),
    )
    .await;
    assert!(signalled.status < 300, "{signalled:?}");

    let body = diagnose_kind(&client, &exec, "workflow_queue_paused").await;
    assert_eq!(body["blocked_on"]["queue"], "fast", "{body}");
    assert_eq!(body["health"], "blocked_external", "{body}");
    assert_eq!(
        body["state"], "RUNNING",
        "the held run does not complete: {body}"
    );
}

/// Twin of `ac2_pending_external_handoff_reports_the_token`.
#[tokio::test(flavor = "multi_thread")]
async fn ac2_pending_external_handoff_reports_the_token() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "bridge").await;

    let body = diagnose_kind(&client, &exec, "awaiting_external_handoff").await;
    let token: String = raw(dir.path())
        .query_row(
            "SELECT token FROM harvest_external_tasks WHERE exec_id = ?1",
            [&exec],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(body["blocked_on"]["token"], token, "{body}");
    assert_eq!(body["health"], "blocked_external", "{body}");
    assert_eq!(body["wait_set"], "not_consulted", "{body}");
}

/// Twin of `ac2_overdue_unfired_timer_reports_timer_overdue`. A live driver
/// fires a due timer at once, so the driver is stopped first.
#[tokio::test(flavor = "multi_thread")]
async fn ac2_overdue_unfired_timer_reports_timer_overdue() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "napper").await;
    diagnose_kind(&client, &exec, "sleeping_timer").await;
    stop_driver(&client).await;
    raw(dir.path())
        .execute(
            "UPDATE harvest_timers SET fire_at = ?2 WHERE exec_id = ?1",
            rusqlite::params![exec, now_ms() - 2 * 3_600_000],
        )
        .unwrap();

    let body = diagnose(&client, &exec).await;
    assert_eq!(kind(&body), "timer_overdue", "{body}");
    assert_eq!(body["health"], "stalled", "{body}");
    assert!(
        body["blocked_on"]["overdue_by_seconds"]
            .as_i64()
            .is_some_and(|s| s >= 7_000),
        "{body}"
    );
}

/// Twin of `overdue_timer_alongside_a_parked_external_handoff_is_not_a_stall`.
/// The deadline timer of a handoff does not mask the handoff.
#[tokio::test(flavor = "multi_thread")]
async fn overdue_timer_alongside_a_parked_external_handoff_is_not_a_stall() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "bridge").await;
    diagnose_kind(&client, &exec, "awaiting_external_handoff").await;

    let body = diagnose(&client, &exec).await;
    assert_eq!(kind(&body), "awaiting_external_handoff", "{body}");
    assert_eq!(body["health"], "blocked_external", "{body}");
}

/// Twin of `ac2_contributing_reasons_union_across_a_fan_out`.
#[tokio::test(flavor = "multi_thread")]
async fn ac2_contributing_reasons_union_across_a_fan_out() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let paused = post(
        &client,
        "/admin/queues/email/pause",
        &json!({ "reason": "incident-42" }),
    )
    .await;
    assert_eq!(paused.status, 200, "{paused:?}");
    let exec = start(&client, "mixed").await;

    let body = diagnose_until(&client, &exec, |body| reasons(body).len() >= 2).await;
    assert_eq!(kind(&body), "activity_queue_paused", "{body}");
    assert!(reasons(&body).contains(&"queue_paused"), "{body}");
    assert!(reasons(&body).contains(&"no_live_worker"), "{body}");
}

/// Twin of `ac2_replay_failure_degrades_to_history_only_and_still_serves_200`.
/// The second app does not register the workflow of the run.
#[tokio::test(flavor = "multi_thread")]
async fn ac2_replay_failure_degrades_to_history_only_and_still_serves_200() {
    let dir = tempfile::tempdir().unwrap();
    let exec = {
        let client = app(dir.path());
        let exec = start(&client, "waiter").await;
        diagnose_kind(&client, &exec, "awaiting_signal").await;
        stop_driver(&client).await;
        exec
    };
    let client = app_of(dir.path(), "dev", HarvestPlugin::new().api("/harvest"));

    let body = diagnose(&client, &exec).await;
    assert_eq!(kind(&body), "no_pending_work", "{body}");
    assert_eq!(body["wait_set"], "history_only", "{body}");
    assert_eq!(body["wait_set_reason"], "handler_not_registered", "{body}");
}

// ── Replay divergence block ─────────────────────────────────────────────────

/// Stamp a replay divergence block on the run, three minutes ago.
fn mark_nd_blocked(dir: &Path, exec: &str, reason: &str, count: i64) {
    let since_us = (jiff::Timestamp::now() - jiff::SignedDuration::from_mins(3)).as_microsecond();
    raw(dir)
        .execute(
            "UPDATE harvest_executions SET nd_blocked_at = ?2, nd_block_reason = ?3, \
             nd_block_count = ?4 WHERE exec_id = ?1",
            rusqlite::params![exec, since_us, reason, count],
        )
        .unwrap();
}

/// Twin of `nd_blocked_execution_reports_the_block_not_healthy_dispatch`.
#[tokio::test(flavor = "multi_thread")]
async fn nd_blocked_execution_reports_the_block_not_healthy_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "napper").await;
    diagnose_kind(&client, &exec, "sleeping_timer").await;
    // A later drive clears the marker, so no drive may run after the write.
    stop_driver(&client).await;
    mark_nd_blocked(dir.path(), &exec, "activity mismatch at event 7", 4);

    let body = diagnose(&client, &exec).await;
    assert_eq!(kind(&body), "non_determinism_blocked", "{body}");
    assert_eq!(body["health"], "stalled", "{body}");
    assert_eq!(body["blocked_on"]["reason"], "activity mismatch at event 7");
    assert_eq!(body["blocked_on"]["block_count"], 4, "{body}");
    assert!(body["blocked_on"]["since"].is_string(), "{body}");
}

/// Twin of `nd_block_outranks_a_wedged_activity_but_keeps_its_reason_codes`.
#[tokio::test(flavor = "multi_thread")]
async fn nd_block_outranks_a_wedged_activity_but_keeps_its_reason_codes() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "ghost_call").await;
    diagnose_kind(&client, &exec, "activity_no_worker").await;
    // A later drive clears the marker, so no drive may run after the write.
    stop_driver(&client).await;
    mark_nd_blocked(dir.path(), &exec, "timer mismatch at event 3", 1);

    let body = diagnose(&client, &exec).await;
    assert_eq!(kind(&body), "non_determinism_blocked", "{body}");
    assert!(reasons(&body).contains(&"no_live_worker"), "{body}");
}

/// Twin of `a_run_that_was_never_nd_blocked_keeps_its_ordinary_verdict`.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_that_was_never_nd_blocked_keeps_its_ordinary_verdict() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "ghost_call").await;

    let body = diagnose_kind(&client, &exec, "activity_no_worker").await;
    assert_eq!(body["health"], "stalled", "{body}");
}

// ── Children ────────────────────────────────────────────────────────────────

/// Twin of `detached_child_does_not_mask_the_signal_the_parent_is_parked_on`.
#[tokio::test(flavor = "multi_thread")]
async fn detached_child_does_not_mask_the_signal_the_parent_is_parked_on() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "detaching_parent").await;

    let body = diagnose_kind(&client, &exec, "awaiting_signal").await;
    assert_eq!(body["health"], "blocked_external", "{body}");
    assert_eq!(body["wait_set"], "replayed", "{body}");
    let children: i64 = raw(dir.path())
        .query_row(
            "SELECT COUNT(*) FROM harvest_executions WHERE parent_exec_id = ?1",
            [&exec],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(children, 1, "the detached child runs");
}

/// Twin of `awaited_child_is_still_reported_as_pending`.
#[tokio::test(flavor = "multi_thread")]
async fn awaited_child_is_still_reported_as_pending() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "awaiting_parent").await;

    let body = diagnose_kind(&client, &exec, "pending_child").await;
    assert!(body["blocked_on"]["child_exec_id"].is_string(), "{body}");
}

// ── Sessions and capabilities ───────────────────────────────────────────────

/// Twin of `session_pinned_task_whose_host_is_gone_reports_no_worker`.
///
/// The first app pins the session to its worker, and does not register the
/// member. The second app is a restart, so the host of the session is gone.
/// A claim of the member then breaks the session. So a body of another run
/// keeps the new driver busy while the member is due.
#[tokio::test(flavor = "multi_thread")]
async fn session_pinned_task_whose_host_is_gone_reports_no_worker() {
    let dir = tempfile::tempdir().unwrap();
    let exec = {
        let client = app_of(
            dir.path(),
            "dev",
            sessions(base().activities(activities![hold])),
        );
        let exec = start(&client, "pinned").await;
        wait_for_the_pin(dir.path(), &exec).await;
        stop_driver(&client).await;
        exec
    };
    delay_open_rows(dir.path(), &exec, HOLD);
    let client = app_of(dir.path(), "dev", sessions(plugin()));
    let held = start(&client, "held").await;
    wait_rows(
        dir.path(),
        &held,
        "SELECT COUNT(*) FROM harvest_tasks WHERE exec_id = ?1 AND state = 'RUNNING'",
    )
    .await;
    delay_open_rows(dir.path(), &exec, Duration::ZERO);

    let body = diagnose(&client, &exec).await;
    assert_eq!(kind(&body), "activity_no_worker", "{body}");
    assert_eq!(body["blocked_on"]["queue"], "gpu", "{body}");
    assert_eq!(body["health"], "stalled", "{body}");
}

/// Twin of `session_pinned_task_whose_host_is_live_is_healthy`. The member
/// runs on the host that its session pins.
#[tokio::test(flavor = "multi_thread")]
async fn session_pinned_task_whose_host_is_live_is_healthy() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_of(dir.path(), "dev", sessions(plugin()));
    let exec = start(&client, "pinned").await;
    wait_for_the_pin(dir.path(), &exec).await;

    let body = diagnose_kind(&client, &exec, "healthy_in_progress").await;
    assert_eq!(body["health"], "healthy", "{body}");
}

/// Twin of `task_requiring_an_unsatisfied_capability_reports_no_worker`. A
/// worker with no labels parks the row.
#[tokio::test(flavor = "multi_thread")]
async fn task_requiring_an_unsatisfied_capability_reports_no_worker() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "gated").await;

    let body = diagnose_kind(&client, &exec, "activity_no_worker").await;
    assert_eq!(body["blocked_on"]["queue"], "payments", "{body}");
    assert_eq!(body["health"], "stalled", "{body}");
}

/// Twin of `task_requiring_a_satisfied_capability_is_healthy`.
#[tokio::test(flavor = "multi_thread")]
async fn task_requiring_a_satisfied_capability_is_healthy() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_of(dir.path(), "dev", gpu_plugin());
    let exec = start(&client, "gated").await;

    let body = diagnose_kind(&client, &exec, "healthy_in_progress").await;
    assert_eq!(body["health"], "healthy", "{body}");
}

/// The first app schedules `activity` before any app registers it, so its
/// row stores no requirement. Returns the run.
///
/// The row becomes due after [`STARTUP_GRACE`]. The start of an app waits
/// for its driver, and a driver that runs a holding body first delays that
/// start by the whole body.
async fn unsnapshotted_run(dir: &Path, workflow: &str, activity: &str) -> String {
    let client = app_of(dir, "dev", base());
    let exec = start(&client, workflow).await;
    let sql = format!(
        "SELECT COUNT(*) FROM harvest_tasks WHERE exec_id = ?1 AND name = '{activity}' \
         AND required_capabilities IS NULL AND defaults_frozen = 0"
    );
    wait_rows(dir, &exec, &sql).await;
    stop_driver(&client).await;
    delay_open_rows(dir, &exec, STARTUP_GRACE);
    exec
}

/// How long a row waits, so that the next app starts before it is due.
const STARTUP_GRACE: Duration = Duration::from_secs(2);

/// Moves each open row of `exec` to `delay` from now.
fn delay_open_rows(dir: &Path, exec: &str, delay: Duration) {
    let due = now_ms() + i64::try_from(delay.as_millis()).unwrap();
    raw(dir)
        .execute(
            "UPDATE harvest_tasks SET run_at = ?2 WHERE exec_id = ?1 \
             AND state IN ('PENDING', 'RUNNING')",
            rusqlite::params![exec, due],
        )
        .unwrap();
}

/// Twin of `unsnapshotted_task_is_gated_by_the_registered_requirements`.
#[tokio::test(flavor = "multi_thread")]
async fn unsnapshotted_task_is_gated_by_the_registered_requirements() {
    let dir = tempfile::tempdir().unwrap();
    let exec = unsnapshotted_run(dir.path(), "gated", "gpu_job").await;
    let client = app(dir.path());

    let body = diagnose_kind(&client, &exec, "activity_no_worker").await;
    assert_eq!(body["health"], "stalled", "{body}");
}

/// Twin of `unsnapshotted_task_with_a_satisfying_worker_is_healthy`.
#[tokio::test(flavor = "multi_thread")]
async fn unsnapshotted_task_with_a_satisfying_worker_is_healthy() {
    let dir = tempfile::tempdir().unwrap();
    let exec = unsnapshotted_run(dir.path(), "gated", "gpu_job").await;
    let client = app_of(dir.path(), "dev", gpu_plugin());

    let body = diagnose_kind(&client, &exec, "healthy_in_progress").await;
    assert_eq!(body["health"], "healthy", "{body}");
}

/// Twin of `unsnapshotted_task_for_an_ungated_activity_is_unaffected`.
#[tokio::test(flavor = "multi_thread")]
async fn unsnapshotted_task_for_an_ungated_activity_is_unaffected() {
    let dir = tempfile::tempdir().unwrap();
    let exec = unsnapshotted_run(dir.path(), "held", "hold").await;
    let client = app(dir.path());

    let body = diagnose_kind(&client, &exec, "healthy_in_progress").await;
    assert_eq!(body["health"], "healthy", "{body}");
}
