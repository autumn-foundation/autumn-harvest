//! The activity routes on SQLite: the activity list, the external
//! handoffs, retry-now and fail-now.
//!
//! Each route answers the Postgres status codes and body, and each write
//! adds the Postgres audit row. The tests mirror `fail_now_integration.rs`,
//! `external_handoffs_integration.rs` and the retry-now route.
//!
//! A fail-now needs a `RUNNING` task. A body holds the driver while it
//! runs. So a test holds the activity type and pauses the run. Then it
//! marks its task `RUNNING` in the Harvest file, as the Postgres tests
//! seed one.

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use autumn_harvest::ExternalActivityToken;
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

use super::wire_contract;

/// The activity that a hold keeps from a claim.
#[activity]
async fn ops_hung(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Counts the calls of `ops_flaky`. Only one test runs it.
static FLAKY_CALLS: AtomicUsize = AtomicUsize::new(0);

/// Fails on its first call, then backs off for a minute.
#[activity(retry = RetryPolicy::fixed(3, Duration::from_secs(60)).with_jitter(autumn_harvest::policy::JitterPolicy::None))]
async fn ops_flaky(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    if FLAKY_CALLS.fetch_add(1, Ordering::SeqCst) == 0 {
        return Err("transient".to_owned());
    }
    Ok(n)
}

/// A local activity, so the list reports `is_local`.
#[activity(local = true)]
async fn ops_local(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs `ops_hung`. A failure is a value, so the run completes.
#[workflow]
async fn ops_hung_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&ops_hung_info(), n).await {
        Ok(out) => Ok(format!("ok:{out}")),
        Err(e) => Ok(format!("failed:{e}")),
    }
}

/// Runs `ops_flaky`.
#[workflow]
async fn ops_flaky_wf(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&ops_flaky_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Awaits one external approval.
#[workflow]
async fn ops_approval_wf(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx
        .execute_activity_external("manager_approval", json!({ "n": n }), "approvals", 3600)
        .await
    {
        Ok(output) => Ok(format!("ok:{output}")),
        Err(e) => Ok(format!("err:{e}")),
    }
}

fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![ops_hung_wf, ops_flaky_wf, ops_approval_wf])
        .activities(activities![ops_hung, ops_flaky, ops_local])
        .api("/harvest")
}

fn app_in(dir: &Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin())
        .build()
}

fn app(dir: &Path) -> TestClient {
    app_in(dir, "dev")
}

/// One answer: its status and its JSON body, or `null`.
#[derive(Debug)]
struct Answer {
    status: u16,
    body: Value,
}

async fn get(client: &TestClient, path: &str) -> Answer {
    let response = client.get(&format!("/harvest{path}")).send().await;
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

async fn post(client: &TestClient, path: &str, body: &Value) -> Answer {
    let response = client
        .post(&format!("/harvest{path}"))
        .json(body)
        .send()
        .await;
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

/// The audit rows of `operation` on `target`, oldest first.
async fn audit_rows(client: &TestClient, operation: &str, target: &str) -> Vec<Value> {
    let rows = get(client, &format!("/admin/audit?operation={operation}")).await;
    assert_eq!(rows.status, 200, "{rows:?}");
    let mut rows: Vec<Value> = rows
        .body
        .as_array()
        .cloned()
        .expect("audit rows")
        .into_iter()
        .filter(|row| row["target_id"] == target)
        .collect();
    rows.reverse();
    rows
}

/// Start `workflow` with `n`, and return its execution id.
async fn start(client: &TestClient, workflow: &str, n: i64) -> String {
    let started = post(
        client,
        &format!("/workflows/{workflow}/start"),
        &json!({ "input": n }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    started.body["execution_id"].as_str().unwrap().to_owned()
}

/// A connection to the Harvest file of the app in `dir`.
fn raw(dir: &Path) -> rusqlite::Connection {
    let raw = rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap();
    raw.busy_timeout(Duration::from_secs(5)).unwrap();
    raw
}

/// Wait until `exec` has a task row that `ready` accepts. Returns its id.
async fn task_of(dir: &Path, exec: &str, ready: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let found: Option<String> = raw(dir)
            .query_row(
                &format!("SELECT task_id FROM harvest_tasks WHERE exec_id = ?1 AND {ready}"),
                [exec],
                |row| row.get(0),
            )
            .ok();
        if let Some(task) = found {
            return task;
        }
        assert!(Instant::now() < deadline, "no task of {exec} where {ready}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn task_state(dir: &Path, task: &str) -> String {
    raw(dir)
        .query_row(
            "SELECT state FROM harvest_tasks WHERE task_id = ?1",
            [task],
            |row| row.get(0),
        )
        .unwrap()
}

/// A held `ops_hung_wf` run whose task is `RUNNING`. Returns the run and
/// the task.
///
/// A drive of a run hands an orphan `RUNNING` row back to the claim. A
/// paused run gets no drive. So the run is paused before the mark, and a
/// test resumes it with [`resume`] after its fail-now.
async fn running_task(client: &TestClient, dir: &Path) -> (String, String) {
    let held = post(
        client,
        "/activities/ops_hung/pause",
        &json!({ "reason": "test hold" }),
    )
    .await;
    assert_eq!(held.status, 200, "{held:?}");
    let exec = start(client, "ops_hung_wf", 7).await;
    let task = task_of(dir, &exec, "state = 'PENDING'").await;
    let paused = post(client, &format!("/workflows/{exec}/pause"), &json!({})).await;
    assert_eq!(paused.status, 200, "{paused:?}");
    raw(dir)
        .execute(
            "UPDATE harvest_tasks SET state = 'RUNNING' WHERE task_id = ?1",
            [&task],
        )
        .unwrap();
    (exec, task)
}

/// Resume the paused run `exec`, so it takes the result of a fail-now.
async fn resume(client: &TestClient, exec: &str) {
    let resumed = post(client, &format!("/workflows/{exec}/resume"), &json!({})).await;
    assert_eq!(resumed.status, 200, "{resumed:?}");
}

/// Poll the run until `done` accepts its execution.
async fn wait_run(client: &TestClient, exec: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let read = get(client, &format!("/workflows/{exec}")).await;
        if read.status == 200 && done(&read.body["execution"]) {
            return read.body["execution"].clone();
        }
        assert!(Instant::now() < deadline, "timed out on {exec}: {read:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The history of `exec` replays on the core.
async fn assert_replays(client: &TestClient, exec: &str, info: WorkflowInfo) -> Vec<WorkflowEvent> {
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    let events = handle
        .history(exec.parse().expect("an execution id"))
        .await
        .expect("history");
    let report = autumn_harvest::testing::WorkflowReplayer::new()
        .register_fn(info.name, info.handler)
        .replay_from_events(events.clone())
        .await;
    assert!(
        matches!(
            report.status,
            autumn_harvest::testing::ReplayStatus::ReplaySucceeded
        ),
        "{report}"
    );
    events
}

// ── Fail-now ─────────────────────────────────────────────────────────────────

/// Mirrors `force_fail_over_http_returns_202_and_writes_audit_row`.
#[tokio::test(flavor = "multi_thread")]
async fn force_fail_over_http_returns_202_and_writes_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let (exec, task) = running_task(&client, dir.path()).await;

    let forced = post(
        &client,
        &format!("/workflows/{exec}/activities/{task}/fail-now"),
        &json!({ "reason": "hung on dead downstream, INC-42" }),
    )
    .await;
    assert_eq!(forced.status, 202, "{forced:?}");
    assert_eq!(forced.body["ok"], true);
    assert_eq!(forced.body["forced"], true);
    assert_eq!(forced.body["already_forced"], false);
    assert_eq!(forced.body["error_type"], "OperatorForceFailed");
    assert_eq!(forced.body["activity_name"], "ops_hung");
    assert_eq!(forced.body["queue"], "default");
    assert_eq!(forced.body["execution_id"], exec.as_str());
    assert_eq!(forced.body["activity_exec_id"], task.as_str());
    assert_eq!(task_state(dir.path(), &task), "FAILED");

    let rows = audit_rows(&client, "activity.fail_now", &task).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    resume(&client, &exec).await;
    assert_eq!(
        rows[0]["route_or_command"],
        "POST /workflows/{id}/activities/{activity_exec_id}/fail-now"
    );

    let done = wait_run(&client, &exec, |e| e["state"] == "COMPLETED").await;
    assert!(
        done["output"]
            .as_str()
            .is_some_and(|out| out.contains("hung on dead downstream")),
        "{done}"
    );
    let events = assert_replays(&client, &exec, ops_hung_wf_info()).await;
    assert!(events.iter().any(|e| matches!(
        e,
        WorkflowEvent::ActivityFailed { error_type, non_retryable, .. }
            if error_type == "OperatorForceFailed" && *non_retryable
    )));
}

/// Mirrors `second_call_is_idempotent_over_http`.
#[tokio::test(flavor = "multi_thread")]
async fn second_call_is_idempotent_over_http() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let (exec, task) = running_task(&client, dir.path()).await;
    let uri = format!("/workflows/{exec}/activities/{task}/fail-now");

    let first = post(&client, &uri, &json!({})).await;
    assert_eq!(first.status, 202, "{first:?}");
    assert_eq!(first.body["forced"], true);
    resume(&client, &exec).await;
    wait_run(&client, &exec, |e| e["state"] == "COMPLETED").await;

    let second = post(&client, &uri, &json!({})).await;
    assert_eq!(second.status, 202, "{second:?}");
    assert_eq!(second.body["forced"], false);
    assert_eq!(second.body["already_forced"], true);

    let events = assert_replays(&client, &exec, ops_hung_wf_info()).await;
    let failed = events
        .iter()
        .filter(|e| matches!(e, WorkflowEvent::ActivityFailed { .. }))
        .count();
    assert_eq!(failed, 1, "no second terminal event");
}

/// Mirrors `pending_task_conflicts_with_409`.
#[tokio::test(flavor = "multi_thread")]
async fn pending_task_conflicts_with_409() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let held = post(&client, "/activities/ops_hung/pause", &json!({})).await;
    assert_eq!(held.status, 200, "{held:?}");
    let exec = start(&client, "ops_hung_wf", 1).await;
    let task = task_of(dir.path(), &exec, "state = 'PENDING'").await;

    let refused = post(
        &client,
        &format!("/workflows/{exec}/activities/{task}/fail-now"),
        &json!({}),
    )
    .await;
    assert_eq!(refused.status, 409, "{refused:?}");
    assert_eq!(task_state(dir.path(), &task), "PENDING");
    let rows = audit_rows(&client, "activity.fail_now", &task).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed");
}

/// Mirrors `unknown_task_returns_404`.
#[tokio::test(flavor = "multi_thread")]
async fn unknown_task_returns_404() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "ops_hung_wf", 1).await;
    let bogus = uuid::Uuid::new_v4();

    let missing = post(
        &client,
        &format!("/workflows/{exec}/activities/{bogus}/fail-now"),
        &json!({}),
    )
    .await;
    assert_eq!(missing.status, 404, "{missing:?}");
}

/// Mirrors `unknown_execution_returns_404`.
#[tokio::test(flavor = "multi_thread")]
async fn unknown_execution_returns_404() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = ExecutionId::new();
    let task = uuid::Uuid::new_v4();

    let missing = post(
        &client,
        &format!("/workflows/{exec}/activities/{task}/fail-now"),
        &json!({}),
    )
    .await;
    assert_eq!(missing.status, 404, "{missing:?}");
}

/// Mirrors `malformed_activity_id_returns_404_and_failed_audit_row`.
#[tokio::test(flavor = "multi_thread")]
async fn malformed_activity_id_returns_404_and_failed_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "ops_hung_wf", 1).await;

    let missing = post(
        &client,
        &format!("/workflows/{exec}/activities/not-a-uuid/fail-now"),
        &json!({}),
    )
    .await;
    assert_eq!(missing.status, 404, "{missing:?}");
    let rows = audit_rows(&client, "activity.fail_now", "not-a-uuid").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed");
    assert_eq!(rows[0]["error_summary"], "malformed activity_exec_id");
}

/// Mirrors `fail_now_requires_admin`. Retry-now has the same guard.
#[tokio::test(flavor = "multi_thread")]
async fn fail_now_requires_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_in(dir.path(), "test");
    let exec = ExecutionId::new();
    let task = uuid::Uuid::new_v4();
    for route in ["fail-now", "retry-now"] {
        let refused = post(
            &client,
            &format!("/workflows/{exec}/activities/{task}/{route}"),
            &json!({}),
        )
        .await;
        assert!(
            refused.status == 401 || refused.status == 403,
            "{route} must need admin: {refused:?}"
        );
    }
}

// ── Retry-now ────────────────────────────────────────────────────────────────

/// A backing-off task runs at once, with its attempt kept.
#[tokio::test(flavor = "multi_thread")]
async fn retry_now_over_http_runs_a_backing_off_task_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "ops_flaky_wf", 21).await;
    let task = task_of(dir.path(), &exec, "state = 'PENDING' AND attempt = 1").await;

    let advanced = post(
        &client,
        &format!("/workflows/{exec}/activities/{task}/retry-now"),
        &json!({}),
    )
    .await;
    assert_eq!(advanced.status, 202, "{advanced:?}");
    wire_contract::retry_now_shape(&advanced.body);
    assert_eq!(advanced.body["ok"], true);
    assert_eq!(advanced.body["advanced"], true);
    assert_eq!(advanced.body["already_eligible"], false);
    assert_eq!(advanced.body["queue"], "default");
    assert!(advanced.body["next_retry_at"].is_string(), "{advanced:?}");

    let done = wait_run(&client, &exec, |e| e["state"] == "COMPLETED").await;
    assert_eq!(done["output"], 21);
    let rows = audit_rows(&client, "activity.retry_now", &task).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    assert_replays(&client, &exec, ops_flaky_wf_info()).await;

    // The task is done now, so a repeat is a conflict.
    let again = post(
        &client,
        &format!("/workflows/{exec}/activities/{task}/retry-now"),
        &json!({}),
    )
    .await;
    assert_eq!(again.status, 409, "{again:?}");
    let unknown = post(
        &client,
        &format!(
            "/workflows/{exec}/activities/{}/retry-now",
            uuid::Uuid::new_v4()
        ),
        &json!({}),
    )
    .await;
    assert_eq!(unknown.status, 404, "{unknown:?}");
}

// ── External handoffs ────────────────────────────────────────────────────────

/// The token of the one pending handoff of `exec`.
async fn handoff_of(client: &TestClient, exec: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let listed = get(
            client,
            &format!("/admin/external-handoffs?execution_id={exec}"),
        )
        .await;
        if let Some(token) = listed.body["items"][0]["token"].as_str() {
            return token.to_owned();
        }
        assert!(
            Instant::now() < deadline,
            "no handoff of {exec}: {listed:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Mirrors `pending_handoff_can_be_listed_completed_and_retried_idempotently`.
#[tokio::test(flavor = "multi_thread")]
async fn pending_handoff_can_be_listed_completed_and_retried_idempotently() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "ops_approval_wf", 42).await;
    let token = handoff_of(&client, &exec).await;

    let list = get(&client, "/admin/external-handoffs?state=PENDING").await;
    assert_eq!(list.status, 200, "{list:?}");
    wire_contract::external_handoff_list_shape(&list.body);
    assert_eq!(list.body["status"], "ok");
    assert_eq!(list.body["items"].as_array().unwrap().len(), 1);
    let item = &list.body["items"][0];
    assert_eq!(item["token"], token.as_str());
    assert_eq!(item["workflow"]["execution_id"], exec.as_str());
    assert_eq!(item["workflow"]["workflow_name"], "ops_approval_wf");
    assert_eq!(item["workflow"]["shard_id"], 0);
    assert_eq!(item["activity"]["activity_name"], "manager_approval");
    assert_eq!(item["state"], "PENDING");
    assert!(item["created_at"].is_string());
    assert!(item["deadline_at"].is_string());
    assert_eq!(item["payloads"]["redacted"], true);
    assert!(item.get("input").is_none(), "no raw payload");
    assert_eq!(
        item["complete_path"],
        format!("/activities/external/{token}/complete")
    );
    assert_eq!(
        list.body["shard_coverage"],
        json!({ "inspected_shards": [0], "matched_shards": [0], "unavailable_shards": [] })
    );

    let detail = get(&client, &format!("/admin/external-handoffs/{token}")).await;
    assert_eq!(detail.status, 200, "{detail:?}");
    wire_contract::external_handoff_detail_shape(&detail.body);
    assert_eq!(detail.body["item"]["token"], token.as_str());
    assert_eq!(detail.body["status"], "ok");

    let beat = post(
        &client,
        &format!("/activities/external/{token}/heartbeat"),
        &json!({}),
    )
    .await;
    assert_eq!(beat.status, 200, "{beat:?}");
    assert_eq!(beat.body["status"], "extended");
    assert_eq!(beat.body["current_state"], "PENDING");

    let ack = post(
        &client,
        &format!("/activities/external/{token}/complete"),
        &json!({ "output": { "approved": true } }),
    )
    .await;
    assert_eq!(ack.status, 200, "{ack:?}");
    wire_contract::external_ack_shape(&ack.body);
    assert_eq!(ack.body["newly_resolved"], true);
    assert_eq!(ack.body["status"], "completed");
    assert_eq!(ack.body["current_state"], "COMPLETED");

    let pending = get(&client, "/admin/external-handoffs?state=PENDING").await;
    assert_eq!(pending.body["items"], json!([]));
    let completed = get(&client, "/admin/external-handoffs?state=completed").await;
    assert_eq!(completed.body["items"][0]["state"], "COMPLETED");

    let retry = post(
        &client,
        &format!("/activities/external/{token}/complete"),
        &json!({ "output": { "approved": true } }),
    )
    .await;
    assert_eq!(retry.status, 200, "{retry:?}");
    wire_contract::external_ack_shape(&retry.body);
    assert_eq!(retry.body["newly_resolved"], false);
    assert_eq!(retry.body["status"], "already_terminal");
    assert_eq!(retry.body["current_state"], "COMPLETED");

    let late_beat = post(
        &client,
        &format!("/activities/external/{token}/heartbeat"),
        &json!({ "extend_by_secs": 60 }),
    )
    .await;
    assert_eq!(late_beat.status, 200, "{late_beat:?}");
    assert_eq!(late_beat.body["status"], "already_terminal");

    let rows = audit_rows(&client, "external_activity.complete", &token).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");

    wait_run(&client, &exec, |e| e["state"] == "COMPLETED").await;
    let events = assert_replays(&client, &exec, ops_approval_wf_info()).await;
    let settled = events
        .iter()
        .filter(|e| matches!(e, WorkflowEvent::ActivityCompletedExternally { .. }))
        .count();
    assert_eq!(settled, 1);
}

/// Mirrors `failing_handoff_returns_terminal_state_for_retries`.
#[tokio::test(flavor = "multi_thread")]
async fn failing_handoff_returns_terminal_state_for_retries() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "ops_approval_wf", 43).await;
    let token = handoff_of(&client, &exec).await;

    let ack = post(
        &client,
        &format!("/activities/external/{token}/fail"),
        &json!({ "error": "manager rejected", "retryable": false }),
    )
    .await;
    assert_eq!(ack.status, 200, "{ack:?}");
    assert_eq!(ack.body["newly_resolved"], true);
    assert_eq!(ack.body["status"], "failed");

    let retry = post(
        &client,
        &format!("/activities/external/{token}/fail"),
        &json!({ "error": "manager rejected again", "retryable": false }),
    )
    .await;
    assert_eq!(retry.status, 200, "{retry:?}");
    assert_eq!(retry.body["newly_resolved"], false);
    assert_eq!(retry.body["status"], "already_terminal");
    assert_eq!(retry.body["current_state"], "FAILED");

    wait_run(&client, &exec, |e| e["state"] == "COMPLETED").await;
    assert_replays(&client, &exec, ops_approval_wf_info()).await;
}

/// The token routes refuse a malformed token and an unknown one, as on
/// Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn the_token_routes_refuse_a_bad_or_unknown_token() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let bad = post(
        &client,
        "/activities/external/not-a-token/complete",
        &json!({}),
    )
    .await;
    assert_eq!(bad.status, 400, "{bad:?}");
    let rows = audit_rows(&client, "external_activity.complete", "not-a-token").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["error_summary"], "malformed external token");

    let unknown = ExternalActivityToken::new();
    for route in ["complete", "fail", "heartbeat"] {
        let missing = post(
            &client,
            &format!("/activities/external/{unknown}/{route}"),
            &json!({ "error": "x" }),
        )
        .await;
        assert_eq!(missing.status, 404, "{route}: {missing:?}");
    }
    let detail = get(&client, &format!("/admin/external-handoffs/{unknown}")).await;
    assert_eq!(detail.status, 404, "{detail:?}");
    let bad_state = get(&client, "/admin/external-handoffs?state=lost").await;
    assert_eq!(bad_state.status, 400, "{bad_state:?}");
    let other_shard = get(&client, "/admin/external-handoffs?shard_id=3").await;
    assert_eq!(other_shard.status, 200, "{other_shard:?}");
    assert_eq!(other_shard.body["status"], "unavailable");
}

// ── Activity list ────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn the_activity_list_merges_the_catalog_with_the_holds() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let held = post(
        &client,
        "/activities/ops_hung/pause",
        &json!({ "reason": "downstream down" }),
    )
    .await;
    assert_eq!(held.status, 200, "{held:?}");
    let ghost = post(&client, "/activities/ghost/pause", &json!({})).await;
    assert_eq!(ghost.status, 200, "{ghost:?}");

    let list = get(&client, "/activities").await;
    assert_eq!(list.status, 200, "{list:?}");
    let names = wire_contract::activity_list_shape(&list.body);
    assert_eq!(names, ["ghost", "ops_flaky", "ops_hung", "ops_local"]);
    let entry = |name: &str| {
        list.body["activities"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["activity_name"] == name)
            .cloned()
            .unwrap()
    };
    let hung = entry("ops_hung");
    assert_eq!(hung["registered"], true);
    assert_eq!(hung["paused"], true);
    assert_eq!(hung["paused_reason"], "downstream down");
    assert_eq!(hung["effective_scope"], "fleet");
    assert_eq!(hung["queue_name"], "default");
    let flaky = entry("ops_flaky");
    assert_eq!(flaky["paused"], false);
    assert_eq!(flaky["held_task_count"], 0);
    assert_eq!(entry("ops_local")["is_local"], true);
    assert_eq!(entry("ghost")["registered"], false);

    let one = get(&client, "/activities/ops_hung").await;
    assert_eq!(one.status, 200, "{one:?}");
    wire_contract::activity_read_shape(&one.body);
    assert_eq!(one.body["activity"], hung);
    assert_eq!(one.body["status"], "complete");
    let missing = get(&client, "/activities/nope").await;
    assert_eq!(missing.status, 404, "{missing:?}");
    let padded = get(&client, "/activities/%20ops_hung%20").await;
    assert_eq!(padded.status, 400, "{padded:?}");

    let other = tempfile::tempdir().unwrap();
    let guarded = app_in(other.path(), "test");
    assert_eq!(get(&guarded, "/activities").await.status, 401);
    assert_eq!(get(&guarded, "/activities/ops_hung").await.status, 401);
}
