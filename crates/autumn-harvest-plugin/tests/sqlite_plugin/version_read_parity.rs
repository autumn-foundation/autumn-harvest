//! The version gate reads, the reachability report and the replay diagnosis
//! on the SQLite plugin.
//!
//! Each test mirrors a Postgres test of `version_usage_integration.rs`,
//! `retirement_check_integration.rs`, `workflow_reachability_integration.rs`
//! or `replay_diagnosis_integration.rs`. The runs come from real workflows.
//! The backend cannot make some runs, such as a run of an unregistered type.
//! Such a run is a copy of a real run in the file.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient, TestResponse};
use serde_json::{Value, json};

/// Doubles its input.
#[activity]
async fn double(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n * 2)
}

/// Records version 1 of `pricing`, runs one activity, then waits for `go`.
///
/// The activity keeps the marker off the end of the history at the wait.
/// Without it, the marker ends the history at the signal wait. The next
/// cycle then records the marker again, and the run never takes the signal.
#[workflow]
async fn checkout(ctx: &WorkflowContext, n: i64) -> Result<u32, String> {
    let version = ctx.version("pricing", 1, 1);
    let _: i64 = ctx
        .execute_activity(&double_info(), n)
        .await
        .map_err(|error| error.to_string())?;
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(version)
}

/// Records version 2 of `pricing`, then completes.
#[workflow]
async fn refund(ctx: &WorkflowContext, _n: i64) -> Result<u32, String> {
    Ok(ctx.version("pricing", 1, 2))
}

/// Completes at once. It records no version marker.
#[workflow]
async fn onboarding(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs one activity, then completes.
#[workflow]
async fn billed(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&double_info(), n)
        .await
        .map_err(|error| error.to_string())
}

/// Runs one activity, then fails.
#[workflow]
async fn rejected(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let doubled: i64 = ctx
        .execute_activity(&double_info(), n)
        .await
        .map_err(|error| error.to_string())?;
    Err(format!("rejected {doubled}"))
}

fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![checkout, refund, onboarding, billed, rejected])
        .activities(activities![double])
        .api("/harvest")
}

fn app(dir: &Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin())
        .build()
}

/// One answer: the status and the JSON body.
#[derive(Debug)]
struct Answer {
    status: u16,
    body: Value,
}

fn answer(response: &TestResponse) -> Answer {
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

async fn get(client: &TestClient, path: &str) -> Answer {
    answer(&client.get(&format!("/harvest{path}")).send().await)
}

async fn post(client: &TestClient, path: &str, body: &Value) -> Answer {
    answer(
        &client
            .post(&format!("/harvest{path}"))
            .json(body)
            .send()
            .await,
    )
}

/// Start `workflow` under `workflow_id` and return the execution id.
async fn start(client: &TestClient, workflow: &str, workflow_id: &str) -> String {
    let started = post(
        client,
        &format!("/workflows/{workflow}/start"),
        &json!({ "workflow_id": workflow_id, "input": 2 }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    started.body["execution_id"].as_str().unwrap().to_owned()
}

/// Poll the run until `done` accepts its `execution`, or fail after 10 s.
async fn wait_run(client: &TestClient, exec: &str, done: impl Fn(&Value) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let described = get(client, &format!("/workflows/{exec}")).await;
        if done(&described.body["execution"]) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out on {exec}: {described:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_state(client: &TestClient, exec: &str, state: &str) {
    wait_run(client, exec, |execution| execution["state"] == state).await;
}

/// Poll the history of `exec` until its activity completes, so the run
/// holds its marker and parks on its signal.
async fn wait_parked(client: &TestClient, exec: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let history = get(client, &format!("/workflows/{exec}/history")).await;
        if history.body.to_string().contains("ActivityCompleted") {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out on {exec}: {history:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Start `checkout` and wait until it records its version and parks.
async fn parked_checkout(client: &TestClient, workflow_id: &str) -> String {
    let exec = start(client, "checkout", workflow_id).await;
    wait_parked(client, &exec).await;
    exec
}

/// Send `go` to `exec` and wait until it completes.
async fn release(client: &TestClient, exec: &str) {
    let go = post(client, &format!("/workflows/{exec}/signal/go"), &json!(1)).await;
    assert_eq!(go.status, 202, "{go:?}");
    wait_state(client, exec, "COMPLETED").await;
}

/// The history of `exec` replays on the core.
async fn assert_replays(client: &TestClient, exec: &str, info: WorkflowInfo) {
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    let events = handle
        .history(exec.parse().expect("an execution id"))
        .await
        .expect("history");
    let report = WorkflowReplayer::new()
        .register(vec![info])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

fn raw(dir: &Path) -> rusqlite::Connection {
    let raw = rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap();
    raw.busy_timeout(Duration::from_secs(5)).unwrap();
    raw
}

/// Copy the run `exec` to a new run of `workflow_name`, and return its id.
///
/// `rewrite` maps the JSON text of each event. `keep` drops each event from
/// that sequence number on. The backend cannot make such a run, so the
/// fixture writes it straight to the file. Only an `UPDATE` of a stored
/// event is refused, so the copy inserts new rows.
fn copy_run(
    dir: &Path,
    exec: &str,
    workflow_name: &str,
    rewrite: (&str, &str),
    keep: Option<i64>,
) -> String {
    let copy = uuid::Uuid::new_v4().to_string();
    let raw = raw(dir);
    raw.execute_batch(
        "DROP TABLE IF EXISTS temp.run_copy; \
         CREATE TEMP TABLE run_copy AS SELECT * FROM harvest_executions WHERE 0",
    )
    .unwrap();
    raw.execute(
        "INSERT INTO temp.run_copy SELECT * FROM harvest_executions WHERE exec_id = ?1",
        [exec],
    )
    .unwrap();
    raw.execute(
        "UPDATE temp.run_copy SET exec_id = ?1, workflow_id = ?1, workflow_name = ?2",
        [copy.as_str(), workflow_name],
    )
    .unwrap();
    raw.execute(
        "INSERT INTO harvest_executions SELECT * FROM temp.run_copy",
        [],
    )
    .unwrap();
    raw.execute(
        "INSERT INTO harvest_events (exec_id, seq, event_json, recorded_at) \
         SELECT ?1, seq, replace(event_json, ?3, ?4), recorded_at \
           FROM harvest_events WHERE exec_id = ?2 AND (?5 IS NULL OR seq < ?5)",
        rusqlite::params![copy, exec, rewrite.0, rewrite.1, keep],
    )
    .unwrap();
    copy
}

/// The sequence number of the last event of `exec`.
fn last_seq(dir: &Path, exec: &str) -> i64 {
    raw(dir)
        .query_row(
            "SELECT MAX(seq) FROM harvest_events WHERE exec_id = ?1",
            [exec],
            |row| row.get(0),
        )
        .unwrap()
}

/// The event count, the state and the task count of `exec`.
fn footprint(dir: &Path, exec: &str) -> (i64, String, i64) {
    let raw = raw(dir);
    let events = raw
        .query_row(
            "SELECT COUNT(*) FROM harvest_events WHERE exec_id = ?1",
            [exec],
            |row| row.get(0),
        )
        .unwrap();
    let state = raw
        .query_row(
            "SELECT state FROM harvest_executions WHERE exec_id = ?1",
            [exec],
            |row| row.get(0),
        )
        .unwrap();
    let tasks = raw
        .query_row(
            "SELECT COUNT(*) FROM harvest_tasks WHERE exec_id = ?1",
            [exec],
            |row| row.get(0),
        )
        .unwrap();
    (events, state, tasks)
}

/// The item of `workflow_name`, `change_id` and `version` in a usage body.
fn usage_row<'a>(body: &'a Value, workflow_name: &str, version: u32) -> &'a Value {
    body["items"]
        .as_array()
        .expect("items")
        .iter()
        .find(|item| {
            item["workflow_name"] == workflow_name
                && item["change_id"] == "pricing"
                && item["recorded_version"] == version
        })
        .unwrap_or_else(|| panic!("no {workflow_name} v{version} row: {body}"))
}

// ── Version usage (version_usage_integration.rs) ────────────────────────────

/// Each `(workflow, change, version)` group counts its active and terminal
/// runs, and names shard `0`.
#[tokio::test(flavor = "multi_thread")]
async fn version_usage_report_groups_active_and_terminal_version_markers() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let open = parked_checkout(&client, "co-open").await;
    let done = parked_checkout(&client, "co-done").await;
    release(&client, &done).await;
    let refunded = start(&client, "refund", "rf-1").await;
    wait_state(&client, &refunded, "COMPLETED").await;
    assert_replays(&client, &done, checkout_info()).await;
    assert_replays(&client, &refunded, refund_info()).await;

    let usage = get(&client, "/admin/version-gates/usage").await;
    super::wire_contract::version_usage_shape(&usage.body);

    assert_eq!(usage.status, 200, "{usage:?}");
    assert_eq!(usage.body["status"], "complete", "{}", usage.body);
    let v1 = usage_row(&usage.body, "checkout", 1);
    assert_eq!(v1["active_executions"], 1);
    assert_eq!(v1["terminal_executions"], 1);
    assert_eq!(v1["shard_coverage"]["matched_shards"], json!([0]));
    let v2 = usage_row(&usage.body, "refund", 2);
    assert_eq!(v2["active_executions"], 0);
    assert_eq!(v2["terminal_executions"], 1);
    assert_eq!(usage.body["items"].as_array().map(Vec::len), Some(2));

    let active = get(&client, "/admin/version-gates/usage?state_group=active").await;
    assert_eq!(active.status, 200, "{active:?}");
    assert_eq!(active.body["items"].as_array().map(Vec::len), Some(1));
    assert_eq!(
        usage_row(&active.body, "checkout", 1)["active_executions"],
        1
    );

    let filtered = get(
        &client,
        "/admin/version-gates/usage?workflow_name=refund&recorded_version=2",
    )
    .await;
    assert_eq!(filtered.body["items"].as_array().map(Vec::len), Some(1));

    let bad = get(&client, "/admin/version-gates/usage?state_group=sometimes").await;
    assert_eq!(bad.status, 400, "{bad:?}");
    release(&client, &open).await;
}

// ── Retirement check (retirement_check_integration.rs) ──────────────────────

/// A running v1 run blocks the retirement of v1. Once it ends, the check
/// is safe.
#[tokio::test(flavor = "multi_thread")]
async fn retirement_check_blocked_while_v1_running_safe_after_terminal() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let open = parked_checkout(&client, "co-open").await;
    let path = "/admin/version-gates/retirement-check?change_id=pricing&min_safe_version=2";

    let blocked = get(&client, path).await;
    super::wire_contract::retirement_check_shape(&blocked.body);

    assert_eq!(blocked.status, 200, "{blocked:?}");
    assert_eq!(blocked.body["status"], "blocked");
    assert_eq!(blocked.body["safe_to_retire"], false);
    let blockers = blocked.body["blockers"].as_array().expect("blockers");
    assert_eq!(blockers.len(), 1, "{blocked:?}");
    assert_eq!(blockers[0]["workflow_name"], "checkout");
    assert_eq!(blockers[0]["recorded_version"], 1);
    assert_eq!(blockers[0]["active_executions"], 1);
    assert_eq!(blockers[0]["sample_active_execution_ids"], json!([open]));

    release(&client, &open).await;
    assert_replays(&client, &open, checkout_info()).await;
    let safe = get(&client, path).await;
    assert_eq!(safe.body["status"], "safe", "{safe:?}");
    assert_eq!(safe.body["safe_to_retire"], true);

    // A run of the named workflow with no marker is a pre-gate run. It
    // counts as version 0, as on Postgres.
    let pre_gate = start(&client, "onboarding", "ob-1").await;
    wait_state(&client, &pre_gate, "COMPLETED").await;
    let named = get(&client, &format!("{path}&workflow_name=onboarding")).await;
    assert_eq!(named.status, 200, "{named:?}");
    let blockers = named.body["blockers"].as_array().expect("blockers");
    assert_eq!(blockers.len(), 1, "{named:?}");
    assert_eq!(blockers[0]["recorded_version"], 0);
    assert_eq!(blockers[0]["terminal_executions"], 1);
    assert_eq!(named.body["status"], "safe");
}

// ── Reachability (workflow_reachability_integration.rs) ─────────────────────

/// A registered type with no open run is safe to remove. A registered type
/// with an open run is in use. An unregistered type with an open run is
/// orphaned.
#[tokio::test(flavor = "multi_thread")]
async fn reachability_assigns_safe_in_use_and_orphaned_verdicts() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let done = start(&client, "onboarding", "ob-1").await;
    wait_state(&client, &done, "COMPLETED").await;
    assert_replays(&client, &done, onboarding_info()).await;
    let open = parked_checkout(&client, "co-open").await;
    let orphan = copy_run(dir.path(), &open, "legacy_export", ("", ""), None);

    let report = get(&client, "/admin/workflow-types/reachability").await;

    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["status"], "complete");
    let item = |name: &str| {
        report.body["items"]
            .as_array()
            .expect("items")
            .iter()
            .find(|item| item["workflow_type"] == name)
            .unwrap_or_else(|| panic!("no {name}: {report:?}"))
            .clone()
    };
    let onboarding = item("onboarding");
    assert_eq!(onboarding["registered"], true);
    assert_eq!(onboarding["non_terminal_count"], 0);
    assert_eq!(onboarding["verdict"], "safe_to_remove");
    let checkout = item("checkout");
    assert_eq!(checkout["registered"], true);
    assert_eq!(checkout["non_terminal_count"], 1);
    assert_eq!(checkout["verdict"], "in_use");
    assert!(
        checkout["oldest_non_terminal_age_secs"].is_i64(),
        "{checkout}"
    );
    let legacy = item("legacy_export");
    assert_eq!(legacy["registered"], false);
    assert_eq!(legacy["non_terminal_count"], 1);
    assert_eq!(legacy["verdict"], "orphaned");
    assert_eq!(legacy["sample_execution_ids"], json!([orphan]));

    let one = get(
        &client,
        "/admin/workflow-types/reachability?workflow_type=checkout",
    )
    .await;
    assert_eq!(one.body["items"].as_array().map(Vec::len), Some(1));
    release(&client, &open).await;
}

// ── Replay diagnosis (replay_diagnosis_integration.rs) ──────────────────────

async fn diagnose(client: &TestClient, exec: &str) -> Answer {
    post(
        client,
        &format!("/workflows/{exec}/replay-diagnosis"),
        &json!({}),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn completed_run_matching_handler_is_clean() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "billed", "b-1").await;
    wait_state(&client, &exec, "COMPLETED").await;
    assert_replays(&client, &exec, billed_info()).await;

    let diagnosis = diagnose(&client, &exec).await;

    assert_eq!(diagnosis.status, 200, "{diagnosis:?}");
    assert_eq!(diagnosis.body["diagnosis"], "clean");
    assert_eq!(
        diagnosis.body["message"],
        "no divergence under current code"
    );
    assert_eq!(diagnosis.body["state"], "COMPLETED");
    assert_eq!(diagnosis.body["workflow_name"], "billed");
    assert!(diagnosis.body.get("divergence").is_none(), "{diagnosis:?}");
}

/// A history that scheduled another activity than the handler does is
/// `diverged`, and names both commands.
#[tokio::test(flavor = "multi_thread")]
async fn history_diverging_from_handler_is_diverged() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "billed", "b-1").await;
    wait_state(&client, &exec, "COMPLETED").await;
    let old = copy_run(
        dir.path(),
        &exec,
        "billed",
        ("\"double\"", "\"renamed_activity\""),
        None,
    );

    let diagnosis = diagnose(&client, &old).await;

    assert_eq!(diagnosis.status, 200, "{diagnosis:?}");
    assert_eq!(diagnosis.body["diagnosis"], "diverged");
    let divergence = &diagnosis.body["divergence"];
    assert_eq!(divergence["kind"], "ActivityScheduleMismatch");
    assert_eq!(divergence["expected"], "ActivityScheduled(double)");
    assert_eq!(divergence["actual"], "ActivityScheduled(renamed_activity)");
}

/// A failed run replays to the same failure. The verdict is `clean`, and
/// `failure` names the error.
#[tokio::test(flavor = "multi_thread")]
async fn failed_run_is_diagnosable_retroactively() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "rejected", "r-1").await;
    wait_state(&client, &exec, "FAILED").await;

    let diagnosis = diagnose(&client, &exec).await;

    assert_eq!(diagnosis.status, 200, "{diagnosis:?}");
    assert_eq!(diagnosis.body["diagnosis"], "clean");
    assert_eq!(diagnosis.body["state"], "FAILED");
    assert!(
        diagnosis.body["failure"]["error"]
            .as_str()
            .is_some_and(|error| error.contains("rejected 4")),
        "{diagnosis:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn unknown_execution_returns_404() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let diagnosis = diagnose(&client, &uuid::Uuid::new_v4().to_string()).await;

    assert_eq!(diagnosis.status, 404, "{diagnosis:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn malformed_id_returns_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let diagnosis = diagnose(&client, "not-a-uuid").await;

    assert_eq!(diagnosis.status, 400, "{diagnosis:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn unregistered_workflow_type_returns_not_registered() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "billed", "b-1").await;
    wait_state(&client, &exec, "COMPLETED").await;
    let orphan = copy_run(dir.path(), &exec, "legacy_export", ("", ""), None);

    let diagnosis = diagnose(&client, &orphan).await;

    assert_eq!(diagnosis.status, 200, "{diagnosis:?}");
    assert_eq!(diagnosis.body["diagnosis"], "not_registered");
    assert_eq!(diagnosis.body["events_replayed"], 0);
}

/// A terminal run whose history ends before its seal is `410`. A replay of
/// the prefix would read as clean.
#[tokio::test(flavor = "multi_thread")]
async fn terminal_run_with_truncated_history_returns_410() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "billed", "b-1").await;
    wait_state(&client, &exec, "COMPLETED").await;
    let seal = last_seq(dir.path(), &exec);
    let truncated = copy_run(dir.path(), &exec, "billed", ("", ""), Some(seal));

    let diagnosis = diagnose(&client, &truncated).await;

    assert_eq!(diagnosis.status, 410, "{diagnosis:?}");
}

/// The diagnosis of an open run appends no event, changes no state and
/// adds no task.
#[tokio::test(flavor = "multi_thread")]
async fn diagnosis_performs_no_writes() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = parked_checkout(&client, "co-open").await;
    let before = footprint(dir.path(), &exec);

    let diagnosis = diagnose(&client, &exec).await;

    assert_eq!(diagnosis.status, 200, "{diagnosis:?}");
    assert_eq!(diagnosis.body["diagnosis"], "clean");
    assert_eq!(footprint(dir.path(), &exec), before);
    release(&client, &exec).await;
}

// ── Admin gate ──────────────────────────────────────────────────────────────

/// Each read sits behind the admin guard, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn the_version_reads_require_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "test");
    for path in [
        "/admin/version-gates/usage",
        "/admin/version-gates/retirement-check?change_id=pricing&min_safe_version=2",
        "/admin/workflow-types/reachability",
    ] {
        let refused = get(&client, path).await;
        assert_eq!(refused.status, 401, "{path}: {refused:?}");
    }
    let refused = diagnose(&client, &uuid::Uuid::new_v4().to_string()).await;
    assert_eq!(refused.status, 401, "{refused:?}");
}
