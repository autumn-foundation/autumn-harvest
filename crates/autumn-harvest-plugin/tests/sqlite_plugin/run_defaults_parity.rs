//! `GET` and `PATCH /admin/workflow-types/{workflow_name}/run-defaults` on
//! the SQLite plugin.
//!
//! Each test mirrors a test of `run_defaults_integration.rs`,
//! `concurrency_override_integration.rs`, `quota_override_integration.rs`
//! or `retry_override_integration.rs`. Both backends call the shared shape
//! checks of `support/wire_contract.rs`. The override and its audit row
//! live in the control file, as they live on the default shard of Postgres.
//!
//! The admin reads report each stored override as on Postgres.
//! `GET /admin/overrides` lists it, and `GET /admin/config` counts it.
//! `GET /admin/quotas` and `GET /admin/concurrency` name it beside the code
//! value. One workflow task runs at a time on SQLite. So a concurrency
//! change raises no task row, and the tests read the limits instead.

// The `#[workflow]` macro reads the unused `_ctx` through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

use super::wire_contract;

/// Declares `sla = 3h`.
const WF: &str = "rd_nightly_etl";
/// Declares `sla = 3h` too.
const OTHER_WF: &str = "rd_hourly_report";
/// Declares a one-hour chain cap.
const CHAIN_WF: &str = "rd_looping_poller";
/// A DAG with no declared durations.
const DAG: &str = "rd_nightly_dag";
/// Declares `concurrency(key = "input.tenant", limit = 2)`.
const DEFER_WF: &str = "rd_tenant_sync";
/// Declares a latest-wins limit of 3 on `input.doc`.
const LATEST_WF: &str = "rd_doc_render";
/// Declares no policy.
const PLAIN_WF: &str = "rd_plain_report";
/// Declares `quota(key = "input.tenant", max_active_executions = 2)`.
const QUOTA_WF: &str = "rd_tenant_import";
/// Declares a quota key with no admission cap.
const CAPLESS_WF: &str = "rd_tenant_audit";
/// Declares the retry policy of [`code_policy`], and always fails.
const RETRY_WF: &str = "rd_billing_sync";

const OPERATION: &str = "workflow_type.run_defaults";
const HOUR: i64 = 3_600;

#[workflow(sla = "3h")]
async fn rd_nightly_etl(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

#[workflow(sla = "3h")]
async fn rd_hourly_report(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

#[workflow(chain_execution_timeout = "1h")]
async fn rd_looping_poller(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

#[workflow(concurrency(key = "input.tenant", limit = 2))]
async fn rd_tenant_sync(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

#[workflow(concurrency(key = "input.doc", limit = 3, on_conflict = "cancel_running"))]
async fn rd_doc_render(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

#[workflow]
async fn rd_plain_report(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

#[workflow(quota(key = "input.tenant", max_active_executions = 2))]
async fn rd_tenant_import(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

#[workflow(quota(key = "input.tenant"))]
async fn rd_tenant_audit(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// The code retry policy of [`RETRY_WF`], as on Postgres.
fn code_policy() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 5,
        initial_interval: Duration::from_millis(250),
        backoff_coefficient: 2.0,
        max_interval: Duration::from_secs(10),
        non_retryable_errors: vec!["Fatal".to_string()],
        jitter: JitterPolicy::None,
    }
}

#[workflow(retry = code_policy())]
async fn rd_billing_sync(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    Err("the ledger is unreachable".to_string())
}

#[activity]
async fn rd_dag_step(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!(1))
}

#[dag]
fn rd_nightly_dag(dag: &mut DagBuilder) {
    let _step = dag.activity(rd_dag_step);
}

fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![
            rd_nightly_etl,
            rd_hourly_report,
            rd_looping_poller,
            rd_tenant_sync,
            rd_doc_render,
            rd_plain_report,
            rd_tenant_import,
            rd_tenant_audit,
            rd_billing_sync,
        ])
        .activities(activities![rd_dag_step])
        .dags(dags![rd_nightly_dag])
        .api("/harvest")
}

/// A `dev` app, whose every caller is an admin.
fn admin_app(dir: &Path) -> TestClient {
    app(dir, "dev")
}

fn app(dir: &Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin())
        .build()
}

fn harvest_file(dir: &Path) -> PathBuf {
    dir.join("app.harvest.db")
}

fn route(name: &str) -> String {
    format!("/harvest/admin/workflow-types/{name}/run-defaults")
}

/// One answer: the status and the JSON body, or `null`.
async fn get(client: &TestClient, path: &str) -> (u16, Value) {
    let response = client.get(path).send().await;
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (response.status.as_u16(), body)
}

async fn patch(client: &TestClient, name: &str, body: Value) -> (u16, Value) {
    let response = client.patch(&route(name)).json(&body).send().await;
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (response.status.as_u16(), body)
}

async fn start(client: &TestClient, name: &str, input: Value) -> String {
    let response = client
        .post(&format!("/harvest/workflows/{name}/start"))
        .json(&json!({ "input": input }))
        .send()
        .await;
    assert!(
        response.status.is_success(),
        "start {name}: {} {}",
        response.status,
        String::from_utf8_lossy(&response.body)
    );
    let body: Value = response.json();
    body["execution_id"].as_str().expect("an id").to_owned()
}

async fn signal_go(client: &TestClient, exec: &str) {
    let response = client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .json(&json!(null))
        .send()
        .await;
    response.assert_status(202);
}

/// Start `name` with `input`. The status and the JSON body.
async fn try_start(client: &TestClient, name: &str, input: Value) -> (u16, Value) {
    let response = client
        .post(&format!("/harvest/workflows/{name}/start"))
        .json(&json!({ "input": input }))
        .send()
        .await;
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (response.status.as_u16(), body)
}

/// `GET /admin/quotas`, after the shared shape check.
async fn quotas(client: &TestClient) -> Value {
    let (status, body) = get(client, "/harvest/admin/quotas").await;
    assert_eq!(status, 200, "{body}");
    wire_contract::quotas_shape(&body);
    body
}

fn usage_entry<'a>(body: &'a Value, workflow_name: &str, key: &str) -> &'a Value {
    body["quotas"]
        .as_array()
        .expect("quotas array")
        .iter()
        .find(|entry| entry["workflow_name"] == workflow_name && entry["quota_key"] == key)
        .unwrap_or_else(|| panic!("no entry for {workflow_name}/{key}: {body}"))
}

fn type_entry<'a>(body: &'a Value, workflow_name: &str) -> &'a Value {
    body["workflow_types"]
        .as_array()
        .expect("workflow_types array")
        .iter()
        .find(|entry| entry["workflow_name"] == workflow_name)
        .unwrap_or_else(|| panic!("no workflow_types entry for {workflow_name}: {body}"))
}

/// The entry of `workflow_name` in the `workflow` group of `key` on
/// `GET /admin/concurrency`, after the shared shape check.
async fn concurrency_entry(client: &TestClient, key: &str, workflow_name: &str) -> Value {
    let (status, body) = get(client, "/harvest/admin/concurrency").await;
    assert_eq!(status, 200, "{body}");
    wire_contract::concurrency_shape(&body);
    let group = body
        .as_array()
        .expect("array")
        .iter()
        .find(|g| g["key"] == json!(key) && g["task_type"] == json!("workflow"))
        .unwrap_or_else(|| panic!("no workflow group for {key}: {body}"))
        .clone();
    group["workflows"]
        .as_array()
        .expect("workflows")
        .iter()
        .find(|w| w["workflow_name"] == json!(workflow_name))
        .unwrap_or_else(|| panic!("no entry for {workflow_name}: {group}"))
        .clone()
}

/// Poll the run until `done` accepts its state, or fail after 10 s.
async fn wait_state(client: &TestClient, exec: &str, done: impl Fn(&str) -> bool) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (status, body) = get(client, &format!("/harvest/workflows/{exec}")).await;
        if status == 200 {
            let state = body["execution"]["state"].as_str().unwrap_or("").to_owned();
            if done(&state) {
                return state;
            }
        }
        assert!(Instant::now() < deadline, "timed out waiting on {exec}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The audit rows of the route, oldest first.
async fn audit_rows(client: &TestClient) -> Vec<Value> {
    let (status, body) = get(
        client,
        &format!("/harvest/admin/audit?operation={OPERATION}"),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let mut rows = body.as_array().cloned().unwrap_or_default();
    rows.reverse();
    rows
}

async fn audit_statuses(client: &TestClient) -> Vec<String> {
    audit_rows(client)
        .await
        .iter()
        .map(|row| row["status"].as_str().unwrap_or("").to_owned())
        .collect()
}

/// The `error_summary` of each failed audit row, oldest first.
async fn audit_failures(client: &TestClient) -> Vec<String> {
    audit_rows(client)
        .await
        .iter()
        .filter(|row| row["status"] == "failed")
        .map(|row| row["error_summary"].as_str().unwrap_or("").to_owned())
        .collect()
}

/// The stored concurrency limit of the run `exec_id`.
fn stored_limit(dir: &Path, exec_id: &str) -> Option<i64> {
    raw(dir)
        .query_row(
            "SELECT concurrency_limit FROM harvest_executions WHERE exec_id = ?1",
            rusqlite::params![exec_id],
            |row| row.get(0),
        )
        .expect("read the stored limit")
}

fn raw(dir: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(harvest_file(dir)).expect("open the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

/// The stored budgets of one run, in whole seconds from its start.
#[derive(Debug)]
struct Budgets {
    sla: Option<i64>,
    timeout: Option<i64>,
    chain: Option<i64>,
    chain_deadline: Option<i64>,
    breached: bool,
}

fn budgets(dir: &Path, exec: &str) -> Budgets {
    raw(dir)
        .query_row(
            "SELECT started_at, sla_deadline_at, deadline_at, chain_execution_timeout_ms, \
             chain_deadline_at, sla_breached FROM harvest_executions WHERE exec_id = ?1",
            [exec],
            |row| {
                let started_ms = row.get::<_, i64>(0)? / 1_000;
                let from_start = |at: Option<i64>| at.map(|at| (at - started_ms + 500) / 1_000);
                Ok(Budgets {
                    sla: from_start(row.get(1)?),
                    timeout: from_start(row.get(2)?),
                    chain: row.get::<_, Option<i64>>(3)?.map(|ms| ms / 1_000),
                    chain_deadline: from_start(row.get(4)?),
                    breached: row.get::<_, i64>(5)? == 1,
                })
            },
        )
        .expect("a run row")
}

/// The runs of the type `name` in the file.
fn run_count(dir: &Path, name: &str) -> i64 {
    raw(dir)
        .query_row(
            "SELECT COUNT(*) FROM harvest_executions WHERE workflow_name = ?1",
            [name],
            |row| row.get(0),
        )
        .expect("count")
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
        "the history must replay on the core engine:\n{report}"
    );
}

// ── run_defaults_integration.rs ──────────────────────────────────────────────

/// Mirrors `an_override_sla_sets_the_deadline_of_a_new_start`, through the
/// route.
#[tokio::test(flavor = "multi_thread")]
async fn an_override_sla_sets_the_deadline_of_a_new_start() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());

    let before = start(&client, WF, json!({})).await;
    assert_eq!(budgets(dir.path(), &before).sla, Some(3 * HOUR));

    let (status, body) = patch(&client, WF, json!({ "sla_secs": 300, "reason": "tighter" })).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::run_defaults_patch_shape(&body, WF);
    assert_eq!(body["code"]["sla_secs"], json!(3 * HOUR));
    assert_eq!(body["override"]["sla_secs"], json!(300));
    assert_eq!(body["override"]["reason"], json!("tighter"));
    assert_eq!(body["effective"]["sla_secs"], json!(300));

    let after = start(&client, WF, json!({})).await;
    assert_eq!(budgets(dir.path(), &after).sla, Some(300));

    // The override is per type. The other type keeps its code value.
    let other = start(&client, OTHER_WF, json!({})).await;
    assert_eq!(budgets(dir.path(), &other).sla, Some(3 * HOUR));

    let (status, body) = get(&client, &route(WF)).await;
    assert_eq!(status, 200);
    wire_contract::run_defaults_view_shape(&body, WF);
    assert_eq!(body["effective"]["sla_secs"], json!(300));

    signal_go(&client, &after).await;
    wait_state(&client, &after, |state| state == "COMPLETED").await;
    assert_replays(&client, &after, rd_nightly_etl_info()).await;
}

/// Mirrors `the_recompute_moves_in_flight_runs_and_the_scanner_fires`.
#[tokio::test(flavor = "multi_thread")]
async fn the_recompute_moves_in_flight_runs_and_the_scanner_fires() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());

    let running = start(&client, WF, json!({})).await;
    let completed = start(&client, WF, json!({})).await;
    let other = start(&client, OTHER_WF, json!({})).await;
    signal_go(&client, &completed).await;
    wait_state(&client, &completed, |state| state == "COMPLETED").await;

    // A change without the opt-in moves nothing.
    let (status, body) = patch(&client, WF, json!({ "sla_secs": 1 })).await;
    assert_eq!(status, 200, "{body}");
    assert!(body.get("recompute").is_none(), "{body}");
    assert_eq!(budgets(dir.path(), &running).sla, Some(3 * HOUR));

    // The opt-in moves the RUNNING run of the type only.
    let (status, body) = patch(&client, WF, json!({ "recompute_in_flight": true })).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::run_defaults_patch_shape(&body, WF);
    assert_eq!(body["recompute"]["moved_runs"], json!(1), "{body}");
    assert_eq!(body["recompute"]["unavailable_shards"], json!([]));
    assert_eq!(body["recompute"]["superseded"], json!(false));
    assert_eq!(budgets(dir.path(), &running).sla, Some(1));
    assert_eq!(budgets(dir.path(), &completed).sla, Some(3 * HOUR));
    assert_eq!(budgets(dir.path(), &other).sla, Some(3 * HOUR));

    // The breach scan of the driver fires on the new deadline.
    let deadline = Instant::now() + Duration::from_secs(10);
    while !budgets(dir.path(), &running).breached {
        assert!(Instant::now() < deadline, "the moved run never breached");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!budgets(dir.path(), &other).breached);

    // A breached run never moves again, so the scan does not see it twice.
    let (_, body) = patch(
        &client,
        WF,
        json!({ "sla_secs": 7200, "recompute_in_flight": true }),
    )
    .await;
    assert_eq!(body["recompute"]["moved_runs"], json!(0), "{body}");

    signal_go(&client, &running).await;
    wait_state(&client, &running, |state| state == "COMPLETED").await;
    assert_replays(&client, &running, rd_nightly_etl_info()).await;
    assert_replays(&client, &completed, rd_nightly_etl_info()).await;
}

/// Mirrors `clearing_the_override_restores_the_code_value`.
#[tokio::test(flavor = "multi_thread")]
async fn clearing_the_override_restores_the_code_value() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());

    let (status, _) = patch(&client, WF, json!({ "sla_secs": 300 })).await;
    assert_eq!(status, 200);
    let (status, body) = patch(&client, WF, json!({ "clear_override": true })).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::run_defaults_patch_shape(&body, WF);
    assert_eq!(body["override"], Value::Null, "{body}");
    assert_eq!(body["effective"]["sla_secs"], json!(3 * HOUR));

    let id = start(&client, WF, json!({})).await;
    assert_eq!(budgets(dir.path(), &id).sla, Some(3 * HOUR));

    // A null field also returns to code. The last field deletes the row.
    patch(&client, WF, json!({ "sla_secs": 300 })).await;
    let (_, body) = patch(&client, WF, json!({ "sla_secs": null })).await;
    assert_eq!(body["override"], Value::Null, "{body}");
}

/// Mirrors `bad_requests_are_refused_and_changes_are_audited`.
#[tokio::test(flavor = "multi_thread")]
async fn bad_requests_are_refused_and_changes_are_audited() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());

    let (status, _) = get(&client, &route("no_such_type")).await;
    assert_eq!(status, 404);
    let (status, _) = patch(&client, "no_such_type", json!({ "sla_secs": 60 })).await;
    assert_eq!(status, 404);
    let (status, _) = patch(&client, WF, json!({})).await;
    assert_eq!(status, 400, "an empty patch is a 400");
    let (status, _) = patch(&client, WF, json!({ "sla_secs": 0 })).await;
    assert_eq!(status, 400, "a zero SLA is a 400");
    let (status, _) = patch(&client, WF, json!({ "sla": 60 })).await;
    assert_eq!(status, 400, "an unknown field is a 400");

    let (status, _) = patch(&client, WF, json!({ "sla_secs": 60 })).await;
    assert_eq!(status, 200);

    let mut statuses = audit_statuses(&client).await;
    statuses.sort();
    assert_eq!(
        statuses,
        ["failed", "failed", "failed", "failed", "succeeded"],
        "each PATCH writes one audit row"
    );
}

/// Mirrors `the_routes_require_admin_auth`.
#[tokio::test(flavor = "multi_thread")]
async fn the_routes_require_admin_auth() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "test");
    let (status, _) = get(&client, &route(WF)).await;
    assert_eq!(status, 401);
    let (status, _) = patch(&client, WF, json!({ "sla_secs": 60 })).await;
    assert_eq!(status, 401);
}

/// Mirrors `a_failed_success_audit_leaves_no_stored_change`. A change and
/// its success audit row commit in one writer turn.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_audit_insert_stores_no_override() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    // The startup hook creates the table. A read waits for it.
    let (status, _) = get(&client, &route(WF)).await;
    assert_eq!(status, 200);
    raw(dir.path())
        .execute_batch(
            "CREATE TRIGGER refuse_run_defaults_success BEFORE INSERT ON harvest_audit_log \
             WHEN NEW.operation = 'workflow_type.run_defaults' AND NEW.status = 'succeeded' \
             BEGIN SELECT RAISE(ABORT, 'the audit insert is refused'); END;",
        )
        .expect("install the refusing trigger");

    let (status, body) = patch(&client, WF, json!({ "sla_secs": 300 })).await;
    assert!(status >= 500, "{status}: {body}");
    let (status, body) = get(&client, &route(WF)).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["override"],
        Value::Null,
        "the change rolled back: {body}"
    );
    let id = start(&client, WF, json!({})).await;
    assert_eq!(
        budgets(dir.path(), &id).sla,
        Some(3 * HOUR),
        "the cache keeps the code value"
    );
    assert_eq!(audit_statuses(&client).await, ["failed"]);
}

/// Mirrors `a_chain_cap_out_of_bounds_is_a_400`.
#[tokio::test(flavor = "multi_thread")]
async fn a_chain_cap_out_of_bounds_is_a_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    for value in [json!(0), json!(3_153_600_001_u64), json!(-1)] {
        let (status, body) = patch(
            &client,
            CHAIN_WF,
            json!({ "chain_execution_timeout_secs": value }),
        )
        .await;
        assert_eq!(status, 400, "{value}: {body}");
    }
}

/// Mirrors `clearing_the_chain_override_restores_the_code_value`.
#[tokio::test(flavor = "multi_thread")]
async fn clearing_the_chain_override_restores_the_code_value() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());

    patch(
        &client,
        CHAIN_WF,
        json!({ "chain_execution_timeout_secs": 7200, "sla_secs": 60 }),
    )
    .await;

    // A null returns the chain cap to code and keeps the other field.
    let (status, body) = patch(
        &client,
        CHAIN_WF,
        json!({ "chain_execution_timeout_secs": null }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["override"]["chain_execution_timeout_secs"],
        Value::Null,
        "{body}"
    );
    assert_eq!(body["override"]["sla_secs"], json!(60), "{body}");
    assert_eq!(
        body["effective"]["chain_execution_timeout_secs"],
        json!(HOUR)
    );
    let id = start(&client, CHAIN_WF, json!({})).await;
    let run = budgets(dir.path(), &id);
    assert_eq!((run.chain, run.chain_deadline), (Some(HOUR), Some(HOUR)));

    // `clear_override` deletes the whole row.
    patch(
        &client,
        CHAIN_WF,
        json!({ "chain_execution_timeout_secs": 7200 }),
    )
    .await;
    let (status, body) = patch(&client, CHAIN_WF, json!({ "clear_override": true })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["override"], Value::Null, "{body}");
    let id = start(&client, CHAIN_WF, json!({})).await;
    let run = budgets(dir.path(), &id);
    assert_eq!((run.chain, run.chain_deadline), (Some(HOUR), Some(HOUR)));
    assert_eq!(run.timeout, None);
}

/// Mirrors `a_dag_refuses_a_chain_cap`.
#[tokio::test(flavor = "multi_thread")]
async fn a_dag_refuses_a_chain_cap() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());

    let (status, body) = patch(&client, DAG, json!({ "chain_execution_timeout_secs": 600 })).await;
    assert_eq!(status, 400, "{body}");
    let (status, body) = patch(&client, DAG, json!({ "sla_secs": 600 })).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::run_defaults_patch_shape(&body, DAG);
    assert_eq!(body["code"]["chain_execution_timeout_secs"], Value::Null);
    let (status, body) = patch(
        &client,
        DAG,
        json!({ "chain_execution_timeout_secs": null }),
    )
    .await;
    assert_eq!(status, 200, "a null sets no chain cap: {body}");

    let mut statuses = audit_statuses(&client).await;
    statuses.sort();
    assert_eq!(statuses, ["failed", "succeeded", "succeeded"]);
}

/// Mirrors `the_override_list_names_actor_reason_and_time`. Postgres seeds a
/// DAG schedule override. Here the seed is a workflow schedule override,
/// because the test app has no DAG schedule.
#[tokio::test(flavor = "multi_thread")]
async fn the_override_list_names_actor_reason_and_time() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());

    let (status, body) = get(&client, "/harvest/admin/overrides").await;
    assert_eq!(status, 200, "{body}");
    wire_contract::overrides_view_shape(&body);
    assert_eq!(body["schedule_overrides"], json!([]));
    assert_eq!(body["run_default_overrides"], json!([]));
    let (status, body) = get(&client, "/harvest/admin/config").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["overrides"]["schedule_overrides"], json!(0));
    assert_eq!(body["overrides"]["run_default_overrides"], json!(0));

    let (status, body) = patch(&client, WF, json!({ "sla_secs": 300, "reason": "tighter" })).await;
    assert_eq!(status, 200, "{body}");
    // A schedule override, as the PATCH /admin/schedules route stores it.
    let now_ms = jiff::Timestamp::now().as_millisecond();
    raw(dir.path())
        .execute(
            "INSERT INTO harvest_schedule_overrides \
                 (workflow_name, fields_json, reason, updated_by, created_at, updated_at) \
             VALUES (?1, '{\"max_active_runs\":4}', 'backfill week', 'oncall@example.com', ?2, ?2)",
            rusqlite::params![PLAIN_WF, now_ms],
        )
        .expect("insert a schedule override");

    let (status, body) = get(&client, "/harvest/admin/overrides").await;
    assert_eq!(status, 200, "{body}");
    wire_contract::overrides_view_shape(&body);
    let schedule = &body["schedule_overrides"][0];
    assert_eq!(schedule["kind"], json!("workflow"));
    assert_eq!(schedule["name"], json!(PLAIN_WF));
    assert_eq!(schedule["fields"], json!({ "max_active_runs": 4 }));
    assert_eq!(schedule["reason"], json!("backfill week"));
    assert_eq!(schedule["updated_by"], json!("oncall@example.com"));
    assert!(schedule["updated_at"].is_string(), "{schedule}");
    assert_eq!(schedule["shard_ids"], json!([0]));
    let run_default = &body["run_default_overrides"][0];
    assert_eq!(run_default["workflow_name"], json!(WF));
    assert_eq!(run_default["sla_secs"], json!(300));
    assert_eq!(run_default["reason"], json!("tighter"));
    assert!(run_default["updated_by"].is_string(), "{run_default}");
    assert!(run_default["updated_at"].is_string(), "{run_default}");
    assert_eq!(body["unavailable_shards"], json!([]));

    let (status, body) = get(&client, "/harvest/admin/config").await;
    assert_eq!(status, 200, "{body}");
    wire_contract::override_counts_shape(&body["overrides"]);
    assert_eq!(
        body["overrides"],
        json!({
            "schedule_overrides": 1,
            "run_default_overrides": 1,
            "activity_default_overrides": 0,
            "unavailable_shards": 0
        })
    );
}

/// Mirrors `the_override_list_requires_admin_auth`.
#[tokio::test(flavor = "multi_thread")]
async fn the_override_list_requires_admin_auth() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "test");
    let (status, _) = get(&client, "/harvest/admin/overrides").await;
    assert_eq!(status, 401);
}

/// A failed read of the stored overrides, on SQLite only.
///
/// `GET /admin/quotas` then shows the cache of the app, with source
/// `cache` and no reason, actor or time. `GET /admin/overrides` names
/// shard `0` as unavailable. `GET /admin/concurrency` answers `503`, as
/// on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_override_read_reports_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, body) = patch(
        &client,
        QUOTA_WF,
        json!({ "quota_max_active_executions": 1, "reason": "INC-7" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    raw(dir.path())
        .execute_batch("DROP TABLE harvest_run_default_overrides")
        .expect("drop the override table");

    let body = quotas(&client).await;
    assert_eq!(body["override_source"], "cache", "{body}");
    let entry = type_entry(&body, QUOTA_WF);
    assert_eq!(entry["limits"]["max_active_executions"], 1, "{entry}");
    assert_eq!(
        entry["override"],
        json!({
            "max_active_executions": 1,
            "max_history_bytes": null,
            "max_dead_letters": null,
            "applies": true,
            "reason": null,
            "updated_by": null,
            "updated_at": null,
        })
    );

    let (status, body) = get(&client, "/harvest/admin/overrides").await;
    assert_eq!(status, 200, "{body}");
    wire_contract::overrides_view_shape(&body);
    assert_eq!(body["run_default_overrides"], json!([]));
    assert_eq!(
        body["unavailable_shards"][0]["shard_id"],
        json!(0),
        "{body}"
    );
    let (status, body) = get(&client, "/harvest/admin/config").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["overrides"]["unavailable_shards"], json!(1), "{body}");

    let (status, body) = get(&client, "/harvest/admin/concurrency").await;
    assert_eq!(status, 503, "{body}");
}

// ── concurrency_override_integration.rs ──────────────────────────────────────

/// Mirrors `a_latest_wins_type_refuses_an_override`.
#[tokio::test(flavor = "multi_thread")]
async fn a_latest_wins_type_refuses_an_override() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let mut runs = Vec::new();
    for _ in 0..3 {
        runs.push(start(&client, LATEST_WF, json!({ "doc": "d1" })).await);
    }

    for limit in [1, 3, 5] {
        let (status, body) = patch(&client, LATEST_WF, json!({ "concurrency_limit": limit })).await;
        assert_eq!(status, 400, "{limit}: {body}");
    }
    assert_eq!(
        audit_statuses(&client).await,
        ["failed", "failed", "failed"]
    );
    let (_, view) = get(&client, &route(LATEST_WF)).await;
    assert_eq!(view["override"], Value::Null, "{view}");
    assert_eq!(view["effective"]["concurrency_limit"], json!(3));

    // The code limit of 3 still holds: a fourth start cancels the oldest run
    // only, and the other runs stay in flight.
    let fourth = start(&client, LATEST_WF, json!({ "doc": "d1" })).await;
    wait_state(&client, &runs[0], |state| state == "CANCELLED").await;
    for run in runs[1..].iter().chain([&fourth]) {
        wait_state(&client, run, |state| state == "RUNNING").await;
    }
}

/// Mirrors `the_route_refuses_a_limit_that_cannot_apply`. No run is live,
/// so the raise reports no raised run.
#[tokio::test(flavor = "multi_thread")]
async fn the_route_refuses_a_limit_that_cannot_apply() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());

    let (status, body) = patch(&client, PLAIN_WF, json!({ "concurrency_limit": 3 })).await;
    assert_eq!(status, 400, "no policy: {body}");
    let (status, body) = patch(
        &client,
        DEFER_WF,
        json!({ "concurrency_limit": 2_147_483_648_u64 }),
    )
    .await;
    assert_eq!(status, 400, "past the column: {body}");
    let (status, body) = patch(&client, DEFER_WF, json!({ "concurrency_limit": -1 })).await;
    assert_eq!(status, 400, "negative: {body}");
    let (status, body) = patch(&client, PLAIN_WF, json!({ "concurrency_limit": null })).await;
    assert_eq!(status, 200, "a null sets nothing: {body}");
    assert_eq!(
        audit_statuses(&client).await,
        ["failed", "failed", "failed", "succeeded"]
    );

    let (status, body) = patch(&client, DEFER_WF, json!({ "concurrency_limit": 5 })).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::run_defaults_patch_shape(&body, DEFER_WF);
    assert_eq!(
        body["concurrency_raise"],
        json!({ "raised_tasks": 0, "unavailable_shards": [], "superseded": false })
    );
    assert_eq!(body["effective"]["concurrency_limit"], json!(5));
}

/// Mirrors `the_reads_report_code_override_and_effective_limits`.
#[tokio::test(flavor = "multi_thread")]
async fn the_reads_report_code_override_and_effective_limits() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let run = start(&client, DEFER_WF, json!({ "tenant": "acme" })).await;
    wait_state(&client, &run, |state| state == "RUNNING").await;

    let before = concurrency_entry(&client, "acme", DEFER_WF).await;
    assert_eq!(before["code_limit"], json!(2), "{before}");
    assert_eq!(before["override_limit"], Value::Null, "{before}");
    assert_eq!(before["effective_limit"], json!(2), "{before}");

    let (status, body) = patch(&client, DEFER_WF, json!({ "concurrency_limit": 6 })).await;
    assert_eq!(status, 200, "{body}");

    let after = concurrency_entry(&client, "acme", DEFER_WF).await;
    assert_eq!(after["code_limit"], json!(2), "{after}");
    assert_eq!(after["override_limit"], json!(6), "{after}");
    assert_eq!(after["effective_limit"], json!(6), "{after}");
    assert_eq!(after["on_conflict"], json!("defer"));

    let (status, view) = get(&client, &route(DEFER_WF)).await;
    assert_eq!(status, 200, "{view}");
    assert_eq!(view["code"]["concurrency_limit"], json!(2));
    assert_eq!(view["override"]["concurrency_limit"], json!(6));
    assert_eq!(view["effective"]["concurrency_limit"], json!(6));

    let (_, plain) = get(&client, &route(PLAIN_WF)).await;
    assert_eq!(plain["code"]["concurrency_limit"], Value::Null, "{plain}");
    assert_eq!(plain["effective"]["concurrency_limit"], Value::Null);

    signal_go(&client, &run).await;
    wait_state(&client, &run, |state| state == "COMPLETED").await;
    assert_replays(&client, &run, rd_tenant_sync_info()).await;
}

/// Mirrors `clearing_restores_the_code_limit_and_each_change_is_audited`.
/// The limit of a new start shows on `GET /admin/concurrency`, as SQLite
/// stores no task cap.
#[tokio::test(flavor = "multi_thread")]
async fn clearing_restores_the_code_limit_and_each_change_is_audited() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());

    let (status, _) = patch(
        &client,
        DEFER_WF,
        json!({ "concurrency_limit": 5, "sla_secs": 60 }),
    )
    .await;
    assert_eq!(status, 200);
    let (status, body) = patch(&client, DEFER_WF, json!({ "concurrency_limit": null })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["override"]["concurrency_limit"], Value::Null);
    assert_eq!(body["override"]["sla_secs"], json!(60), "other fields stay");
    assert_eq!(body["effective"]["concurrency_limit"], json!(2));
    start(&client, DEFER_WF, json!({ "tenant": "acme" })).await;
    let entry = concurrency_entry(&client, "acme", DEFER_WF).await;
    assert_eq!(entry["effective_limit"], json!(2), "a new start takes code");
    assert_eq!(entry["override_limit"], Value::Null, "{entry}");

    let (status, _) = patch(&client, DEFER_WF, json!({ "concurrency_limit": 7 })).await;
    assert_eq!(status, 200);
    let entry = concurrency_entry(&client, "acme", DEFER_WF).await;
    assert_eq!(entry["effective_limit"], json!(7), "{entry}");
    let (status, body) = patch(&client, DEFER_WF, json!({ "clear_override": true })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["override"], Value::Null);
    assert_eq!(body["effective"]["concurrency_limit"], json!(2));
    start(&client, DEFER_WF, json!({ "tenant": "acme" })).await;
    let entry = concurrency_entry(&client, "acme", DEFER_WF).await;
    assert_eq!(entry["effective_limit"], json!(2), "{entry}");
    assert_eq!(entry["override_limit"], Value::Null, "{entry}");

    let (status, _) = patch(&client, DEFER_WF, json!({ "concurrency_limit": 0 })).await;
    assert_eq!(status, 400);
    assert_eq!(
        audit_statuses(&client).await,
        ["succeeded", "succeeded", "succeeded", "succeeded", "failed"],
        "each PATCH writes one audit row, a refused one included"
    );
}

/// Mirrors `a_lower_limit_applies_to_the_next_start_only`. The run in
/// flight keeps running. The next start reads the lower limit.
#[tokio::test(flavor = "multi_thread")]
async fn a_lower_limit_applies_to_the_next_start_only() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let in_flight = start(&client, DEFER_WF, json!({ "tenant": "acme" })).await;
    wait_state(&client, &in_flight, |state| state == "RUNNING").await;

    let (status, body) = patch(
        &client,
        DEFER_WF,
        json!({ "concurrency_limit": 1, "reason": "INC-7" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    wire_contract::run_defaults_patch_shape(&body, DEFER_WF);
    assert_eq!(body["code"]["concurrency_limit"], json!(2));
    assert_eq!(body["override"]["concurrency_limit"], json!(1));
    assert_eq!(body["effective"]["concurrency_limit"], json!(1));
    assert_eq!(
        body["concurrency_raise"],
        json!({ "raised_tasks": 0, "unavailable_shards": [], "superseded": false })
    );

    start(&client, DEFER_WF, json!({ "tenant": "acme" })).await;
    let entry = concurrency_entry(&client, "acme", DEFER_WF).await;
    assert_eq!(
        entry["effective_limit"],
        json!(1),
        "the next start reads it"
    );
    assert_eq!(entry["override_limit"], json!(1), "{entry}");
    assert_eq!(
        wait_state(&client, &in_flight, |state| state == "RUNNING").await,
        "RUNNING",
        "the run in flight keeps running"
    );
}

/// Mirrors `a_higher_limit_admits_waiting_starts`. The raise lifts the
/// stored limit of each live run of the type, as Postgres lifts each live
/// task row.
#[tokio::test(flavor = "multi_thread")]
async fn a_higher_limit_admits_waiting_starts() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let mut runs = Vec::new();
    for _ in 0..3 {
        runs.push(start(&client, DEFER_WF, json!({ "tenant": "acme" })).await);
    }

    let (status, body) = patch(&client, DEFER_WF, json!({ "concurrency_limit": 4 })).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::run_defaults_patch_shape(&body, DEFER_WF);
    assert_eq!(
        body["concurrency_raise"]["raised_tasks"],
        json!(3),
        "the three live runs: {body}"
    );
    assert_eq!(stored_limit(dir.path(), &runs[0]), Some(4), "{body}");
    assert_eq!(body["concurrency_raise"]["superseded"], json!(false));
    assert_eq!(
        body["concurrency_raise"]["unavailable_shards"],
        json!([]),
        "{body}"
    );

    runs.push(start(&client, DEFER_WF, json!({ "tenant": "acme" })).await);
    for run in &runs {
        wait_state(&client, run, |state| state == "RUNNING").await;
    }
    let entry = concurrency_entry(&client, "acme", DEFER_WF).await;
    assert_eq!(entry["effective_limit"], json!(4), "{entry}");
}

/// Mirrors `clearing_a_lower_limit_admits_waiting_starts`.
#[tokio::test(flavor = "multi_thread")]
async fn clearing_a_lower_limit_admits_waiting_starts() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, _) = patch(&client, DEFER_WF, json!({ "concurrency_limit": 1 })).await;
    assert_eq!(status, 200);
    start(&client, DEFER_WF, json!({ "tenant": "acme" })).await;
    let waiting = start(&client, DEFER_WF, json!({ "tenant": "acme" })).await;
    let entry = concurrency_entry(&client, "acme", DEFER_WF).await;
    assert_eq!(entry["effective_limit"], json!(1), "{entry}");

    let (status, body) = patch(&client, DEFER_WF, json!({ "clear_override": true })).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::run_defaults_patch_shape(&body, DEFER_WF);
    assert_eq!(body["effective"]["concurrency_limit"], json!(2));
    assert_eq!(
        body["concurrency_raise"]["raised_tasks"],
        json!(2),
        "the waiting start and the running one: {body}"
    );
    assert_eq!(stored_limit(dir.path(), &waiting), Some(2), "{body}");
    let entry = concurrency_entry(&client, "acme", DEFER_WF).await;
    assert_eq!(entry["effective_limit"], json!(2), "{entry}");
    assert_eq!(entry["override_limit"], Value::Null, "{entry}");

    signal_go(&client, &waiting).await;
    wait_state(&client, &waiting, |state| state == "COMPLETED").await;
    assert_replays(&client, &waiting, rd_tenant_sync_info()).await;
}

/// Mirrors `the_settle_passes_raise_a_late_start`. No run is live at the
/// change, so the first pass raises none. A late start reads the new limit.
/// A run that a stale process stored with the old limit is raised by a
/// settle pass, and again by a later one.
#[tokio::test(flavor = "multi_thread")]
async fn the_settle_passes_raise_a_late_start() {
    let dir = tempfile::tempdir().unwrap();
    let client = TestApp::new()
        .config(super::config(dir.path()))
        .profile("dev")
        .plugin(plugin().concurrency_raise_settle_delay(Duration::from_millis(500)))
        .build();
    let (status, body) = patch(&client, DEFER_WF, json!({ "concurrency_limit": 5 })).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::run_defaults_patch_shape(&body, DEFER_WF);
    assert_eq!(
        body["concurrency_raise"],
        json!({ "raised_tasks": 0, "unavailable_shards": [], "superseded": false })
    );

    let late = start(&client, DEFER_WF, json!({ "tenant": "acme" })).await;
    wait_state(&client, &late, |state| state == "RUNNING").await;
    let entry = concurrency_entry(&client, "acme", DEFER_WF).await;
    assert_eq!(entry["effective_limit"], json!(5), "{entry}");

    // A start from a process with a stale cache stores the code limit.
    store_limit(dir.path(), &late, 2);
    wait_for_limit(dir.path(), &late, 5, "the first settle pass").await;

    // A row that the earlier passes missed is raised by a later one.
    store_limit(dir.path(), &late, 2);
    wait_for_limit(dir.path(), &late, 5, "a later settle pass").await;
}

/// Store `limit` as the concurrency limit of `exec_id`, as a stale process
/// does.
fn store_limit(dir: &Path, exec_id: &str, limit: i64) {
    raw(dir)
        .execute(
            "UPDATE harvest_executions SET concurrency_limit = ?2 WHERE exec_id = ?1",
            rusqlite::params![exec_id, limit],
        )
        .expect("store the old limit");
}

/// Wait until `exec_id` stores `limit`.
async fn wait_for_limit(dir: &Path, exec_id: &str, limit: i64, pass: &str) {
    // The passes run at 0.5, 3 and 15 seconds after the change.
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while stored_limit(dir, exec_id) != Some(limit) {
        assert!(
            std::time::Instant::now() < deadline,
            "{pass} did not raise the run to {limit}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ── quota_override_integration.rs ────────────────────────────────────────────

/// Mirrors `a_lower_limit_refuses_new_work_and_keeps_the_runs_in_flight`.
#[tokio::test(flavor = "multi_thread")]
async fn a_lower_limit_refuses_new_work_and_keeps_the_runs_in_flight() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let first = start(&client, QUOTA_WF, json!({ "tenant": "acme" })).await;
    let second = start(&client, QUOTA_WF, json!({ "tenant": "acme" })).await;

    let (status, body) = patch(
        &client,
        QUOTA_WF,
        json!({ "quota_max_active_executions": 1, "reason": "INC-7: acme floods" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["code"]["quota_max_active_executions"], 2);
    assert_eq!(body["override"]["quota_max_active_executions"], 1);
    assert_eq!(body["effective"]["quota_max_active_executions"], 1);

    let (status, body) = try_start(&client, QUOTA_WF, json!({ "tenant": "acme" })).await;
    assert_eq!(status, 429, "{body}");
    assert_eq!(body["resource"], "active_executions");
    assert_eq!(body["limit"], 1, "the lower limit refuses");
    assert_eq!(body["current"], 2);

    for exec in [&first, &second] {
        wait_state(&client, exec, |state| state == "RUNNING").await;
    }
    // A tenant under the lower limit still starts.
    start(&client, QUOTA_WF, json!({ "tenant": "globex" })).await;
    signal_go(&client, &first).await;
    wait_state(&client, &first, |state| state == "COMPLETED").await;
    assert_replays(&client, &first, rd_tenant_import_info()).await;
}

/// Mirrors `a_higher_limit_admits_new_work`.
#[tokio::test(flavor = "multi_thread")]
async fn a_higher_limit_admits_new_work() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    start(&client, QUOTA_WF, json!({ "tenant": "acme" })).await;
    start(&client, QUOTA_WF, json!({ "tenant": "acme" })).await;
    let (status, _) = try_start(&client, QUOTA_WF, json!({ "tenant": "acme" })).await;
    assert_eq!(status, 429);

    let (status, body) = patch(
        &client,
        QUOTA_WF,
        json!({ "quota_max_active_executions": 3 }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    start(&client, QUOTA_WF, json!({ "tenant": "acme" })).await;
}

/// Mirrors `admin_quotas_reports_the_effective_limit_and_names_the_override`.
#[tokio::test(flavor = "multi_thread")]
async fn admin_quotas_reports_the_effective_limit_and_names_the_override() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());

    // Before any usage, the type entry shows the code values.
    let body = quotas(&client).await;
    let entry = type_entry(&body, QUOTA_WF);
    assert_eq!(entry["limits"]["max_active_executions"], 2);
    assert_eq!(entry["code_limits"]["max_active_executions"], 2);
    assert_eq!(entry["override"], Value::Null);
    let listed: Vec<&str> = body["workflow_types"]
        .as_array()
        .expect("array")
        .iter()
        .filter_map(|entry| entry["workflow_name"].as_str())
        .collect();
    assert_eq!(listed, [QUOTA_WF], "only a type with an admission cap");

    start(&client, QUOTA_WF, json!({ "tenant": "acme" })).await;
    let (status, body) = patch(
        &client,
        QUOTA_WF,
        json!({
            "quota_max_active_executions": 1,
            "quota_max_dead_letters": 4,
            "reason": "INC-7",
        }),
    )
    .await;
    assert_eq!(status, 200, "{body}");

    let body = quotas(&client).await;
    for entry in [
        usage_entry(&body, QUOTA_WF, "acme"),
        type_entry(&body, QUOTA_WF),
    ] {
        assert_eq!(entry["limits"]["max_active_executions"], 1, "{entry}");
        assert_eq!(entry["limits"]["max_dead_letters"], 4);
        assert_eq!(entry["limits"]["max_history_bytes"], Value::Null);
        assert_eq!(entry["code_limits"]["max_active_executions"], 2);
        assert_eq!(entry["code_limits"]["max_dead_letters"], Value::Null);
        let named = &entry["override"];
        assert_eq!(named["max_active_executions"], 1);
        assert_eq!(named["max_dead_letters"], 4);
        assert_eq!(named["max_history_bytes"], Value::Null);
        assert_eq!(named["reason"], "INC-7");
        assert_eq!(named["applies"], true);
        assert!(named["updated_by"].is_string());
        assert!(named["updated_at"].is_string());
    }
    let usage = usage_entry(&body, QUOTA_WF, "acme");
    assert_eq!(usage["usage"]["active_executions"], 1);
    assert_eq!(body["override_source"], "table", "read from the stored row");
}

/// Mirrors `clearing_restores_the_code_value_and_each_change_is_audited` of
/// `quota_override_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn clearing_the_quota_restores_the_code_value_and_each_change_is_audited() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    start(&client, QUOTA_WF, json!({ "tenant": "acme" })).await;

    let (status, _) = patch(
        &client,
        QUOTA_WF,
        json!({ "quota_max_active_executions": 1 }),
    )
    .await;
    assert_eq!(status, 200);
    let (status, _) = try_start(&client, QUOTA_WF, json!({ "tenant": "acme" })).await;
    assert_eq!(status, 429);

    let (status, _) = patch(
        &client,
        PLAIN_WF,
        json!({ "quota_max_active_executions": 1 }),
    )
    .await;
    assert_eq!(status, 400);

    let (status, body) = patch(&client, QUOTA_WF, json!({ "clear_override": true })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["override"], Value::Null);
    assert_eq!(body["effective"]["quota_max_active_executions"], 2);
    start(&client, QUOTA_WF, json!({ "tenant": "acme" })).await;

    let body = quotas(&client).await;
    let entry = usage_entry(&body, QUOTA_WF, "acme");
    assert_eq!(entry["limits"]["max_active_executions"], 2);
    assert_eq!(entry["override"], Value::Null);

    assert_eq!(
        audit_statuses(&client).await,
        ["succeeded", "failed", "succeeded"],
        "each PATCH writes one audit row, a refused one included"
    );
}

/// Mirrors `a_null_returns_one_cap_to_code`.
#[tokio::test(flavor = "multi_thread")]
async fn a_null_returns_one_cap_to_code() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, _) = patch(
        &client,
        QUOTA_WF,
        json!({ "quota_max_active_executions": 5, "quota_max_history_bytes": 4096 }),
    )
    .await;
    assert_eq!(status, 200);
    let (status, body) = patch(
        &client,
        QUOTA_WF,
        json!({ "quota_max_active_executions": null }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["effective"]["quota_max_active_executions"], 2);
    assert_eq!(body["effective"]["quota_max_history_bytes"], 4096);

    let (status, body) = get(&client, &route(QUOTA_WF)).await;
    assert_eq!(status, 200);
    assert_eq!(body["override"]["quota_max_history_bytes"], 4096);
    assert_eq!(body["code"]["quota_max_history_bytes"], Value::Null);
}

/// Mirrors `a_cap_that_cannot_apply_is_refused_and_audited`.
#[tokio::test(flavor = "multi_thread")]
async fn a_cap_that_cannot_apply_is_refused_and_audited() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let no_cap = "declares no quota admission cap";
    let refused = [
        (PLAIN_WF, json!({ "quota_max_dead_letters": 1 }), no_cap),
        (
            CAPLESS_WF,
            json!({ "quota_max_active_executions": 1 }),
            no_cap,
        ),
        (DAG, json!({ "quota_max_history_bytes": 1 }), no_cap),
        (
            QUOTA_WF,
            json!({ "quota_max_active_executions": 0 }),
            "quota_max_active_executions must be at least 1",
        ),
        (
            QUOTA_WF,
            json!({ "quota_max_history_bytes": 0 }),
            "quota_max_history_bytes must be at least 1",
        ),
        (
            QUOTA_WF,
            json!({ "quota_max_history_bytes": 9_223_372_036_854_775_808_u64 }),
            "quota_max_history_bytes must be at most 9223372036854775807",
        ),
        (
            QUOTA_WF,
            json!({ "quota_max_dead_letters": 4_294_967_296_u64 }),
            "invalid request body",
        ),
        (
            QUOTA_WF,
            json!({ "quota_max_active_executions": -1 }),
            "invalid request body",
        ),
    ];
    for (name, body, _) in &refused {
        let (status, reply) = patch(&client, name, body.clone()).await;
        assert_eq!(status, 400, "{name} {body}: {reply}");
    }
    let failures = audit_failures(&client).await;
    assert_eq!(failures.len(), refused.len(), "{failures:?}");
    for ((_, _, needle), summary) in refused.iter().zip(&failures) {
        assert!(summary.contains(needle), "{needle}: {summary}");
    }
}

// ── retry_override_integration.rs ────────────────────────────────────────────

/// Mirrors `get_reports_the_code_and_the_effective_retry_fields`.
#[tokio::test(flavor = "multi_thread")]
async fn get_reports_the_code_and_the_effective_retry_fields() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, body) = get(&client, &route(RETRY_WF)).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::run_defaults_view_shape(&body, RETRY_WF);
    assert_eq!(body["code"]["retry_max_attempts"], 5);
    assert_eq!(body["code"]["retry_initial_interval_ms"], 250);
    assert_eq!(body["code"]["retry_max_interval_ms"], 10_000);
    assert_eq!(body["effective"], body["code"]);
    assert_eq!(body["override"], Value::Null);

    let (status, body) = get(&client, &route(PLAIN_WF)).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["code"]["retry_max_attempts"], Value::Null);
}

/// Mirrors `a_patch_stops_the_retries_at_the_next_failure`, through a run.
/// The write-through reaches the failure path of the driver, so the first
/// failure ends the run with no retry.
#[tokio::test(flavor = "multi_thread")]
async fn a_patch_stops_the_retries_at_the_next_failure() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, body) = patch(
        &client,
        RETRY_WF,
        json!({ "retry_max_attempts": 1, "reason": "INC-2409" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["override"]["retry_max_attempts"], 1);
    assert_eq!(body["override"]["reason"], "INC-2409");
    assert_eq!(body["effective"]["retry_max_attempts"], 1);
    assert_eq!(body["effective"]["retry_initial_interval_ms"], 250);
    assert_eq!(body["code"]["retry_max_attempts"], 5);

    let exec = start(&client, RETRY_WF, json!({})).await;
    wait_state(&client, &exec, |state| state == "FAILED").await;
    // A retry would start a second run 250 ms after the failure.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(run_count(dir.path(), RETRY_WF), 1, "no retry ran");
    assert_replays(&client, &exec, rd_billing_sync_info()).await;
}

/// Mirrors `clearing_restores_the_code_value_and_each_change_is_audited`.
#[tokio::test(flavor = "multi_thread")]
async fn clearing_restores_the_code_value_and_each_change_is_audited() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, _) = patch(&client, RETRY_WF, json!({ "retry_max_attempts": 1 })).await;
    assert_eq!(status, 200);
    let (status, _) = patch(&client, PLAIN_WF, json!({ "retry_max_attempts": 1 })).await;
    assert_eq!(status, 400);
    let (status, body) = patch(&client, RETRY_WF, json!({ "clear_override": true })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["override"], Value::Null);
    assert_eq!(body["effective"]["retry_max_attempts"], 5);
    assert_eq!(
        audit_statuses(&client).await,
        ["succeeded", "failed", "succeeded"],
        "each PATCH writes one audit row, a refused one included"
    );
}

/// Mirrors `a_retry_field_that_cannot_apply_is_refused_and_audited`. The
/// plugin sets no fleet ceiling here, so the ceiling refusal is a unit test
/// of the shared refusal.
#[tokio::test(flavor = "multi_thread")]
async fn a_retry_field_that_cannot_apply_is_refused_and_audited() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let no_policy = "declares no retry_policy";
    let refused = [
        (PLAIN_WF, json!({ "retry_max_attempts": 1 }), no_policy),
        (
            DAG,
            json!({ "retry_initial_interval_ms": 1_000 }),
            no_policy,
        ),
        (
            RETRY_WF,
            json!({ "retry_max_attempts": 0 }),
            "retry_max_attempts must be at least 1",
        ),
        (
            RETRY_WF,
            json!({ "retry_initial_interval_ms": 0 }),
            "retry_initial_interval_ms must be at least 1",
        ),
        (
            RETRY_WF,
            json!({ "retry_initial_interval_ms": 60_000, "retry_max_interval_ms": 1_000 }),
            "retry_max_interval_ms must be at least retry_initial_interval_ms",
        ),
        (
            RETRY_WF,
            json!({ "retry_max_interval_ms": 31_536_000_001_u64 }),
            "retry_max_interval_ms must be at most 31536000000 (365 days)",
        ),
        (
            RETRY_WF,
            json!({ "retry_max_attempts": -1 }),
            "invalid request body",
        ),
    ];
    for (name, body, _) in &refused {
        let (status, reply) = patch(&client, name, body.clone()).await;
        assert_eq!(status, 400, "{name} {body}: {reply}");
    }
    let failures = audit_failures(&client).await;
    assert_eq!(failures.len(), refused.len(), "{failures:?}");
    for ((_, _, needle), summary) in refused.iter().zip(&failures) {
        assert!(summary.contains(needle), "{needle}: {summary}");
    }
}

/// Mirrors `an_empty_patch_names_the_retry_fields`.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_patch_names_the_retry_fields() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, body) = patch(&client, RETRY_WF, json!({})).await;
    assert_eq!(status, 400, "{body}");
    let summary = audit_failures(&client).await.join(" ");
    for field in [
        "retry_max_attempts",
        "retry_initial_interval_ms",
        "retry_max_interval_ms",
    ] {
        assert!(summary.contains(field), "{summary}");
    }
}
