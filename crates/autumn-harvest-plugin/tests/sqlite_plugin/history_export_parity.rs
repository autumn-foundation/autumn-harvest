//! `GET /admin/history/exports` on the SQLite plugin.
//!
//! Each test mirrors a Postgres test of `history_export_integration.rs`,
//! `read_path_decode_integration.rs` or
//! `malformed_query_percent_encoding_sweep_integration.rs`. The runs come
//! from real workflows. A test that needs an old start time moves the
//! `started_at` column of the run. The history keeps its own times, so the
//! newest event time still orders the runs.

// The `#[workflow]` macro reads the unused `_input` through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

use super::wire_contract;

/// Returns its input.
#[activity]
async fn export_charge(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Returns its input.
#[activity]
async fn export_checkpoint(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Runs `export_charge` once, then completes.
#[workflow]
async fn billing_checkout(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx
        .execute_activity(&export_charge_info(), json!({ "amount": 42 }))
        .await
        .map_err(|e| e.to_string())?;
    Ok(input)
}

/// Completes at once.
#[workflow]
async fn other_workflow(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Waits for `go`.
#[workflow]
async fn export_waiter(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Runs `export_checkpoint` when `ctx.should_continue_as_new()` fires, else
/// `export_charge`. The decision reads the deadline of the run. The HTTP
/// start of this backend takes no timeout, so the type declares one.
#[workflow(execution_timeout = "30s")]
async fn deadline_branch_probe(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let step = if ctx.should_continue_as_new() {
        export_checkpoint_info()
    } else {
        export_charge_info()
    };
    let _: Value = ctx
        .execute_activity(&step, input)
        .await
        .map_err(|e| e.to_string())?;
    Ok(Value::Null)
}

/// A payload of the app that has the shape of a codec envelope. The
/// identity codec stores it in an identity envelope.
fn lookalike() -> Value {
    json!({
        "_harvest_codec_envelope": 1,
        "codec_id": "plain-vendor",
        "data": "cGxhaW4=",
    })
}

fn plugin(harvest_file: &Path) -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![
            billing_checkout,
            other_workflow,
            export_waiter,
            deadline_branch_probe
        ])
        .activities(activities![export_charge, export_checkpoint])
        .sqlite_path(harvest_file)
        .api("/harvest")
}

fn app_with(dir: &Path, plugin: HarvestPlugin) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(plugin)
        .build()
}

fn harvest_file(dir: &Path) -> PathBuf {
    dir.join("harvest.db")
}

fn app(dir: &Path) -> TestClient {
    app_with(dir, plugin(&harvest_file(dir)))
}

/// One answer: the status and the JSON body.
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

/// `GET /admin/history/exports` with `query`, checked against the shared
/// shape.
async fn export(client: &TestClient, query: &str) -> Value {
    let reply = get(client, &format!("/admin/history/exports?{query}")).await;
    assert_eq!(reply.status, 200, "{reply:?}");
    wire_contract::history_batch_export_shape(&reply.body);
    reply.body
}

fn handle(client: &TestClient) -> HarvestSqlite {
    client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle")
        .as_ref()
        .clone()
}

/// Start `workflow` with `body` and return the execution id.
async fn start(client: &TestClient, workflow: &str, body: &Value) -> String {
    let response = client
        .post(&format!("/harvest/workflows/{workflow}/start"))
        .json(body)
        .send()
        .await;
    assert_eq!(response.status.as_u16(), 201);
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    body["execution_id"].as_str().unwrap().to_owned()
}

/// Wait until `exec` is in `state` and has at least one event.
///
/// The wait reads the handle, not a route, so it writes no audit row.
async fn wait_state(client: &TestClient, exec: &str, state: &str) {
    let handle = handle(client);
    let id = exec.parse().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let described = handle.describe(id).await.unwrap();
        let events = handle.history(id).await.unwrap();
        if described.summary.state.value().map(String::as_str) == Some(state) && !events.is_empty()
        {
            // Each run gets its own event microseconds, so the order is by run.
            tokio::time::sleep(Duration::from_millis(2)).await;
            return;
        }
        assert!(Instant::now() < deadline, "timed out: {described:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Start `workflow` with `input` and wait for its end.
async fn completed(client: &TestClient, workflow: &str, input: &Value) -> String {
    let exec = start(client, workflow, &json!({ "input": input })).await;
    wait_state(client, &exec, "COMPLETED").await;
    exec
}

/// Move the start time of `exec` to `at`. The history keeps its own times.
fn set_started_at(file: &Path, exec: &str, at: Timestamp) {
    let conn = rusqlite::Connection::open(file).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn.execute(
        "UPDATE harvest_executions SET started_at = ?1 WHERE exec_id = ?2",
        rusqlite::params![at.as_microsecond(), exec],
    )
    .unwrap();
}

fn exported_ids(body: &Value) -> Vec<String> {
    body["exports"]
        .as_array()
        .expect("exports array")
        .iter()
        .map(|export| export["execution_id"].as_str().unwrap().to_owned())
        .collect()
}

/// Mirrors `batch_redacted_history_export_filters_and_reports_shard_coverage`.
/// The file is shard 0, so a request for shard 1 reads it as unavailable.
#[tokio::test(flavor = "multi_thread")]
async fn batch_redacted_history_export_filters_and_reports_shard_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let selected = completed(
        &client,
        "billing_checkout",
        &json!({ "authorization": "Bearer do-not-export" }),
    )
    .await;
    completed(&client, "other_workflow", &json!({ "not": "selected" })).await;

    let body = export(
        &client,
        "workflow_name=billing_checkout&state_group=terminal&limit=1000&payload_policy=redacted",
    )
    .await;
    assert_eq!(body["status"], "complete", "{body}");
    assert_eq!(body["payload_policy"], "redacted");
    assert_eq!(exported_ids(&body), vec![selected.clone()]);
    let document = &body["exports"][0];
    assert_eq!(document["workflow_name"], "billing_checkout");
    assert_eq!(document["shard_id"], 0);
    assert_eq!(document["events"][0]["data"]["input"]["redacted"], true);
    assert!(
        !body.to_string().contains("Bearer do-not-export"),
        "redacted batch export must not expose raw payload"
    );
    assert_eq!(body["shard_coverage"]["inspected_shards"], json!([0]));
    assert_eq!(body["shard_coverage"]["matched_shards"], json!([0]));
    assert_eq!(body["shard_coverage"]["unavailable_shards"], json!([]));
    assert_eq!(body["filters"]["workflow_name"], "billing_checkout");
    assert_eq!(body["filters"]["limit"], 1000);

    let other_shard = export(&client, "shard_id=1").await;
    assert_eq!(other_shard["status"], "partial", "{other_shard}");
    assert_eq!(other_shard["exports"], json!([]));
    assert_eq!(other_shard["shard_coverage"]["inspected_shards"], json!([]));
    assert_eq!(
        other_shard["shard_coverage"]["unavailable_shards"],
        json!([{ "shard_id": 1, "reason": "shard pool is not configured" }])
    );
    assert_eq!(other_shard["filters"]["shard_id"], 1);

    let own_shard = export(&client, "shard_id=0&workflow_name=billing_checkout").await;
    assert_eq!(own_shard["status"], "complete", "{own_shard}");
    assert_eq!(exported_ids(&own_shard), vec![selected]);
}

/// Mirrors `batch_limit_is_applied_after_global_history_timestamp_ordering`.
/// The start times run against the history times, so a start-time order
/// fails.
#[tokio::test(flavor = "multi_thread")]
async fn batch_limit_is_applied_after_global_history_timestamp_ordering() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let older = completed(&client, "billing_checkout", &json!({ "case": "older" })).await;
    let newer = completed(&client, "billing_checkout", &json!({ "case": "newer" })).await;
    let newest = completed(&client, "billing_checkout", &json!({ "case": "newest" })).await;
    let base = Timestamp::now() - SignedDuration::from_hours(7 * 24);
    let file = harvest_file(dir.path());
    set_started_at(&file, &newest, base);
    set_started_at(&file, &newer, base + SignedDuration::from_mins(1));
    set_started_at(&file, &older, Timestamp::now());

    let body = export(
        &client,
        "workflow_name=billing_checkout&state_group=terminal&limit=2&payload_policy=redacted",
    )
    .await;
    assert_eq!(exported_ids(&body), vec![newest, newer]);
    assert_eq!(body["status"], "complete", "{body}");
}

/// Mirrors `batch_export_carries_deadline_metadata_for_replay`.
#[tokio::test(flavor = "multi_thread")]
async fn batch_export_carries_deadline_metadata_for_replay() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(
        &client,
        "deadline_branch_probe",
        &json!({ "input": { "cycle": 0 } }),
    )
    .await;
    wait_state(&client, &exec, "COMPLETED").await;
    let stored = handle(&client)
        .describe(exec.parse().unwrap())
        .await
        .unwrap();

    let body = export(
        &client,
        "workflow_name=deadline_branch_probe&state_group=terminal&limit=1000&payload_policy=full",
    )
    .await;
    let document = &body["exports"][0];
    assert_eq!(document["execution_id"], exec.as_str());
    assert_eq!(document["workflow_name"], "deadline_branch_probe");
    assert_eq!(
        document["execution_timeout"], 30_000_i64,
        "execution_timeout serialises as integer millis: {document}"
    );
    assert!(
        document["deadline_at"].is_string(),
        "the batch export carries the deadline: {document}"
    );
    assert_eq!(document["queue_name"], "default", "{document}");
    assert!(document["context_headers"].is_null(), "{document}");
    assert!(stored.summary.started_at.value().is_some());

    let fixture = serde_json::to_string(document).unwrap();
    let report = WorkflowReplayer::new()
        .register(vec![deadline_branch_probe_info()])
        .replay_from_json(&fixture)
        .await
        .expect("the batch export parses as a replay fixture");
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// Mirrors `batch_updated_window_uses_latest_history_event_timestamp`.
#[tokio::test(flavor = "multi_thread")]
async fn batch_updated_window_uses_latest_history_event_timestamp() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "export_waiter", &json!({ "input": {} })).await;
    wait_state(&client, &exec, "RUNNING").await;
    set_started_at(
        &harvest_file(dir.path()),
        &exec,
        Timestamp::now() - SignedDuration::from_hours(30 * 24),
    );
    let updated_after = autumn_harvest::time::rfc3339_opts(
        Timestamp::now() - SignedDuration::from_hours(1),
        autumn_harvest::time::SecondsFormat::Millis,
        true,
    );

    let body = export(
        &client,
        &format!(
            "workflow_name=export_waiter&state_group=active&updated_after={updated_after}&payload_policy=redacted"
        ),
    )
    .await;
    assert_eq!(exported_ids(&body), vec![exec]);
    let before = export(
        &client,
        &format!("workflow_name=export_waiter&updated_before={updated_after}"),
    )
    .await;
    assert_eq!(before["exports"], json!([]), "{before}");
}

/// A run over `max_bytes` is a failure, and the status reads `partial`.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_over_max_bytes_is_a_failure() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = completed(&client, "other_workflow", &json!({ "n": 1 })).await;

    let body = export(&client, "max_bytes=1").await;
    assert_eq!(body["status"], "partial", "{body}");
    assert_eq!(body["exports"], json!([]));
    assert_eq!(
        body["failures"],
        json!([{
            "execution_id": exec,
            "shard_id": 0,
            "reason": "history export exceeds max_bytes",
            "actual_bytes": body["failures"][0]["actual_bytes"],
            "max_bytes": 1,
        }]),
        "{body}"
    );
    assert!(body["failures"][0]["actual_bytes"].as_u64().unwrap() > 1);
}

/// Mirrors `admin_history_exports_batch_decodes_and_audits_once` of
/// `read_path_decode_integration.rs`. A redacted export decodes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn admin_history_exports_batch_decodes_and_audits_once() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_with(
        dir.path(),
        plugin(&harvest_file(dir.path())).decode_payloads_on_read(),
    );
    completed(&client, "other_workflow", &lookalike()).await;
    completed(&client, "other_workflow", &lookalike()).await;

    let redacted = export(&client, "payload_policy=redacted").await;
    assert!(!redacted.to_string().contains("plain-vendor"), "{redacted}");
    assert_eq!(decode_rows(&client).await, Vec::<Value>::new());

    let full = export(&client, "payload_policy=full").await;
    assert_eq!(full["exports"].as_array().map(Vec::len), Some(2), "{full}");
    for document in full["exports"].as_array().unwrap() {
        assert_eq!(document["events"][0]["data"]["input"], lookalike());
    }
    let rows = decode_rows(&client).await;
    assert_eq!(
        rows.len(),
        1,
        "one row per request, not per entry: {rows:?}"
    );
    assert_eq!(rows[0]["route_or_command"], "GET /admin/history/exports");
    assert_eq!(rows[0]["target_id"], Value::Null, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    assert!(!rows[0].to_string().contains("plain-vendor"));
}

/// The `payload.decode_read` audit rows.
async fn decode_rows(client: &TestClient) -> Vec<Value> {
    let rows = get(client, "/admin/audit?operation=payload.decode_read").await;
    assert_eq!(rows.status, 200, "{rows:?}");
    rows.body.as_array().cloned().unwrap_or_default()
}

/// Mirrors the `GET /admin/history/exports` row of
/// `malformed_query_percent_encoding_sweep_integration.rs`, and the `400`
/// of each bad filter.
#[tokio::test(flavor = "multi_thread")]
async fn a_malformed_or_bad_query_is_a_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let malformed = get(&client, "/admin/history/exports?workflow_name=%FF").await;
    assert_eq!(malformed.status, 400, "{malformed:?}");
    assert_eq!(
        malformed.body["detail"],
        "malformed query string: invalid percent-encoded UTF-8"
    );
    for query in [
        "state=SLEEPING",
        "state_group=nearly",
        "updated_after=yesterday",
        "shard_id=one",
        "limit=-1",
        "max_bytes=0",
        "payload_policy=leaky",
    ] {
        let reply = get(&client, &format!("/admin/history/exports?{query}")).await;
        assert_eq!(reply.status, 400, "{query}: {reply:?}");
    }
}
