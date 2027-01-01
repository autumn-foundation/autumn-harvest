//! `GET /admin/history/export-sample` on the SQLite plugin.
//!
//! Each test mirrors a test of `replay_sample_export_integration.rs`. The
//! runs come from real workflows that wait for a signal, so each sampled
//! history is a real in-flight history. A test that needs a start order
//! moves the `started_at` column of the run. The history keeps its own
//! times.
//!
//! The app of this module has one file, so one shard. The multi-shard
//! Postgres tests have no twin here. They are
//! `per_workflow_cap_is_global_across_shards`,
//! `two_logical_shards_sharing_one_database_do_not_double_count`, the two
//! router tests, `unreachable_shard_degrades_the_manifest_to_partial` and
//! `a_shard_whose_query_fails_is_not_counted_as_inspected`. The cap and the
//! unreachable shard apply to slot mode. Their twins are in
//! `sqlite_plugin_slots/replay_sample_parity.rs`.
//! The logical shards and the router tests do not apply: each slot is its
//! own file. The twin of
//! `exported_fixture_carries_context_headers_for_replay` is in
//! `context_headers_parity.rs`.

// The `#[workflow]` macro reads the unused `_input` through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest::replay_sample::{SampleManifest, SampleStatus, SampleWorkflowCoverage};
use autumn_harvest::testing::WorkflowReplayer;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

use super::wire_contract;

const SAMPLE_ROUTE: &str = "/admin/history/export-sample";

/// The number of types of the census test.
const CENSUS_TYPES: usize = 12;

/// The number of types of the timed test.
const PERF_TYPES: usize = 20;

/// Waits for `go`. A `"fail"` signal fails the run, any other value
/// completes it.
#[workflow]
async fn sample_waiter(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    let go: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    if go == json!("fail") {
        return Err("failed on request".to_owned());
    }
    Ok(go)
}

/// The first step of `gate_wf`.
#[activity]
async fn step_one(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    Ok(Value::Null)
}

/// The second step of `gate_wf`.
#[activity]
async fn step_two(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    Ok(Value::Null)
}

/// Runs `step_one`, waits for `go`, then runs `step_two`. A sampled run
/// parks on the signal after `step_one`.
#[workflow]
async fn gate_wf(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    let _: Value = ctx
        .execute_activity(&step_one_info(), Value::Null)
        .await
        .map_err(|e| e.to_string())?;
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    let _: Value = ctx
        .execute_activity(&step_two_info(), Value::Null)
        .await
        .map_err(|e| e.to_string())?;
    Ok(Value::Null)
}

/// A build that swapped the two activities of `gate_wf`.
fn reordered_workflow<'a>(
    ctx: &'a WorkflowContext,
    _input: Value,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send + 'a>> {
    Box::pin(async move {
        ctx.execute_activity_raw("step_two", Value::Null, "default")
            .await
            .map_err(|error| error.to_string())?;
        ctx.execute_activity_raw("step_one", Value::Null, "default")
            .await
            .map_err(|error| error.to_string())?;
        Ok(Value::Null)
    })
}

/// The names of the census types and of the timed types, made once.
fn names() -> &'static (Vec<&'static str>, Vec<&'static str>) {
    static NAMES: OnceLock<(Vec<&'static str>, Vec<&'static str>)> = OnceLock::new();
    NAMES.get_or_init(|| {
        let leak = |name: String| -> &'static str { Box::leak(name.into_boxed_str()) };
        (
            (0..CENSUS_TYPES)
                .map(|index| leak(format!("wf_{index:03}")))
                .collect(),
            (0..PERF_TYPES)
                .map(|index| leak(format!("perf_wf_{index:02}")))
                .collect(),
        )
    })
}

/// Each workflow type of the Postgres tests, under its Postgres name.
fn workflow_types() -> Vec<WorkflowInfo> {
    let waiter = |name: &'static str| WorkflowInfo {
        name,
        ..sample_waiter_info()
    };
    let gate = |name: &'static str| WorkflowInfo {
        name,
        ..gate_wf_info()
    };
    let (census, perf) = names();
    let mut types: Vec<WorkflowInfo> = [
        "noisy",
        "quiet",
        "wf",
        "alpha",
        "beta",
        "round_trip_wf",
        "xxharvest_canary_probe__default",
    ]
    .into_iter()
    .chain(census.iter().copied())
    .map(waiter)
    .collect();
    types.push(gate_wf_info());
    types.extend(perf.iter().copied().map(gate));
    types
}

fn plugin(harvest_file: &Path) -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflow_types())
        .activities(activities![step_one, step_two])
        .sqlite_path(harvest_file)
        .api("/harvest")
}

fn harvest_file(dir: &Path) -> PathBuf {
    dir.join("harvest.db")
}

fn app_with(dir: &Path, profile: &str, plugin: HarvestPlugin) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin)
        .build()
}

fn app(dir: &Path) -> TestClient {
    app_with(dir, "dev", plugin(&harvest_file(dir)))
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

/// `GET /admin/history/export-sample` with `query`. A `200` keeps the
/// shared wire contract.
async fn sample(client: &TestClient, query: &str) -> Answer {
    let path = if query.is_empty() {
        SAMPLE_ROUTE.to_owned()
    } else {
        format!("{SAMPLE_ROUTE}?{query}")
    };
    let reply = get(client, &path).await;
    if reply.status == 200 {
        wire_contract::sample_manifest_shape(&reply.body);
    }
    reply
}

/// The sample of `query`, which must answer `200`.
async fn sample_ok(client: &TestClient, query: &str) -> Value {
    let reply = sample(client, query).await;
    assert_eq!(reply.status, 200, "{reply:?}");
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

/// Wait until `exec` is in `state` and its history passes `ready`.
async fn wait_for(
    client: &TestClient,
    exec: &str,
    state: &str,
    ready: impl Fn(&[WorkflowEvent]) -> bool,
) {
    let handle = handle(client);
    let id = exec.parse().unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let described = handle.describe(id).await.unwrap();
        let events = handle.history(id).await.unwrap();
        if described.summary.state.value().map(String::as_str) == Some(state) && ready(&events) {
            return;
        }
        assert!(Instant::now() < deadline, "timed out: {described:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Start `workflow` with a plaintext secret in its input.
async fn start(client: &TestClient, workflow: &str) -> String {
    start_with(client, workflow, &json!({ "secret": "plaintext-payload" })).await
}

/// Start `workflow` with `input`.
async fn start_with(client: &TestClient, workflow: &str, input: &Value) -> String {
    let started = post(
        client,
        &format!("/workflows/{workflow}/start"),
        &json!({ "input": input }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    started.body["execution_id"].as_str().unwrap().to_owned()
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

/// Seed one run of the waiter type `workflow` in `state`, started at
/// `started_at`. A terminal run gets its signal, a paused run its pause.
async fn seed(
    client: &TestClient,
    dir: &Path,
    workflow: &str,
    state: &str,
    started_at: Timestamp,
) -> String {
    let exec = start(client, workflow).await;
    wait_for(client, &exec, "RUNNING", |events| !events.is_empty()).await;
    match state {
        "RUNNING" => {}
        "PAUSED" => {
            let paused = post(client, &format!("/workflows/{exec}/pause"), &json!({})).await;
            assert_eq!(paused.status, 200, "{paused:?}");
        }
        "COMPLETED" | "FAILED" => {
            let value = if state == "FAILED" { "fail" } else { "done" };
            let signalled = post(
                client,
                &format!("/workflows/{exec}/signal/go"),
                &json!(value),
            )
            .await;
            assert!(signalled.status < 300, "{signalled:?}");
        }
        other => panic!("no seed for state {other}"),
    }
    wait_for(client, &exec, state, |_| true).await;
    set_started_at(&harvest_file(dir), &exec, started_at);
    exec
}

/// Seed one `gate_wf` run, or a run of a type with its body, parked on its
/// signal after `step_one`.
async fn seed_in_flight_named(client: &TestClient, workflow: &str) -> String {
    let exec = start(client, workflow).await;
    wait_for(client, &exec, "RUNNING", |events| {
        events
            .iter()
            .any(|event| matches!(event, WorkflowEvent::ActivityCompleted { .. }))
    })
    .await;
    exec
}

fn manifest_of(body: &Value) -> SampleManifest {
    serde_json::from_value(body["manifest"].clone())
        .expect("response must carry a deserializable SampleManifest")
}

fn coverage_for<'a>(manifest: &'a SampleManifest, workflow: &str) -> &'a SampleWorkflowCoverage {
    manifest
        .per_workflow
        .iter()
        .find(|entry| entry.workflow_name == workflow)
        .unwrap_or_else(|| panic!("manifest must cover workflow '{workflow}'"))
}

fn exported_workflow_names(body: &Value) -> Vec<String> {
    body["exports"]
        .as_array()
        .expect("exports must be an array")
        .iter()
        .map(|doc| doc["workflow_name"].as_str().unwrap().to_owned())
        .collect()
}

fn base_time() -> Timestamp {
    "2026-01-01T00:00:00Z".parse().unwrap()
}

const fn secs(seconds: i64) -> SignedDuration {
    SignedDuration::from_secs(seconds)
}

/// Mirror of the CLI bundle writer of the Postgres test.
fn write_bundle(dir: &Path, body: &Value) {
    std::fs::create_dir_all(dir).unwrap();
    for export in body["exports"].as_array().unwrap() {
        let name = autumn_harvest::replay_sample::fixture_file_name(
            export["workflow_name"].as_str().unwrap_or("workflow"),
            export["execution_id"].as_str().unwrap_or("unknown"),
        );
        std::fs::write(
            dir.join(name),
            serde_json::to_string_pretty(export).unwrap(),
        )
        .unwrap();
    }
    std::fs::write(
        dir.join(SampleManifest::FILE_NAME),
        serde_json::to_string_pretty(&body["manifest"]).unwrap(),
    )
    .unwrap();
}

// ── AC1: the stratified per-type cap ────────────────────────────────────────

/// Mirrors `sample_is_stratified_per_workflow_type_and_reports_coverage`.
#[tokio::test(flavor = "multi_thread")]
async fn sample_is_stratified_per_workflow_type_and_reports_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let t0 = base_time();
    for index in 0..7 {
        seed(&client, dir.path(), "noisy", "RUNNING", t0 + secs(index)).await;
    }
    for index in 0..2 {
        seed(
            &client,
            dir.path(),
            "quiet",
            "RUNNING",
            t0 + secs(100 + index),
        )
        .await;
    }

    let body = sample_ok(&client, "per_workflow=3").await;
    let names = exported_workflow_names(&body);
    assert_eq!(names.iter().filter(|name| *name == "noisy").count(), 3);
    assert_eq!(names.iter().filter(|name| *name == "quiet").count(), 2);

    let manifest = manifest_of(&body);
    assert!(manifest.is_complete(), "{body}");
    let noisy = coverage_for(&manifest, "noisy");
    assert_eq!(noisy.sampled, 3);
    assert_eq!(noisy.in_flight_total, 7);
    assert!(noisy.truncated());
    let quiet = coverage_for(&manifest, "quiet");
    assert_eq!(quiet.sampled, 2);
    assert_eq!(quiet.in_flight_total, 2);
    assert!(!quiet.truncated());
    assert!(manifest.is_truncated());
    assert_eq!(manifest.sampled_total, 5);
    assert_eq!(manifest.in_flight_total, 9);
    assert_eq!(manifest.inspected_shards, vec![0]);
    assert_eq!(body["shard_coverage"]["matched_shards"], json!([0]));
}

/// The oldest runs of a type come first, and `order=newest` takes the
/// newest.
#[tokio::test(flavor = "multi_thread")]
async fn the_order_picks_the_oldest_or_the_newest_runs() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let t0 = base_time();
    let mut runs = Vec::new();
    for index in 0..3 {
        runs.push(seed(&client, dir.path(), "wf", "RUNNING", t0 + secs(index)).await);
    }

    let ids = |body: &Value| -> Vec<String> {
        coverage_for(&manifest_of(body), "wf")
            .sampled_execution_ids
            .iter()
            .map(ToString::to_string)
            .collect()
    };
    let sorted = |mut list: Vec<String>| {
        list.sort_unstable();
        list
    };
    let oldest = sample_ok(&client, "per_workflow=2").await;
    assert_eq!(oldest["filters"]["order"], "oldest");
    assert_eq!(ids(&oldest), sorted(vec![runs[0].clone(), runs[1].clone()]));
    let newest = sample_ok(&client, "per_workflow=2&order=newest").await;
    assert_eq!(newest["filters"]["order"], "newest");
    assert_eq!(ids(&newest), sorted(vec![runs[1].clone(), runs[2].clone()]));
}

/// Mirrors `terminal_executions_are_never_sampled`.
#[tokio::test(flavor = "multi_thread")]
async fn terminal_executions_are_never_sampled() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let t0 = base_time();
    seed(&client, dir.path(), "wf", "RUNNING", t0).await;
    seed(&client, dir.path(), "wf", "COMPLETED", t0 + secs(1)).await;
    seed(&client, dir.path(), "wf", "FAILED", t0 + secs(2)).await;

    let body = sample_ok(&client, "").await;
    assert_eq!(exported_workflow_names(&body).len(), 1, "{body}");
    assert_eq!(
        coverage_for(&manifest_of(&body), "wf").in_flight_total,
        1,
        "{body}"
    );
}

/// Mirrors `paused_executions_are_sampled_by_default`.
#[tokio::test(flavor = "multi_thread")]
async fn paused_executions_are_sampled_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let t0 = base_time();
    seed(&client, dir.path(), "wf", "RUNNING", t0).await;
    seed(&client, dir.path(), "wf", "PAUSED", t0 + secs(1)).await;

    let body = sample_ok(&client, "").await;
    assert_eq!(exported_workflow_names(&body).len(), 2, "{body}");
    assert_eq!(
        manifest_of(&body).states,
        vec!["PAUSED".to_owned(), "RUNNING".to_owned()]
    );
}

/// Mirrors `caller_specified_states_narrow_the_sample`.
#[tokio::test(flavor = "multi_thread")]
async fn caller_specified_states_narrow_the_sample() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let t0 = base_time();
    seed(&client, dir.path(), "wf", "RUNNING", t0).await;
    seed(&client, dir.path(), "wf", "PAUSED", t0 + secs(1)).await;

    let body = sample_ok(&client, "states=RUNNING").await;
    assert_eq!(exported_workflow_names(&body).len(), 1, "{body}");
    assert_eq!(manifest_of(&body).states, vec!["RUNNING".to_owned()]);
}

/// Mirrors `terminal_state_request_is_rejected_with_400`.
#[tokio::test(flavor = "multi_thread")]
async fn terminal_state_request_is_rejected_with_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    assert_eq!(sample(&client, "states=COMPLETED").await.status, 400);
    assert_eq!(sample(&client, "states=NOT_A_STATE").await.status, 400);
}

/// The file is shard 0. A request for shard 1 reads it as unavailable, so
/// the body reads `partial` and the manifest reads `unavailable`.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_for_another_shard_reads_it_as_unavailable() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    seed(&client, dir.path(), "wf", "RUNNING", base_time()).await;

    let other = sample_ok(&client, "shard_id=1").await;
    assert_eq!(other["status"], "partial", "{other}");
    assert_eq!(other["exports"], json!([]));
    assert_eq!(other["filters"]["shard_id"], 1);
    assert_eq!(
        other["shard_coverage"]["unavailable_shards"],
        json!([{ "shard_id": 1, "reason": "shard pool is not configured" }])
    );
    let manifest = manifest_of(&other);
    assert_eq!(manifest.status, SampleStatus::Unavailable);
    assert_eq!(
        manifest.unavailable_shards,
        vec!["shard 1: shard pool is not configured".to_owned()]
    );
    assert_eq!(manifest.inspected_shards, Vec::<i32>::new());

    let own = sample_ok(&client, "shard_id=0").await;
    assert_eq!(own["status"], "complete", "{own}");
    assert_eq!(exported_workflow_names(&own), vec!["wf".to_owned()]);
}

/// Mirrors `liveness_canary_probes_are_never_sampled`. The probe row is
/// paused, so no drive touches it. A name that only a `LIKE` wildcard
/// matches stays in the sample.
#[tokio::test(flavor = "multi_thread")]
async fn liveness_canary_probes_are_never_sampled() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_with(
        dir.path(),
        "dev",
        plugin(&harvest_file(dir.path())).synthetic_canary(
            autumn_harvest_plugin::canary::CanaryConfig::new(Duration::from_secs(30)),
        ),
    );
    let t0 = base_time();
    seed(&client, dir.path(), "wf", "RUNNING", t0 + secs(1)).await;
    let canary_name = format!(
        "{}__default",
        autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX
    );
    let canary = autumn_harvest::ExecutionId::new().to_string();
    let conn = rusqlite::Connection::open(harvest_file(dir.path())).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn.execute(
        "INSERT INTO harvest_executions \
             (exec_id, workflow_name, workflow_id, input_json, state, started_at) \
         VALUES (?1, ?2, ?1, '{\"queue\":\"default\"}', 'PAUSED', ?3)",
        rusqlite::params![canary, canary_name, t0.as_microsecond()],
    )
    .unwrap();
    let started = WorkflowEvent::workflow_started(json!({ "queue": "default" }), t0);
    conn.execute(
        "INSERT INTO harvest_events (exec_id, seq, event_json) VALUES (?1, 0, ?2)",
        rusqlite::params![canary, serde_json::to_string(&started).unwrap()],
    )
    .unwrap();
    seed(
        &client,
        dir.path(),
        "xxharvest_canary_probe__default",
        "RUNNING",
        t0 + secs(2),
    )
    .await;

    let body = sample_ok(&client, "").await;
    assert_eq!(
        exported_workflow_names(&body),
        vec![
            "wf".to_owned(),
            "xxharvest_canary_probe__default".to_owned()
        ],
        "{body}"
    );
    let manifest = manifest_of(&body);
    assert!(
        manifest
            .per_workflow
            .iter()
            .all(|entry| entry.workflow_name != canary_name),
        "{body}"
    );
    assert_eq!(manifest.in_flight_total, 2);
}

// ── AC3: the payload policy ─────────────────────────────────────────────────

/// Mirrors `redacted_policy_is_the_default_and_strips_payloads`.
#[tokio::test(flavor = "multi_thread")]
async fn redacted_policy_is_the_default_and_strips_payloads() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    seed(&client, dir.path(), "wf", "RUNNING", base_time()).await;

    let body = sample_ok(&client, "").await;
    assert_eq!(body["payload_policy"], json!("redacted"));
    let rendered = serde_json::to_string(&body["exports"]).unwrap();
    assert!(!rendered.contains("plaintext-payload"), "{rendered}");

    let full = sample_ok(&client, "payload_policy=full").await;
    assert_eq!(full["payload_policy"], json!("full"));
    let rendered = serde_json::to_string(&full["exports"]).unwrap();
    assert!(rendered.contains("plaintext-payload"), "{rendered}");
}

/// A `full` sample decodes under the read-path gate and writes one audit
/// row for the request, as the batch export does. A redacted sample decodes
/// nothing. The input of each run has the shape of a codec envelope, so the
/// read has something to decode.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_sample_decodes_and_audits_once() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_with(
        dir.path(),
        "dev",
        plugin(&harvest_file(dir.path())).decode_payloads_on_read(),
    );
    for _ in 0..2 {
        let exec = start_with(&client, "wf", &lookalike()).await;
        wait_for(&client, &exec, "RUNNING", |events| !events.is_empty()).await;
    }

    let redacted = sample_ok(&client, "").await;
    assert!(!redacted.to_string().contains("plain-vendor"), "{redacted}");
    assert_eq!(decode_rows(&client).await, Vec::<Value>::new());

    let full = sample_ok(&client, "payload_policy=full").await;
    assert_eq!(full["exports"].as_array().map(Vec::len), Some(2), "{full}");
    for document in full["exports"].as_array().unwrap() {
        assert_eq!(document["events"][0]["data"]["input"], lookalike());
    }
    let rows = decode_rows(&client).await;
    assert_eq!(rows.len(), 1, "one row per request: {rows:?}");
    assert_eq!(
        rows[0]["route_or_command"],
        "GET /admin/history/export-sample"
    );
    assert_eq!(rows[0]["target_id"], Value::Null, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
}

/// A payload of the app that has the shape of a codec envelope. The
/// identity codec stores it in an identity envelope, so a read decodes it.
fn lookalike() -> Value {
    json!({
        "_harvest_codec_envelope": 1,
        "codec_id": "plain-vendor",
        "data": "cGxhaW4=",
    })
}

/// The `payload.decode_read` audit rows.
async fn decode_rows(client: &TestClient) -> Vec<Value> {
    let rows = get(client, "/admin/audit?operation=payload.decode_read").await;
    assert_eq!(rows.status, 200, "{rows:?}");
    rows.body.as_array().cloned().unwrap_or_default()
}

// ── The bundle round trip ───────────────────────────────────────────────────

/// Mirrors `exported_documents_deserialize_as_replay_snapshots`.
#[tokio::test(flavor = "multi_thread")]
async fn exported_documents_deserialize_as_replay_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = seed(&client, dir.path(), "round_trip_wf", "RUNNING", base_time()).await;
    let stored = handle(&client)
        .history(exec.parse().unwrap())
        .await
        .unwrap();

    let body = sample_ok(&client, "payload_policy=full").await;
    let exports = body["exports"].as_array().unwrap();
    assert_eq!(exports.len(), 1, "{body}");
    let snapshot: autumn_harvest::testing::HistorySnapshot =
        serde_json::from_value(exports[0].clone()).expect("a replay HistorySnapshot");
    assert_eq!(snapshot.workflow_name, "round_trip_wf");
    assert_eq!(snapshot.events.len(), stored.len(), "{body}");
    assert_eq!(
        serde_json::to_value(&snapshot.events).unwrap(),
        serde_json::to_value(&stored).unwrap()
    );
}

/// Mirrors `exported_bundle_passes_the_gate_and_catches_a_reordering_regression`.
#[tokio::test(flavor = "multi_thread")]
async fn exported_bundle_passes_the_gate_and_catches_a_reordering_regression() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    for _ in 0..3 {
        seed_in_flight_named(&client, "gate_wf").await;
    }

    let body = sample_ok(&client, "payload_policy=full").await;
    assert_eq!(body["exports"].as_array().unwrap().len(), 3);
    let bundle = tempfile::tempdir().unwrap();
    write_bundle(bundle.path(), &body);

    let clean = WorkflowReplayer::new()
        .register(vec![gate_wf_info()])
        .replay_bundle(bundle.path())
        .await;
    assert!(clean.is_clean(), "{clean}");
    assert_eq!(clean.exit_code(), 0);
    assert_eq!(clean.total, 3, "{clean}");
    assert_eq!(clean.succeeded, 3, "{clean}");
    assert!(clean.coverage.is_some(), "{clean}");

    let drifted = WorkflowReplayer::new()
        .register_fn("gate_wf", reordered_workflow)
        .replay_bundle(bundle.path())
        .await;
    assert!(!drifted.is_clean(), "{drifted}");
    assert_ne!(drifted.exit_code(), 0);
    assert_eq!(drifted.diverged.len(), 3, "{drifted}");
    for drift in &drifted.diverged {
        assert_eq!(drift.workflow_name, "gate_wf");
        assert!(drift.execution_id.is_some(), "{drift:?}");
        assert!(drift.first_divergence.contains("step_two"), "{drift:?}");
    }
}

/// Mirrors `a_redacted_bundle_is_refused_not_reported_as_drift`.
#[tokio::test(flavor = "multi_thread")]
async fn a_redacted_bundle_is_refused_not_reported_as_drift() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    seed_in_flight_named(&client, "gate_wf").await;

    let body = sample_ok(&client, "").await;
    assert_eq!(body["payload_policy"], json!("redacted"));
    assert_eq!(body["exports"].as_array().unwrap().len(), 1);
    let bundle = tempfile::tempdir().unwrap();
    write_bundle(bundle.path(), &body);

    let report = WorkflowReplayer::new()
        .register(vec![gate_wf_info()])
        .replay_bundle(bundle.path())
        .await;
    assert!(report.diverged.is_empty(), "{report}");
    assert_eq!(report.blocked.len(), 1, "{report}");
    assert_eq!(report.exit_code(), 2, "{report}");
    let reason = format!("{:?}", report.blocked[0].reason);
    assert!(
        reason.contains("redacted") && reason.contains("--payload-policy full"),
        "{reason}"
    );
}

// ── Guardrails ──────────────────────────────────────────────────────────────

/// Mirrors `sample_export_requires_admin`.
#[tokio::test(flavor = "multi_thread")]
async fn sample_export_requires_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_with(dir.path(), "test", plugin(&harvest_file(dir.path())));
    assert_eq!(sample(&client, "").await.status, 401);
}

/// Mirrors `per_workflow_is_clamped_and_reported`.
#[tokio::test(flavor = "multi_thread")]
async fn per_workflow_is_clamped_and_reported() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    seed(&client, dir.path(), "wf", "RUNNING", base_time()).await;

    let body = sample_ok(&client, "per_workflow=100000").await;
    assert_eq!(
        body["filters"]["per_workflow"],
        json!(autumn_harvest::replay_sample::MAX_PER_WORKFLOW_SAMPLE)
    );
    assert_eq!(
        sample(&client, "per_workflow=not_a_number").await.status,
        400
    );
}

/// Mirrors `idle_fleet_yields_an_empty_but_complete_manifest`.
#[tokio::test(flavor = "multi_thread")]
async fn idle_fleet_yields_an_empty_but_complete_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let body = sample_ok(&client, "").await;
    assert_eq!(body["exports"], json!([]));
    assert_eq!(body["status"], "complete");
    let manifest = manifest_of(&body);
    assert!(manifest.is_complete());
    assert!(!manifest.is_truncated());
    assert_eq!(manifest.sampled_total, 0);
    assert_eq!(manifest.in_flight_total, 0);
    assert_eq!(manifest.per_workflow, Vec::<SampleWorkflowCoverage>::new());
    assert_eq!(manifest.inspected_shards, vec![0]);
}

/// Mirrors `workflow_name_filter_narrows_the_sample`.
#[tokio::test(flavor = "multi_thread")]
async fn workflow_name_filter_narrows_the_sample() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let t0 = base_time();
    seed(&client, dir.path(), "alpha", "RUNNING", t0).await;
    seed(&client, dir.path(), "beta", "RUNNING", t0 + secs(1)).await;

    let body = sample_ok(&client, "workflow_name=alpha").await;
    assert_eq!(exported_workflow_names(&body), vec!["alpha".to_owned()]);
    assert_eq!(manifest_of(&body).per_workflow.len(), 1);
    assert_eq!(body["filters"]["workflow_name"], "alpha");
}

/// Mirrors `many_types_keep_their_population_census_under_the_discovery_bound`.
#[tokio::test(flavor = "multi_thread")]
async fn many_types_keep_their_population_census_under_the_discovery_bound() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let t0 = base_time();
    let (census, _) = names();
    for name in census {
        for exec_index in 0..3 {
            seed(&client, dir.path(), name, "RUNNING", t0 + secs(exec_index)).await;
        }
    }

    let body = sample_ok(&client, "per_workflow=2").await;
    let manifest = manifest_of(&body);
    assert_eq!(manifest.per_workflow.len(), CENSUS_TYPES, "{body}");
    let names = exported_workflow_names(&body);
    for name in census {
        let coverage = coverage_for(&manifest, name);
        assert_eq!(coverage.in_flight_total, 3, "{name}: {body}");
        assert_eq!(coverage.sampled, 2, "{name}: {body}");
        assert_eq!(names.iter().filter(|found| found == name).count(), 2);
    }
    assert_eq!(manifest.sampled_total, (CENSUS_TYPES * 2) as u64);
    assert_eq!(manifest.in_flight_total, (CENSUS_TYPES * 3) as u64);
}

/// Mirrors `the_manifest_records_the_exported_execution_identities`.
#[tokio::test(flavor = "multi_thread")]
async fn the_manifest_records_the_exported_execution_identities() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let t0 = base_time();
    for index in 0..3 {
        seed(&client, dir.path(), "wf", "RUNNING", t0 + secs(index)).await;
    }

    let body = sample_ok(&client, "per_workflow=2").await;
    let manifest = manifest_of(&body);
    let coverage = coverage_for(&manifest, "wf");
    assert_eq!(coverage.sampled, 2);
    let exported: std::collections::BTreeSet<String> = body["exports"]
        .as_array()
        .unwrap()
        .iter()
        .map(|document| document["execution_id"].as_str().unwrap().to_owned())
        .collect();
    let declared: std::collections::BTreeSet<String> = coverage
        .sampled_execution_ids
        .iter()
        .map(ToString::to_string)
        .collect();
    assert_eq!(declared, exported, "{body}");
}

/// A history over `max_bytes` is a failure that the manifest counts, and
/// the request still answers `200`.
#[tokio::test(flavor = "multi_thread")]
async fn a_history_over_max_bytes_is_an_export_failure() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = seed(&client, dir.path(), "wf", "RUNNING", base_time()).await;

    let body = sample_ok(&client, "max_bytes=1").await;
    assert_eq!(body["status"], "partial", "{body}");
    assert_eq!(body["exports"], json!([]));
    assert_eq!(body["failures"][0]["execution_id"], exec.as_str());
    assert_eq!(
        body["failures"][0]["reason"],
        "history export exceeds max_bytes"
    );
    let manifest = manifest_of(&body);
    assert_eq!(manifest.export_failures, 1);
    assert!(manifest.is_incomplete_export());
    assert_eq!(coverage_for(&manifest, "wf").sampled, 0);
    assert_eq!(coverage_for(&manifest, "wf").in_flight_total, 1);
}

/// Mirrors the `GET /admin/history/export-sample` row of
/// `malformed_query_percent_encoding_sweep_integration.rs`, and the `400` of
/// each bad key.
#[tokio::test(flavor = "multi_thread")]
async fn a_malformed_or_bad_query_is_a_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let malformed = sample(&client, "workflow_name=%FF").await;
    assert_eq!(malformed.status, 400, "{malformed:?}");
    assert_eq!(
        malformed.body["detail"],
        "malformed query string: invalid percent-encoded UTF-8"
    );
    let over_budget = autumn_harvest::replay_sample::MAX_SAMPLE_RESPONSE_BYTES + 1;
    for query in [
        "states=SLEEPING".to_owned(),
        "per_workflow=-1".to_owned(),
        "order=sideways".to_owned(),
        "shard_id=one".to_owned(),
        "max_bytes=0".to_owned(),
        format!("max_bytes={over_budget}"),
        "payload_policy=leaky".to_owned(),
    ] {
        let reply = sample(&client, &query).await;
        assert_eq!(reply.status, 400, "{query}: {reply:?}");
    }
}

/// Mirrors `thousand_execution_cross_shard_sample_exports_and_replays_within_budget`
/// on the one shard of this backend.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "perf: seeds 1000 executions; run explicitly"]
async fn thousand_execution_cross_shard_sample_exports_and_replays_within_budget() {
    const TOTAL: usize = 1_000;
    const BUDGET: Duration = if cfg!(debug_assertions) {
        Duration::from_secs(120)
    } else {
        Duration::from_secs(30)
    };
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let (_, perf) = names();
    for index in 0..TOTAL {
        seed_in_flight_named(&client, perf[index % PERF_TYPES]).await;
    }

    let started = Instant::now();
    let body = sample_ok(&client, "payload_policy=full&per_workflow=50").await;
    let bundle = tempfile::tempdir().unwrap();
    write_bundle(bundle.path(), &body);
    let manifest = manifest_of(&body);
    assert_eq!(manifest.sampled_total, TOTAL as u64, "{manifest:?}");

    let mut clean = WorkflowReplayer::new();
    for name in perf {
        clean = clean.register(vec![WorkflowInfo {
            name,
            ..gate_wf_info()
        }]);
    }
    let clean = clean.replay_bundle(bundle.path()).await;
    assert_eq!(clean.total, TOTAL, "{clean}");
    assert!(clean.is_clean(), "{clean}");
    let elapsed = started.elapsed();
    assert!(elapsed < BUDGET, "{elapsed:?} is over {BUDGET:?}");

    let mut drift = WorkflowReplayer::new();
    for name in perf {
        drift = drift.register_fn(*name, reordered_workflow);
    }
    let drifted = drift.replay_bundle(bundle.path()).await;
    assert_eq!(drifted.diverged.len(), TOTAL, "{drifted}");
    assert_eq!(drifted.exit_code(), 1);
}
