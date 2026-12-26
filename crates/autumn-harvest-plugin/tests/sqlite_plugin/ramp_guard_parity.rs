//! The build ramp guard on SQLite.
//!
//! The Postgres twins are in `ramp_guard_tests.rs`:
//! `ramp_aborts_automatically_when_target_build_fails_every_run` and
//! `healthy_ramp_is_not_aborted`. The guard reads each Harvest file, judges
//! the merged counts with the Postgres rule, clears the step and writes
//! the Postgres audit row.

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::builder::WorkerConfig;
use autumn_harvest::prelude::*;
use autumn_harvest::ramp_guard::RampGuardConfig;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// Waits for the `outcome` signal, then fails when it is `true`. Otherwise
/// it returns its input.
#[workflow]
async fn ramp_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let outcome = ctx
        .wait_for_signal("outcome")
        .await
        .map_err(|e| e.to_string())?;
    if outcome == Value::Bool(true) {
        Err("the target build fails".to_owned())
    } else {
        Ok(input)
    }
}

const ACTOR: &str = "ops@example.com";
const BASE: &str = "base-v1";
const TARGET: &str = "canary-v2";

/// Boot an app whose worker runs the target build and whose guard passes
/// each second.
fn app(dir: &Path) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![ramp_flow])
                .worker(WorkerConfig {
                    build_id: TARGET.to_owned(),
                    ..WorkerConfig::default()
                })
                .ramp_guard(
                    RampGuardConfig::new()
                        .with_interval(Duration::from_secs(1))
                        .with_min_samples(5),
                )
                .api("/harvest"),
        )
        .build()
}

async fn send(client: &TestClient, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let uri = format!("/harvest{path}");
    let request = match method {
        "GET" => client.get(&uri),
        "POST" => client.post(&uri),
        other => panic!("no method {other}"),
    };
    let request = request.header("x-harvest-actor", ACTOR);
    let request = match body {
        Some(body) => request.json(&body),
        None => request,
    };
    let response = request.send().await;
    (
        response.status.as_u16(),
        serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    )
}

/// Set the base build, let the target worker run the base runs, and ramp
/// half of the new starts to the target build.
async fn ramp_half(client: &TestClient) {
    let policy = json!({ "queue_name": "default", "build_id": BASE });
    let (status, body) = send(
        client,
        "POST",
        "/admin/build-routing/policies",
        Some(policy),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let compat = json!({ "build_id": TARGET, "compatible_with": BASE });
    let (status, body) = send(client, "POST", "/admin/build-routing/compat", Some(compat)).await;
    assert_eq!(status, 201, "{body}");
    let ramp = json!({ "queue_name": "default", "target_build_id": TARGET, "ramp_percent": 50 });
    let (status, body) = send(client, "POST", "/admin/build-routing/ramp", Some(ramp)).await;
    assert_eq!(status, 200, "{body}");
}

/// Start 30 runs, and settle each one: a run of the target build fails when
/// `target_fails`, and each other run completes.
async fn settle_runs(client: &TestClient, target_fails: bool) {
    let mut builds = [0_u32; 2];
    for _ in 0..30 {
        let (status, body) = send(
            client,
            "POST",
            "/workflows/ramp_flow/start",
            Some(json!({ "input": null })),
        )
        .await;
        assert_eq!(status, 201, "{body}");
        let exec = body["execution_id"].as_str().expect("an id").to_owned();
        let (status, described) = send(client, "GET", &format!("/workflows/{exec}"), None).await;
        assert_eq!(status, 200, "{described}");
        let on_target = described["execution"]["assigned_build_id"] == TARGET;
        builds[usize::from(on_target)] += 1;
        let path = format!("/workflows/{exec}/signal/outcome");
        let (status, body) = send(
            client,
            "POST",
            &path,
            Some(json!(on_target && target_fails)),
        )
        .await;
        assert!((200..300).contains(&status), "{status} {body}");
    }
    assert!(
        builds.iter().all(|count| *count >= 5),
        "each build needs enough runs for a verdict: {builds:?}"
    );
}

/// The policy of the `default` queue.
async fn policy(client: &TestClient) -> Value {
    let (status, body) = send(client, "GET", "/admin/build-routing", None).await;
    assert_eq!(status, 200, "{body}");
    body["policies"]
        .as_array()
        .and_then(|rows| rows.iter().find(|row| row["queue_name"] == "default"))
        .cloned()
        .expect("a policy of the default queue")
}

/// The audit rows of the guard.
async fn abort_rows(client: &TestClient) -> Vec<Value> {
    let path = format!(
        "/admin/audit?operation={}",
        autumn_harvest::audit::OP_BUILD_RAMP_AUTO_ABORT
    );
    let (status, body) = send(client, "GET", &path, None).await;
    assert_eq!(status, 200, "{body}");
    body.as_array().cloned().unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_guard_aborts_a_failing_target_and_audits_it() {
    let dir = tempfile::tempdir().expect("temp dir");
    let client = app(dir.path());
    ramp_half(&client).await;
    settle_runs(&client, true).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let row = policy(&client).await;
        if row["target_build_id"].is_null() {
            assert_eq!(row["build_id"], BASE, "{row}");
            assert!(row["ramp_percent"].is_null(), "{row}");
            break;
        }
        assert!(Instant::now() < deadline, "the guard did not abort: {row}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // The guard clears the step before it writes the audit row, so the row
    // can land after the clear is visible.
    let rows = loop {
        let rows = abort_rows(&client).await;
        if !rows.is_empty() || Instant::now() >= deadline {
            break rows;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(rows.len(), 1, "{rows:?}");
    let row = &rows[0];
    assert_eq!(row["actor"], "system", "{row}");
    assert_eq!(row["target_id"], "default", "{row}");
    assert_eq!(row["route_or_command"], "background.ramp_guard", "{row}");
    assert_eq!(row["status"], "succeeded", "{row}");
    let summary = row["error_summary"].as_str().expect("a summary");
    assert!(
        summary.starts_with(
            "reason=failure_rate target_build=canary-v2 base_build=base-v1 ramp_percent=50 "
        ),
        "{summary}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_guard_keeps_a_healthy_ramp() {
    let dir = tempfile::tempdir().expect("temp dir");
    let client = app(dir.path());
    ramp_half(&client).await;
    settle_runs(&client, false).await;
    // Several passes run, and none of them aborts.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let row = policy(&client).await;
    assert_eq!(row["target_build_id"], TARGET, "{row}");
    assert_eq!(row["ramp_percent"], 50, "{row}");
    assert_eq!(abort_rows(&client).await, [] as [Value; 0]);
}
