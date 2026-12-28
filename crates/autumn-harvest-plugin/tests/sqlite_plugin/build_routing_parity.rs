//! The build routing routes and the build claim rule on SQLite.
//!
//! The route cases are twins of `build_ramp_integration.rs` and of the
//! compat and retire rules of `api/build_routing.rs`. Each Harvest file
//! keeps its own policies and compat pairs, as each Postgres shard does.
//!
//! The claim cases follow the Postgres claim rule. A run pinned to a build
//! runs only on a worker of that build, or of a build that an operator
//! declared compatible. A worker with no build id runs no pinned run.

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::builder::WorkerConfig;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// Doubles its input.
#[activity]
async fn build_step(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n * 2)
}

/// Runs `build_step` once, then completes.
#[workflow]
async fn build_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&build_step_info(), n)
        .await
        .map_err(|error| error.to_string())
}

/// The actor of each call.
const ACTOR: &str = "ops@example.com";

/// Boot an app on `dir` whose worker runs the build `build_id`.
fn app_of_build(dir: &Path, build_id: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![build_flow])
                .activities(activities![build_step])
                .worker(WorkerConfig {
                    build_id: build_id.to_owned(),
                    ..WorkerConfig::default()
                })
                .api("/harvest"),
        )
        .build()
}

/// Boot an app on `dir` with the build `base-v1`.
fn app(dir: &Path) -> TestClient {
    app_of_build(dir, "base-v1")
}

async fn send(client: &TestClient, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
    let uri = format!("/harvest{path}");
    let request = match method {
        "GET" => client.get(&uri),
        "POST" => client.post(&uri),
        "DELETE" => client.delete(&uri),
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

async fn get(client: &TestClient, path: &str) -> (u16, Value) {
    send(client, "GET", path, None).await
}

async fn post(client: &TestClient, path: &str, body: Value) -> (u16, Value) {
    send(client, "POST", path, Some(body)).await
}

async fn delete(client: &TestClient, path: &str) -> (u16, Value) {
    send(client, "DELETE", path, None).await
}

/// Set the base build `build_id` of `queue` through the route.
async fn set_policy(client: &TestClient, queue: &str, build_id: &str) -> Value {
    let (status, body) = post(
        client,
        "/admin/build-routing/policies",
        json!({ "queue_name": queue, "build_id": build_id }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    body
}

/// The policy of `queue` in the routing read.
async fn policy_of(client: &TestClient, queue: &str) -> Value {
    let (status, body) = get(client, "/admin/build-routing").await;
    super::wire_contract::build_routing_shape(&body);
    assert_eq!(status, 200, "{body}");
    body["policies"]
        .as_array()
        .expect("policies array")
        .iter()
        .find(|policy| policy["queue_name"] == queue)
        .cloned()
        .unwrap_or_else(|| panic!("no policy for {queue}: {body}"))
}

/// The audit rows of `operation`, newest first.
async fn audit_rows(client: &TestClient, operation: &str) -> Vec<Value> {
    let (status, rows) = get(client, &format!("/admin/audit?operation={operation}")).await;
    assert_eq!(status, 200, "{rows}");
    rows.as_array().cloned().expect("audit rows")
}

// ── Policies and ramps ───────────────────────────────────────────────────────

/// Twin of `build_ramp_integration::set_ramp_then_get_shows_base_target_and_percent`.
#[tokio::test(flavor = "multi_thread")]
async fn set_ramp_then_get_shows_base_target_and_percent() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    set_policy(&client, "default", "base-v1").await;

    let (status, body) = post(
        &client,
        "/admin/build-routing/ramp",
        json!({ "queue_name": "default", "target_build_id": "canary-v2", "ramp_percent": 25 }),
    )
    .await;
    assert_eq!(status, 200, "body: {body}");
    assert_eq!(body["target_build_id"], "canary-v2");
    assert_eq!(body["ramp_percent"], 25);

    let policy = policy_of(&client, "default").await;
    assert_eq!(policy["build_id"], "base-v1");
    assert_eq!(policy["target_build_id"], "canary-v2");
    assert_eq!(policy["ramp_percent"], 25);
    let (_, body) = get(&client, "/admin/build-routing").await;
    assert_eq!(body["diverged_queues"], json!([]), "{body}");
    assert_eq!(body["shard_errors"], json!([]), "{body}");
}

/// Twin of `build_ramp_integration::set_ramp_without_base_policy_returns_conflict`.
#[tokio::test(flavor = "multi_thread")]
async fn set_ramp_without_base_policy_returns_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let (status, body) = post(
        &client,
        "/admin/build-routing/ramp",
        json!({ "queue_name": "no-base-policy", "target_build_id": "canary-v2", "ramp_percent": 25 }),
    )
    .await;
    assert_eq!(status, 409, "{body}");
}

/// Twin of `build_ramp_integration::set_ramp_rejects_percent_out_of_range`.
#[tokio::test(flavor = "multi_thread")]
async fn set_ramp_rejects_percent_out_of_range() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    set_policy(&client, "default", "base-v1").await;

    let (status, body) = post(
        &client,
        "/admin/build-routing/ramp",
        json!({ "queue_name": "default", "target_build_id": "canary-v2", "ramp_percent": 101 }),
    )
    .await;
    assert_eq!(status, 400, "{body}");
}

/// Twin of `build_ramp_integration::clear_ramp_removes_target_and_percent`.
#[tokio::test(flavor = "multi_thread")]
async fn clear_ramp_removes_target_and_percent() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    set_policy(&client, "default", "base-v1").await;
    let (status, body) = post(
        &client,
        "/admin/build-routing/ramp",
        json!({ "queue_name": "default", "target_build_id": "canary-v2", "ramp_percent": 50 }),
    )
    .await;
    assert_eq!(status, 200, "{body}");

    let (status, body) = delete(&client, "/admin/build-routing/ramp/default").await;
    assert_eq!(status, 200, "body: {body}");
    assert_eq!(body["ramp_percent"], Value::Null);

    let policy = policy_of(&client, "default").await;
    assert_eq!(policy["ramp_percent"], Value::Null);
    assert_eq!(policy["target_build_id"], Value::Null);
}

/// Twin of `build_ramp_integration::clear_ramp_on_unknown_queue_returns_not_found`.
#[tokio::test(flavor = "multi_thread")]
async fn clear_ramp_on_unknown_queue_returns_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let (status, body) = delete(&client, "/admin/build-routing/ramp/no-such-queue").await;
    assert_eq!(status, 404, "{body}");
}

/// Twin of `build_ramp_integration::set_ramp_records_audit_row`. The policy
/// write records its own row too.
#[tokio::test(flavor = "multi_thread")]
async fn set_ramp_records_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    set_policy(&client, "default", "base-v1").await;
    post(
        &client,
        "/admin/build-routing/ramp",
        json!({ "queue_name": "default", "target_build_id": "canary-v2", "ramp_percent": 25 }),
    )
    .await;
    delete(&client, "/admin/build-routing/ramp/default").await;

    for (operation, route) in [
        (
            "build_routing.policy.set",
            "POST /admin/build-routing/policies",
        ),
        ("build_routing.ramp.set", "POST /admin/build-routing/ramp"),
        (
            "build_routing.ramp.clear",
            "DELETE /admin/build-routing/ramp/{queue_name}",
        ),
    ] {
        let rows = audit_rows(&client, operation).await;
        assert_eq!(rows.len(), 1, "{operation}: {rows:?}");
        let row = &rows[0];
        assert_eq!(row["actor"], ACTOR, "{row}");
        assert_eq!(row["target_type"], "build_routing", "{row}");
        assert_eq!(row["target_id"], "default", "{row}");
        assert_eq!(row["route_or_command"], route, "{row}");
        assert_eq!(row["status"], "succeeded", "{row}");
    }
}

/// An empty queue or build is the Postgres `400`.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_queue_or_build_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    for (path, body) in [
        (
            "/admin/build-routing/policies",
            json!({ "queue_name": " ", "build_id": "b1" }),
        ),
        (
            "/admin/build-routing/policies",
            json!({ "queue_name": "default", "build_id": "" }),
        ),
        (
            "/admin/build-routing/ramp",
            json!({ "queue_name": "default", "target_build_id": " ", "ramp_percent": 5 }),
        ),
        (
            "/admin/build-routing/compat",
            json!({ "build_id": "b2", "compatible_with": "" }),
        ),
        ("/admin/build-routing/retire", json!({ "build_id": " " })),
    ] {
        let (status, answer) = post(&client, path, body.clone()).await;
        assert_eq!(status, 400, "{path} {body}: {answer}");
    }
}

/// A later keyed policy write supersedes an earlier one that kept the same
/// ramp. A late retry of the earlier write gets `409` and leaves the newer
/// ramp. Twin of
/// `build_ramp_integration::a_stale_keyed_policy_retry_is_refused_and_keeps_the_newer_ramp`.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_keyed_policy_retry_is_refused_and_keeps_the_newer_ramp() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    set_policy(&client, "default", "base-v1").await;
    let (status, body) = post(
        &client,
        "/admin/build-routing/ramp",
        json!({ "queue_name": "default", "target_build_id": "canary-v2", "ramp_percent": 25 }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let keyed = |deployment: &'static str, key: &'static str| {
        let client = &client;
        async move {
            let response = client
                .post("/harvest/admin/build-routing/policies")
                .header("x-harvest-actor", ACTOR)
                .header("idempotency-key", key)
                .json(&json!({
                    "queue_name": "default",
                    "build_id": "base-v1",
                    "deployment_name": deployment,
                }))
                .send()
                .await;
            response.status.as_u16()
        }
    };
    assert_eq!(keyed("one", "policy-a").await, 200);
    assert_eq!(keyed("two", "policy-b").await, 200);

    assert_eq!(keyed("one", "policy-a").await, 409);
    let policy = policy_of(&client, "default").await;
    assert_eq!(policy["deployment_name"], "two", "{policy}");
    assert_eq!(
        policy["target_build_id"], "canary-v2",
        "the newer ramp stays"
    );
}

// ── Compat pairs and the retire check ────────────────────────────────────────

/// A declaration lists, a second declaration keeps its first time, and a
/// revoke removes it. Each write records one audit row.
#[tokio::test(flavor = "multi_thread")]
async fn a_compat_pair_declares_lists_and_revokes() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let pair = json!({ "build_id": "v2", "compatible_with": "v1" });
    let (status, first) = post(&client, "/admin/build-routing/compat", pair.clone()).await;
    assert_eq!(status, 201, "{first}");
    assert_eq!(first["build_id"], "v2", "{first}");
    assert_eq!(first["compatible_with"], "v1", "{first}");
    let (status, again) = post(&client, "/admin/build-routing/compat", pair).await;
    assert_eq!(status, 201, "{again}");
    assert_eq!(again["id"], first["id"], "{again}");
    assert_eq!(again["declared_at"], first["declared_at"], "{again}");

    let (status, listed) = get(&client, "/admin/build-routing/compat").await;
    assert_eq!(status, 200, "{listed}");
    super::wire_contract::build_compat_shape(&listed);
    assert_eq!(listed["entries"], json!([first]), "{listed}");
    assert_eq!(listed["diverged_pairs"], json!([]), "{listed}");
    assert_eq!(listed["shard_errors"], json!([]), "{listed}");

    let (status, revoked) = delete(&client, "/admin/build-routing/compat/v2/v1").await;
    assert_eq!(status, 200, "{revoked}");
    assert_eq!(revoked, json!({ "revoked": true }));
    let (status, revoked) = delete(&client, "/admin/build-routing/compat/v2/v1").await;
    assert_eq!(status, 200, "{revoked}");
    assert_eq!(revoked, json!({ "revoked": false }));
    let (_, listed) = get(&client, "/admin/build-routing/compat").await;
    assert_eq!(listed["entries"], json!([]), "{listed}");

    let declares = audit_rows(&client, "build_routing.compat.declare").await;
    assert_eq!(declares.len(), 2, "{declares:?}");
    assert_eq!(declares[0]["target_id"], "v2→v1", "{declares:?}");
    let revoke_rows = audit_rows(&client, "build_routing.compat.revoke").await;
    assert_eq!(revoke_rows.len(), 2, "{revoke_rows:?}");
    assert_eq!(
        revoke_rows[0]["route_or_command"],
        "DELETE /admin/build-routing/compat/{build_id}/{compat_with}",
        "{revoke_rows:?}"
    );
}

/// A build with no open run is safe to retire. A build with an open run is
/// a `409`, and the routing read counts the run.
#[tokio::test(flavor = "multi_thread")]
async fn the_retire_check_counts_the_open_runs_of_a_build() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let (status, body) = post(
        &client,
        "/admin/build-routing/retire",
        json!({ "build_id": "never-used" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body,
        json!({ "build_id": "never-used", "safe_to_retire": true, "open_executions": 0, "pending_tasks": 0 })
    );

    // No worker runs `pinned-v9`, so the run stays open.
    set_policy(&client, "default", "pinned-v9").await;
    let exec = start(&client, "retire-1").await;
    let (status, body) = post(
        &client,
        "/admin/build-routing/retire",
        json!({ "build_id": "pinned-v9" }),
    )
    .await;
    assert_eq!(status, 409, "{body}");
    assert_eq!(body["safe_to_retire"], false, "{body}");
    assert_eq!(body["open_executions"], 1, "{body}");

    let (status, body) = get(&client, "/admin/build-routing").await;
    assert_eq!(status, 200, "{body}");
    let reach = body["reachability"]
        .as_array()
        .expect("reachability")
        .iter()
        .find(|row| row["build_id"] == "pinned-v9")
        .cloned()
        .unwrap_or_else(|| panic!("no pinned-v9 row: {body}"));
    assert_eq!(reach["open_executions"], 1, "{body}");
    assert_eq!(reach["safe_to_retire"], false, "{body}");
    // The worker of this app runs `base-v1`.
    let own = body["reachability"]
        .as_array()
        .expect("reachability")
        .iter()
        .find(|row| row["build_id"] == "base-v1")
        .cloned()
        .unwrap_or_else(|| panic!("no base-v1 row: {body}"));
    assert_eq!(own["active_workers"], 1, "{body}");
    assert_eq!(own["safe_to_retire"], true, "{body}");
    let (status, described) = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(status, 200, "{described}");
    assert_eq!(
        described["execution"]["assigned_build_id"], "pinned-v9",
        "{described}"
    );
}

// ── The claim rule ───────────────────────────────────────────────────────────

/// Start `build_flow` with the input 2 and return the execution id.
async fn start(client: &TestClient, workflow_id: &str) -> String {
    let (status, body) = post(
        client,
        "/workflows/build_flow/start",
        json!({ "workflow_id": workflow_id, "input": 2 }),
    )
    .await;
    assert_eq!(status, 201, "{body}");
    body["execution_id"].as_str().expect("an id").to_owned()
}

/// The state of `exec`.
async fn state_of(client: &TestClient, exec: &str) -> String {
    let (status, body) = get(client, &format!("/workflows/{exec}")).await;
    assert_eq!(status, 200, "{body}");
    body["execution"]["state"]
        .as_str()
        .expect("a state")
        .to_owned()
}

/// Wait up to 15 s for `exec` to complete.
async fn completes(client: &TestClient, exec: &str) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let state = state_of(client, exec).await;
        if state == "COMPLETED" {
            return;
        }
        assert!(Instant::now() < deadline, "{exec} is still {state}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The history of `exec`.
async fn history_of(client: &TestClient, exec: &str) -> Vec<WorkflowEvent> {
    client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle")
        .history(exec.parse().expect("an execution id"))
        .await
        .expect("history")
}

/// The history of `exec` replays on the core.
async fn assert_replays(client: &TestClient, exec: &str) {
    let report = WorkflowReplayer::new()
        .register(vec![build_flow_info()])
        .replay_from_events(history_of(client, exec).await)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// Whether the history of `exec` holds a scheduled activity.
async fn decided(client: &TestClient, exec: &str) -> bool {
    history_of(client, exec)
        .await
        .iter()
        .any(|event| matches!(event, WorkflowEvent::ActivityScheduled { .. }))
}

/// A run pinned to `v2` waits on a `v1` worker. A declaration that `v1`
/// absorbs `v2` lets it run, and its history replays. Twin of the build
/// filter of the Postgres claim and of the eligibility rule of
/// `eligibility_tests::test_worker_capabilities_routing_and_triage`.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_runs_only_on_a_compatible_build() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_of_build(dir.path(), "v1");
    set_policy(&client, "default", "v2").await;
    let exec = start(&client, "pinned-1").await;

    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(state_of(&client, &exec).await, "RUNNING");
    assert!(
        !decided(&client, &exec).await,
        "a v1 worker decided a v2 run"
    );

    let (status, body) = post(
        &client,
        "/admin/build-routing/compat",
        json!({ "build_id": "v1", "compatible_with": "v2" }),
    )
    .await;
    assert_eq!(status, 201, "{body}");
    completes(&client, &exec).await;
    assert_replays(&client, &exec).await;
}

/// A run with no policy on its queue runs on any build, as a Postgres task
/// with no `required_build_id` does. A run of a pinned build runs on that
/// build.
#[tokio::test(flavor = "multi_thread")]
async fn an_unpinned_run_and_a_run_of_the_own_build_both_run() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_of_build(dir.path(), "v1");
    let free = start(&client, "free-1").await;
    completes(&client, &free).await;
    let (_, described) = get(&client, &format!("/workflows/{free}")).await;
    assert_eq!(
        described["execution"]["assigned_build_id"],
        Value::Null,
        "{described}"
    );

    set_policy(&client, "default", "v1").await;
    let own = start(&client, "own-1").await;
    completes(&client, &own).await;
    assert_replays(&client, &own).await;
}

/// A worker with no build id runs no pinned run, as on Postgres. The pin
/// fails closed.
#[tokio::test(flavor = "multi_thread")]
async fn a_worker_with_no_build_id_runs_no_pinned_run() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_of_build(dir.path(), "");
    set_policy(&client, "default", "v1").await;
    let exec = start(&client, "unbuilt-1").await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(state_of(&client, &exec).await, "RUNNING");
    assert!(!decided(&client, &exec).await, "an unbuilt worker decided");
}

/// A full ramp sends each new start to the target build. A cleared ramp
/// sends each one to the base again.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_ramp_assigns_the_target_build() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_of_build(dir.path(), "v2");
    set_policy(&client, "default", "v1").await;
    let (status, body) = post(
        &client,
        "/admin/build-routing/ramp",
        json!({ "queue_name": "default", "target_build_id": "v2", "ramp_percent": 100 }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let ramped = start(&client, "ramped-1").await;
    completes(&client, &ramped).await;
    let (_, described) = get(&client, &format!("/workflows/{ramped}")).await;
    assert_eq!(
        described["execution"]["assigned_build_id"], "v2",
        "{described}"
    );

    let (status, body) = delete(&client, "/admin/build-routing/ramp/default").await;
    assert_eq!(status, 200, "{body}");
    let based = start(&client, "based-1").await;
    let (_, described) = get(&client, &format!("/workflows/{based}")).await;
    assert_eq!(
        described["execution"]["assigned_build_id"], "v1",
        "{described}"
    );
}
