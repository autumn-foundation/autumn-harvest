//! The pause routes on the SQLite plugin, with the Postgres wire shape.
//!
//! Each test runs the shared checks of `support/wire_contract.rs`. The
//! Postgres integration tests run the same checks on their answers. A file
//! is one shard, so each hold answer names shard `0` and is complete.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]
// `paused` and `pauses` name an answer and its audit rows.
#![allow(clippy::similar_names)]

use std::time::{Duration, Instant};

use autumn_harvest::audit::{
    OP_ACTIVITY_PAUSE, OP_ACTIVITY_RESUME, OP_QUEUE_PAUSE, OP_QUEUE_RESUME, OP_WORKFLOW_PAUSE,
    OP_WORKFLOW_RESUME,
};
use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient, TestResponse};
use serde_json::{Value, json};

use super::wire_contract::{self as contract, Reply};

/// The actor of each request. The audit rows name it.
const ACTOR: &str = "alice@ops";

/// Waits for `go`, then completes with the payload.
#[workflow]
async fn held(ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    let go = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!({ "go": go }))
}

/// Fails with no retry.
#[workflow]
async fn falls(_ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    Err("it fell".to_string())
}

/// Fails. Its one retry waits an hour before it runs.
#[workflow(retry = RetryPolicy {
    max_attempts: 2,
    initial_interval: Duration::from_secs(3600),
    backoff_coefficient: 1.0,
    max_interval: Duration::from_secs(3600),
    non_retryable_errors: Vec::new(),
    jitter: JitterPolicy::None,
})]
async fn retried(_ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    Err("retried".to_string())
}

/// Echoes its input.
#[activity]
async fn charge(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Counts inside the cycle. It takes no task.
#[activity(local = true)]
async fn tally(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs `charge` on the `payments` queue.
#[workflow]
async fn pays(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.execute_activity_raw("charge", json!(n), "payments")
        .await
        .map_err(|e| e.to_string())
}

fn app(dir: &std::path::Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![held, falls, retried, pays])
                .activities(activities![charge, tally])
                .api("/harvest"),
        )
        .build()
}

fn reply(response: &TestResponse) -> Reply {
    let header = |name: &str| response.header(name).map(str::to_owned);
    Reply {
        status: response.status.as_u16(),
        retry_after: header("retry-after"),
        execution_id: header(contract::EXECUTION_ID_HEADER),
        body: if response.body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&response.body).unwrap_or(Value::Null)
        },
    }
}

async fn get(client: &TestClient, path: &str) -> Reply {
    reply(
        &client
            .get(&format!("/harvest{path}"))
            .header("x-harvest-actor", ACTOR)
            .send()
            .await,
    )
}

async fn post(client: &TestClient, path: &str, body: &Value) -> Reply {
    reply(
        &client
            .post(&format!("/harvest{path}"))
            .header("x-harvest-actor", ACTOR)
            .json(body)
            .send()
            .await,
    )
}

async fn post_empty(client: &TestClient, path: &str) -> Reply {
    reply(
        &client
            .post(&format!("/harvest{path}"))
            .header("x-harvest-actor", ACTOR)
            .send()
            .await,
    )
}

/// Start `workflow` with `workflow_id`, and return the execution id.
async fn start(client: &TestClient, workflow: &str, workflow_id: &str, input: Value) -> String {
    let started = post(
        client,
        &format!("/workflows/{workflow}/start"),
        &json!({ "workflow_id": workflow_id, "input": input }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    started.body["execution_id"].as_str().unwrap().to_owned()
}

/// Poll `path` until `done` accepts the reply, or fail after 10 s.
async fn wait_for(client: &TestClient, path: &str, done: impl Fn(&Reply) -> bool) -> Reply {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let answer = get(client, path).await;
        if done(&answer) {
            return answer;
        }
        assert!(Instant::now() < deadline, "timed out on {path}: {answer:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_state(client: &TestClient, exec: &str, state: &str) {
    wait_for(client, &format!("/workflows/{exec}"), |answer| {
        answer.body["execution"]["state"] == state
    })
    .await;
}

/// Wait until the history of `exec` holds an event of `event_type`.
async fn wait_event(client: &TestClient, exec: &str, event_type: &str) {
    let path = format!("/workflows/{exec}/history?event_type={event_type}");
    wait_for(client, &path, |answer| {
        answer.body["events"]
            .as_array()
            .is_some_and(|events| !events.is_empty())
    })
    .await;
}

/// The event types of the history of `exec`, in order.
async fn event_types(client: &TestClient, exec: &str) -> Vec<String> {
    let page = get(client, &format!("/workflows/{exec}/history?limit=1000")).await;
    page.body["events"]
        .as_array()
        .expect("events")
        .iter()
        .filter_map(|event| event["type"].as_str().map(str::to_owned))
        .collect()
}

/// The audit rows of `operation`, oldest first.
async fn audit_rows(client: &TestClient, operation: &str) -> Vec<Value> {
    let rows = get(client, &format!("/admin/audit?operation={operation}")).await;
    assert_eq!(rows.status, 200, "{rows:?}");
    let mut rows = rows.body.as_array().cloned().expect("audit rows");
    rows.reverse();
    rows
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

/// The `paused_at` of a pause answer in epoch microseconds.
fn micros(body: &Value) -> i64 {
    body["paused_at"]
        .as_str()
        .and_then(|at| at.parse::<jiff::Timestamp>().ok())
        .map(jiff::Timestamp::as_microsecond)
        .expect("an RFC 3339 paused_at")
}

// ── POST /workflows/{id}/pause and /resume ───────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn a_run_pauses_and_resumes_with_the_postgres_body() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "held", "p-1", json!(null)).await;
    wait_event(&client, &exec, "WorkflowStarted").await;

    let paused = post(
        &client,
        &format!("/workflows/{exec}/pause"),
        &json!({ "reason": "deploy freeze" }),
    )
    .await;
    assert_eq!(paused.status, 200, "{paused:?}");
    contract::pause_workflow_shape(&paused.body);
    assert_eq!(paused.body["execution_id"], exec);
    assert_eq!(paused.body["reason"], "deploy freeze");
    assert_eq!(paused.body["actor"], ACTOR);
    assert_eq!(paused.body["newly_paused"], true);

    // A repeat keeps the first provenance. A pause without a body is valid.
    let again = post_empty(&client, &format!("/workflows/{exec}/pause")).await;
    assert_eq!(again.status, 200, "{again:?}");
    contract::pause_workflow_shape(&again.body);
    assert_eq!(again.body["newly_paused"], false);
    assert_eq!(again.body["reason"], "deploy freeze");
    // The first answer carries the clock time. A repeat reads the stored
    // time, which keeps microseconds. Postgres answers the same way.
    assert_eq!(micros(&again.body), micros(&paused.body));
    wait_state(&client, &exec, "PAUSED").await;

    // A signal in the pause waits for the resume.
    let signal = post(&client, &format!("/workflows/{exec}/signal/go"), &json!(7)).await;
    assert_eq!(signal.status, 202, "{signal:?}");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let state = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(state.body["execution"]["state"], "PAUSED", "{state:?}");

    let resumed = post_empty(&client, &format!("/workflows/{exec}/resume")).await;
    assert_eq!(resumed.status, 200, "{resumed:?}");
    contract::resume_workflow_shape(&resumed.body);
    assert_eq!(resumed.body["execution_id"], exec);
    assert_eq!(resumed.body["state"], "RUNNING");
    assert_eq!(resumed.body["actor"], ACTOR);
    assert_eq!(resumed.body["newly_resumed"], true);
    wait_state(&client, &exec, "COMPLETED").await;

    let types = event_types(&client, &exec).await;
    let at = |name: &str| types.iter().position(|t| t == name).expect(name);
    assert!(at("WorkflowExecutionPaused") < at("WorkflowExecutionResumed"));
    assert!(at("WorkflowExecutionResumed") < at("SignalReceived"));
    assert_replays(&client, &exec, held_info()).await;

    // A resume of a running or ended run is a no-op, as on Postgres.
    let noop = post_empty(&client, &format!("/workflows/{exec}/resume")).await;
    assert_eq!(noop.status, 200, "{noop:?}");
    contract::resume_workflow_shape(&noop.body);
    assert_eq!(noop.body["newly_resumed"], false);
    assert_eq!(noop.body["state"], "COMPLETED");
    assert_eq!(noop.body["pause_duration_secs"], 0.0);

    let pauses = audit_rows(&client, OP_WORKFLOW_PAUSE).await;
    assert_eq!(pauses.len(), 2, "{pauses:?}");
    assert_eq!(pauses[0]["actor"], ACTOR);
    assert_eq!(pauses[0]["target_type"], "workflow");
    assert_eq!(pauses[0]["target_id"], exec);
    assert_eq!(pauses[0]["status"], "succeeded");
    assert_eq!(pauses[0]["route_or_command"], "POST /workflows/{id}/pause");
    let resumes = audit_rows(&client, OP_WORKFLOW_RESUME).await;
    assert_eq!(resumes.len(), 2, "{resumes:?}");
    assert_eq!(
        resumes[0]["route_or_command"],
        "POST /workflows/{id}/resume"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pause_answers_the_postgres_errors() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let unknown = ExecutionId::new();

    let missing = post_empty(&client, &format!("/workflows/{unknown}/pause")).await;
    assert_eq!(missing.status, 404, "{missing:?}");
    let missing = post_empty(&client, &format!("/workflows/{unknown}/resume")).await;
    assert_eq!(missing.status, 404, "{missing:?}");
    let bad = post_empty(&client, "/workflows/not-a-uuid/pause").await;
    assert_eq!(bad.status, 400, "{bad:?}");
    let bad = post_empty(&client, "/workflows/not-a-uuid/resume").await;
    assert_eq!(bad.status, 400, "{bad:?}");

    let exec = start(&client, "held", "p-err", json!(null)).await;
    let long = post(
        &client,
        &format!("/workflows/{exec}/pause"),
        &json!({ "reason": "x".repeat(501) }),
    )
    .await;
    assert_eq!(long.status, 400, "{long:?}");
    assert!(long.body.to_string().contains("500"), "{long:?}");
    let at_cap = post(
        &client,
        &format!("/workflows/{exec}/pause"),
        &json!({ "reason": "x".repeat(500) }),
    )
    .await;
    assert_eq!(at_cap.status, 200, "{at_cap:?}");

    let ended = start(&client, "falls", "p-ended", json!(null)).await;
    wait_state(&client, &ended, "FAILED").await;
    let conflict = post_empty(&client, &format!("/workflows/{ended}/pause")).await;
    assert_eq!(conflict.status, 409, "{conflict:?}");

    // A failed call writes a failed audit row, as on Postgres.
    let rows = audit_rows(&client, OP_WORKFLOW_PAUSE).await;
    let failed = rows.iter().filter(|r| r["status"] == "failed").count();
    assert_eq!(failed, 2, "{rows:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pause_of_a_failed_run_acts_on_its_live_retry() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let first = start(&client, "retried", "r-1", json!(null)).await;
    wait_state(&client, &first, "FAILED").await;
    let path = format!("/workflows/{first}/history?event_type=WorkflowRetryScheduled");
    let page = wait_for(&client, &path, |answer| {
        answer.body["events"]
            .as_array()
            .is_some_and(|e| e.len() == 1)
    })
    .await;
    let retry = page.body["events"][0]["data"]["retry_exec_id"]
        .as_str()
        .unwrap()
        .to_owned();

    let paused = post_empty(&client, &format!("/workflows/{first}/pause")).await;
    assert_eq!(paused.status, 200, "{paused:?}");
    assert_eq!(paused.body["execution_id"], retry);
    let resumed = post_empty(&client, &format!("/workflows/{first}/resume")).await;
    assert_eq!(resumed.status, 200, "{resumed:?}");
    assert_eq!(resumed.body["execution_id"], retry);
    assert_eq!(resumed.body["newly_resumed"], true);
}

// ── POST /workflows/by-id/{workflow_name}/{workflow_id}/pause and /resume ────

#[tokio::test(flavor = "multi_thread")]
async fn the_by_id_routes_name_the_resolved_run() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "held", "b-1", json!(null)).await;

    let paused = post(&client, "/workflows/by-id/held/b-1/pause", &json!({})).await;
    assert_eq!(paused.status, 200, "{paused:?}");
    assert_eq!(paused.execution_id.as_deref(), Some(exec.as_str()));
    assert_eq!(paused.body["execution_id"], exec);
    contract::pause_workflow_shape(&paused.body);

    let resumed = post(&client, "/workflows/by-id/held/b-1/resume", &json!({})).await;
    assert_eq!(resumed.status, 200, "{resumed:?}");
    assert_eq!(resumed.execution_id.as_deref(), Some(exec.as_str()));
    assert_eq!(resumed.body["execution_id"], exec);
    contract::resume_workflow_shape(&resumed.body);
    assert_eq!(resumed.body["newly_resumed"], true);

    for verb in ["pause", "resume"] {
        let unknown = post_empty(&client, &format!("/workflows/by-id/held/nope/{verb}")).await;
        assert_eq!(unknown.status, 404, "{verb}: {unknown:?}");
    }
    let rows = audit_rows(&client, OP_WORKFLOW_PAUSE).await;
    let refused = rows
        .iter()
        .find(|row| row["target_id"] == "held/nope")
        .expect("a failed resolution is audited");
    assert_eq!(refused["status"], "failed");
    assert_eq!(
        refused["route_or_command"],
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/pause"
    );
}

// ── POST /admin/queues/{queue_name}/pause and /resume ────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn a_queue_pause_holds_its_activity_until_the_resume() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let paused = post(
        &client,
        "/admin/queues/payments/pause",
        &json!({ "reason": "  card processor outage  " }),
    )
    .await;
    assert_eq!(paused.status, 200, "{paused:?}");
    contract::queue_pause_shape(&paused.body);
    assert_eq!(paused.body["queue_name"], "payments");
    assert_eq!(paused.body["newly_paused"], true);
    assert_eq!(paused.body["reason"], "card processor outage");
    assert_eq!(paused.body["paused_by"], ACTOR);
    assert_eq!(paused.body["scope_shard_id"], Value::Null);
    assert_eq!(paused.body["held_task_count"], 0);
    assert_eq!(paused.body["provenance_uniform"], true);
    assert_eq!(paused.body["shards"][0]["shard_id"], 0);

    let exec = start(&client, "pays", "q-1", json!(5)).await;
    let listed = wait_for(&client, "/admin/queues/paused", |answer| {
        answer.body["paused_queues"][0]["held_task_count"] == 1
    })
    .await;
    contract::paused_queues_shape(&listed.body);
    let entry = &listed.body["paused_queues"][0];
    assert_eq!(entry["queue_name"], "payments");
    assert_eq!(entry["effective_scope"], "fleet");
    assert_eq!(entry["reason"], "card processor outage");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let types = event_types(&client, &exec).await;
    assert!(
        !types.iter().any(|t| t == "ActivityCompleted"),
        "a held activity does not run: {types:?}"
    );

    let again = post(
        &client,
        "/admin/queues/payments/pause",
        &json!({ "reason": "a second reason" }),
    )
    .await;
    assert_eq!(again.status, 200, "{again:?}");
    assert_eq!(again.body["newly_paused"], false);
    assert_eq!(again.body["reason"], "card processor outage");
    assert_eq!(again.body["held_task_count"], 1);

    let resumed = post_empty(&client, "/admin/queues/payments/resume").await;
    assert_eq!(resumed.status, 200, "{resumed:?}");
    contract::queue_resume_shape(&resumed.body);
    assert_eq!(resumed.body["newly_resumed"], true);
    assert_eq!(resumed.body["released_task_count"], 1);
    assert_eq!(resumed.body["released_reason"], "card processor outage");
    assert_eq!(resumed.body["released_paused_by"], ACTOR);
    wait_state(&client, &exec, "COMPLETED").await;
    assert_replays(&client, &exec, pays_info()).await;

    let listed = get(&client, "/admin/queues/paused").await;
    contract::paused_queues_shape(&listed.body);
    assert_eq!(listed.body["paused_queues"], json!([]));

    let noop = post(&client, "/admin/queues/payments/resume", &json!({})).await;
    assert_eq!(noop.status, 200, "{noop:?}");
    assert_eq!(noop.body["newly_resumed"], false);
    assert_eq!(noop.body["released_task_count"], 0);

    let pauses = audit_rows(&client, OP_QUEUE_PAUSE).await;
    assert_eq!(pauses.len(), 2, "both pauses are audited: {pauses:?}");
    assert_eq!(pauses[0]["target_type"], "queue");
    assert_eq!(pauses[0]["target_id"], "payments");
    assert_eq!(pauses[0]["status"], "succeeded");
    assert_eq!(
        pauses[0]["route_or_command"],
        "POST /admin/queues/{queue_name}/pause"
    );
    let summary = pauses[1]["error_summary"].as_str().unwrap_or_default();
    assert!(summary.contains("card processor outage"), "{summary}");
    assert!(!summary.contains("a second reason"), "{summary}");
    let resumes = audit_rows(&client, OP_QUEUE_RESUME).await;
    assert_eq!(resumes.len(), 2, "{resumes:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_queue_routes_answer_the_postgres_errors() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    for body in [
        json!({}),
        json!({ "reason": "   " }),
        json!({ "reason": "x", "reasons": "typo" }),
    ] {
        let refused = post(&client, "/admin/queues/payments/pause", &body).await;
        assert_eq!(refused.status, 400, "{body}: {refused:?}");
    }
    let unknown = post(
        &client,
        "/admin/queues/payments/pause",
        &json!({ "reason": "x", "shard_id": 1 }),
    )
    .await;
    assert_eq!(unknown.status, 400, "{unknown:?}");
    assert!(
        unknown.body.to_string().contains("unknown shard_id 1"),
        "{unknown:?}"
    );
    let padded = post(
        &client,
        "/admin/queues/%20payments/pause",
        &json!({ "reason": "x" }),
    )
    .await;
    assert_eq!(padded.status, 400, "{padded:?}");

    let shard = post(
        &client,
        "/admin/queues/payments/pause",
        &json!({ "reason": "held", "shard_id": 0 }),
    )
    .await;
    assert_eq!(shard.status, 200, "{shard:?}");
    let typo = post(
        &client,
        "/admin/queues/payments/resume",
        &json!({ "shard": 0 }),
    )
    .await;
    assert_eq!(typo.status, 400, "{typo:?}");
    let listed = get(&client, "/admin/queues/paused").await;
    assert_eq!(
        listed.body["paused_queues"].as_array().map(Vec::len),
        Some(1),
        "a refused resume keeps the hold: {listed:?}"
    );
    let wrong_shard = post(
        &client,
        "/admin/queues/payments/resume",
        &json!({ "shard_id": 3 }),
    )
    .await;
    assert_eq!(wrong_shard.status, 400, "{wrong_shard:?}");

    let pauses = audit_rows(&client, OP_QUEUE_PAUSE).await;
    let failed = pauses.iter().filter(|r| r["status"] == "failed").count();
    assert_eq!(failed, 5, "each refusal is audited: {pauses:?}");
    let resumes = audit_rows(&client, OP_QUEUE_RESUME).await;
    assert_eq!(resumes.len(), 2, "{resumes:?}");
}

// ── POST /activities/{activity_name}/pause and /resume ───────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn an_activity_pause_holds_its_type_until_the_resume() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let paused = post_empty(&client, "/activities/charge/pause").await;
    assert_eq!(paused.status, 200, "{paused:?}");
    contract::activity_pause_shape(&paused.body);
    assert_eq!(paused.body["activity_name"], "charge");
    assert_eq!(paused.body["newly_paused"], true);
    assert_eq!(paused.body["reason"], "operator pause (no reason given)");
    assert_eq!(paused.body["paused_by"], ACTOR);
    assert_eq!(paused.body["shards"][0]["shard_id"], 0);

    let exec = start(&client, "pays", "a-1", json!(9)).await;
    let mut held = 0;
    let deadline = Instant::now() + Duration::from_secs(10);
    while held != 1 {
        let repeat = post(
            &client,
            "/activities/charge/pause",
            &json!({ "reason": "later", "actor": "oncall-bot" }),
        )
        .await;
        assert_eq!(repeat.status, 200, "{repeat:?}");
        assert_eq!(repeat.body["newly_paused"], false);
        assert_eq!(repeat.body["paused_by"], ACTOR);
        held = repeat.body["held_task_count"].as_i64().unwrap();
        assert!(
            Instant::now() < deadline,
            "the task is not held: {repeat:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let refused = post(
        &client,
        "/activities/charge/resume",
        &json!({ "actor": "x" }),
    )
    .await;
    assert_eq!(refused.status, 400, "{refused:?}");

    let resumed = post(&client, "/activities/charge/resume", &json!({})).await;
    assert_eq!(resumed.status, 200, "{resumed:?}");
    contract::activity_resume_shape(&resumed.body);
    assert_eq!(resumed.body["newly_resumed"], true);
    assert_eq!(resumed.body["released_task_count"], 1);
    assert_eq!(
        resumed.body["released_reason"],
        "operator pause (no reason given)"
    );
    wait_state(&client, &exec, "COMPLETED").await;
    assert_replays(&client, &exec, pays_info()).await;

    // A body label names the operator. The audit row keeps the caller.
    let labelled = post(
        &client,
        "/activities/charge/pause",
        &json!({ "reason": "drill", "actor": "oncall-bot" }),
    )
    .await;
    assert_eq!(labelled.status, 200, "{labelled:?}");
    assert_eq!(labelled.body["paused_by"], "oncall-bot");
    let rows = audit_rows(&client, OP_ACTIVITY_PAUSE).await;
    let last = rows.last().expect("an audit row");
    assert_eq!(last["actor"], ACTOR);
    assert_eq!(last["target_type"], "activity");
    let summary = last["error_summary"].as_str().unwrap_or_default();
    assert!(summary.contains("on behalf of: oncall-bot"), "{summary}");
    let resumes = audit_rows(&client, OP_ACTIVITY_RESUME).await;
    assert_eq!(
        resumes.len(),
        2,
        "the refused resume is audited: {resumes:?}"
    );
    assert_eq!(resumes[0]["status"], "failed");
}

/// A pause with an empty JSON object takes the defaults, and so does a
/// resume with no body. The test above covers the other two shapes. The
/// Postgres twin is `an_activity_pause_and_resume_take_no_body`, and the
/// Postgres test of the same name as the test above sends `{}`.
#[tokio::test(flavor = "multi_thread")]
async fn an_activity_pause_takes_an_empty_json_object() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let paused = post(&client, "/activities/charge/pause", &json!({})).await;
    assert_eq!(paused.status, 200, "{paused:?}");
    contract::activity_pause_shape(&paused.body);
    assert_eq!(paused.body["activity_name"], "charge");
    assert_eq!(paused.body["newly_paused"], true);
    assert_eq!(paused.body["reason"], "operator pause (no reason given)");
    assert_eq!(paused.body["paused_by"], ACTOR);

    let exec = start(&client, "pays", "e-1", json!(3)).await;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let repeat = post(&client, "/activities/charge/pause", &json!({})).await;
        assert_eq!(repeat.status, 200, "{repeat:?}");
        assert_eq!(repeat.body["newly_paused"], false);
        if repeat.body["held_task_count"] == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the task is not held: {repeat:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let resumed = post_empty(&client, "/activities/charge/resume").await;
    assert_eq!(resumed.status, 200, "{resumed:?}");
    contract::activity_resume_shape(&resumed.body);
    assert_eq!(resumed.body["newly_resumed"], true);
    assert_eq!(resumed.body["released_task_count"], 1);
    wait_state(&client, &exec, "COMPLETED").await;

    let pauses = audit_rows(&client, OP_ACTIVITY_PAUSE).await;
    assert!(!pauses.is_empty(), "the pause is audited");
    assert!(
        pauses.iter().all(|row| row["status"] == "succeeded"),
        "{pauses:?}"
    );
    let resumes = audit_rows(&client, OP_ACTIVITY_RESUME).await;
    assert_eq!(resumes.len(), 1, "{resumes:?}");
    assert_eq!(resumes[0]["status"], "succeeded");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_activity_pause_refuses_a_local_activity_and_a_bad_name() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let local = post_empty(&client, "/activities/tally/pause").await;
    assert_eq!(local.status, 400, "{local:?}");
    assert!(
        local.body.to_string().contains("local activity"),
        "{local:?}"
    );
    let padded = post_empty(&client, "/activities/%20charge/pause").await;
    assert_eq!(padded.status, 400, "{padded:?}");
    let typo = post(
        &client,
        "/activities/charge/pause",
        &json!({ "reasons": "x" }),
    )
    .await;
    assert_eq!(typo.status, 400, "{typo:?}");
    let rows = audit_rows(&client, OP_ACTIVITY_PAUSE).await;
    assert_eq!(rows.len(), 3, "each refusal is audited: {rows:?}");
    assert!(rows.iter().all(|row| row["status"] == "failed"), "{rows:?}");
}

// ── The admin gate ───────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn the_pause_writes_need_admin_and_the_list_does_not() {
    let dir = tempfile::tempdir().unwrap();
    // `test` is not `dev`, so no admin boundary is open.
    let client = app(dir.path(), "test");
    let unknown = ExecutionId::new();
    for path in [
        format!("/workflows/{unknown}/pause"),
        format!("/workflows/{unknown}/resume"),
        "/workflows/by-id/held/nope/pause".to_owned(),
        "/workflows/by-id/held/nope/resume".to_owned(),
        "/activities/charge/pause".to_owned(),
        "/activities/charge/resume".to_owned(),
        "/admin/queues/payments/pause".to_owned(),
        "/admin/queues/payments/resume".to_owned(),
    ] {
        let refused = post(&client, &path, &json!({ "reason": "x" })).await;
        assert_eq!(refused.status, 401, "{path}: {refused:?}");
    }
    let listed = get(&client, "/admin/queues/paused").await;
    assert_eq!(listed.status, 200, "{listed:?}");
    contract::paused_queues_shape(&listed.body);
}
