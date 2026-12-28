//! The reset, batch and DAG retry routes on the SQLite plugin.
//!
//! Each route keeps the Postgres path, status codes, body and audit row.
//! Each test runs the shared checks of `support/wire_contract.rs`. Each new
//! history replays on the core `WorkflowReplayer`.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use autumn_harvest::audit::{OP_BATCH_RESET, OP_BATCH_START, OP_BATCH_SUBMIT, OP_DAG_RETRY};
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient, TestResponse};
use serde_json::{Value, json};

use super::wire_contract::{self as contract, Reply};

/// The actor of each request. The audit rows name it.
const ACTOR: &str = "bob@ops";

/// The audit operation of a single reset.
const OP_WORKFLOW_RESET: &str = "workflow.reset";

/// Waits for `go`, then completes with the payload.
#[workflow]
async fn waits_for_go(ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    let go = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(json!({ "go": go }))
}

/// Sleeps on a one-hour durable timer.
#[workflow]
async fn naps(ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    ctx.timer("nap", 3600).await.map_err(|e| e.to_string())?;
    Ok(json!("woke"))
}

/// Completes at once.
#[workflow]
async fn quick(_ctx: &WorkflowContext, n: Value) -> Result<Value, String> {
    Ok(n)
}

/// Whether `retry_total` fails. Only the DAG retry test reads it.
static TOTAL_FAILS: AtomicBool = AtomicBool::new(true);

#[activity]
async fn retry_fetch(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!([2, 3]))
}

#[activity]
async fn retry_total(_ctx: &ActivityContext, rows: Value) -> Result<Value, String> {
    if TOTAL_FAILS.load(Ordering::SeqCst) {
        return Err("the total is down".to_string());
    }
    let total: i64 = rows
        .as_array()
        .ok_or("expected rows")?
        .iter()
        .filter_map(Value::as_i64)
        .sum();
    Ok(json!(total))
}

/// `retry_fetch → retry_total`. The total runs once per attempt.
#[dag]
fn retry_etl(dag: &mut DagBuilder) {
    let fetch = dag.activity(retry_fetch);
    let _total = dag
        .activity(retry_total)
        .input_from(&fetch)
        .retry(RetryPolicy {
            max_attempts: 1,
            ..RetryPolicy::default()
        });
}

fn app(dir: &std::path::Path) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![waits_for_go, naps, quick])
                .dags(dags![retry_etl])
                .activities(activities![retry_fetch, retry_total])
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

/// Start `workflow` with `workflow_id`, and return the execution id.
async fn start(client: &TestClient, workflow: &str, workflow_id: &str) -> String {
    let started = post(
        client,
        &format!("/workflows/{workflow}/start"),
        &json!({ "workflow_id": workflow_id, "input": null }),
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

/// A reset body at `event_id`.
fn reset_body(event_id: i64) -> Value {
    json!({
        "reset_to_event_id": event_id,
        "reason": "bad deploy",
        "operator_id": "oncall",
    })
}

// ── POST /workflows/{id}/reset ───────────────────────────────────────────────

/// Mirrors `workflow_reset_integration::reset_forks_200_event_execution_and_tears_down_source`
/// and `reset_fork_completes_with_current_code_and_observes_buffered_signal`.
#[tokio::test(flavor = "multi_thread")]
async fn a_reset_makes_a_new_run_with_the_postgres_body() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "waits_for_go", "r-1").await;
    wait_event(&client, &exec, "WorkflowStarted").await;

    // A dry run plans the reset and writes nothing.
    let plan = post(
        &client,
        &format!("/workflows/{exec}/reset?dry_run=true"),
        &reset_body(0),
    )
    .await;
    assert_eq!(plan.status, 200, "{plan:?}");
    contract::reset_plan_shape(&plan.body);
    assert_eq!(plan.body["reset_to_event_id"], 0);
    let state = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(state.body["execution"]["state"], "RUNNING", "{state:?}");

    let reset = post(&client, &format!("/workflows/{exec}/reset"), &reset_body(0)).await;
    assert_eq!(reset.status, 201, "{reset:?}");
    contract::reset_shape(&reset.body);
    assert_eq!(reset.body["reset_from_exec_id"], exec);
    assert_eq!(reset.body["reset_to_event_id"], 0);
    assert_eq!(reset.body["events_carried_over"], 1);
    let new_exec = reset.body["new_exec_id"].as_str().unwrap().to_owned();

    wait_state(&client, &exec, "TERMINATED").await;
    let source = event_types(&client, &exec).await;
    assert_eq!(
        source.last().map(String::as_str),
        Some("WorkflowResetTerminated")
    );
    let fork = event_types(&client, &new_exec).await;
    assert_eq!(fork[..2], ["WorkflowStarted", "WorkflowResetFork"]);

    let signal = post(
        &client,
        &format!("/workflows/{new_exec}/signal/go"),
        &json!(1),
    )
    .await;
    assert_eq!(signal.status, 202, "{signal:?}");
    wait_state(&client, &new_exec, "COMPLETED").await;
    assert_replays(&client, &new_exec, waits_for_go_info()).await;

    // A dry run writes no audit row. The reset writes one.
    let rows = audit_rows(&client, OP_WORKFLOW_RESET).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["actor"], ACTOR);
    assert_eq!(rows[0]["target_type"], "workflow");
    assert_eq!(rows[0]["target_id"], exec);
    assert_eq!(rows[0]["status"], "succeeded");
    assert_eq!(rows[0]["route_or_command"], "POST /workflows/{id}/reset");
}

/// Mirrors `workflow_reset_integration::reset_rejects_unresolved_side_effect_boundary_with_hint`
/// and `reset_on_terminal_source_returns_conflict`.
#[tokio::test(flavor = "multi_thread")]
async fn a_reset_answers_the_postgres_errors() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let bad = post(&client, "/workflows/not-a-uuid/reset", &reset_body(0)).await;
    assert_eq!(bad.status, 400, "{bad:?}");
    let unknown = ExecutionId::new();
    let missing = post(
        &client,
        &format!("/workflows/{unknown}/reset"),
        &reset_body(0),
    )
    .await;
    assert_eq!(missing.status, 404, "{missing:?}");

    let exec = start(&client, "naps", "r-err").await;
    wait_event(&client, &exec, "TimerStarted").await;
    let no_anchor = post(
        &client,
        &format!("/workflows/{exec}/reset"),
        &json!({ "reason": "x", "operator_id": "oncall" }),
    )
    .await;
    assert_eq!(no_anchor.status, 400, "{no_anchor:?}");
    assert_eq!(
        no_anchor.body["error"],
        "one of reset_to_event_id or reset_point must be provided"
    );

    // The timer is open at its own event, so that point is not valid.
    let types = event_types(&client, &exec).await;
    let timer = types.iter().position(|t| t == "TimerStarted").unwrap();
    let inside = post(
        &client,
        &format!("/workflows/{exec}/reset"),
        &reset_body(i64::try_from(timer).unwrap()),
    )
    .await;
    assert_eq!(inside.status, 400, "{inside:?}");
    contract::reset_invalid_point_shape(&inside.body);

    let done = start(&client, "quick", "r-done").await;
    wait_state(&client, &done, "COMPLETED").await;
    let terminal = post(&client, &format!("/workflows/{done}/reset"), &reset_body(0)).await;
    assert_eq!(terminal.status, 409, "{terminal:?}");
    assert_eq!(
        terminal.body["message"],
        format!("workflow execution {done} is terminal (COMPLETED)")
    );

    let rows = audit_rows(&client, OP_WORKFLOW_RESET).await;
    assert!(rows.iter().all(|row| row["status"] == "failed"), "{rows:?}");
    assert!(rows.iter().any(|row| row["target_id"] == done), "{rows:?}");
}

// ── POST /workflows/batch_reset ──────────────────────────────────────────────

/// Mirrors `workflow_reset_integration::batch_reset_preview_reports_an_erased_source_as_skipped`
/// and `batch_reset_skips_an_erased_source_and_resets_the_rest`.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_reset_previews_then_resets_its_cohort() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let first = start(&client, "waits_for_go", "b-1").await;
    let second = start(&client, "waits_for_go", "b-2").await;
    wait_event(&client, &first, "WorkflowStarted").await;
    wait_event(&client, &second, "WorkflowStarted").await;
    let body = |preview: bool| {
        json!({
            "filter": { "workflow_name": "waits_for_go" },
            "reset_point": { "type": "event_id", "event_id": 0 },
            "reason": "bad deploy",
            "operator_id": "oncall",
            "preview": preview,
        })
    };

    let preview = post(&client, "/workflows/batch_reset", &body(true)).await;
    assert_eq!(preview.status, 200, "{preview:?}");
    contract::batch_reset_shape(&preview.body);
    assert_eq!(preview.body["preview"], true);
    assert_eq!(preview.body["total"], 2);
    let items = preview.body["items"].as_array().unwrap();
    assert!(
        items.iter().all(|item| item["outcome"] == "previewed"),
        "{preview:?}"
    );

    let reset = post(&client, "/workflows/batch_reset", &body(false)).await;
    assert_eq!(reset.status, 200, "{reset:?}");
    contract::batch_reset_shape(&reset.body);
    assert_eq!(reset.body["reset_count"], 2);
    assert_eq!(reset.body["skipped_count"], 0);
    for item in reset.body["items"].as_array().unwrap() {
        assert_eq!(item["outcome"], "reset", "{item}");
        let new_exec = item["new_exec_id"].as_str().unwrap();
        let signal = post(
            &client,
            &format!("/workflows/{new_exec}/signal/go"),
            &json!(2),
        )
        .await;
        assert_eq!(signal.status, 202, "{signal:?}");
        wait_state(&client, new_exec, "COMPLETED").await;
        assert_replays(&client, new_exec, waits_for_go_info()).await;
    }
    wait_state(&client, &first, "TERMINATED").await;
    wait_state(&client, &second, "TERMINATED").await;

    let empty = post(
        &client,
        "/workflows/batch_reset",
        &json!({
            "filter": {},
            "reset_point": { "type": "last_workflow_task" },
            "reason": "x",
            "operator_id": "oncall",
        }),
    )
    .await;
    assert_eq!(empty.status, 400, "{empty:?}");
    assert!(
        empty.body["error"]
            .as_str()
            .is_some_and(|e| e.starts_with("filter must not be empty")),
        "{empty:?}"
    );

    let rows = audit_rows(&client, OP_BATCH_RESET).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(rows.iter().all(|row| row["status"] == "succeeded"));
    assert_eq!(rows[0]["target_type"], "batch");
    assert_eq!(rows[0]["route_or_command"], "POST /workflows/batch_reset");
}

// ── POST /workflows/batch_start ──────────────────────────────────────────────

/// The Postgres twin of the same name is in
/// `admin_route_twins_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_start_reports_each_item() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let started = post(
        &client,
        "/workflows/batch_start",
        &json!({
            "atomic": false,
            "items": [
                { "workflow_name": "quick", "workflow_id": "s-1", "input": 1 },
                { "workflow_name": "nope", "workflow_id": "s-2" },
            ],
        }),
    )
    .await;
    assert_eq!(started.status, 200, "{started:?}");
    contract::batch_start_shape(&started.body);
    let results = started.body["results"].as_array().unwrap();
    assert_eq!(results[0]["status"], "started", "{started:?}");
    assert_eq!(results[1]["status"], "rejected", "{started:?}");
    assert_eq!(results[1]["error"], "workflow 'nope' is not registered");
    let exec = results[0]["execution_id"].as_str().unwrap();
    wait_state(&client, exec, "COMPLETED").await;
    assert_replays(&client, exec, quick_info()).await;

    // An atomic batch with a bad item starts nothing.
    let rejected = post(
        &client,
        "/workflows/batch_start",
        &json!({
            "atomic": true,
            "items": [
                { "workflow_name": "quick", "workflow_id": "s-3" },
                { "workflow_name": "nope", "workflow_id": "s-4" },
            ],
        }),
    )
    .await;
    assert_eq!(rejected.status, 409, "{rejected:?}");
    contract::batch_start_rejected_shape(&rejected.body);
    let none = get(&client, "/workflows/by-id/quick/s-3").await;
    assert_eq!(none.status, 404, "{none:?}");

    let bad = post(&client, "/workflows/batch_start", &json!({ "items": 1 })).await;
    assert_eq!(bad.status, 400, "{bad:?}");

    let rows = audit_rows(&client, OP_BATCH_START).await;
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed");
    assert_eq!(rows[0]["error_summary"], "1 of 2 items rejected");
    assert_eq!(
        rows[1]["error_summary"],
        "atomic batch rejected: one or more items invalid"
    );
    assert_eq!(rows[1]["route_or_command"], "POST /workflows/batch_start");
}

// ── /batch-operations ────────────────────────────────────────────────────────

/// Mirrors `batch_operations_integration::batch_terminate_finalizes_non_running_workflows`.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_operation_terminates_its_targets() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let first = start(&client, "waits_for_go", "o-1").await;
    let second = start(&client, "waits_for_go", "o-2").await;
    wait_event(&client, &first, "WorkflowStarted").await;
    wait_event(&client, &second, "WorkflowStarted").await;
    let filter = json!({ "workflow_name": "waits_for_go" });

    let preview = post(
        &client,
        "/batch-operations",
        &json!({ "action": "Terminate", "filter": filter, "dry_run": true }),
    )
    .await;
    assert_eq!(preview.status, 200, "{preview:?}");
    contract::batch_preview_shape(&preview.body);
    assert_eq!(preview.body["matched_count"], 2);
    assert_eq!(
        preview.body["per_shard"],
        json!([{ "shard_id": 0, "matched_count": 2 }])
    );

    let submitted = post(
        &client,
        "/batch-operations",
        &json!({
            "action": "Terminate",
            "filter": filter,
            "idempotency_key": "incident-1",
            "created_by": "oncall",
        }),
    )
    .await;
    assert_eq!(submitted.status, 202, "{submitted:?}");
    let id = submitted.body["batch_job_id"].as_str().unwrap().to_owned();

    // A retry with the same key names the same job.
    let again = post(
        &client,
        "/batch-operations",
        &json!({ "action": "Terminate", "filter": filter, "idempotency_key": "incident-1" }),
    )
    .await;
    assert_eq!(again.status, 202, "{again:?}");
    assert_eq!(again.body["batch_job_id"], id.as_str());

    let job = wait_for(&client, &format!("/batch-operations/{id}"), |answer| {
        answer.body["status"] == "Completed"
    })
    .await;
    contract::batch_job_shape(&job.body);
    assert_eq!(job.body["total"], 2);
    assert_eq!(job.body["completed"], 2);
    assert_eq!(job.body["created_by"], "oncall");
    wait_state(&client, &first, "TERMINATED").await;
    wait_state(&client, &second, "TERMINATED").await;

    let list = get(&client, "/batch-operations?action=Terminate").await;
    assert_eq!(list.status, 200, "{list:?}");
    let jobs = list.body.as_array().unwrap();
    assert_eq!(jobs.len(), 1, "{list:?}");
    contract::batch_job_shape(&jobs[0]);

    let unknown_action = post(
        &client,
        "/batch-operations",
        &json!({ "action": "Explode", "filter": filter }),
    )
    .await;
    assert_eq!(unknown_action.status, 400, "{unknown_action:?}");
    let unknown_state = post(
        &client,
        "/batch-operations",
        &json!({ "action": "Cancel", "filter": { "states": ["ASLEEP"] } }),
    )
    .await;
    assert_eq!(unknown_state.status, 400, "{unknown_state:?}");
    let bad_status = get(&client, "/batch-operations?status=Sleeping").await;
    assert_eq!(bad_status.status, 400, "{bad_status:?}");
    let missing = get(
        &client,
        &format!("/batch-operations/{}", uuid::Uuid::new_v4()),
    )
    .await;
    assert_eq!(missing.status, 404, "{missing:?}");
    let bad_id = get(&client, "/batch-operations/not-a-uuid").await;
    assert_eq!(bad_id.status, 400, "{bad_id:?}");

    // A dry run writes no row. A retry with the key writes one more.
    let rows = audit_rows(&client, OP_BATCH_SUBMIT).await;
    assert_eq!(rows.len(), 4, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    assert_eq!(rows[0]["target_id"], id.as_str());
    assert_eq!(rows[0]["idempotency_key"], "incident-1");
    assert_eq!(rows[0]["route_or_command"], "POST /batch-operations");
    assert_eq!(rows[2]["status"], "failed");
}

// ── POST /dags/{dag_name}/runs/{run_exec_id}/retry ───────────────────────────

/// Mirrors `dag_retry_integration::retry_linear_dag_from_failed_node_carries_upstream_and_completes`.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_dag_run_retries_from_its_failed_node() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    TOTAL_FAILS.store(true, Ordering::SeqCst);
    let triggered = post(&client, "/dags/retry_etl/trigger", &json!({})).await;
    assert_eq!(triggered.status, 201, "{triggered:?}");
    let exec = triggered.body["execution_id"].as_str().unwrap().to_owned();
    wait_state(&client, &exec, "FAILED").await;
    let path = format!("/dags/retry_etl/runs/{exec}/retry");
    let body = |dry_run: bool| {
        json!({
            "from_nodes": ["retry_total"],
            "reason": "the total is back",
            "operator_id": "oncall",
            "dry_run": dry_run,
        })
    };

    let plan = post(&client, &path, &body(true)).await;
    assert_eq!(plan.status, 200, "{plan:?}");
    contract::dag_retry_shape(&plan.body, true);
    assert_eq!(plan.body["nodes_to_re_execute"], json!(["retry_total"]));
    assert_eq!(plan.body["nodes_carried_over"], json!(["retry_fetch"]));

    let unknown = post(
        &client,
        &path,
        &json!({ "from_nodes": ["nope"], "reason": "x", "operator_id": "oncall" }),
    )
    .await;
    assert_eq!(unknown.status, 400, "{unknown:?}");
    assert_eq!(unknown.body["unknown_nodes"], json!(["nope"]));
    let no_reason = post(
        &client,
        &path,
        &json!({ "from_nodes": ["retry_total"], "operator_id": "oncall" }),
    )
    .await;
    assert_eq!(no_reason.status, 400, "{no_reason:?}");
    let other_dag = post(
        &client,
        &format!("/dags/nope/runs/{exec}/retry"),
        &body(false),
    )
    .await;
    assert_eq!(other_dag.status, 404, "{other_dag:?}");

    TOTAL_FAILS.store(false, Ordering::SeqCst);
    let retried = post(&client, &path, &body(false)).await;
    assert_eq!(retried.status, 201, "{retried:?}");
    contract::dag_retry_shape(&retried.body, false);
    assert_eq!(retried.body["source_run_exec_id"], exec.as_str());
    let new_exec = retried.body["new_run_exec_id"].as_str().unwrap().to_owned();
    wait_state(&client, &new_exec, "COMPLETED").await;
    let fork = event_types(&client, &new_exec).await;
    assert!(fork.contains(&"WorkflowResetFork".to_string()), "{fork:?}");
    wait_state(&client, &exec, "TERMINATED").await;

    // A run of a DAG replays on the core through its lowered handler.
    let info = __autumn_dag_info_retry_etl()
        .as_workflow_info()
        .expect("a DAG lowers to a workflow");
    assert_replays(&client, &new_exec, info).await;

    // The source is `TERMINATED` now, so a second retry is a conflict.
    let again = post(&client, &path, &body(false)).await;
    assert_eq!(again.status, 409, "{again:?}");

    let rows = audit_rows(&client, OP_DAG_RETRY).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["target_type"], "dag");
    assert_eq!(rows[0]["target_id"], "retry_etl");
    assert_eq!(rows[0]["status"], "succeeded");
    assert_eq!(rows[0]["shard_id"], 0);
    assert_eq!(
        rows[0]["route_or_command"],
        "POST /dags/{dag_name}/runs/{run_exec_id}/retry"
    );
}

/// The Postgres twin of the same name is in `dag_retry_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_of_another_type_does_not_retry() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "waits_for_go", "d-1").await;

    // A run of another type is not a run of the DAG.
    let other = post(
        &client,
        &format!("/dags/retry_etl/runs/{exec}/retry"),
        &json!({ "from_nodes": ["retry_total"], "reason": "x", "operator_id": "oncall" }),
    )
    .await;
    assert_eq!(other.status, 404, "{other:?}");
    let message = format!("execution {exec} is not a run of DAG 'retry_etl'");
    assert!(other.body.to_string().contains(&message), "{other:?}");
}
