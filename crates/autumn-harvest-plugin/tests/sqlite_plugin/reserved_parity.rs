//! Reserved signal namespaces on the SQLite API (issue #2972).
//!
//! Each SQLite generic ingress refuses a reserved signal name, a reserved
//! workflow type and an `agent_answer:` key, as on Postgres. The agent
//! answer routes deliver an answer by execution id and by business id. The
//! route walk at the end covers each route that carries a signal name. It
//! also covers each route that can start a run of a named type.

// The `#[workflow]` macro reads the unused `_input` through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::collections::BTreeSet;
use std::path::Path;

use autumn_harvest::audit::{AGENT_ANSWER_ROUTES, CLASSIFIED_ROUTES};
use autumn_harvest::prelude::*;
use autumn_harvest_agent::reversibility::{
    CallRef, NOT_ROOT, UNDO_REQUEST_TREE, compensation_workflow_id, undo_authorization_name,
};
use autumn_harvest_agent::{AnswerKind, RESERVED_SIGNAL_PREFIXES};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::api::{
    ANSWER_KIND_MISMATCH, INVALID_UNDO_REQUEST, RESERVED_SIGNAL_NAMESPACE, RESERVED_WORKFLOW_TYPE,
    UNDECODABLE_ANSWER, management_api_request_fields,
};
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// The approval wait of `parked_approval`.
const APPROVAL_WAIT: &str = "tool_approval:0:0:c1";

/// The authorization wait of `parked_authorization`.
const AUTHORIZATION_WAIT: &str = "tool_authorization:0:0:0:c1";

/// Parks on an approval wait, as a gated agent call does, and returns the
/// answer.
#[workflow]
async fn parked_approval(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal(APPROVAL_WAIT)
        .await
        .map_err(|error| error.to_string())
}

/// Parks on an authorization wait and returns the answer.
#[workflow]
async fn parked_authorization(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal(AUTHORIZATION_WAIT)
        .await
        .map_err(|error| error.to_string())
}

/// The reconcile wait of `parked_reconcile` (issue #3029).
const RECONCILE_WAIT: &str = "tool_reconcile:0:0:c1";

/// Parks on a reconcile answer, as the pending gate drains one, and
/// returns the answer.
#[workflow]
async fn parked_reconcile(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal(RECONCILE_WAIT)
        .await
        .map_err(|error| error.to_string())
}

/// The live undo of `parked_undo` (issue #3045).
const UNDO_WAIT: &str = "tool_undo:0:0:c1";

/// Parks on a live undo, as a run drains one before its next turn, and
/// returns the request.
#[workflow]
async fn parked_undo(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal(UNDO_WAIT)
        .await
        .map_err(|error| error.to_string())
}

/// The connect wait of `parked_undo_authorization` (issue #3050): wait 0
/// of the compensation of call `w1` at step 1 of a run.
fn undo_authorization_wait() -> String {
    let call = CallRef::new("0190f5a8-0000-7000-8000-000000000001", 1, "w1");
    undo_authorization_name(&call, 0)
}

/// Parks on the connect wait of a compensation, as a compensation whose
/// inverse needs a connected account does, and returns the answer.
#[workflow]
async fn parked_undo_authorization(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal(&undo_authorization_wait())
        .await
        .map_err(|error| error.to_string())
}

/// A workflow of the reserved type. It is registered, so each refusal
/// replaces a start that would succeed, not a `404`. The post-terminal
/// route starts it (issue #3049). It returns its input and the request
/// that it reads, as the real run reads one.
#[workflow]
async fn agent_compensation(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let request = ctx
        .wait_for_signal(UNDO_REQUEST_TREE)
        .await
        .map_err(|error| error.to_string())?;
    Ok(json!({ "input": input, "request": request }))
}

/// Spawns `parked_undo` as an awaited child, so the tree has a child run.
#[workflow]
async fn parent_run(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("parked_undo", json!(null))
        .await
        .map_err(|error| error.to_string())
}

fn app(dir: &Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin())
        .build()
}

/// The plugin of [`app`].
fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![
            parked_approval,
            parked_authorization,
            parked_reconcile,
            parked_undo,
            parked_undo_authorization,
            agent_compensation,
            parent_run
        ])
        .api("/harvest")
}

/// The audit rows of `operation` in the Harvest file, newest first.
fn audit_rows(dir: &Path, operation: &str) -> Vec<autumn_harvest_sqlite::AuditRow> {
    autumn_harvest_sqlite::SqliteAuthStore::open(dir.join("app.harvest.db"))
        .unwrap()
        .list_audit(&autumn_harvest_sqlite::AuditFilter {
            operation: Some(operation.into()),
            limit: 500,
            ..Default::default()
        })
        .unwrap()
}

/// The failed rows of `operation` whose error summary is `code`.
fn refusals(dir: &Path, operation: &str, code: &str) -> usize {
    audit_rows(dir, operation)
        .iter()
        .filter(|row| row.status == "failed" && row.error_summary.as_deref() == Some(code))
        .count()
}

/// Start `workflow` with business id `workflow_id`, and wait until it runs.
async fn start_parked(client: &TestClient, workflow: &str, workflow_id: &str) -> String {
    let response = client
        .post(&format!("/harvest/workflows/{workflow}/start"))
        .json(&json!({ "workflow_id": workflow_id }))
        .send()
        .await;
    response.assert_status(201);
    let exec = response.json::<Value>()["execution_id"]
        .as_str()
        .unwrap()
        .to_owned();
    super::wait_for(client, &format!("/harvest/workflows/{exec}"), |body| {
        body["execution"]["state"] == "RUNNING"
    })
    .await;
    exec
}

/// The name prefix of each settle probe signal.
const PROBE: &str = "settle_probe_";

/// The number of signals that landed on `exec`, probes left out.
///
/// SQLite appends a staged signal to history at the next decision cycle.
/// So a read right after a request can miss a signal. This sends a probe
/// signal last and waits until it lands. Each signal staged before it has
/// landed by then, so the count is final.
async fn signals_of(client: &TestClient, exec: &str) -> usize {
    static PROBES: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = PROBES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let probe = format!("{PROBE}{n}_end");
    let (status, body) = post(
        client,
        &format!("/workflows/{exec}/signal/{probe}"),
        &json!({}),
    )
    .await;
    assert_eq!(status, 202, "the probe lands: {body}");
    let history = super::wait_for(
        client,
        &format!("/harvest/workflows/{exec}/history"),
        |body| body.to_string().contains(&probe),
    )
    .await
    .to_string();
    history.matches("SignalReceived").count() - history.matches(PROBE).count()
}

/// Post `body` to `path`, and return the status and the JSON body.
async fn post(client: &TestClient, path: &str, body: &Value) -> (u16, Value) {
    let response = client
        .post(&format!("/harvest{path}"))
        .json(body)
        .send()
        .await;
    let status = response.status.as_u16();
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (status, body)
}

/// Assert a `403` reserved name refusal that names the answer route of
/// `by_id` form.
fn assert_name_refused(status: u16, body: &Value, prefix: &str, by_id: bool) {
    assert_eq!(status, 403, "{prefix}: {body}");
    assert_eq!(body["error_code"], RESERVED_SIGNAL_NAMESPACE, "{body}");
    assert_eq!(body["reserved_prefix"], prefix, "{body}");
    if let Some(route) = body["answer_route"].as_str() {
        assert_eq!(route.contains("/by-id/"), by_id, "{body}");
        assert!(route.contains("/agent-answers/"), "{body}");
    }
}

/// The signal route, the by-id signal route and signal-with-start refuse
/// each reserved prefix, also when percent-encoded. The by-id route refuses
/// an unknown business id with `403`, not `404`. Nothing lands, no run
/// starts, and each refusal writes one failed audit row.
#[tokio::test(flavor = "multi_thread")]
async fn each_sqlite_signal_ingress_refuses_a_reserved_name() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start_parked(&client, "parked_approval", "p-1").await;

    let mut signal_refusals = 0;
    let mut sws_refusals = 0;
    for prefix in RESERVED_SIGNAL_PREFIXES {
        let name = format!("{prefix}0:0:c1");
        let payload = json!({ "verdict": "approve" });
        let (status, body) = post(
            &client,
            &format!("/workflows/{exec}/signal/{name}"),
            &payload,
        )
        .await;
        assert_name_refused(status, &body, prefix, false);
        signal_refusals += 1;
        for id in ["p-1", "unknown"] {
            let path = format!("/workflows/by-id/parked_approval/{id}/signal/{name}");
            let (status, body) = post(&client, &path, &payload).await;
            assert_name_refused(status, &body, prefix, true);
            signal_refusals += 1;
        }
        for id in ["p-1", "fresh"] {
            let sws = json!({
                "workflow_id": id,
                "signal_name": name,
                "signal_payload": payload,
            });
            let path = "/workflows/parked_approval/signal-with-start";
            let (status, body) = post(&client, path, &sws).await;
            assert_name_refused(status, &body, prefix, true);
            sws_refusals += 1;
        }
    }
    let encoded = "tool_approval%3A0%3A0%3Ac1";
    for path in [
        format!("/workflows/{exec}/signal/{encoded}"),
        format!("/workflows/by-id/parked_approval/p-1/signal/{encoded}"),
    ] {
        let (status, body) = post(&client, &path, &json!({})).await;
        assert_name_refused(status, &body, "tool_approval:", path.contains("by-id"));
        signal_refusals += 1;
    }

    assert_eq!(signals_of(&client, &exec).await, 0, "no forge may land");
    client
        .get("/harvest/workflows/by-id/parked_approval/fresh")
        .send()
        .await
        .assert_status(404);
    assert_eq!(
        refusals(dir.path(), "workflow.signal", RESERVED_SIGNAL_NAMESPACE),
        signal_refusals
    );
    assert_eq!(
        refusals(
            dir.path(),
            "workflow.signal_with_start",
            RESERVED_SIGNAL_NAMESPACE
        ),
        sws_refusals
    );
    let by_id_row = audit_rows(dir.path(), "workflow.signal")
        .into_iter()
        .find(|row| row.target_id.as_deref() == Some("parked_approval/unknown"))
        .expect("the by-id refusal names its business id");
    assert_eq!(by_id_row.actor, "anonymous", "{by_id_row:?}");

    // A lookalike name is not reserved, so it lands.
    let (status, body) = post(
        &client,
        &format!("/workflows/{exec}/signal/Tool_Approval:0:0:c1"),
        &json!({}),
    )
    .await;
    assert_eq!(status, 202, "{body}");
    assert_eq!(body["signal_delivered"], true, "{body}");
}

/// Each SQLite ingress that takes a key refuses one under `agent_answer:`
/// with `400`, as it refuses `conn:`.
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_route_key_is_refused_on_each_sqlite_ingress() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start_parked(&client, "parked_approval", "k-1").await;
    let key = "agent_answer:20:tool_approval:0:0:c1:k";

    let response = client
        .post(&format!("/harvest/workflows/{exec}/signal/go"))
        .header("Idempotency-Key", key)
        .json(&json!({}))
        .send()
        .await;
    response.assert_status(400);
    let response = client
        .post(&format!(
            "/harvest/workflows/{exec}/signal/go?idempotency_key=agent_answer%3Ax"
        ))
        .json(&json!({}))
        .send()
        .await;
    response.assert_status(400);
    let response = client
        .post("/harvest/workflows/by-id/parked_approval/k-1/signal/go")
        .header("Idempotency-Key", key)
        .json(&json!({}))
        .send()
        .await;
    response.assert_status(400);
    let (status, body) = post(
        &client,
        "/workflows/parked_approval/signal-with-start",
        &json!({ "workflow_id": "k-1", "signal_name": "go", "idempotency_key": key }),
    )
    .await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(signals_of(&client, &exec).await, 0);
}

/// Start, signal-with-start, schedule create and the DAG trigger refuse the
/// reserved type with `403`, before the registry check. No run of the type
/// exists afterwards.
#[tokio::test(flavor = "multi_thread")]
async fn each_sqlite_start_refuses_the_reserved_type() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let calls = [
        (
            "/workflows/agent_compensation/start",
            json!({ "input": 1 }),
            "workflow.start",
        ),
        (
            "/workflows/agent_compensation/signal-with-start",
            json!({ "workflow_id": "c-1", "signal_name": "go" }),
            "workflow.signal_with_start",
        ),
        (
            "/admin/schedules/workflow",
            json!({ "workflow_name": "agent_compensation", "cron": "0 * * * *" }),
            "schedule.create",
        ),
        ("/dags/agent_compensation/trigger", json!({}), "dag.trigger"),
    ];
    for (path, body, operation) in &calls {
        let (status, refused) = post(&client, path, body).await;
        assert_eq!(status, 403, "{path}: {refused}");
        assert_eq!(refused["error_code"], RESERVED_WORKFLOW_TYPE, "{refused}");
        assert_eq!(refused["workflow_name"], "agent_compensation", "{refused}");
        assert_eq!(
            refusals(dir.path(), operation, RESERVED_WORKFLOW_TYPE),
            1,
            "{operation}"
        );
    }
    let runs: Value = client
        .get("/harvest/workflows?workflow_name=agent_compensation")
        .send()
        .await
        .json();
    assert_eq!(runs, json!([]), "no run of the reserved type starts");
    let schedules: Value = client.get("/harvest/admin/schedules").send().await.json();
    assert_eq!(schedules, json!([]), "{schedules}");

    // An ordinary type still starts.
    start_parked(&client, "parked_approval", "s-1").await;
}

/// The approval route refuses an unreserved name, a name of another kind
/// and an undecodable payload with `400`, and delivers nothing. It then
/// answers the parked call. A keyed forge on a generic route gets `403`.
/// Each request writes one `workflow.agent_answer` row.
#[tokio::test(flavor = "multi_thread")]
async fn the_approval_route_answers_an_approval_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start_parked(&client, "parked_approval", "a-1").await;
    let base = format!("/workflows/{exec}/agent-answers/approval");

    let approve = json!({ "verdict": "approve", "extra": 1 });
    let (status, body) = post(&client, &format!("{base}/go"), &approve).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["error_code"], ANSWER_KIND_MISMATCH, "{body}");
    let (status, body) = post(&client, &format!("{base}/{AUTHORIZATION_WAIT}"), &approve).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["error_code"], ANSWER_KIND_MISMATCH, "{body}");
    let undecodable = json!({ "outcome": "connected" });
    let (status, body) = post(&client, &format!("{base}/{APPROVAL_WAIT}"), &undecodable).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["error_code"], UNDECODABLE_ANSWER, "{body}");
    assert_eq!(
        signals_of(&client, &exec).await,
        0,
        "a refusal delivers nothing"
    );

    let response = client
        .post(&format!("/harvest{base}/{APPROVAL_WAIT}"))
        .header("Idempotency-Key", "k1")
        .json(&approve)
        .send()
        .await;
    response.assert_status(202);
    let ack: Value = response.json();
    assert_eq!(ack["signal_delivered"], true, "{ack}");

    let done = super::wait_completed(&client, &exec).await;
    assert_eq!(
        done["output"],
        json!({ "verdict": "approve" }),
        "the route delivers the decoded answer"
    );

    // A forger who reuses the caller key on a generic route gets `403`,
    // never the replay of the stored answer.
    let response = client
        .post(&format!("/harvest/workflows/{exec}/signal/{APPROVAL_WAIT}"))
        .header("Idempotency-Key", "k1")
        .json(&approve)
        .send()
        .await;
    response.assert_status(403);

    let rows = audit_rows(dir.path(), "workflow.agent_answer");
    assert_eq!(rows.len(), 4, "{rows:?}");
    let mut failed: Vec<&str> = rows
        .iter()
        .filter_map(|row| row.error_summary.as_deref())
        .collect();
    failed.sort_unstable();
    assert_eq!(
        failed,
        [
            ANSWER_KIND_MISMATCH,
            ANSWER_KIND_MISMATCH,
            UNDECODABLE_ANSWER
        ],
        "{rows:?}"
    );
    let answered = rows
        .iter()
        .find(|row| row.status == "succeeded")
        .expect("one row of the answer");
    assert_eq!(answered.target_id.as_deref(), Some(exec.as_str()));
    assert!(
        answered
            .route_or_command
            .ends_with(&format!("/{APPROVAL_WAIT}")),
        "{answered:?}"
    );
    assert_eq!(answered.actor, "anonymous");
}

/// The reconcile route (issue #3029) refuses an approval name and an
/// undecodable `ReconcileAnswer` with `400`, and delivers nothing. A forge
/// on the generic signal route gets `403`. The route then delivers the
/// answer by business id, with the audit actor as `answered_by` over the
/// value that the client sent.
#[tokio::test(flavor = "multi_thread")]
async fn the_reconcile_route_stamps_the_actor_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start_parked(&client, "parked_reconcile", "r-1").await;
    let base = format!("/workflows/{exec}/agent-answers/reconcile");
    let landed = json!({ "verdict": "landed", "answered_by": "forged" });

    let (status, body) = post(&client, &format!("{base}/{APPROVAL_WAIT}"), &landed).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["error_code"], ANSWER_KIND_MISMATCH, "{body}");
    for undecodable in [
        json!({ "verdict": "approve" }),
        json!({ "verdict": "maybe" }),
        json!({}),
    ] {
        let (status, body) = post(&client, &format!("{base}/{RECONCILE_WAIT}"), &undecodable).await;
        assert_eq!(status, 400, "{undecodable}: {body}");
        assert_eq!(body["error_code"], UNDECODABLE_ANSWER, "{body}");
    }
    let forge = format!("/workflows/{exec}/signal/{RECONCILE_WAIT}");
    let (status, body) = post(&client, &forge, &landed).await;
    assert_name_refused(status, &body, "tool_reconcile:", false);
    assert_eq!(
        signals_of(&client, &exec).await,
        0,
        "a refusal delivers nothing"
    );

    let path =
        format!("/workflows/by-id/parked_reconcile/r-1/agent-answers/reconcile/{RECONCILE_WAIT}");
    let (status, ack) = post(&client, &path, &landed).await;
    assert_eq!(status, 202, "{ack}");
    assert_eq!(ack["execution_id"], exec.as_str(), "{ack}");
    let done = super::wait_completed(&client, &exec).await;
    assert_eq!(
        done["output"],
        json!({ "verdict": "landed", "answered_by": "anonymous" }),
        "the route stamps the audit actor"
    );

    let rows = audit_rows(dir.path(), "workflow.agent_answer");
    assert_eq!(rows.len(), 5, "one row per answer request: {rows:?}");
    let answered = rows
        .iter()
        .find(|row| row.status == "succeeded")
        .expect("one row of the answer");
    assert!(
        answered
            .route_or_command
            .ends_with(&format!("/agent-answers/reconcile/{RECONCILE_WAIT}")),
        "{answered:?}"
    );
}

/// The undo route (issue #3045) refuses an approval name and each
/// `undo_request:` name with `400`, as the authorization route refuses an
/// `undo_request:` name. It refuses a body that is not an `UndoRequest`. A
/// forge on the generic signal route gets `403`. Nothing is delivered. The
/// route then delivers the request by business id, with the audit actor as
/// `requested_by` over the value that the client sent.
#[tokio::test(flavor = "multi_thread")]
async fn the_undo_route_stamps_the_actor_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start_parked(&client, "parked_undo", "u-1").await;
    let request = json!({ "requested_by": "forged", "extra": 1 });

    for (kind, name) in [
        ("undo", APPROVAL_WAIT),
        ("undo", "undo_request:tree"),
        ("authorization", "undo_request:tree"),
    ] {
        let path = format!("/workflows/{exec}/agent-answers/{kind}/{name}");
        let (status, body) = post(&client, &path, &request).await;
        assert_eq!(status, 400, "{path}: {body}");
        assert_eq!(body["error_code"], ANSWER_KIND_MISMATCH, "{body}");
        assert_eq!(body["answer_kind"], kind, "{body}");
    }
    let base = format!("/workflows/{exec}/agent-answers/undo");
    for undecodable in [json!("undo"), json!({ "requested_by": 7 })] {
        let (status, body) = post(&client, &format!("{base}/{UNDO_WAIT}"), &undecodable).await;
        assert_eq!(status, 400, "{undecodable}: {body}");
        assert_eq!(body["error_code"], UNDECODABLE_ANSWER, "{body}");
    }
    let forge = format!("/workflows/{exec}/signal/{UNDO_WAIT}");
    let (status, body) = post(&client, &forge, &request).await;
    assert_name_refused(status, &body, "tool_undo:", false);
    assert_eq!(body["answer_kind"], "undo", "{body}");
    assert_eq!(
        signals_of(&client, &exec).await,
        0,
        "a refusal delivers nothing"
    );

    let path = format!("/workflows/by-id/parked_undo/u-1/agent-answers/undo/{UNDO_WAIT}");
    let (status, ack) = post(&client, &path, &request).await;
    assert_eq!(status, 202, "{ack}");
    assert_eq!(ack["execution_id"], exec.as_str(), "{ack}");
    let done = super::wait_completed(&client, &exec).await;
    assert_eq!(
        done["output"],
        json!({ "requested_by": "anonymous" }),
        "the route stamps the audit actor"
    );

    let rows = audit_rows(dir.path(), "workflow.agent_answer");
    assert_eq!(rows.len(), 6, "one row per answer request: {rows:?}");
    let answered = rows
        .iter()
        .find(|row| row.status == "succeeded")
        .expect("one row of the answer");
    assert!(
        answered
            .route_or_command
            .ends_with(&format!("/agent-answers/undo/{UNDO_WAIT}")),
        "{answered:?}"
    );
}

/// The acceptance row of issue #3050 on SQLite. A forged `Connected` for a
/// parked compensation gets `403` on the signal route and on the by-id
/// signal route, and the run stays parked. The `undo` route refuses the
/// name, because it is an authorization name. The `authorization` route
/// then delivers the answer, and the run resumes.
#[tokio::test(flavor = "multi_thread")]
async fn the_authorization_route_resumes_a_parked_compensation_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start_parked(&client, "parked_undo_authorization", "ua-1").await;
    let name = undo_authorization_wait();
    let connected = json!({ "outcome": "connected" });

    let forge = format!("/workflows/{exec}/signal/{name}");
    let (status, body) = post(&client, &forge, &connected).await;
    assert_name_refused(status, &body, "undo_authorization:", false);
    assert_eq!(body["answer_kind"], "authorization", "{body}");
    let forge = format!("/workflows/by-id/parked_undo_authorization/ua-1/signal/{name}");
    let (status, body) = post(&client, &forge, &connected).await;
    assert_name_refused(status, &body, "undo_authorization:", true);
    let wrong_kind = format!("/workflows/{exec}/agent-answers/undo/{name}");
    let (status, body) = post(&client, &wrong_kind, &json!({})).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["error_code"], ANSWER_KIND_MISMATCH, "{body}");
    assert_eq!(
        signals_of(&client, &exec).await,
        0,
        "a forge never reaches the parked compensation"
    );
    let parked = client
        .get(&format!("/harvest/workflows/{exec}"))
        .send()
        .await
        .json::<Value>();
    assert_eq!(parked["execution"]["state"], "RUNNING", "{parked}");

    let path = format!("/workflows/{exec}/agent-answers/authorization/{name}");
    let (status, ack) = post(&client, &path, &connected).await;
    assert_eq!(status, 202, "{ack}");
    assert_eq!(ack["signal_delivered"], true, "{ack}");
    let done = super::wait_completed(&client, &exec).await;
    assert_eq!(
        done["output"], connected,
        "the route resumes the compensation"
    );
    assert_eq!(
        refusals(dir.path(), "workflow.signal", RESERVED_SIGNAL_NAMESPACE),
        2
    );
}

/// Send each refused request of the compensation route. Each one gets
/// `400` or `404`, and starts nothing.
async fn refuse_compensations(client: &TestClient, root: &str, child: &str, request: &Value) {
    let unknown = autumn_harvest::types::ExecutionId::new().to_string();
    let (status, body) = post(client, "/workflows/not-a-run/agent-compensation", request).await;
    assert_eq!(status, 400, "{body}");
    let path = format!("/workflows/{unknown}/agent-compensation");
    let (status, body) = post(client, &path, request).await;
    assert_eq!(status, 404, "{body}");
    let path = format!("/workflows/{child}/agent-compensation");
    let (status, body) = post(client, &path, request).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(body["error_code"], NOT_ROOT, "{body}");
    let path = format!("/workflows/{root}/agent-compensation");
    for (payload, code) in [
        (json!("undo"), UNDECODABLE_ANSWER),
        (json!({ "requested_by": 7 }), UNDECODABLE_ANSWER),
        (json!({}), INVALID_UNDO_REQUEST),
        (
            json!({ "calls": [{ "exec": "x", "step": 1, "call_id": "w1" }] }),
            INVALID_UNDO_REQUEST,
        ),
    ] {
        let (status, body) = post(client, &path, &payload).await;
        assert_eq!(status, 400, "{payload}: {body}");
        assert_eq!(body["error_code"], code, "{body}");
    }
}

/// The post-terminal undo route starts a compensation on SQLite (issue
/// #3049). It refuses a malformed id, an unknown root and a child root. It
/// also refuses a request that does not decode or names no valid call.
/// Each refusal writes one failed row. Then it starts the run of the tree
/// with the input that names the root. It sends the request with the audit
/// actor as `requested_by`. A forge on the generic routes gets `403`.
#[tokio::test(flavor = "multi_thread")]
async fn the_compensation_route_starts_a_compensation_on_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let root = start_parked(&client, "parked_undo", "comp-root").await;
    let parent = start_parked(&client, "parent_run", "comp-parent").await;
    let children = super::wait_for(
        &client,
        &format!("/harvest/workflows/{parent}/children"),
        |body| {
            body["items"]
                .as_array()
                .is_some_and(|items| !items.is_empty())
        },
    )
    .await;
    let child = children["items"][0]["exec_id"].as_str().unwrap().to_owned();
    let request = json!({
        "calls": [{ "exec": root, "step": 1, "call_id": "w1" }],
        "requested_by": "forged",
        "extra": 1,
    });

    refuse_compensations(&client, &root, &child, &request).await;
    let path = format!("/workflows/{root}/agent-compensation");
    let listed = |client: &TestClient| {
        let path = "/harvest/workflows?workflow_name=agent_compensation";
        let request = client.get(path).send();
        async move { request.await.json::<Value>() }
    };
    assert_eq!(listed(&client).await, json!([]), "no compensation starts");

    let (status, started) = post(&client, &path, &request).await;
    assert_eq!(status, 201, "{started}");
    assert_eq!(started["workflow_name"], "agent_compensation", "{started}");
    assert_eq!(
        started["workflow_id"],
        compensation_workflow_id(&root),
        "{started}"
    );
    assert_eq!(started["started_fresh"], true, "{started}");
    let run = started["execution_id"].as_str().unwrap().to_owned();
    let done = super::wait_completed(&client, &run).await;
    assert_eq!(
        done["output"],
        json!({
            "input": { "root": root },
            "request": {
                "calls": [{ "exec": root, "step": 1, "call_id": "w1" }],
                "requested_by": "anonymous",
            },
        }),
        "the route stamps the audit actor"
    );

    let forge = format!("/workflows/{run}/signal/{UNDO_REQUEST_TREE}");
    let (status, body) = post(&client, &forge, &request).await;
    assert_name_refused(status, &body, "undo_request:", false);
    let sws = json!({
        "workflow_id": compensation_workflow_id(&root),
        "signal_name": UNDO_REQUEST_TREE,
        "signal_payload": request,
    });
    for workflow in ["agent_compensation", "parked_undo"] {
        let path = format!("/workflows/{workflow}/signal-with-start");
        let (status, body) = post(&client, &path, &sws).await;
        assert_eq!(status, 403, "{workflow}: {body}");
    }
    assert_eq!(
        listed(&client).await.as_array().map(Vec::len),
        Some(1),
        "a forge starts nothing"
    );

    let rows = audit_rows(dir.path(), "workflow.agent_answer");
    assert_eq!(rows.len(), 8, "one row per request: {rows:?}");
    let succeeded: Vec<_> = rows
        .iter()
        .filter(|row| row.status == "succeeded")
        .collect();
    assert_eq!(succeeded.len(), 1, "{rows:?}");
    assert_eq!(
        succeeded[0].route_or_command,
        "POST /workflows/{id}/agent-compensation"
    );
    assert_eq!(refusals(dir.path(), "workflow.agent_answer", NOT_ROOT), 1);

    let outside = tempfile::tempdir().unwrap();
    let guarded = app(outside.path(), "test");
    let (status, body) = post(&guarded, &path, &request).await;
    assert_eq!(status, 401, "an anonymous caller outside dev: {body}");
}

/// The by-id authorization route reaches a run by its business id, the
/// address of a durable agent. An unknown id gets `404` and a failed row.
#[tokio::test(flavor = "multi_thread")]
async fn the_by_id_answer_route_reaches_a_run_by_business_id() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start_parked(&client, "parked_authorization", "agent-1").await;
    let connected = json!({ "outcome": "connected" });

    let unknown = format!(
        "/workflows/by-id/parked_authorization/nobody/agent-answers/authorization/{AUTHORIZATION_WAIT}"
    );
    let (status, body) = post(&client, &unknown, &connected).await;
    assert_eq!(status, 404, "{body}");

    let path = format!(
        "/workflows/by-id/parked_authorization/agent-1/agent-answers/authorization/{AUTHORIZATION_WAIT}"
    );
    let response = client
        .post(&format!("/harvest{path}"))
        .json(&connected)
        .send()
        .await;
    response.assert_status(202);
    let ack: Value = response.json();
    assert_eq!(ack["execution_id"], exec.as_str(), "{ack}");
    assert_eq!(ack["signal_delivered"], true, "{ack}");

    let done = super::wait_completed(&client, &exec).await;
    assert_eq!(done["output"], json!({ "outcome": "connected" }));

    let rows = audit_rows(dir.path(), "workflow.agent_answer");
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(
        rows.iter().any(|row| row.status == "failed"
            && row.target_id.as_deref() == Some("parked_authorization/nobody")),
        "{rows:?}"
    );
    assert!(
        rows.iter().any(|row| row.status == "succeeded"
            && row.target_id.as_deref() == Some("parked_authorization/agent-1")),
        "{rows:?}"
    );
}

/// Outside `dev`, an anonymous caller gets `401` on each answer route.
#[tokio::test(flavor = "multi_thread")]
async fn the_answer_routes_refuse_an_anonymous_caller_outside_dev() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "test");
    let exec = uuid::Uuid::new_v4();
    for route in AGENT_ANSWER_ROUTES {
        let kind = answer_kind(route);
        let name = format!("{}0:0:c1", kind.accepted_prefixes()[0]);
        let path = answer_path(route, &exec.to_string(), "w", &name);
        let (status, body) = post(&client, &path, &answer_payload(kind)).await;
        assert_eq!(status, 401, "{route}: {body}");
    }
}

// ── The route walk ───────────────────────────────────────────────────────────

/// Each `METHOD /template` of the management API that carries a signal name.
fn signal_carrying_routes() -> BTreeSet<String> {
    let mut routes: BTreeSet<String> = CLASSIFIED_ROUTES
        .iter()
        .map(|(route, _)| *route)
        .filter(|route| route.contains("{signal_name}"))
        .map(str::to_string)
        .collect();
    for (method, path, fields) in management_api_request_fields() {
        if fields.is_some_and(|fields| fields.contains(&"signal_name")) {
            routes.insert(format!("{method} {path}"));
        }
    }
    routes
}

/// The request of a generic `route` that names `name`, on SQLite.
///
/// Returns `None` for a route with no builder, so the walk can fail with
/// the full list of such routes.
fn generic_request(
    route: &str,
    exec: &str,
    workflow_id: &str,
    name: &str,
) -> Option<(String, Value)> {
    let payload = json!({ "verdict": "approve" });
    let request = match route {
        "POST /workflows/{id}/signal/{signal_name}" => {
            (format!("/workflows/{exec}/signal/{name}"), payload)
        }
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}" => (
            format!("/workflows/by-id/parked_approval/{workflow_id}/signal/{name}"),
            payload,
        ),
        "POST /workflows/{workflow_name}/signal-with-start" => (
            "/workflows/parked_approval/signal-with-start".to_owned(),
            json!({ "workflow_id": workflow_id, "signal_name": name, "signal_payload": payload }),
        ),
        "POST /batch-operations" => (
            "/batch-operations".to_owned(),
            json!({
                "action": "Signal",
                "filter": { "workflow_name": "parked_approval" },
                "signal_name": name,
                "signal_payload": payload,
            }),
        ),
        _ => return None,
    };
    Some(request)
}

/// The kind segment of an answer route template.
fn answer_kind(route: &str) -> AnswerKind {
    AnswerKind::ALL
        .into_iter()
        .find(|kind| route.contains(&format!("/agent-answers/{}/", kind.route_segment())))
        .unwrap_or_else(|| panic!("{route} names no answer kind"))
}

/// The concrete path of an answer route template.
// The braces name route placeholders, not format arguments.
#[allow(clippy::literal_string_with_formatting_args)]
fn answer_path(route: &str, exec: &str, workflow_id: &str, name: &str) -> String {
    route
        .trim_start_matches("POST ")
        .replace("{id}", exec)
        .replace("{workflow_name}", "parked_approval")
        .replace("{workflow_id}", workflow_id)
        .replace("{signal_name}", name)
}

/// A payload that decodes as the answer type of `kind`.
fn answer_payload(kind: AnswerKind) -> Value {
    match kind {
        AnswerKind::Approval => json!({ "verdict": "approve" }),
        AnswerKind::Authorization => json!({ "outcome": "connected" }),
        AnswerKind::Demotion => {
            json!({ "target": { "kind": "native", "tool": "send", "violations": 1 } })
        }
        AnswerKind::Reconcile => json!({ "verdict": "landed" }),
        AnswerKind::Undo => json!({}),
    }
}

/// The SQLite part of the route walk. Each generic route that carries a
/// signal name refuses each reserved prefix, or has no SQLite port and
/// answers `501`. Each answer route takes the prefixes of its own kind only.
#[tokio::test(flavor = "multi_thread")]
async fn each_sqlite_route_that_carries_a_signal_name_refuses_a_reserved_name() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let workflow_id = "walk-1";
    let exec = start_parked(&client, "parked_approval", workflow_id).await;

    let answers: BTreeSet<String> = AGENT_ANSWER_ROUTES
        .iter()
        .map(|route| (*route).to_owned())
        .collect();
    let routes = signal_carrying_routes();
    assert!(answers.is_subset(&routes), "{routes:?}");
    let generic: Vec<&String> = routes.difference(&answers).collect();
    let unbuilt: Vec<&&String> = generic
        .iter()
        .filter(|route| generic_request(route, &exec, workflow_id, "x").is_none())
        .collect();
    assert!(
        unbuilt.is_empty(),
        "these routes carry a signal name but the SQLite walk has no request \
         for them; add one to generic_request: {unbuilt:?}"
    );

    let mut ported = 0;
    for route in &generic {
        for prefix in RESERVED_SIGNAL_PREFIXES {
            let name = format!("{prefix}0:0:c1");
            let (path, body) =
                generic_request(route, &exec, workflow_id, &name).expect("a builder");
            let (status, body) = post(&client, &path, &body).await;
            if status == 501 {
                continue;
            }
            assert_eq!(status, 403, "{route} {name}: {body}");
            assert_eq!(
                body["error_code"], RESERVED_SIGNAL_NAMESPACE,
                "{route}: {body}"
            );
            ported += 1;
        }
    }
    assert!(
        ported >= 3 * RESERVED_SIGNAL_PREFIXES.len(),
        "the SQLite walk lost a ported route: {ported}"
    );
    assert_eq!(
        signals_of(&client, &exec).await,
        0,
        "no generic route delivers"
    );

    let mut delivered = 0;
    for route in &answers {
        let kind = answer_kind(route);
        for (n, prefix) in RESERVED_SIGNAL_PREFIXES.into_iter().enumerate() {
            // No name matches the wait of the run, so it stays running.
            let name = format!("{prefix}{n}:9:walk");
            let path = answer_path(route, &exec, workflow_id, &name);
            let (status, body) = post(&client, &path, &answer_payload(kind)).await;
            if kind.accepts(&name) {
                assert_eq!(status, 202, "{route} {name}: {body}");
                delivered += 1;
            } else {
                assert_eq!(status, 400, "{route} {name}: {body}");
                assert_eq!(body["error_code"], ANSWER_KIND_MISMATCH, "{body}");
            }
        }
    }
    let accepted: usize = AnswerKind::ALL
        .iter()
        .map(|kind| kind.accepted_prefixes().len() * 2)
        .sum();
    assert_eq!(delivered, accepted);
    assert_eq!(
        signals_of(&client, &exec).await,
        accepted,
        "only the answer routes deliver"
    );
}

/// The request of a start `route` for a run of the reserved type, on SQLite.
///
/// `schedule` is the id of a stored schedule of the reserved type. Returns
/// `None` for a route with no builder.
fn start_request(
    route: &str,
    schedule: &str,
    source: &str,
) -> Option<(&'static str, String, Value)> {
    let input = json!({ "refs": ["run-1"] });
    let request = match route {
        "POST /workflows/{workflow_name}/start" => (
            "POST",
            "/workflows/agent_compensation/start".to_owned(),
            json!({ "workflow_id": "walk-comp-start", "input": input }),
        ),
        "POST /workflows/{workflow_name}/signal-with-start" => (
            "POST",
            "/workflows/agent_compensation/signal-with-start".to_owned(),
            json!({ "workflow_id": "walk-comp-sws", "signal_name": "go" }),
        ),
        "POST /workflows/{workflow_name}/update-with-start" => (
            "POST",
            "/workflows/agent_compensation/update-with-start".to_owned(),
            json!({ "workflow_id": "walk-comp-uws", "update_name": "set_refs" }),
        ),
        "POST /workflows/batch_start" => (
            "POST",
            "/workflows/batch_start".to_owned(),
            json!({
                "items": [{ "workflow_name": "agent_compensation", "workflow_id": "b-1" }],
                "atomic": false,
            }),
        ),
        "POST /admin/schedules/workflow" => (
            "POST",
            "/admin/schedules/workflow".to_owned(),
            json!({ "workflow_name": "agent_compensation", "cron": "0 * * * *" }),
        ),
        "PATCH /admin/schedules/{id}" => (
            "PATCH",
            format!("/admin/schedules/{schedule}"),
            json!({ "max_active_runs": 5 }),
        ),
        "POST /dags/{dag_name}/trigger" => (
            "POST",
            "/dags/agent_compensation/trigger".to_owned(),
            json!({}),
        ),
        "POST /admin/completion-triggers" => (
            "POST",
            "/admin/completion-triggers".to_owned(),
            json!({
                "source_workflow_name": "parked_approval",
                "target_workflow_name": "agent_compensation",
            }),
        ),
        "POST /workflows/{id}/rerun" => (
            "POST",
            format!("/workflows/{source}/rerun"),
            json!({ "input": input }),
        ),
        "POST /workflows/{id}/fork" => (
            "POST",
            format!("/workflows/{source}/fork"),
            json!({ "workflow_id": "walk-comp-fork" }),
        ),
        _ => return None,
    };
    Some(request)
}

/// Send `body` to `path` with `method`, and return the status and the JSON
/// body.
async fn send(client: &TestClient, method: &str, path: &str, body: &Value) -> (u16, Value) {
    let url = format!("/harvest{path}");
    let request = match method {
        "PATCH" => client.patch(&url),
        _ => client.post(&url),
    };
    let response = request.json(body).send().await;
    let status = response.status.as_u16();
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (status, body)
}

/// The SQLite part of the start-route walk. Each route that can start a
/// run of a named type refuses the reserved type, or has no SQLite port and
/// answers `501` or `405`. The app declares a paused code schedule of the reserved
/// type, so the schedule patch has a stored schedule to refuse.
///
/// A rerun or a fork needs a stored run of the reserved type. Only an
/// engine call starts one, so the walk starts it through the handle.
#[tokio::test(flavor = "multi_thread")]
async fn each_sqlite_route_that_can_start_a_run_refuses_the_reserved_type() {
    super::start_walk::assert_each_start_route_is_classified();
    let dir = tempfile::tempdir().unwrap();
    let schedule = autumn_harvest::policy::WorkflowSchedule::new(
        "agent_compensation",
        autumn_harvest::policy::Schedule::Interval(std::time::Duration::from_hours(24)),
    )
    .with_paused(true);
    let client = TestApp::new()
        .config(super::config(dir.path()))
        .profile("dev")
        .plugin(plugin().workflow_schedule(schedule))
        .build();
    let schedules = super::wait_for(&client, "/harvest/admin/schedules", |body| {
        body.as_array().is_some_and(|rows| !rows.is_empty())
    })
    .await;
    let schedule = schedules[0]["id"]
        .as_str()
        .expect("a schedule id")
        .to_owned();

    let handle = client
        .state()
        .extension::<autumn_harvest_plugin::sqlite::HarvestSqlite>()
        .expect("the SQLite handle");
    let seed = handle
        .start(
            "agent_compensation",
            json!({ "refs": ["run-1"] }),
            autumn_harvest_plugin::sqlite::StartOptions::new().workflow_id("walk-comp-seed"),
        )
        .await
        .expect("an engine call starts the reserved type")
        .exec_id
        .to_string();

    let mut ported = 0;
    for route in super::start_walk::STARTS {
        let (method, path, body) = start_request(route, &schedule, &seed)
            .unwrap_or_else(|| panic!("{route} has no request in the SQLite walk"));
        let (status, body) = send(&client, method, &path, &body).await;
        // `501` is the catch-all of a route with no port. A `405` comes
        // from a ported route of another method on the same path, such as
        // `GET /workflows/{id}` for `POST /workflows/batch_start`.
        if status == 501 || status == 405 {
            continue;
        }
        assert_eq!(status, 403, "{route}: {body}");
        assert_eq!(
            body["error_code"], RESERVED_WORKFLOW_TYPE,
            "{route}: {body}"
        );
        ported += 1;
    }
    assert!(ported >= 5, "the SQLite walk lost a ported route: {ported}");
    let runs: Value = client
        .get("/harvest/workflows?workflow_name=agent_compensation")
        .send()
        .await
        .json();
    let ids: Vec<&str> = runs
        .as_array()
        .expect("a list of runs")
        .iter()
        .filter_map(|run| run["id"].as_str())
        .collect();
    assert_eq!(
        ids,
        [seed.as_str()],
        "no route starts a run of the reserved type"
    );
}
