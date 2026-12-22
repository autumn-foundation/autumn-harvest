//! Completion callbacks on the SQLite plugin.
//!
//! The start route takes per-run targets and checks them against the
//! allowlist of the plugin, as on Postgres. A live fork and a rerun check
//! the targets that they copy. Each refusal keeps the Postgres status, body
//! and audit row. Each new history replays on the core `WorkflowReplayer`.

use std::time::{Duration, Instant};

use autumn_harvest::completion_callback::{
    CallbackTarget, CompletionCallbackBuilderConfig, CompletionCallbackDeliverer, DeliverFuture,
    DeliveryAttempt, EventFilter, HostAllowlist,
};
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient, TestResponse};
use serde_json::{Value, json};

use super::wire_contract::{self, Reply};

/// The actor of each request. The audit rows name it.
const ACTOR: &str = "bob@ops";

/// The allowlisted host of the plugin.
const HOST: &str = "hook.example";

/// A target that the allowlist refuses.
const STALE: &str = "https://stale-receiver.example.com/hook";

/// Completes with its input.
#[workflow]
async fn cbp_wf(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Takes a string input. The test gives it a string schema.
#[workflow]
async fn cbp_schema_wf(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

fn string_schema() -> Value {
    json!({ "type": "string" })
}

/// A deliverer that never answers. The tests read the delivery rows only.
struct Held;

impl CompletionCallbackDeliverer for Held {
    fn deliver<'a>(
        &'a self,
        _target_url: &'a str,
        _body: &'a [u8],
        _headers: &'a [(&'static str, String)],
    ) -> DeliverFuture<'a> {
        Box::pin(async { DeliveryAttempt::transport_error("held".to_string()) })
    }
}

fn callbacks() -> CompletionCallbackBuilderConfig {
    CompletionCallbackBuilderConfig {
        allowlist: HostAllowlist::new().with_pattern(HOST),
        deliverer: Some(std::sync::Arc::new(Held)),
        ..CompletionCallbackBuilderConfig::default()
    }
}

fn plugin(config: CompletionCallbackBuilderConfig) -> HarvestPlugin {
    let mut schema = cbp_schema_wf_info();
    schema.input_schema = Some(string_schema);
    HarvestPlugin::new()
        .workflows(vec![cbp_wf_info(), schema])
        .completion_callbacks(config)
        .api("/harvest")
}

fn app_with(dir: &std::path::Path, config: CompletionCallbackBuilderConfig) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(plugin(config))
        .build()
}

fn app(dir: &std::path::Path) -> TestClient {
    app_with(dir, callbacks())
}

fn reply(response: &TestResponse) -> Reply {
    let header = |name: &str| response.header(name).map(str::to_owned);
    Reply {
        status: response.status.as_u16(),
        retry_after: header("retry-after"),
        execution_id: header(wire_contract::EXECUTION_ID_HEADER),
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

/// Wait until `exec` reaches `state`, or fail after 10 s.
async fn wait_state(client: &TestClient, exec: &str, state: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let answer = get(client, &format!("/workflows/{exec}")).await;
        if answer.body["execution"]["state"] == state {
            return;
        }
        assert!(Instant::now() < deadline, "timed out on {exec}: {answer:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn raw(dir: &std::path::Path) -> rusqlite::Connection {
    let raw = rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap();
    raw.busy_timeout(Duration::from_secs(5)).unwrap();
    raw
}

/// The target URLs of the delivery rows of `exec`, in index order.
fn delivery_urls(dir: &std::path::Path, exec: &str) -> Vec<String> {
    let raw = raw(dir);
    let mut stmt = raw
        .prepare(
            "SELECT target_url FROM harvest_completion_deliveries WHERE exec_id = ?1 \
             ORDER BY callback_index",
        )
        .unwrap();
    stmt.query_map([exec], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Store `value` as the per-run targets of `exec`. A source run of a test
/// gets a target that the allowlist refuses this way, as the Postgres tests
/// seed one.
fn store_targets(dir: &std::path::Path, exec: &str, value: &str) {
    raw(dir)
        .execute(
            "UPDATE harvest_executions SET completion_callbacks = ?1 WHERE exec_id = ?2",
            [value, exec],
        )
        .unwrap();
}

/// The runs of `workflow`.
async fn runs_of(client: &TestClient, workflow: &str) -> usize {
    let listed = get(client, &format!("/workflows?workflow_name={workflow}")).await;
    assert_eq!(listed.status, 200, "{listed:?}");
    listed.body.as_array().expect("a bare array").len()
}

async fn assert_replays(client: &TestClient, exec: &str) {
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    let events = handle
        .history(exec.parse().expect("an execution id"))
        .await
        .expect("history");
    let report = WorkflowReplayer::new()
        .register(vec![cbp_wf_info()])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

fn hook(path: &str) -> String {
    format!("https://{HOST}/{path}")
}

/// Start `cbp_wf` with `body`, wait for it to complete and return its id.
async fn completed(client: &TestClient, body: &Value) -> String {
    let started = post(client, "/workflows/cbp_wf/start", body).await;
    assert_eq!(started.status, 201, "{started:?}");
    let exec = started.body["execution_id"].as_str().unwrap().to_owned();
    wait_state(client, &exec, "COMPLETED").await;
    exec
}

// ── POST /workflows/{name}/start ─────────────────────────────────────────────

/// A start stores its targets, and its terminal writes one delivery row
/// for each target, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_with_callback_targets_enqueues_a_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let targets = json!([
        { "url": hook("done"), "filter": { "type": "AnyTerminal" } },
        { "url": hook("failed"), "filter": { "type": "States", "states": ["Failed"] } },
    ]);
    let exec = completed(
        &client,
        &json!({ "input": { "n": 1 }, "completion_callbacks": targets }),
    )
    .await;
    assert_eq!(delivery_urls(dir.path(), &exec), vec![hook("done")]);
    assert_replays(&client, &exec).await;
}

/// A list that does not decode is a `400` with a failed audit row, as on
/// Postgres. Nothing starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_with_malformed_callbacks_is_a_400_with_an_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let answer = post(
        &client,
        "/workflows/cbp_wf/start",
        &json!({ "input": {}, "completion_callbacks": { "url": hook("x") } }),
    )
    .await;
    wire_contract::malformed_callbacks_shape(&answer);
    let rows = audit_rows(&client, "workflow.start", "cbp_wf").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed");
    assert_eq!(rows[0]["error_summary"], "malformed completion_callbacks");
    assert_eq!(runs_of(&client, "cbp_wf").await, 0);
}

/// A target that the allowlist refuses is a `422` with a failed audit row,
/// as on Postgres. Nothing starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_with_a_refused_target_is_a_422_with_an_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let answer = post(
        &client,
        "/workflows/cbp_wf/start",
        &json!({
            "input": {},
            "completion_callbacks": [{ "url": STALE, "filter": { "type": "AnyTerminal" } }]
        }),
    )
    .await;
    wire_contract::callback_target_rejected_shape(&answer, STALE);
    let rows = audit_rows(&client, "workflow.start", "cbp_wf").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed");
    assert_eq!(
        rows[0]["error_summary"],
        "completion callback target rejected"
    );
    assert_eq!(runs_of(&client, "cbp_wf").await, 0);
}

/// The input schema check runs first, as on Postgres. A bad input with a
/// refused target answers the schema `400`.
#[tokio::test(flavor = "multi_thread")]
async fn the_input_schema_check_runs_before_the_callback_check() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let answer = post(
        &client,
        "/workflows/cbp_schema_wf/start",
        &json!({
            "input": 7,
            "completion_callbacks": [{ "url": STALE, "filter": { "type": "AnyTerminal" } }]
        }),
    )
    .await;
    assert_eq!(answer.status, 400, "{answer:?}");
    assert_ne!(answer.body["error"], "completion callback target rejected");
}

/// The default targets of the plugin join each run, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn the_default_targets_join_each_run() {
    let dir = tempfile::tempdir().unwrap();
    let config = CompletionCallbackBuilderConfig {
        default_targets: vec![CallbackTarget::new(hook("audit"), EventFilter::AnyTerminal)],
        ..callbacks()
    };
    let client = app_with(dir.path(), config);
    let exec = completed(&client, &json!({ "input": {} })).await;
    assert_eq!(delivery_urls(dir.path(), &exec), vec![hook("audit")]);
}

/// A default target that the allowlist refuses stops the build, as
/// `HarvestBuilder::try_build` refuses it on Postgres.
#[test]
#[should_panic(expected = "completion-callback default target")]
fn a_refused_default_target_stops_the_build() {
    let dir = tempfile::tempdir().unwrap();
    let config = CompletionCallbackBuilderConfig {
        default_targets: vec![CallbackTarget::new(STALE, EventFilter::AnyTerminal)],
        ..callbacks()
    };
    let _client = app_with(dir.path(), config);
}

// ── POST /workflows/{id}/fork ────────────────────────────────────────────────

/// Mirrors `a_live_fork_refuses_a_callback_target_the_policy_rejects`.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_fork_refuses_a_callback_target_the_policy_rejects() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = completed(&client, &json!({ "input": {} })).await;
    let stale = json!([{ "url": STALE, "filter": { "type": "AnyTerminal" } }]);
    store_targets(dir.path(), &source, &stale.to_string());

    let path = format!("/workflows/{source}/fork");
    let answer = post(&client, &path, &json!({ "effects": "live" })).await;
    wire_contract::callback_target_rejected_shape(&answer, STALE);
    let rows = audit_rows(&client, "workflow.fork", &source).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed");
    assert_eq!(
        rows[0]["error_summary"],
        "completion callback target no longer admissible"
    );

    store_targets(dir.path(), &source, "not json");
    let answer = post(&client, &path, &json!({ "effects": "live" })).await;
    wire_contract::unparseable_stored_callbacks_shape(&answer);
    let rows = audit_rows(&client, "workflow.fork", &source).await;
    assert_eq!(
        rows[1]["error_summary"],
        "malformed stored completion_callbacks"
    );

    let answer = post(&client, &path, &json!({})).await;
    assert_eq!(
        answer.status, 201,
        "a recorded fork sends no callback: {answer:?}"
    );
}

/// A live fork copies the targets of its source and sends them.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_fork_sends_the_targets_of_its_source() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let targets = json!([{ "url": hook("done"), "filter": { "type": "AnyTerminal" } }]);
    let source = completed(
        &client,
        &json!({ "input": {}, "completion_callbacks": targets }),
    )
    .await;
    let path = format!("/workflows/{source}/fork");
    let answer = post(&client, &path, &json!({ "effects": "live" })).await;
    assert_eq!(answer.status, 201, "{answer:?}");
    let fork = answer.body["new_exec_id"]
        .as_str()
        .expect("the fork id")
        .to_owned();
    wait_state(&client, &fork, "COMPLETED").await;
    assert_eq!(delivery_urls(dir.path(), &fork), vec![hook("done")]);
    assert_replays(&client, &fork).await;
}

// ── POST /workflows/{id}/rerun ───────────────────────────────────────────────

/// Mirrors `rerun_rejects_a_cloned_completion_callback_no_longer_allowlisted`.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_rejects_a_cloned_completion_callback_no_longer_allowlisted() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = completed(&client, &json!({ "input": {} })).await;
    let stale = json!([{ "url": STALE, "filter": { "type": "AnyTerminal" } }]);
    store_targets(dir.path(), &source, &stale.to_string());

    let path = format!("/workflows/{source}/rerun");
    let answer = post(&client, &path, &json!({})).await;
    wire_contract::callback_target_rejected_shape(&answer, STALE);
    assert_eq!(runs_of(&client, "cbp_wf").await, 1, "nothing starts");
    let rows = audit_rows(&client, "workflow.rerun", &source).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed");
    assert_eq!(
        rows[0]["error_summary"],
        "completion callback target no longer admissible"
    );

    store_targets(dir.path(), &source, "not json");
    let answer = post(&client, &path, &json!({})).await;
    wire_contract::unparseable_stored_callbacks_shape(&answer);
    let rows = audit_rows(&client, "workflow.rerun", &source).await;
    assert_eq!(
        rows[1]["error_summary"],
        "malformed stored completion_callbacks"
    );
}

/// Mirrors `rerun_with_no_completion_callbacks_is_unaffected`. A rerun of
/// a run with targets copies them.
#[tokio::test(flavor = "multi_thread")]
async fn rerun_with_no_completion_callbacks_is_unaffected() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let source = completed(&client, &json!({ "input": {} })).await;
    let answer = post(&client, &format!("/workflows/{source}/rerun"), &json!({})).await;
    assert_eq!(answer.status, 201, "{answer:?}");

    let targets = json!([{ "url": hook("done"), "filter": { "type": "AnyTerminal" } }]);
    let source = completed(
        &client,
        &json!({ "input": {}, "completion_callbacks": targets }),
    )
    .await;
    let answer = post(&client, &format!("/workflows/{source}/rerun"), &json!({})).await;
    assert_eq!(answer.status, 201, "{answer:?}");
    let rerun = answer.body["execution_id"].as_str().unwrap().to_owned();
    wait_state(&client, &rerun, "COMPLETED").await;
    assert_eq!(delivery_urls(dir.path(), &rerun), vec![hook("done")]);
    assert_replays(&client, &rerun).await;
}

// ── The delivery pump ────────────────────────────────────────────────────────

/// One request to a local target: the body and the signature header.
type Request = (Vec<u8>, Option<String>);

/// What a local target received.
#[derive(Clone, Default)]
struct Received(std::sync::Arc<std::sync::Mutex<Vec<Request>>>);

impl Received {
    fn count(&self) -> usize {
        self.0.lock().unwrap().len()
    }
}

/// Serve a target on loopback that answers `status` to each POST of
/// `/hook`. Returns its URL.
async fn local_target(status: u16, received: Received) -> String {
    use autumn_web::reexports::axum;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the target");
    let port = listener.local_addr().expect("an address").port();
    let app = axum::Router::new().route(
        "/hook",
        axum::routing::post(
            move |headers: axum::http::HeaderMap, body: axum::body::Bytes| {
                let received = received.clone();
                async move {
                    let signature = headers
                        .get("x-harvest-signature")
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    received.0.lock().unwrap().push((body.to_vec(), signature));
                    axum::http::StatusCode::from_u16(status).expect("a status")
                }
            },
        ),
    );
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("the target serves");
    });
    format!("http://localhost:{port}/hook")
}

/// A config that allows plain HTTP to `localhost`, signs with `secret` and
/// sends with the HTTP deliverer of the plugin.
fn loopback(secret: &[u8]) -> CompletionCallbackBuilderConfig {
    CompletionCallbackBuilderConfig {
        allowlist: HostAllowlist::new().with_pattern("localhost"),
        allow_http: true,
        secret: Some(autumn_harvest::completion_callback::CallbackSecret::new(
            secret.to_vec(),
        )),
        retry_policy: autumn_harvest::policy::RetryPolicy::exponential(3, Duration::from_secs(60)),
        ..CompletionCallbackBuilderConfig::default()
    }
}

/// The state of the one delivery row of `exec`.
fn delivery_state(dir: &std::path::Path, exec: &str) -> Option<String> {
    raw(dir)
        .query_row(
            "SELECT state FROM harvest_completion_deliveries WHERE exec_id = ?1",
            [exec],
            |row| row.get(0),
        )
        .ok()
}

/// Wait until the delivery row of `exec` reaches `state`, or fail after
/// 10 s.
async fn wait_delivery(dir: &std::path::Path, exec: &str, state: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while delivery_state(dir, exec).as_deref() != Some(state) {
        assert!(
            Instant::now() < deadline,
            "the delivery of {exec} never reached {state}: {:?}",
            delivery_state(dir, exec)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The pump of the plugin posts a signed callback to a local target with
/// the HTTP deliverer. It then marks the row `DELIVERED`, as the Postgres
/// scanner does.
#[tokio::test(flavor = "multi_thread")]
async fn the_pump_posts_a_signed_callback_to_a_local_target() {
    let dir = tempfile::tempdir().unwrap();
    let received = Received::default();
    let target = local_target(204, received.clone()).await;
    let client = app_with(dir.path(), loopback(b"pump-secret"));
    let exec = completed(
        &client,
        &json!({
            "input": { "order": 7 },
            "completion_callbacks": [{ "url": target, "filter": { "type": "AnyTerminal" } }]
        }),
    )
    .await;
    wait_delivery(dir.path(), &exec, "DELIVERED").await;

    let requests = received.0.lock().unwrap().clone();
    assert_eq!(requests.len(), 1, "one POST");
    let (body, signature) = &requests[0];
    let envelope: Value = serde_json::from_slice(body).expect("a JSON body");
    assert_eq!(envelope["execution_id"], json!(exec));
    assert_eq!(envelope["state"], json!("COMPLETED"));
    assert_eq!(envelope["result"], json!({ "order": 7 }));
    let expected = autumn_harvest::completion_callback::sign(
        &autumn_harvest::completion_callback::CallbackSecret::new(b"pump-secret".to_vec()),
        body,
    );
    assert_eq!(signature.as_deref(), Some(expected.as_str()));
    assert_replays(&client, &exec).await;
}

/// A target that answers 400 dead-letters the delivery at once, with a
/// `CALLBACK` dead letter, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_permanent_4xx_from_the_target_dead_letters_the_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let received = Received::default();
    let target = local_target(400, received.clone()).await;
    let client = app_with(dir.path(), loopback(b"pump-secret"));
    let exec = completed(
        &client,
        &json!({
            "input": {},
            "completion_callbacks": [{ "url": target, "filter": { "type": "AnyTerminal" } }]
        }),
    )
    .await;
    wait_delivery(dir.path(), &exec, "FAILED").await;
    assert_eq!(received.count(), 1, "a 400 goes out once");
    let (task_type, queue): (String, String) = raw(dir.path())
        .query_row(
            "SELECT task_type, queue_name FROM harvest_dead_letters WHERE exec_id = ?1",
            [&exec],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .expect("a dead letter");
    assert_eq!(task_type, "CALLBACK");
    assert_eq!(queue, "completion-callback");
}

/// A deliverer that never answers. It counts its calls.
#[derive(Default)]
struct Hang(std::sync::atomic::AtomicUsize);

impl CompletionCallbackDeliverer for Hang {
    fn deliver<'a>(
        &'a self,
        _target_url: &'a str,
        _body: &'a [u8],
        _headers: &'a [(&'static str, String)],
    ) -> DeliverFuture<'a> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(std::future::pending())
    }
}

/// The pump sends off the driver. A target that never answers holds the
/// pump, and the driver keeps driving other runs.
#[tokio::test(flavor = "multi_thread")]
async fn the_driver_keeps_driving_while_a_target_hangs() {
    let dir = tempfile::tempdir().unwrap();
    let hang = std::sync::Arc::new(Hang::default());
    let config = CompletionCallbackBuilderConfig {
        deliverer: Some(hang.clone()),
        ..callbacks()
    };
    let client = app_with(dir.path(), config);
    let targets = json!([{ "url": hook("slow"), "filter": { "type": "AnyTerminal" } }]);
    let held = completed(
        &client,
        &json!({ "input": {}, "completion_callbacks": targets }),
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while hang.0.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        assert!(Instant::now() < deadline, "the pump never sent");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        delivery_state(dir.path(), &held).as_deref(),
        Some("INFLIGHT")
    );

    for n in 0..3 {
        completed(&client, &json!({ "input": { "n": n } })).await;
    }
    assert_eq!(
        delivery_state(dir.path(), &held).as_deref(),
        Some("INFLIGHT")
    );
}
