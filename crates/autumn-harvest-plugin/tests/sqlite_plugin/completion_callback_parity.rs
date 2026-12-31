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

/// A deliverer whose attempt never ends. A claimed row stays in flight, so
/// the pump never fails it and never dead-letters it again.
struct Parked;

impl CompletionCallbackDeliverer for Parked {
    fn deliver<'a>(
        &'a self,
        _target_url: &'a str,
        _body: &'a [u8],
        _headers: &'a [(&'static str, String)],
    ) -> DeliverFuture<'a> {
        Box::pin(std::future::pending())
    }
}

/// A deliverer that answers `200` and counts its calls.
#[derive(Default)]
struct Delivered(std::sync::atomic::AtomicUsize);

impl CompletionCallbackDeliverer for Delivered {
    fn deliver<'a>(
        &'a self,
        _target_url: &'a str,
        _body: &'a [u8],
        _headers: &'a [(&'static str, String)],
    ) -> DeliverFuture<'a> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { DeliveryAttempt::success(200) })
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

/// An app whose pump sends each due delivery to `deliverer`.
fn delivering_app(dir: &std::path::Path, deliverer: &std::sync::Arc<Delivered>) -> TestClient {
    app_with(
        dir,
        CompletionCallbackBuilderConfig {
            allowlist: HostAllowlist::new().with_pattern(HOST),
            deliverer: Some(deliverer.clone()),
            ..CompletionCallbackBuilderConfig::default()
        },
    )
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

// ── Retention and erasure of the callback rows ──────────────────────────────

/// The app of `config`, with the retention `retention`.
fn app_with_retention(
    dir: &std::path::Path,
    config: CompletionCallbackBuilderConfig,
    retention: autumn_harvest::RetentionConfig,
) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(plugin(config).retention(retention))
        .build()
}

/// A retention of `max_age_secs`, with no tick of its own in the test.
fn retention(max_age_secs: u64) -> autumn_harvest::RetentionConfig {
    autumn_harvest::RetentionConfig {
        max_age_secs: Some(max_age_secs),
        tick_interval_secs: 3600,
        ..autumn_harvest::RetentionConfig::default()
    }
}

/// Ask for a retention pass, and wait for the end of a pass that started
/// after `since`. Returns the status of that pass.
async fn run_pass_after(client: &TestClient, since: jiff::Timestamp) -> Value {
    let queued = post(client, "/admin/retention/run-now", &json!({})).await;
    assert_eq!(queued.status, 200, "{queued:?}");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = get(client, "/admin/retention").await;
        let ran_at = status.body["per_shard"][0]["ran_at"]
            .as_str()
            .and_then(|at| at.parse::<jiff::Timestamp>().ok());
        if ran_at.is_some_and(|at| at > since) {
            return status.body;
        }
        assert!(Instant::now() < deadline, "no pass ran: {status:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Insert one delivery row of `exec` in `state`, with `payload`. It has made
/// 2 attempts, and its next attempt is due far in the future, so the pump
/// never claims it. Returns its id.
fn seed_delivery(dir: &std::path::Path, exec: &str, state: &str, payload: &Value) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    raw(dir)
        .execute(
            "INSERT INTO harvest_completion_deliveries \
               (id, exec_id, callback_index, workflow_name, workflow_id, target_url, \
                event_filter, terminal_state, payload, state, attempt, max_attempts, \
                retry_policy, next_attempt_at, created_at_us, updated_at_us) \
             VALUES (?1, ?2, 0, 'cbp_wf', 'cbp', 'https://hook.example/hook', \
                     '{\"type\":\"AnyTerminal\"}', 'COMPLETED', ?3, ?4, 2, 5, '{}', \
                     4102444800000, 0, 0)",
            rusqlite::params![id, exec, payload.to_string(), state],
        )
        .unwrap();
    id
}

/// Insert a dead letter of `exec` with `task_type` and `input`. Returns its
/// id.
fn seed_dead_letter(dir: &std::path::Path, exec: &str, task_type: &str, input: &Value) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    raw(dir)
        .execute(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, input_json, error, \
                attempts, failed_at) \
             VALUES (?1, ?2, 'completion-callback', ?3, ?4, ?5, 'exhausted', 10, 0)",
            rusqlite::params![
                id,
                uuid::Uuid::new_v4().to_string(),
                task_type,
                exec,
                input.to_string()
            ],
        )
        .unwrap();
    id
}

/// The count of rows of `table` with the id `id`.
fn rows_with_id(dir: &std::path::Path, table: &str, id: &str) -> i64 {
    raw(dir)
        .query_row(
            &format!("SELECT COUNT(*) FROM {table} WHERE id = ?1"),
            [id],
            |row| row.get(0),
        )
        .unwrap()
}

/// The stored JSON of `column` of the row `id` of `table`.
fn stored(dir: &std::path::Path, table: &str, column: &str, id: &str) -> Value {
    let text: String = raw(dir)
        .query_row(
            &format!("SELECT {column} FROM {table} WHERE id = ?1"),
            [id],
            |row| row.get(0),
        )
        .unwrap();
    serde_json::from_str(&text).unwrap()
}

/// Mirrors `retention_preserves_a_failed_callback_delivery_and_its_dead_letter`.
///
/// A pass removes the run. Its `FAILED` delivery and its `CALLBACK` dead
/// letter stay, and `GET /dead-letters` still lists the dead letter.
#[tokio::test(flavor = "multi_thread")]
async fn retention_preserves_a_failed_callback_delivery_and_its_dead_letter() {
    let dir = tempfile::tempdir().unwrap();
    let received = Received::default();
    let target = local_target(400, received).await;
    let client = app_with_retention(dir.path(), loopback(b"pump-secret"), retention(1));
    let exec = completed(
        &client,
        &json!({
            "input": {},
            "completion_callbacks": [{ "url": target, "filter": { "type": "AnyTerminal" } }]
        }),
    )
    .await;
    wait_delivery(dir.path(), &exec, "FAILED").await;
    assert_replays(&client, &exec).await;
    // The age counts on the real clock, from the close of the run.
    tokio::time::sleep(Duration::from_millis(1500)).await;

    let status = run_pass_after(&client, jiff::Timestamp::now()).await;

    assert_eq!(status["per_shard"][0]["deleted_count"], 1, "{status}");
    assert_eq!(
        get(&client, &format!("/workflows/{exec}")).await.status,
        404
    );
    assert_eq!(
        delivery_state(dir.path(), &exec).as_deref(),
        Some("FAILED"),
        "a FAILED delivery survives the retention of its run"
    );
    let listed = get(&client, "/dead-letters").await;
    assert_eq!(listed.status, 200, "{listed:?}");
    let callbacks = listed.body["items"]
        .as_array()
        .or_else(|| listed.body.as_array())
        .expect("a list of dead letters")
        .iter()
        .filter(|row| row["task_type"] == "CALLBACK")
        .count();
    assert_eq!(callbacks, 1, "its CALLBACK dead letter stays listed");
}

/// Mirrors `retention_reclaims_an_orphaned_delivered_completion_delivery`.
///
/// A pass deletes a `DELIVERED` row whose run is gone. A `FAILED` orphan
/// stays for a redrive, and the `DELIVERED` row of a kept run stays.
#[tokio::test(flavor = "multi_thread")]
async fn retention_reclaims_an_orphaned_delivered_completion_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_with_retention(dir.path(), callbacks(), retention(7 * 24 * 60 * 60));
    let kept = completed(&client, &json!({ "input": {} })).await;
    let orphan_delivered = seed_delivery(
        dir.path(),
        &uuid::Uuid::new_v4().to_string(),
        "DELIVERED",
        &json!({}),
    );
    let orphan_failed = seed_delivery(
        dir.path(),
        &uuid::Uuid::new_v4().to_string(),
        "FAILED",
        &json!({}),
    );
    let kept_delivered = seed_delivery(dir.path(), &kept, "DELIVERED", &json!({}));

    run_pass_after(&client, jiff::Timestamp::now()).await;

    let table = "harvest_completion_deliveries";
    assert_eq!(rows_with_id(dir.path(), table, &orphan_delivered), 0);
    assert_eq!(rows_with_id(dir.path(), table, &orphan_failed), 1);
    assert_eq!(rows_with_id(dir.path(), table, &kept_delivered), 1);
    assert_replays(&client, &kept).await;
}

/// Mirrors `erase_tombstones_pii_in_a_pending_completion_delivery_without_touching_its_schedule`.
#[tokio::test(flavor = "multi_thread")]
async fn erase_tombstones_pii_in_a_pending_completion_delivery_without_touching_its_schedule() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let pii = "bob@example.com";
    let exec = completed(&client, &json!({ "input": { "email": pii } })).await;
    assert_replays(&client, &exec).await;
    let delivery = seed_delivery(
        dir.path(),
        &exec,
        "PENDING",
        &json!({ "state": "COMPLETED", "result": { "email": pii } }),
    );
    let schedule = |dir: &std::path::Path| -> (String, i64, i64) {
        raw(dir)
            .query_row(
                "SELECT state, attempt, next_attempt_at FROM harvest_completion_deliveries \
                 WHERE id = ?1",
                [&delivery],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap()
    };
    let before = schedule(dir.path());

    let erased = post(
        &client,
        &format!("/workflows/{exec}/erase-payloads"),
        &json!({ "reason": "GDPR Art. 17 DSR-002" }),
    )
    .await;

    assert_eq!(erased.status, 200, "{erased:?}");
    assert_eq!(
        erased.body["completion_deliveries_scrubbed"], 1,
        "{erased:?}"
    );
    let payload = stored(
        dir.path(),
        "harvest_completion_deliveries",
        "payload",
        &delivery,
    );
    assert!(!payload.to_string().contains(pii), "{payload}");
    assert_eq!(
        schedule(dir.path()),
        before,
        "the erasure leaves the schedule alone"
    );
}

/// Mirrors `erase_tombstones_pii_in_a_callback_dead_letter_row`. The
/// activity dead letter of another run keeps its input.
#[tokio::test(flavor = "multi_thread")]
async fn erase_tombstones_pii_in_a_callback_dead_letter_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let pii = "carol@example.com";
    let exec = completed(&client, &json!({ "input": { "email": pii } })).await;
    let other = completed(&client, &json!({ "input": { "n": 2 } })).await;
    let envelope = json!({ "state": "COMPLETED", "result": { "email": pii } });
    seed_delivery(dir.path(), &exec, "FAILED", &envelope);
    let letter = seed_dead_letter(dir.path(), &exec, "CALLBACK", &envelope);
    let unrelated = json!({ "email": "unrelated@example.com" });
    let other_letter = seed_dead_letter(dir.path(), &other, "ACTIVITY", &unrelated);

    let erased = post(
        &client,
        &format!("/workflows/{exec}/erase-payloads"),
        &json!({ "reason": "GDPR Art. 17 DSR-003" }),
    )
    .await;

    assert_eq!(erased.status, 200, "{erased:?}");
    assert_eq!(erased.body["dead_letters_scrubbed"], 1, "{erased:?}");
    assert_eq!(
        stored(dir.path(), "harvest_dead_letters", "input_json", &letter),
        json!({ "_harvest_erased": true })
    );
    assert_eq!(
        stored(
            dir.path(),
            "harvest_dead_letters",
            "input_json",
            &other_letter
        ),
        unrelated
    );
}

/// An archiver that keeps nothing and never fails.
struct Discard;

impl autumn_harvest::HistoryArchiver for Discard {
    fn archive(
        &self,
        _doc: &autumn_harvest::history_export::HistoryExportDocument,
    ) -> autumn_harvest::retention::ArchiverFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}

/// A pass with a history archiver reclaims an orphaned `DELIVERED` row
/// too, as each Postgres tick does with or without an archiver.
#[tokio::test(flavor = "multi_thread")]
async fn an_archiving_retention_pass_reclaims_an_orphaned_delivered_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let client = TestApp::new()
        .config(super::config(dir.path()))
        .profile("dev")
        .plugin(
            plugin(callbacks())
                .retention(retention(7 * 24 * 60 * 60))
                .history_archiver(Discard),
        )
        .build();
    let orphan = seed_delivery(
        dir.path(),
        &uuid::Uuid::new_v4().to_string(),
        "DELIVERED",
        &json!({}),
    );

    let status = run_pass_after(&client, jiff::Timestamp::now()).await;

    assert_eq!(
        status["per_shard"][0]["last_error"],
        Value::Null,
        "{status}"
    );
    assert_eq!(
        rows_with_id(dir.path(), "harvest_completion_deliveries", &orphan),
        0
    );
}

// ── GET /workflows/{id}/completion-deliveries and the redrive ────────────────

/// An app with no callback config, so no pump changes a seeded row.
fn plain_app(dir: &std::path::Path) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(vec![cbp_wf_info()])
                .api("/harvest"),
        )
        .build()
}

/// One seeded delivery row for the route tests.
#[derive(Clone, Copy)]
struct RouteSeed<'a> {
    exec: &'a str,
    index: i64,
    url: &'a str,
    state: &'a str,
    attempt: i64,
    max_attempts: i64,
    last_status: Option<i64>,
    last_error: Option<&'a str>,
}

/// Insert the delivery row of `seed`. Returns its id.
fn seed_route_delivery(dir: &std::path::Path, seed: &RouteSeed<'_>) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    raw(dir)
        .execute(
            "INSERT INTO harvest_completion_deliveries \
               (id, exec_id, callback_index, workflow_name, workflow_id, target_url, \
                event_filter, terminal_state, payload, state, attempt, max_attempts, \
                retry_policy, next_attempt_at, last_status, last_error, created_at_us, \
                updated_at_us) \
             VALUES (?1, ?2, ?3, 'cbp_wf', 'cbp', ?4, '{\"type\":\"AnyTerminal\"}', \
                     'COMPLETED', '{}', ?5, ?6, ?7, '{}', 1767225600000, ?8, ?9, \
                     1767225600000000, 1767225600000000)",
            rusqlite::params![
                id,
                seed.exec,
                seed.index,
                seed.url,
                seed.state,
                seed.attempt,
                seed.max_attempts,
                seed.last_status,
                seed.last_error
            ],
        )
        .unwrap();
    id
}

/// A `FAILED` row of `exec` with one attempt of one, and its `CALLBACK`
/// dead letter. Returns the delivery id.
fn seed_failed_delivery(dir: &std::path::Path, exec: &str) -> String {
    let id = seed_route_delivery(
        dir,
        &RouteSeed {
            exec,
            index: 0,
            url: "https://hook.example/done",
            state: "FAILED",
            attempt: 1,
            max_attempts: 1,
            last_status: Some(503),
            last_error: Some("HTTP 503"),
        },
    );
    raw(dir)
        .execute(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, input_json, error, \
                attempts, failed_at) \
             VALUES (?1, ?2, 'completion-callback', 'CALLBACK', ?3, '{}', 'exhausted', 1, 0)",
            rusqlite::params![uuid::Uuid::new_v4().to_string(), id, exec],
        )
        .unwrap();
    id
}

/// The dead letters of the delivery `delivery`.
fn callback_dead_letters(dir: &std::path::Path, delivery: &str) -> i64 {
    raw(dir)
        .query_row(
            "SELECT COUNT(*) FROM harvest_dead_letters WHERE original_task_id = ?1",
            [delivery],
            |row| row.get(0),
        )
        .unwrap()
}

fn deliveries_path(exec: &str) -> String {
    format!("/workflows/{exec}/completion-deliveries")
}

fn redrive_path(exec: &str, delivery: &str) -> String {
    format!("/workflows/{exec}/completion-deliveries/{delivery}/redrive")
}

/// Mirrors `the_list_holds_the_rows_in_callback_index_order` of
/// `completion_deliveries_integration.rs`.
#[tokio::test(flavor = "multi_thread")]
async fn the_list_holds_the_rows_in_callback_index_order() {
    let dir = tempfile::tempdir().unwrap();
    let client = plain_app(dir.path());
    let exec = completed(&client, &json!({ "input": {} })).await;
    let base = RouteSeed {
        exec: &exec,
        index: 1,
        url: "https://hook.example/other",
        state: "DELIVERED",
        attempt: 1,
        max_attempts: 3,
        last_status: Some(200),
        last_error: None,
    };
    let second = seed_route_delivery(dir.path(), &base);
    let first = seed_route_delivery(
        dir.path(),
        &RouteSeed {
            index: 0,
            url: "https://hook.example/done",
            state: "PENDING",
            attempt: 0,
            last_status: None,
            ..base
        },
    );
    // The driver runs the delivery pump at each tick. A due `PENDING` row
    // would change under the read, so this row is due only in 2100.
    raw(dir.path())
        .execute(
            "UPDATE harvest_completion_deliveries SET next_attempt_at = 4102444800000 \
             WHERE id = ?1",
            [&first],
        )
        .unwrap();

    let listed = get(&client, &deliveries_path(&exec)).await;
    assert_eq!(listed.status, 200, "{listed:?}");
    let rows = listed.body.as_array().expect("a bare array");
    assert_eq!(rows.len(), 2, "{listed:?}");
    assert_eq!(wire_contract::completion_delivery_shape(&rows[0]), first);
    assert_eq!(wire_contract::completion_delivery_shape(&rows[1]), second);
    assert_eq!(rows[0]["callback_index"], 0);
    assert_eq!(rows[0]["target_url"], "https://hook.example/done");
    assert_eq!(rows[0]["next_attempt_at"], "2100-01-01T00:00:00Z");
    assert_eq!(rows[0]["created_at"], "2026-01-01T00:00:00Z");
    assert!(rows[0].get("last_status").is_none(), "{listed:?}");
    assert_eq!(rows[1]["last_status"], 200);
    assert_replays(&client, &exec).await;
}

/// Mirrors `the_list_of_an_unknown_run_is_an_empty_200`.
#[tokio::test(flavor = "multi_thread")]
async fn the_list_of_an_unknown_run_is_an_empty_200() {
    let dir = tempfile::tempdir().unwrap();
    let client = plain_app(dir.path());
    let unknown = uuid::Uuid::new_v4().to_string();
    let listed = get(&client, &deliveries_path(&unknown)).await;
    assert_eq!(listed.status, 200, "{listed:?}");
    assert_eq!(listed.body, json!([]));
    let bad = get(&client, &deliveries_path("not-a-uuid")).await;
    assert_eq!(bad.status, 400, "{bad:?}");
}

/// Mirrors `a_redrive_resets_a_failed_row_and_clears_its_dead_letter`.
#[tokio::test(flavor = "multi_thread")]
async fn a_redrive_resets_a_failed_row_and_clears_its_dead_letter() {
    let dir = tempfile::tempdir().unwrap();
    // The pump can claim the redriven row at once. A parked attempt keeps it
    // in flight, so no second failure writes a new dead letter.
    let parked = CompletionCallbackBuilderConfig {
        deliverer: Some(std::sync::Arc::new(Parked)),
        ..callbacks()
    };
    let client = app_with(dir.path(), parked);
    let exec = completed(&client, &json!({ "input": {} })).await;
    let delivery = seed_failed_delivery(dir.path(), &exec);
    assert_eq!(callback_dead_letters(dir.path(), &delivery), 1);

    let redriven = post(&client, &redrive_path(&exec, &delivery), &json!({})).await;
    wire_contract::redrive_response_shape(&redriven, &exec, &delivery, "redriven");

    let listed = get(&client, &deliveries_path(&exec)).await;
    let row = &listed.body[0];
    wire_contract::completion_delivery_shape(row);
    // `PENDING` with attempt 1, or claimed by the pump with attempt 2.
    let claimed = row["state"] == "INFLIGHT";
    assert!(claimed || row["state"] == "PENDING", "{row}");
    assert_eq!(row["attempt"], if claimed { 2 } else { 1 }, "{row}");
    assert_eq!(row["max_attempts"], 2, "{row}");
    assert!(row.get("last_status").is_none(), "{row}");
    assert!(row.get("last_error").is_none(), "{row}");
    assert_eq!(callback_dead_letters(dir.path(), &delivery), 0);

    let rows = audit_rows(&client, "completion_callback.redrive", &delivery).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded", "{rows:?}");
    assert_eq!(rows[0]["actor"], ACTOR, "{rows:?}");
    assert_replays(&client, &exec).await;
}

/// The delivery rows of `exec`, once the first row is in `state`.
async fn wait_for_delivery_state(client: &TestClient, exec: &str, state: &str) -> Vec<Value> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let listed = get(client, &deliveries_path(exec)).await;
        let rows = listed.body.as_array().cloned().unwrap_or_default();
        if rows.first().is_some_and(|row| row["state"] == state) {
            return rows;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the delivery never reached {state}: {listed:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

/// Mirrors `a_redrive_of_an_unknown_delivery_is_a_404_with_a_failed_audit_row`.
#[tokio::test(flavor = "multi_thread")]
async fn a_redrive_of_an_unknown_delivery_is_a_404_with_a_failed_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = plain_app(dir.path());
    let exec = uuid::Uuid::new_v4().to_string();
    let delivery = uuid::Uuid::new_v4().to_string();
    let answer = post(&client, &redrive_path(&exec, &delivery), &json!({})).await;
    wire_contract::redrive_unknown_delivery_shape(&answer, &delivery);
    let rows = audit_rows(&client, "completion_callback.redrive", &delivery).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed", "{rows:?}");
    assert_eq!(
        rows[0]["error_summary"],
        format!("unknown delivery_id: {delivery}"),
        "{rows:?}"
    );
}

/// Mirrors `a_redrive_of_the_delivery_of_another_run_is_a_404`.
#[tokio::test(flavor = "multi_thread")]
async fn a_redrive_of_the_delivery_of_another_run_is_a_404() {
    let dir = tempfile::tempdir().unwrap();
    let client = plain_app(dir.path());
    let exec = completed(&client, &json!({ "input": {} })).await;
    let delivery = seed_failed_delivery(dir.path(), &exec);
    let other = uuid::Uuid::new_v4().to_string();
    let answer = post(&client, &redrive_path(&other, &delivery), &json!({})).await;
    wire_contract::redrive_unknown_delivery_shape(&answer, &delivery);
    let listed = get(&client, &deliveries_path(&exec)).await;
    assert_eq!(listed.body[0]["state"], "FAILED", "{listed:?}");
    assert_eq!(callback_dead_letters(dir.path(), &delivery), 1);
    let rows = audit_rows(&client, "completion_callback.redrive", &delivery).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed", "{rows:?}");
}

/// Mirrors `a_redrive_of_a_delivery_that_is_not_failed_is_refused`.
#[tokio::test(flavor = "multi_thread")]
async fn a_redrive_of_a_delivery_that_is_not_failed_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let client = plain_app(dir.path());
    let exec = completed(&client, &json!({ "input": {} })).await;
    let delivery = seed_route_delivery(
        dir.path(),
        &RouteSeed {
            exec: &exec,
            index: 0,
            url: "https://hook.example/done",
            state: "DELIVERED",
            attempt: 1,
            max_attempts: 3,
            last_status: Some(200),
            last_error: None,
        },
    );
    let answer = post(&client, &redrive_path(&exec, &delivery), &json!({})).await;
    wire_contract::redrive_response_shape(&answer, &exec, &delivery, "not_failed");
    assert_eq!(answer.body["current_state"], "DELIVERED");
    let rows = audit_rows(&client, "completion_callback.redrive", &delivery).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed", "{rows:?}");
    assert_eq!(
        rows[0]["error_summary"],
        format!("completion delivery {delivery} is DELIVERED, not FAILED"),
        "{rows:?}"
    );
}

/// Mirrors `an_unparseable_delivery_id_is_a_404_with_no_audit_row`.
#[tokio::test(flavor = "multi_thread")]
async fn an_unparseable_delivery_id_is_a_404_with_no_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = plain_app(dir.path());
    let exec = uuid::Uuid::new_v4().to_string();
    let answer = post(&client, &redrive_path(&exec, "not-a-uuid"), &json!({})).await;
    wire_contract::redrive_unknown_delivery_shape(&answer, "not-a-uuid");
    assert_eq!(
        audit_rows(&client, "completion_callback.redrive", "not-a-uuid").await,
        Vec::<Value>::new()
    );
    let delivery = uuid::Uuid::new_v4().to_string();
    let bad = post(&client, &redrive_path("not-a-uuid", &delivery), &json!({})).await;
    assert_eq!(bad.status, 400, "{bad:?}");
}

/// The single DLQ replay of a `CALLBACK` dead letter redrives its delivery,
/// as on Postgres. It answers the delivery id as the task id.
#[tokio::test(flavor = "multi_thread")]
async fn the_dlq_replay_of_a_callback_dead_letter_redrives_its_delivery() {
    let dir = tempfile::tempdir().unwrap();
    let deliverer = std::sync::Arc::new(Delivered::default());
    let client = delivering_app(dir.path(), &deliverer);
    let exec = completed(&client, &json!({ "input": {} })).await;
    let delivery = seed_failed_delivery(dir.path(), &exec);
    let letter: String = raw(dir.path())
        .query_row(
            "SELECT id FROM harvest_dead_letters WHERE original_task_id = ?1",
            [&delivery],
            |row| row.get(0),
        )
        .unwrap();
    let answer = post(
        &client,
        &format!("/dead-letters/{letter}/replay"),
        &json!({}),
    )
    .await;
    assert_eq!(answer.status, 202, "{answer:?}");
    assert_eq!(answer.body["task_id"], delivery.as_str(), "{answer:?}");
    // The replay makes the row due, and the pump sends it at its next turn.
    let listed = wait_for_delivery_state(&client, &exec, "DELIVERED").await;
    assert_eq!(listed[0]["attempt"], 2, "{listed:?}");
    assert_eq!(callback_dead_letters(dir.path(), &delivery), 0);
    assert_eq!(
        deliverer.0.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "the pump sends the replayed row once"
    );
}
