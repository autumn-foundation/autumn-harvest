//! The Vantage schedule, DAG, timeline, action and dead-letter pages on
//! SQLite.
//!
//! Each test is the twin of a test of `ui_integration.rs` of the same name.
//! Each page calls the shared Postgres render functions, so the two backends
//! serve the same markup. One file is one shard: shard `0`. The slot-mode
//! twin of `ui_schedules_multi_shard` is in
//! `sqlite_plugin_slots/ui_parity.rs`.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::{Duration, Instant};

use autumn_harvest::audit::OP_DAG_RETRY;
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient, TestResponse};
use serde_json::{Value, json};

/// Completes at once with its input.
#[workflow]
async fn ui_payment(_ctx: &WorkflowContext, n: Value) -> Result<Value, String> {
    Ok(n)
}

/// Completes at once with its input.
#[workflow]
async fn ui_invoice(_ctx: &WorkflowContext, n: Value) -> Result<Value, String> {
    Ok(n)
}

/// Completes at once with its input.
#[workflow]
async fn ui_report(_ctx: &WorkflowContext, n: Value) -> Result<Value, String> {
    Ok(n)
}

/// Waits for `go`, so it stays `RUNNING`.
#[workflow]
async fn invoice_workflow(ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Waits for `go`, so it stays `RUNNING`.
#[workflow]
async fn settlement_workflow(ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Waits for the answer of one tool approval, then returns it.
#[workflow]
async fn ui_approval_wait(ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    ctx.wait_for_signal("tool_approval:0:0:c1")
        .await
        .map_err(|e| e.to_string())
}

/// An update of `invoice_workflow`. It echoes its request.
#[update(workflow = "invoice_workflow")]
async fn bump(_ctx: &WorkflowContext, req: Value) -> Result<Value, String> {
    Ok(req)
}

/// The attempts of `ui_charge_card`. Only the timeline test runs it.
static CHARGE_ATTEMPTS: AtomicU32 = AtomicU32::new(0);

/// Fails on its first two attempts, then completes.
#[activity(retry = RetryPolicy::fixed(3, Duration::from_millis(10)).with_jitter(autumn_harvest::policy::JitterPolicy::None))]
async fn charge_card(_ctx: &ActivityContext, _n: Value) -> Result<Value, String> {
    if CHARGE_ATTEMPTS.fetch_add(1, Ordering::SeqCst) < 2 {
        return Err("transient failure".to_owned());
    }
    Ok(Value::Null)
}

/// Runs `charge_card` with retries, then the `wait_gate` timer, then waits
/// for `go`.
#[workflow]
async fn ui_timed(ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    let _: Value = ctx
        .execute_activity(&charge_card_info(), json!(1))
        .await
        .map_err(|e| e.to_string())?;
    ctx.timer("wait_gate", 1).await.map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

#[activity]
async fn ui_step_a(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!(1))
}

/// Whether `ui_step_b` fails. Only the DAG tests read it.
static STEP_B_FAILS: AtomicBool = AtomicBool::new(true);

/// Held by each test that sets [`STEP_B_FAILS`]. The tests run in parallel,
/// so a retry must not see the flag of another test.
static STEP_B_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[activity]
async fn ui_step_b(_ctx: &ActivityContext, n: Value) -> Result<Value, String> {
    if STEP_B_FAILS.load(Ordering::SeqCst) {
        return Err("step b is down".to_owned());
    }
    Ok(n)
}

#[activity]
async fn ui_step_c(_ctx: &ActivityContext, n: Value) -> Result<Value, String> {
    Ok(n)
}

/// `ui_step_a → ui_step_b → ui_step_c`, run on demand.
#[dag]
fn ui_linear(dag: &mut DagBuilder) {
    let a = dag.activity(ui_step_a);
    let b = dag.activity(ui_step_b).input_from(&a).retry(RetryPolicy {
        max_attempts: 1,
        ..RetryPolicy::default()
    });
    let _c = dag.activity(ui_step_c).input_from(&b);
}

/// A DAG on a nightly schedule. Its code schedule is upserted at boot.
#[dag(schedule = "0 0 3 * * *", jitter = "0s")]
fn nightly_etl(dag: &mut DagBuilder) {
    let _a = dag.activity(ui_step_a);
}

/// A DAG on an hourly schedule. Its code schedule is upserted at boot.
#[dag(schedule = "0 0 * * * *", jitter = "0s")]
fn hourly_sync(dag: &mut DagBuilder) {
    let _a = dag.activity(ui_step_a);
}

fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![
            ui_payment,
            ui_invoice,
            ui_report,
            invoice_workflow,
            settlement_workflow,
            ui_timed,
            ui_approval_wait
        ])
        .dags(dags![ui_linear, nightly_etl, hourly_sync])
        .activities(activities![charge_card, ui_step_a, ui_step_b, ui_step_c])
        .updates(updates![bump])
        .api("/harvest")
}

/// A `dev` app: every caller is an admin.
fn app(dir: &Path) -> TestClient {
    app_with(dir, "dev")
}

fn app_with(dir: &Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin())
        .build()
}

/// One answer: the status, the `Location` header and the body text.
#[derive(Debug)]
struct Page {
    status: u16,
    location: Option<String>,
    text: String,
}

impl Page {
    fn json(&self) -> Value {
        serde_json::from_str(&self.text).unwrap_or(Value::Null)
    }
}

fn page(response: &TestResponse) -> Page {
    Page {
        status: response.status.as_u16(),
        location: response.header("location").map(ToOwned::to_owned),
        text: String::from_utf8_lossy(&response.body).into_owned(),
    }
}

async fn get(client: &TestClient, path: &str) -> Page {
    page(&client.get(&format!("/harvest{path}")).send().await)
}

async fn post(client: &TestClient, path: &str, body: &Value) -> Page {
    page(
        &client
            .post(&format!("/harvest{path}"))
            .header("x-harvest-actor", "oncall@corp")
            .json(body)
            .send()
            .await,
    )
}

/// A same-origin form post, as a browser sends it.
async fn post_form(client: &TestClient, path: &str, body: &str) -> Page {
    page(
        &client
            .post(&format!("/harvest{path}"))
            .form(body)
            .send()
            .await,
    )
}

/// Start `workflow`. Return the execution id.
async fn start(client: &TestClient, workflow: &str) -> String {
    let started = post(
        client,
        &format!("/workflows/{workflow}/start"),
        &json!({ "input": 1 }),
    )
    .await;
    assert_eq!(started.status, 201, "{started:?}");
    started.json()["execution_id"].as_str().unwrap().to_owned()
}

/// Poll `path` until `done` holds for its JSON body.
async fn wait_for(client: &TestClient, path: &str, done: impl Fn(&Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let read = get(client, path).await;
        let body = read.json();
        if read.status == 200 && done(&body) {
            return body;
        }
        assert!(Instant::now() < deadline, "timed out on {path}: {read:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Poll the run `exec` until its state is `state`.
async fn wait_state(client: &TestClient, exec: &str, state: &str) {
    wait_for(client, &format!("/workflows/{exec}"), |body| {
        body["execution"]["state"] == state
    })
    .await;
}

/// Create an API schedule of `workflow`, paused or active. Return its id.
async fn schedule(client: &TestClient, workflow: &str, paused: bool) -> String {
    let created = post(
        client,
        "/admin/schedules/workflow",
        &json!({
            "workflow_name": workflow,
            "schedule_expr": "interval:3600",
            "input": 1,
            "paused": paused,
        }),
    )
    .await;
    assert_eq!(created.status, 201, "{created:?}");
    created.json()["id"].as_str().unwrap().to_owned()
}

/// The JSON schedule entry of `name`, once the list holds it.
async fn schedule_entry(client: &TestClient, name: &str) -> Value {
    let list = wait_for(client, "/admin/schedules", |body| {
        body.as_array()
            .is_some_and(|rows| rows.iter().any(|row| row["name"] == name))
    })
    .await;
    list.as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == name)
        .cloned()
        .unwrap()
}

/// Whether the schedule `id` is paused, read through the JSON route.
async fn is_paused(client: &TestClient, id: &str) -> bool {
    let read = get(client, &format!("/admin/schedules/{id}")).await;
    assert_eq!(read.status, 200, "{read:?}");
    read.json()["is_paused"].as_bool().expect("is_paused")
}

/// The audit rows of `operation`.
async fn audit_rows(client: &TestClient, operation: &str) -> Vec<Value> {
    let rows = get(client, &format!("/admin/audit?operation={operation}")).await;
    assert_eq!(rows.status, 200, "{rows:?}");
    rows.json().as_array().cloned().expect("audit rows")
}

/// Replay the history of `exec` on the core `WorkflowReplayer`.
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

// ── Schedules ────────────────────────────────────────────────────────────────

/// Twin of `ui_schedules_lists_all_rows`. Three workflow schedules and two
/// DAG schedules, paused and active, all render.
#[tokio::test(flavor = "multi_thread")]
async fn ui_schedules_lists_all_rows() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let mut ids = vec![
        schedule(&client, "ui_payment", false).await,
        schedule(&client, "ui_invoice", true).await,
        schedule(&client, "ui_report", false).await,
    ];
    for dag in ["nightly_etl", "hourly_sync"] {
        let entry = schedule_entry(&client, dag).await;
        ids.push(entry["id"].as_str().unwrap().to_owned());
    }

    let html = get(&client, "/ui/schedules").await;
    assert_eq!(html.status, 200, "{html:?}");
    let html = html.text;
    for id in &ids {
        assert!(
            html.contains(id.as_str()),
            "schedule id {id} missing: {html}"
        );
    }
    for name in ["ui_payment", "ui_invoice", "ui_report", "nightly_etl"] {
        assert!(html.contains(name), "{name} missing: {html}");
    }
    assert!(html.contains("Workflow"), "Workflow kind missing: {html}");
    assert!(html.contains("Dag"), "Dag kind missing: {html}");
    assert!(html.contains("Paused"), "paused badge missing: {html}");
    assert!(html.contains("Active"), "active badge missing: {html}");
    assert!(html.contains("schedules"), "nav link missing: {html}");
}

/// Twin of `ui_schedules_pause_action_redirects`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_schedules_pause_action_redirects() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let id = schedule(&client, "ui_payment", false).await;

    let posted = post_form(&client, &format!("/ui/schedules/{id}/pause"), "").await;
    assert_eq!(posted.status, 303, "{posted:?}");
    let location = posted.location.expect("a Location header");
    assert!(location.contains("schedules"), "{location}");
    assert!(location.contains("flash"), "{location}");
    assert!(is_paused(&client, &id).await, "the schedule is paused");

    let rows = audit_rows(&client, "schedule.pause").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["source"], "ui", "{rows:?}");
    assert_eq!(rows[0]["route_or_command"], "POST /ui/schedules/pause");

    let resumed = post_form(&client, &format!("/ui/schedules/{id}/resume"), "").await;
    assert_eq!(resumed.status, 303, "{resumed:?}");
    assert!(!is_paused(&client, &id).await, "the schedule is active");
}

/// Twin of `ui_schedules_bulk_pause_pauses_matching_rows`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_schedules_bulk_pause_pauses_matching_rows() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let a = schedule(&client, "ui_payment", false).await;
    let b = schedule(&client, "ui_invoice", false).await;
    let dag = schedule_entry(&client, "nightly_etl").await;
    let dag = dag["id"].as_str().unwrap().to_owned();

    let posted = post_form(
        &client,
        "/ui/schedules/bulk-pause",
        "kind=Workflow&paused=Active",
    )
    .await;
    assert_eq!(posted.status, 303, "{posted:?}");
    let location = posted.location.expect("a Location header");
    assert!(location.contains("schedules"), "{location}");
    assert!(is_paused(&client, &a).await, "ui_payment is paused");
    assert!(is_paused(&client, &b).await, "ui_invoice is paused");
    assert!(!is_paused(&client, &dag).await, "the DAG schedule is not");
}

/// Twin of `ui_schedules_preview_modal_renders_fire_times`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_schedules_preview_modal_renders_fire_times() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let created = post(
        &client,
        "/admin/schedules/workflow",
        &json!({
            "workflow_name": "ui_report",
            "schedule_expr": "cron:0 0 * * * *",
            "jitter_secs": 120,
            "input": 1,
        }),
    )
    .await;
    assert_eq!(created.status, 201, "{created:?}");
    let id = created.json()["id"].as_str().unwrap().to_owned();

    let html = get(&client, &format!("/ui/schedules/{id}/preview?count=3")).await;
    assert_eq!(html.status, 200, "{html:?}");
    let html = html.text;
    assert!(html.contains("Fire-time preview"), "{html}");
    assert!(html.contains("ui_report"), "{html}");
    assert!(html.contains("cron+jitter"), "{html}");
    assert!(html.contains("Jitter window"), "{html}");
    assert!(!html.contains("<script"), "{html}");
}

/// Twin of `ui_all_pages_have_schedules_nav_link`. The Workers page is not
/// served on this backend yet, so the loop leaves it out.
#[tokio::test(flavor = "multi_thread")]
async fn ui_all_pages_have_schedules_nav_link() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    for path in [
        "/ui/workflows",
        "/ui/schedules",
        "/ui/dags",
        "/ui/dead-letters",
    ] {
        let html = get(&client, path).await;
        assert_eq!(html.status, 200, "{path}: {html:?}");
        assert!(
            html.text.contains("href=\"schedules\"")
                || html.text.contains("href=\"/schedules\"")
                || html.text.contains(">Schedules<"),
            "{path} has no Schedules link: {}",
            html.text
        );
    }
}

// ── DAGs ─────────────────────────────────────────────────────────────────────

/// A failed run of `ui_linear`: `ui_step_a` completes and `ui_step_b` fails.
async fn failed_linear_run(client: &TestClient) -> String {
    STEP_B_FAILS.store(true, Ordering::SeqCst);
    let triggered = post(client, "/dags/ui_linear/trigger", &json!({})).await;
    assert_eq!(triggered.status, 201, "{triggered:?}");
    let exec = triggered.json()["execution_id"]
        .as_str()
        .unwrap()
        .to_owned();
    wait_state(client, &exec, "FAILED").await;
    exec
}

/// Twin of `ui_dag_detail_without_an_override_shows_no_marker`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_dag_detail_without_an_override_shows_no_marker() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let list = get(&client, "/ui/dags").await;
    assert_eq!(list.status, 200, "{list:?}");
    assert!(list.text.contains("nightly_etl"), "{}", list.text);
    assert!(list.text.contains("ui_linear"), "{}", list.text);

    let html = get(&client, "/ui/dags/ui_linear").await;
    assert_eq!(html.status, 200, "{html:?}");
    assert!(html.text.contains("Declared in code"), "{}", html.text);
    assert!(!html.text.contains("override-marker"), "{}", html.text);
    assert!(!html.text.contains("Operator override by"), "{}", html.text);
    let missing = get(&client, "/ui/dags/nope").await;
    assert_eq!(missing.status, 404, "{missing:?}");
}

/// Twin of `ui_dag_run_graph_renders_mixed_status_run`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_dag_run_graph_renders_mixed_status_run() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let _flag = STEP_B_LOCK.lock().await;
    let exec = failed_linear_run(&client).await;

    let html = get(&client, &format!("/ui/dags/ui_linear?run={exec}")).await;
    assert_eq!(html.status, 200, "{html:?}");
    let html = html.text;
    assert!(html.contains("<svg"), "{html}");
    for node in ["ui_step_a", "ui_step_b", "ui_step_c"] {
        assert!(html.contains(node), "{node}: {html}");
    }
    assert!(html.contains("#166534"), "succeeded fill: {html}");
    assert!(html.contains("#991b1b"), "failed fill: {html}");
    let unknown = get(
        &client,
        &format!("/ui/dags/ui_linear?run={}", ExecutionId::new()),
    )
    .await;
    assert_eq!(unknown.status, 404, "{unknown:?}");
}

/// Twin of `ui_dag_retry_commit_starts_new_run_and_audits`. The new run
/// replays on the core `WorkflowReplayer`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_dag_retry_commit_starts_new_run_and_audits() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let _flag = STEP_B_LOCK.lock().await;
    let exec = failed_linear_run(&client).await;
    let path = format!("/ui/dags/ui_linear/runs/{exec}/retry");

    let confirm = get(&client, &format!("{path}?from_node=ui_step_b")).await;
    assert_eq!(confirm.status, 200, "{confirm:?}");
    assert!(confirm.text.contains("Confirm retry"), "{}", confirm.text);
    assert!(confirm.text.contains("ui_step_c"), "{}", confirm.text);

    STEP_B_FAILS.store(false, Ordering::SeqCst);
    let posted = post_form(
        &client,
        &path,
        "from_node=ui_step_b&reason=retry+via+vantage",
    )
    .await;
    assert!(
        (300..400).contains(&posted.status),
        "the commit redirects: {posted:?}"
    );
    let location = posted.location.expect("a Location header");
    assert!(location.contains("flash="), "{location}");

    let rows = audit_rows(&client, OP_DAG_RETRY).await;
    let committed: Vec<&Value> = rows
        .iter()
        .filter(|row| {
            row["route_or_command"] == "POST /ui/dags/{dag_name}/runs/{run_exec_id}/retry"
        })
        .collect();
    assert_eq!(committed.len(), 1, "{rows:?}");
    assert_eq!(committed[0]["source"], "ui", "{rows:?}");
    assert_eq!(committed[0]["status"], "succeeded", "{rows:?}");

    let runs = wait_for(&client, "/dags/ui_linear/runs", |body| {
        body.as_array().is_some_and(|runs| runs.len() == 2)
    })
    .await;
    let new_exec = runs
        .as_array()
        .unwrap()
        .iter()
        .map(|run| run["id"].as_str().unwrap().to_owned())
        .find(|id| *id != exec)
        .expect("the new run");
    wait_state(&client, &new_exec, "COMPLETED").await;
    let info = __autumn_dag_info_ui_linear()
        .as_workflow_info()
        .expect("a DAG lowers to a workflow");
    assert_replays(&client, &new_exec, info).await;
}

/// Twin of `ui_dag_retry_requires_admin`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_dag_retry_requires_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_with(dir.path(), "test");
    let bogus = ExecutionId::new();
    let posted = post_form(
        &client,
        &format!("/ui/dags/ui_linear/runs/{bogus}/retry"),
        "from_node=ui_step_b&reason=x",
    )
    .await;
    assert_eq!(posted.status, 401, "{posted:?}");
    let confirm = get(
        &client,
        &format!("/ui/dags/ui_linear/runs/{bogus}/retry?from_node=ui_step_b"),
    )
    .await;
    assert_eq!(confirm.status, 401, "{confirm:?}");
}

// ── Timeline and the detail page ─────────────────────────────────────────────

/// Stamp a replay-divergence block on `exec`, as a divergent cycle does.
fn stamp_nd_block(dir: &Path, exec: &str) {
    let conn = rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap();
    let changed = conn
        .execute(
            "UPDATE harvest_executions SET nd_blocked_at = ?2, \
             nd_block_reason = 'expected ActivityScheduled got TimerStarted', \
             nd_block_count = 1 WHERE exec_id = ?1",
            rusqlite::params![exec, jiff::Timestamp::now().as_microsecond()],
        )
        .unwrap();
    assert_eq!(changed, 1);
}

/// Twin of `ui_timeline_renders_activity_timer_pause_ndblock`.
///
/// This backend writes no `ActivityStarted`, so the retry badge counts the
/// failed attempts and the completion.
#[tokio::test(flavor = "multi_thread")]
async fn ui_timeline_renders_activity_timer_pause_ndblock() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "ui_timed").await;
    wait_for(&client, &format!("/workflows/{exec}/history"), |body| {
        body["events"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|row| row["type"] == "TimerFired"))
    })
    .await;
    let paused = post(
        &client,
        &format!("/workflows/{exec}/pause"),
        &json!({ "reason": "incident-4821" }),
    )
    .await;
    assert!(paused.status < 300, "{paused:?}");
    stamp_nd_block(dir.path(), &exec);

    let html = get(&client, &format!("/ui/workflows/{exec}/timeline")).await;
    assert_eq!(html.status, 200, "{html:?}");
    let html = html.text;
    assert!(html.contains("<svg"), "{html}");
    assert!(html.contains("charge_card"), "{html}");
    assert!(html.contains("×"), "retry badge: {html}");
    assert!(html.contains("wait_gate"), "{html}");
    assert!(html.contains("Timer"), "{html}");
    assert!(html.contains("gantt-pause-band"), "{html}");
    assert!(html.contains("incident-4821"), "{html}");
    assert!(html.contains("oncall@corp"), "{html}");
    assert!(html.contains("gantt-nd-marker"), "{html}");
    assert!(
        html.contains("docs/runbooks/nondeterminism-block.md"),
        "{html}"
    );
    assert!(
        !html.contains("href=\"docs/runbooks/nondeterminism-block.md\""),
        "{html}"
    );
    let missing = get(
        &client,
        &format!("/ui/workflows/{}/timeline", ExecutionId::new()),
    )
    .await;
    assert_eq!(missing.status, 404, "{missing:?}");
}

/// Twin of `ui_detail_page_has_timeline_link`. The link names the Vantage
/// page, not the JSON route.
#[tokio::test(flavor = "multi_thread")]
async fn ui_detail_page_has_timeline_link() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "ui_payment").await;
    wait_state(&client, &exec, "COMPLETED").await;
    let html = get(&client, &format!("/ui/workflows/{exec}")).await;
    assert_eq!(html.status, 200, "{html:?}");
    assert!(
        html.text
            .contains(&format!("href=\"{exec}/timeline#slowest\"")),
        "{}",
        html.text
    );
}

// ── Action forms ─────────────────────────────────────────────────────────────

/// The detail page offers the action forms, and a form post redirects back
/// with a flash and audits with `source = ui`. Twin of the Postgres
/// `workflow_actions` handlers.
#[tokio::test(flavor = "multi_thread")]
async fn ui_action_forms_pause_resume_and_cancel_a_run() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "invoice_workflow").await;
    wait_state(&client, &exec, "RUNNING").await;
    let html = get(&client, &format!("/ui/workflows/{exec}")).await;
    for action in ["cancel", "terminate", "pause", "signal"] {
        assert!(
            html.text.contains(&format!("action=\"{exec}/{action}\"")),
            "{action}: {}",
            html.text
        );
    }

    let paused = post_form(
        &client,
        &format!("/ui/workflows/{exec}/pause"),
        "reason=drill",
    )
    .await;
    assert_eq!(paused.status, 303, "{paused:?}");
    let location = paused.location.expect("a Location header");
    assert!(
        location.starts_with(&format!("../../workflows/{exec}?flash=")),
        "{location}"
    );
    wait_state(&client, &exec, "PAUSED").await;
    let resumed = post_form(&client, &format!("/ui/workflows/{exec}/resume"), "").await;
    assert_eq!(resumed.status, 303, "{resumed:?}");
    wait_state(&client, &exec, "RUNNING").await;

    // A cancel on this backend is cooperative. The run can still be running
    // when the answer goes, so the flash can name a deferred cancel.
    let cancelled = post_form(&client, &format!("/ui/workflows/{exec}/cancel"), "").await;
    assert_eq!(cancelled.status, 303, "{cancelled:?}");
    let location = cancelled.location.expect("a Location header");
    let done = format!("../../workflows/{exec}?flash=Workflow%20cancelled");
    let deferred = format!("../../workflows/{exec}?flash=Cancel%20deferred");
    assert!(
        location == done || location.starts_with(&deferred),
        "{location}"
    );
    wait_state(&client, &exec, "CANCELLED").await;
    let rows = audit_rows(&client, "workflow.cancel").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["source"], "ui", "{rows:?}");
    assert_eq!(rows[0]["route_or_command"], "POST /workflows/{id}/cancel");
}

// ── Dead letters ─────────────────────────────────────────────────────────────

/// One stored dead letter.
struct Stored {
    id: String,
    activity: Option<&'static str>,
}

/// Store a dead letter of `exec` in the Harvest file under `dir`.
fn store(dir: &Path, exec: &str, activity: Option<&'static str>, ordinal: usize) -> Stored {
    let id = uuid::Uuid::new_v4().to_string();
    let task_type = if activity.is_some() {
        "ACTIVITY"
    } else {
        "WORKFLOW"
    };
    let failed_at =
        jiff::Timestamp::now().as_microsecond() + i64::try_from(ordinal).expect("a small ordinal");
    let conn = rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap();
    conn.execute(
        "INSERT INTO harvest_dead_letters \
           (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
            input_json, error, attempts, failed_at, owner, severity, workflow_name, \
            quota_key) \
         SELECT ?1, ?2, 'default', ?3, ?4, ?5, ?6, 'stripe: rate limited', 3, ?7, \
                NULL, NULL, \
                (SELECT workflow_name FROM harvest_executions WHERE exec_id = ?4), NULL",
        rusqlite::params![
            id,
            uuid::Uuid::new_v4().to_string(),
            task_type,
            exec,
            activity,
            json!({ "ordinal": ordinal }).to_string(),
            failed_at,
        ],
    )
    .unwrap();
    Stored { id, activity }
}

/// Six `invoice_workflow` rows, one of them an activity row, and four
/// `settlement_workflow` rows.
async fn seed_dead_letters(client: &TestClient, dir: &Path) -> Vec<Stored> {
    let invoice = start(client, "invoice_workflow").await;
    let settlement = start(client, "settlement_workflow").await;
    wait_state(client, &invoice, "RUNNING").await;
    wait_state(client, &settlement, "RUNNING").await;
    let mut rows = vec![store(dir, &invoice, Some("charge_card"), 0)];
    for ordinal in 1..6 {
        rows.push(store(dir, &invoice, None, ordinal));
    }
    for ordinal in 6..10 {
        rows.push(store(dir, &settlement, None, ordinal));
    }
    rows
}

/// The number of stored dead letters of `id`.
fn stored_count(dir: &Path, id: &str) -> i64 {
    rusqlite::Connection::open(dir.join("app.harvest.db"))
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM harvest_dead_letters WHERE id = ?1",
            [id],
            |r| r.get(0),
        )
        .unwrap()
}

/// Twin of `ui_dead_letters_lists_filters_and_replays_single_entry`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_dead_letters_lists_filters_and_replays_single_entry() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let seeded = seed_dead_letters(&client, dir.path()).await;

    let html = get(&client, "/ui/dead-letters").await;
    assert_eq!(html.status, 200, "{html:?}");
    let html = html.text;
    assert!(html.contains("Dead Letters"), "{html}");
    assert!(html.contains("href=\"dead-letters\""), "{html}");
    for field in [
        "workflow_name",
        "task_kind",
        "failed_after",
        "failed_before",
        "shard_id",
    ] {
        assert!(
            html.contains(&format!("name=\"{field}\"")),
            "{field}: {html}"
        );
    }
    assert!(html.contains("Replay all matching"), "{html}");
    assert!(html.contains("Discard all matching"), "{html}");
    assert!(html.contains("action=\"../dead-letters/replay\""), "{html}");
    assert!(
        html.contains("action=\"../dead-letters/discard\""),
        "{html}"
    );
    assert!(
        html.contains("view-toggle") && html.contains("view=summary"),
        "{html}"
    );
    assert!(
        html.contains("name=\"return_to\" value=\"../ui/dead-letters\""),
        "{html}"
    );
    for row in &seeded {
        assert!(html.contains(&row.id), "{}: {html}", row.id);
    }
    assert!(html.contains("invoice_workflow"), "{html}");
    assert!(html.contains("&quot;ordinal&quot;"), "{html}");
    assert!(html.contains("WorkflowStarted"), "the last events: {html}");

    let filtered = get(&client, "/ui/dead-letters?workflow_name=invoice_workflow").await;
    assert_eq!(filtered.status, 200, "{filtered:?}");
    assert!(
        filtered.text.contains("invoice_workflow"),
        "{}",
        filtered.text
    );
    assert!(
        !filtered.text.contains("settlement_workflow"),
        "{}",
        filtered.text
    );

    for (kind, activities) in [("Activity", true), ("Workflow", false)] {
        let page = get(&client, &format!("/ui/dead-letters?task_kind={kind}")).await;
        assert_eq!(page.status, 200, "{page:?}");
        for row in &seeded {
            assert_eq!(
                page.text.contains(&row.id),
                row.activity.is_some() == activities,
                "{kind} {}: {}",
                row.id,
                page.text
            );
        }
    }

    let target = seeded
        .iter()
        .find(|row| row.activity == Some("charge_card"))
        .unwrap();
    let legacy = post_form(
        &client,
        "/ui/dead-letters/replay",
        &format!(
            "dead_letter_id={}&return_to=ui%2Fdead-letters",
            seeded[1].id
        ),
    )
    .await;
    assert_eq!(legacy.status, 404, "no duplicate replay route: {legacy:?}");
    assert_eq!(stored_count(dir.path(), &seeded[1].id), 1);

    let replayed = post_form(
        &client,
        "/dead-letters/replay",
        &format!(
            "dead_letter_id={}&return_to=..%2Fui%2Fdead-letters",
            target.id
        ),
    )
    .await;
    assert_eq!(replayed.status, 303, "{replayed:?}");
    let location = replayed.location.expect("a Location header");
    assert!(
        location.starts_with("../ui/dead-letters?flash="),
        "{location}"
    );
    assert_eq!(stored_count(dir.path(), &target.id), 0);
}

/// Twin of `ui_dead_letters_summary_view_groups_and_links`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_dead_letters_summary_view_groups_and_links() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    seed_dead_letters(&client, dir.path()).await;

    let html = get(&client, "/ui/dead-letters?view=summary").await;
    assert_eq!(html.status, 200, "{html:?}");
    let html = html.text;
    assert!(html.contains("view-toggle"), "{html}");
    assert!(
        html.contains("<span class=\"active\">Summary</span>"),
        "{html}"
    );
    assert!(html.contains("name=\"group_by\""), "{html}");
    assert!(
        html.contains("workflow_name") && html.contains("failure_signature"),
        "{html}"
    );
    assert!(
        html.contains("invoice_workflow") && html.contains("settlement_workflow"),
        "{html}"
    );
    assert!(
        html.contains("10 total in DLQ") || html.contains("10</strong> total in DLQ"),
        "{html}"
    );
    assert!(
        html.contains("View entries") && html.contains("workflow_name=invoice_workflow"),
        "{html}"
    );
}

/// Twin of `ui_dead_letters_summary_invalid_group_by_returns_400`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_dead_letters_summary_invalid_group_by_returns_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let page = get(&client, "/ui/dead-letters?view=summary&group_by=tenant_id").await;
    assert_eq!(page.status, 400, "{page:?}");
}

// ── Same-origin guard ────────────────────────────────────────────────────────

/// Twin of `vantage_and_dlq_mutations_reject_cross_site_post`. Each post
/// carries neither `Origin` nor `Sec-Fetch-Site`, as a hostile form does.
#[tokio::test(flavor = "multi_thread")]
async fn vantage_mutations_reject_cross_site_post() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let placeholder = uuid::Uuid::nil();
    let targets = [
        ("workflow", format!("/ui/workflows/{placeholder}/cancel")),
        ("dlq", "/dead-letters/replay".to_owned()),
        ("gate", format!("/ui/admin/gates/{placeholder}/lift")),
        (
            "dag",
            format!("/ui/dags/ui_linear/runs/{placeholder}/retry"),
        ),
        ("schedule", format!("/ui/schedules/{placeholder}/pause")),
        ("bulk", "/ui/schedules/bulk-pause".to_owned()),
        ("build-routing", "/ui/build-routing/set-policy".to_owned()),
    ];
    for (family, path) in targets {
        let response = client
            .post(&format!("/harvest{path}"))
            .header("content-type", "application/x-www-form-urlencoded")
            .body("")
            .send()
            .await;
        assert_eq!(
            response.status.as_u16(),
            403,
            "{family} mutation ({path}) must reject a cross-site post"
        );
    }
}

// ── Workers ──────────────────────────────────────────────────────────────────

/// The heartbeat interval of a workers app. The stale window is twice as
/// long.
const BEAT: Duration = Duration::from_millis(250);

/// A `dev` app on `dir` with a control database, so a test can add rows of
/// other processes to the worker registry.
fn workers_app(dir: &Path) -> TestClient {
    let control_db = dir.join("control.db");
    let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
        url: Some(format!("sqlite://{}", control_db.display())),
        ..autumn_web::config::DatabaseConfig::default()
    })
    .expect("control pool")
    .expect("a url gives a pool");
    let mut config = autumn_web::config::AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", control_db.display()));
    TestApp::new()
        .config(config)
        .profile("dev")
        .with_db(pool)
        .plugin(
            plugin()
                .worker(autumn_harvest::builder::WorkerConfig {
                    worker_heartbeat_interval: BEAT,
                    ..autumn_harvest::builder::WorkerConfig::default()
                })
                .sqlite_path(dir.join("app.harvest.db")),
        )
        .build()
}

/// Add the registry row of another process. Its heartbeat is `age` old.
fn seed_worker(dir: &Path, worker_id: &str, status: &str, age: Duration) {
    let conn = rusqlite::Connection::open(dir.join("control.db")).expect("control database");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    let at =
        jiff::Timestamp::now().as_millisecond() - i64::try_from(age.as_millis()).expect("an age");
    conn.execute(
        "INSERT INTO harvest_fleet_workers \
         (worker_id, started_at, last_heartbeat_at, queues, shard_assignments, \
          max_concurrency, in_flight_count, host, version, status, build_id, labels, \
          max_concurrent_sessions, in_use_sessions, owner, pid, beat) \
         VALUES (?1, ?2, ?2, '[\"default\"]', '[0]', 4, 0, 'elsewhere', '0.0.0', ?3, \
          '', '{}', 0, 0, 'elsewhere', 1, 1)",
        rusqlite::params![worker_id, at, status],
    )
    .expect("seed a worker row");
}

/// Wait until the registry holds the row of this process.
async fn own_worker(client: &TestClient) {
    wait_for(client, "/workers", |body| {
        body.as_array().is_some_and(|rows| !rows.is_empty())
    })
    .await;
}

/// Poll the page `path` until its text holds `needle`.
async fn wait_page(client: &TestClient, path: &str, needle: &str) -> Page {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let read = get(client, path).await;
        if read.status == 200 && read.text.contains(needle) {
            return read;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {needle:?} on {path}: {read:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Twin of `ui_workers_nav_link_on_index_page`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_workers_nav_link_on_index_page() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let read = get(&client, "/ui/workflows").await;
    assert_eq!(read.status, 200, "{read:?}");
    assert!(read.text.contains("Workers"), "{read:?}");
}

/// Twin of `ui_workers_banner_healthy`. The row of this process is fresh
/// and `Active`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_workers_banner_healthy() {
    let dir = tempfile::tempdir().unwrap();
    let client = workers_app(dir.path());
    own_worker(&client).await;
    let read = get(&client, "/ui/workers").await;
    assert_eq!(read.status, 200, "{read:?}");
    assert!(read.text.contains("🔭 Vantage"), "{read:?}");
    assert!(read.text.contains("Healthy"), "{read:?}");
    assert!(!read.text.contains("<script"), "{read:?}");
}

/// Twin of `ui_workers_shows_worker_rows`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_workers_shows_worker_rows() {
    let dir = tempfile::tempdir().unwrap();
    let client = workers_app(dir.path());
    own_worker(&client).await;
    seed_worker(dir.path(), "worker-alpha", "Active", Duration::ZERO);
    seed_worker(
        dir.path(),
        "worker-beta",
        "Draining",
        Duration::from_secs(3),
    );
    seed_worker(
        dir.path(),
        "worker-gamma",
        "Stopped",
        Duration::from_secs(5),
    );
    let read = wait_page(&client, "/ui/workers", "worker-g").await;
    for needle in ["worker-a", "worker-b", "Active", "Draining", "Stopped"] {
        assert!(read.text.contains(needle), "{needle} missing: {read:?}");
    }
    assert!(
        read.text.contains("ago") || read.text.contains("just now"),
        "{read:?}"
    );
}

/// Twin of `ui_workers_stale_rows_flagged`. A row is stale only after one
/// stale window on the clock of the reader, so the test polls.
#[tokio::test(flavor = "multi_thread")]
async fn ui_workers_stale_rows_flagged() {
    let dir = tempfile::tempdir().unwrap();
    let client = workers_app(dir.path());
    own_worker(&client).await;
    seed_worker(dir.path(), "w-old", "Active", Duration::from_secs(120));
    // The filter form and the style sheet also name `stale`, so the test
    // waits for the fleet count and the row class.
    let read = wait_page(&client, "/ui/workers", "| 1 stale").await;
    assert!(read.text.contains("class=\"stale-row\""), "{read:?}");
}

/// Twin of `ui_workers_banner_degraded_stale`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_workers_banner_degraded_stale() {
    let dir = tempfile::tempdir().unwrap();
    let client = workers_app(dir.path());
    own_worker(&client).await;
    seed_worker(dir.path(), "w-stale", "Active", Duration::from_secs(60));
    wait_page(&client, "/ui/workers", "Degraded").await;
}

/// Twin of `ui_workers_filter_by_status_active`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_workers_filter_by_status_active() {
    let dir = tempfile::tempdir().unwrap();
    let client = workers_app(dir.path());
    own_worker(&client).await;
    seed_worker(dir.path(), "w-act", "Active", Duration::ZERO);
    seed_worker(dir.path(), "w-drain", "Draining", Duration::ZERO);
    let read = wait_page(&client, "/ui/workers?status=Active", "w-act").await;
    assert!(!read.text.contains("w-drain"), "{read:?}");
}

/// Twin of
/// `ui_workers_unknown_status_value_redisplays_form_instead_of_aborting_page`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_workers_unknown_status_value_redisplays_form_instead_of_aborting_page() {
    let dir = tempfile::tempdir().unwrap();
    let client = workers_app(dir.path());
    let read = get(&client, "/ui/workers?status=zombie&build_id=abc123").await;
    assert_eq!(read.status, 200, "{read:?}");
    assert!(read.text.contains("name=\"status\""), "{read:?}");
    assert!(read.text.contains("value=\"abc123\""), "{read:?}");
    assert!(read.text.contains("role=\"alert\""), "{read:?}");
    assert!(
        read.text.contains("option value=\"zombie\" selected"),
        "{read:?}"
    );
}

/// The paused queue banner of the workers page reads the holds of each
/// file, as the Postgres page reads each shard.
#[tokio::test(flavor = "multi_thread")]
async fn ui_workers_page_shows_a_paused_queue() {
    let dir = tempfile::tempdir().unwrap();
    let client = workers_app(dir.path());
    let paused = post(
        &client,
        "/admin/queues/billing/pause",
        &json!({ "reason": "incident 42" }),
    )
    .await;
    assert_eq!(paused.status, 200, "{paused:?}");
    let read = wait_page(&client, "/ui/workers", "Queue dispatch paused").await;
    assert!(read.text.contains("billing"), "{read:?}");
    assert!(read.text.contains("incident 42"), "{read:?}");
}

// ── The mutation gate ────────────────────────────────────────────────────────

/// The Vantage form posts with no admin gate, as `security.rs` lists them.
const VANTAGE_DATA_PLANE_POSTS: &[&str] = &[
    "/ui/workflows/00000000-0000-4000-8000-000000000001/cancel",
    "/ui/workflows/00000000-0000-4000-8000-000000000001/pause",
    "/ui/workflows/00000000-0000-4000-8000-000000000001/resume",
    "/ui/workflows/00000000-0000-4000-8000-000000000001/signal",
    "/ui/workflows/00000000-0000-4000-8000-000000000001/reset",
    "/ui/workflows/00000000-0000-4000-8000-000000000001/trigger-update",
    "/ui/schedules/bulk-pause",
    "/ui/schedules/bulk-resume",
    "/ui/schedules/sched-1/pause",
    "/ui/schedules/sched-1/resume",
    "/ui/schedules/sched-1/delete",
    "/ui/schedules/sched-1/trigger-now",
    "/ui/schedules/sched-1/backfill",
];

/// Twin of `security::nemesis_vantage_mutations_fail_closed_and_pages_stay_open`.
/// Outside `dev`, a form post with no credential is a `401`. The pages stay
/// readable.
#[tokio::test(flavor = "multi_thread")]
async fn nemesis_vantage_mutations_fail_closed_and_pages_stay_open() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_with(dir.path(), "test");
    for uri in VANTAGE_DATA_PLANE_POSTS {
        let posted = post(&client, uri, &json!({})).await;
        assert_eq!(posted.status, 401, "POST {uri}: {posted:?}");
    }
    for uri in [
        "/ui/workflows",
        "/ui/workers",
        "/ui/build-routing",
        "/ui/admin/gates",
    ] {
        let read = get(&client, uri).await;
        assert_ne!(read.status, 401, "GET {uri}: {read:?}");
        assert_eq!(read.status, 200, "GET {uri}: {read:?}");
    }
}

// ── The live script and the admission gates ──────────────────────────────────

/// Twin of `ui::tests::live_script_asset_is_served`.
#[tokio::test(flavor = "multi_thread")]
async fn live_script_asset_is_served() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let response = client.get("/harvest/ui/assets/live.js").send().await;
    assert_eq!(response.status.as_u16(), 200);
    assert_eq!(
        response.header("content-type"),
        Some("text/javascript; charset=utf-8")
    );
    assert_eq!(response.header("x-content-type-options"), Some("nosniff"));
    assert_ne!(response.body.len(), 0);
}

/// The audit route of the lift form.
const GATE_LIFT_ROUTE: &str = "POST /ui/admin/gates/{id}/lift";

/// Create a gate on `ui_payment` through the JSON route. Return its id.
async fn create_gate(client: &TestClient, reason: &str) -> String {
    let created = post(
        client,
        "/admin/gates",
        &json!({
            "scope_kind": "workflow_name",
            "scope_value": "ui_payment",
            "reason": reason,
            "message": "back soon",
        }),
    )
    .await;
    assert_eq!(created.status, 201, "{created:?}");
    created.json()["id"].as_str().unwrap().to_owned()
}

/// The gates page lists an active gate, and its lift form lifts it with
/// the Postgres redirect and audit row.
#[tokio::test(flavor = "multi_thread")]
async fn ui_gates_page_lists_an_active_gate_and_lifts_it() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let empty = get(&client, "/ui/admin/gates").await;
    assert_eq!(empty.status, 200, "{empty:?}");
    assert!(
        empty.text.contains("No active admission gates."),
        "{empty:?}"
    );

    let id = create_gate(&client, "payments freeze").await;
    let page = get(&client, "/ui/admin/gates").await;
    assert_eq!(page.status, 200, "{page:?}");
    for needle in [
        "Admission Gates",
        "payments freeze",
        "back soon",
        "workflow_name",
        "ui_payment",
        "ACTIVE",
        &format!("gates/{id}/lift"),
    ] {
        assert!(page.text.contains(needle), "{needle}: {page:?}");
    }

    let lifted = post_form(&client, &format!("/ui/admin/gates/{id}/lift"), "").await;
    assert_eq!(lifted.status, 303, "{lifted:?}");
    assert_eq!(lifted.location.as_deref(), Some("../../gates"));
    let gates = get(&client, "/admin/gates").await;
    assert_eq!(gates.json()["gates"], json!([]), "{gates:?}");
    let after = get(&client, "/ui/admin/gates").await;
    assert!(
        after.text.contains("No active admission gates."),
        "{after:?}"
    );

    let rows = audit_rows(&client, autumn_harvest::audit::OP_GATE_LIFT).await;
    let row = rows
        .iter()
        .find(|row| row["target_id"] == id.as_str())
        .unwrap_or_else(|| panic!("no lift audit row: {rows:?}"));
    assert_eq!(row["route_or_command"], GATE_LIFT_ROUTE);
    assert_eq!(row["source"], "ui", "{row}");
    assert_eq!(row["actor"], "ui", "{row}");
    assert_eq!(row["status"], "succeeded", "{row}");
}

/// A lift of an unknown gate goes back to the list and writes no audit
/// row, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn ui_gate_lift_of_an_unknown_gate_redirects_without_an_audit_row() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let unknown = uuid::Uuid::new_v4();
    let lifted = post_form(&client, &format!("/ui/admin/gates/{unknown}/lift"), "").await;
    assert_eq!(lifted.status, 303, "{lifted:?}");
    assert_eq!(lifted.location.as_deref(), Some("../../gates"));
    let rows = audit_rows(&client, autumn_harvest::audit::OP_GATE_LIFT).await;
    assert!(rows.is_empty(), "{rows:?}");
}

/// The lift form needs an admin, as on Postgres. The page stays open.
#[tokio::test(flavor = "multi_thread")]
async fn ui_gate_lift_requires_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_with(dir.path(), "test");
    let bogus = uuid::Uuid::new_v4();
    let lifted = post_form(&client, &format!("/ui/admin/gates/{bogus}/lift"), "").await;
    assert_eq!(lifted.status, 401, "{lifted:?}");
    let page = get(&client, "/ui/admin/gates").await;
    assert_eq!(page.status, 200, "{page:?}");
}

// ── Schedule run history and backfill ────────────────────────────────────────

/// The audit route of the backfill form.
const BACKFILL_UI_ROUTE: &str = "POST /ui/schedules/{id}/backfill";

/// A daily window of three slots, as a form body.
const THREE_DAYS: &str = "from=2026-01-01T00%3A00%3A00Z&to=2026-01-03T23%3A00%3A00Z";

/// Create a daily schedule of `ui_payment` at 09:00. Return its id.
async fn daily_schedule(client: &TestClient) -> String {
    let created = post(
        client,
        "/admin/schedules/workflow",
        &json!({
            "workflow_name": "ui_payment",
            "schedule_expr": "cron:0 9 * * *",
            "jitter_secs": 0,
            "input": 1,
            "overlap_policy": "allow_all",
        }),
    )
    .await;
    assert_eq!(created.status, 201, "{created:?}");
    created.json()["id"].as_str().unwrap().to_owned()
}

/// The runs of the schedule `id` with the `backfill` origin.
async fn backfill_runs(client: &TestClient, id: &str) -> Vec<Value> {
    let runs = get(
        client,
        &format!("/admin/schedules/{id}/runs?origin=backfill"),
    )
    .await;
    assert_eq!(runs.status, 200, "{runs:?}");
    runs.json()["runs"].as_array().cloned().expect("runs")
}

/// Twin of `ui_schedules_backfill_form_previews_then_dispatches`. The form
/// runs a dry run first, then dispatches and lands on the run history.
#[tokio::test(flavor = "multi_thread")]
async fn ui_schedules_backfill_form_previews_then_dispatches() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let id = daily_schedule(&client).await;

    let form = get(&client, &format!("/ui/schedules/{id}/backfill")).await;
    assert_eq!(form.status, 200, "{form:?}");
    for needle in [
        "name=\"from\"",
        "name=\"to\"",
        "name=\"stage\" value=\"preview\"",
    ] {
        assert!(form.text.contains(needle), "{needle}: {form:?}");
    }
    assert_eq!(backfill_runs(&client, &id).await.len(), 0);

    let path = format!("/ui/schedules/{id}/backfill");
    let preview = post_form(&client, &path, &format!("{THREE_DAYS}&stage=preview")).await;
    assert_eq!(preview.status, 200, "{preview:?}");
    for needle in [
        "Confirm backfill",
        "Planned slots",
        "name=\"stage\" value=\"commit\"",
    ] {
        assert!(preview.text.contains(needle), "{needle}: {preview:?}");
    }
    assert_eq!(backfill_runs(&client, &id).await.len(), 0);

    let commit = post_form(&client, &path, &format!("{THREE_DAYS}&stage=commit")).await;
    assert_eq!(commit.status, 303, "{commit:?}");
    let location = commit.location.clone().unwrap_or_default();
    assert!(
        location.starts_with(&format!("../../schedules/{id}/runs?flash=")),
        "{location}"
    );
    let runs = backfill_runs(&client, &id).await;
    assert_eq!(runs.len(), 3, "{runs:?}");

    let rows = audit_rows(&client, autumn_harvest::audit::OP_SCHEDULE_BACKFILL).await;
    let ui_rows: Vec<&Value> = rows
        .iter()
        .filter(|row| row["route_or_command"] == BACKFILL_UI_ROUTE)
        .collect();
    assert_eq!(ui_rows.len(), 2, "{rows:?}");
    for row in ui_rows {
        assert_eq!(row["source"], "ui", "{row}");
        assert_eq!(row["target_id"], id.as_str(), "{row}");
    }

    let exec = runs[0]["execution_id"].as_str().unwrap().to_owned();
    wait_state(&client, &exec, "COMPLETED").await;
    assert_replays(&client, &exec, __autumn_workflow_info_ui_payment()).await;
}

/// Twin of `ui_schedules_backfill_flash_renders_on_the_run_history`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_schedules_backfill_flash_renders_on_the_run_history() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let id = daily_schedule(&client).await;
    let path = format!("/ui/schedules/{id}/backfill");
    let commit = post_form(&client, &path, &format!("{THREE_DAYS}&stage=commit")).await;
    assert_eq!(commit.status, 303, "{commit:?}");
    let location = commit.location.unwrap_or_default();
    let rest = location
        .strip_prefix("../../")
        .unwrap_or_else(|| panic!("unexpected redirect: {location}"));
    let followed = get(&client, &format!("/ui/{rest}")).await;
    assert_eq!(followed.status, 200, "{followed:?}");
    assert!(
        followed.text.contains("Backfill dispatched 3 of 3"),
        "{followed:?}"
    );
    for nominal in ["2026-01-01 09:00:00 UTC", "2026-01-03 09:00:00 UTC"] {
        assert!(followed.text.contains(nominal), "{nominal}: {followed:?}");
    }
}

/// Twins of `ui_schedules_backfill_rejects_a_malformed_window` and
/// `ui_schedules_backfill_validates_and_caps_max_count`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_schedules_backfill_rejects_a_malformed_window() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let id = daily_schedule(&client).await;
    let path = format!("/ui/schedules/{id}/backfill");

    let malformed = post_form(&client, &path, "from=yesterday&to=today&stage=preview").await;
    assert_eq!(malformed.status, 200, "{malformed:?}");
    assert!(
        malformed.text.contains("Backfill not started"),
        "{malformed:?}"
    );
    assert!(malformed.text.contains("RFC 3339"), "{malformed:?}");

    let inverted = post_form(
        &client,
        &path,
        "from=2026-08-02T00%3A00%3A00Z&to=2026-08-01T00%3A00%3A00Z&stage=preview",
    )
    .await;
    assert_eq!(inverted.status, 200, "{inverted:?}");
    assert!(inverted.text.contains("at or after"), "{inverted:?}");

    let lots = post_form(&client, &path, &format!("{THREE_DAYS}&max_count=lots")).await;
    assert_eq!(lots.status, 200, "{lots:?}");
    assert!(lots.text.contains("invalid max count"), "{lots:?}");
    assert!(lots.text.contains("value=\"lots\""), "{lots:?}");

    let wide = post_form(
        &client,
        &path,
        "from=1990-01-01T00%3A00%3A00Z&to=2030-01-01T00%3A00%3A00Z&max_count=100000000",
    )
    .await;
    assert_eq!(wide.status, 200, "{wide:?}");
    assert!(
        wide.text.contains("Backfill not started") || wide.text.contains("Confirm backfill"),
        "{wide:?}"
    );
    assert_eq!(backfill_runs(&client, &id).await.len(), 0);
}

/// Twin of `ui_schedules_backfill_without_a_stage_defaults_to_the_dry_run`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_schedules_backfill_without_a_stage_defaults_to_the_dry_run() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let id = daily_schedule(&client).await;
    let path = format!("/ui/schedules/{id}/backfill");
    let bare = post_form(&client, &path, THREE_DAYS).await;
    assert_eq!(bare.status, 200, "{bare:?}");
    assert!(bare.text.contains("Confirm backfill"), "{bare:?}");
    assert_eq!(backfill_runs(&client, &id).await.len(), 0);
}

/// Twins of `ui_schedules_runs_invalid_limit_redisplays_form_instead_of_aborting_page`
/// and `ui_schedules_runs_zero_limit_clamps_instead_of_aborting_page`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_schedules_runs_page_keeps_the_filters_on_a_bad_limit() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let id = daily_schedule(&client).await;

    let bad = get(
        &client,
        &format!("/ui/schedules/{id}/runs?limit=not-a-number&origin=scheduled"),
    )
    .await;
    assert_eq!(bad.status, 200, "{bad:?}");
    assert!(bad.text.contains("value=\"scheduled\" selected"), "{bad:?}");
    assert!(bad.text.contains("role=\"alert\""), "{bad:?}");
    assert!(bad.text.contains("not-a-number"), "{bad:?}");

    let zero = get(&client, &format!("/ui/schedules/{id}/runs?limit=0")).await;
    assert_eq!(zero.status, 200, "{zero:?}");
    assert!(!zero.text.contains("role=\"alert\""), "{zero:?}");
}

/// An unknown schedule is a `404` and a malformed id a `400`, on both
/// drill-downs.
#[tokio::test(flavor = "multi_thread")]
async fn ui_schedules_drilldowns_refuse_an_unknown_or_malformed_id() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let unknown = uuid::Uuid::new_v4();
    for leaf in ["runs", "backfill"] {
        let missing = get(&client, &format!("/ui/schedules/{unknown}/{leaf}")).await;
        assert_eq!(missing.status, 404, "{leaf}: {missing:?}");
        let malformed = get(&client, &format!("/ui/schedules/not-a-uuid/{leaf}")).await;
        assert_eq!(malformed.status, 400, "{leaf}: {malformed:?}");
    }
    let posted = post_form(
        &client,
        &format!("/ui/schedules/{unknown}/backfill"),
        THREE_DAYS,
    )
    .await;
    assert_eq!(posted.status, 404, "{posted:?}");
}

/// Twin of `ui_schedules_drilldown_auth_matches_the_api_routes`. The run
/// history needs an admin. The backfill form does not, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn ui_schedules_drilldown_auth_matches_the_api_routes() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_with(dir.path(), "test");
    let id = uuid::Uuid::new_v4();
    let runs = get(&client, &format!("/ui/schedules/{id}/runs")).await;
    assert_eq!(runs.status, 401, "{runs:?}");
    let backfill = get(&client, &format!("/ui/schedules/{id}/backfill")).await;
    assert_eq!(backfill.status, 404, "{backfill:?}");
}

// ── The reset, update and answer forms of the run page ───────────────────────

/// The events of the run `exec`, from the JSON history route.
async fn history_of(client: &TestClient, exec: &str) -> Vec<Value> {
    let read = get(client, &format!("/workflows/{exec}/history")).await;
    assert_eq!(read.status, 200, "{read:?}");
    let body = read.json();
    body["events"]
        .as_array()
        .or_else(|| body.as_array())
        .cloned()
        .unwrap_or_else(|| panic!("no events: {body}"))
}

/// The events of the run `exec` that name `name`.
async fn naming(client: &TestClient, exec: &str, name: &str) -> usize {
    history_of(client, exec)
        .await
        .iter()
        .filter(|event| event.to_string().contains(name))
        .count()
}

/// Send `go` to the run `exec`, wait for it to complete, then replay it.
async fn finish_and_replay(client: &TestClient, exec: &str) {
    let sent = post(client, &format!("/workflows/{exec}/signal/go"), &json!({})).await;
    assert_eq!(sent.status, 202, "{sent:?}");
    wait_state(client, exec, "COMPLETED").await;
    assert_replays(client, exec, __autumn_workflow_info_invoice_workflow()).await;
}

/// The admin run page shows the reset, update and answer forms, as on
/// Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn ui_run_page_shows_the_reset_update_and_answer_forms() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "invoice_workflow").await;
    wait_state(&client, &exec, "RUNNING").await;
    let html = get(&client, &format!("/ui/workflows/{exec}")).await;
    assert_eq!(html.status, 200, "{html:?}");
    for action in ["reset", "trigger-update", "agent-answers/approval"] {
        assert!(
            html.text.contains(&format!("action=\"{exec}/{action}\"")),
            "{action}: {html:?}"
        );
    }
    for kind in ["authorization", "demotion", "reconcile", "undo"] {
        assert!(
            html.text
                .contains(&format!("formaction=\"{exec}/agent-answers/{kind}\"")),
            "{kind}: {html:?}"
        );
    }
}

/// Twin of `detail_page_reset_action_redirects_with_flash`. The reset
/// starts a new run, and its history replays.
#[tokio::test(flavor = "multi_thread")]
async fn ui_reset_form_resets_the_run_and_redirects_with_a_flash() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "invoice_workflow").await;
    wait_state(&client, &exec, "RUNNING").await;
    let reset = post_form(
        &client,
        &format!("/ui/workflows/{exec}/reset"),
        "reset_to_event_id=1&reason=rollback",
    )
    .await;
    assert_eq!(reset.status, 303, "{reset:?}");
    let location = reset.location.unwrap_or_default();
    let prefix = format!("../../workflows/{exec}?flash=Reset%20complete");
    assert!(location.starts_with(&prefix), "{location}");
    let new_exec = location[location.len() - 36..].to_owned();
    assert_ne!(new_exec, exec);
    finish_and_replay(&client, &new_exec).await;

    let rows = audit_rows(&client, autumn_harvest::audit::OP_WORKFLOW_RESET).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["source"], "ui", "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded", "{rows:?}");
    assert_eq!(rows[0]["route_or_command"], "POST /workflows/{id}/reset");
    assert_eq!(rows[0]["target_id"], exec.as_str());
}

/// Twins of the two invalid event number tests of the Postgres reset form.
/// A bad value renders the page with the typed values and writes a failed
/// audit row.
#[tokio::test(flavor = "multi_thread")]
async fn ui_reset_form_with_an_invalid_event_number_renders_the_error() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "invoice_workflow").await;
    wait_state(&client, &exec, "RUNNING").await;
    let page = post_form(
        &client,
        &format!("/ui/workflows/{exec}/reset"),
        "reset_to_event_id=not-a-number&reason=rollback+after+incident",
    )
    .await;
    assert_eq!(page.status, 200, "{page:?}");
    for needle in [
        "invalid event number",
        "expected a whole number",
        r#"name="reset_to_event_id" required placeholder="1" value="not-a-number""#,
        "rollback after incident",
        r#"<details style="display:inline-block" open"#,
        r#"<base href="..">"#,
    ] {
        assert!(page.text.contains(needle), "{needle}: {page:?}");
    }
    let rows = audit_rows(&client, autumn_harvest::audit::OP_WORKFLOW_RESET).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "failed", "{rows:?}");
    assert_eq!(rows[0]["source"], "ui", "{rows:?}");
}

/// The update form runs the update and goes back with a flash. A payload
/// that is not JSON and an unknown update render the page with the typed
/// values. Each post writes one `workflow.update` row with the source `ui`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_update_form_admits_an_update_and_renders_a_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "invoice_workflow").await;
    wait_state(&client, &exec, "RUNNING").await;
    let path = format!("/ui/workflows/{exec}/trigger-update");

    let admitted = post_form(&client, &path, "update_name=bump&payload=%7B%22n%22%3A1%7D").await;
    assert_eq!(admitted.status, 303, "{admitted:?}");
    assert_eq!(
        admitted.location.as_deref(),
        Some(format!("../../workflows/{exec}?flash=Update%20%27bump%27%20admitted").as_str())
    );

    let bad = post_form(&client, &path, "update_name=bump&payload=%7Bnot+json").await;
    assert_eq!(bad.status, 200, "{bad:?}");
    assert!(bad.text.contains("Invalid JSON payload"), "{bad:?}");
    assert!(bad.text.contains("{not json"), "{bad:?}");

    let unknown = post_form(&client, &path, "update_name=nope&payload=").await;
    assert_eq!(unknown.status, 200, "{unknown:?}");
    assert!(unknown.text.contains("nope"), "{unknown:?}");

    let rows = audit_rows(&client, "workflow.update").await;
    let statuses: Vec<&str> = rows
        .iter()
        .map(|row| row["status"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert_eq!(
        statuses
            .iter()
            .filter(|status| **status == "succeeded")
            .count(),
        1,
        "{rows:?}"
    );
    for row in &rows {
        assert_eq!(row["source"], "ui", "{row}");
        assert_eq!(
            row["route_or_command"],
            "POST /workflows/{id}/trigger-update"
        );
    }
    finish_and_replay(&client, &exec).await;
}

/// Twin of `answer_form_answers_an_approval_for_an_admin_session`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_answer_form_answers_an_approval() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = start(&client, "ui_approval_wait").await;
    wait_state(&client, &exec, "RUNNING").await;
    let path = format!("/ui/workflows/{exec}/agent-answers/approval");

    let mismatch = post_form(
        &client,
        &path,
        "signal_name=tool_authorization%3A0%3A0%3A0%3Ac1&payload=%7B%22verdict%22%3A%22approve%22%7D",
    )
    .await;
    assert_eq!(mismatch.status, 200, "{mismatch:?}");
    assert!(
        mismatch.text.contains("'authorization' kind"),
        "{mismatch:?}"
    );
    assert!(
        mismatch.text.contains(r#"<base href="../..">"#),
        "{mismatch:?}"
    );
    assert!(
        mismatch
            .text
            .contains(r#"value="tool_authorization:0:0:0:c1""#),
        "{mismatch:?}"
    );

    let not_json = post_form(
        &client,
        &path,
        "signal_name=tool_approval%3A0%3A0%3Ac1&payload=approve",
    )
    .await;
    assert_eq!(not_json.status, 200, "{not_json:?}");
    assert!(
        not_json.text.contains("the answer is not JSON"),
        "{not_json:?}"
    );
    assert_eq!(naming(&client, &exec, "tool_approval:0:0:c1").await, 0);

    let body = "signal_name=tool_approval%3A0%3A0%3Ac1\
         &payload=%7B%22verdict%22%3A%22approve%22%2C%22extra%22%3A1%7D&idempotency_key=k1";
    let answered = post_form(&client, &path, body).await;
    assert_eq!(answered.status, 303, "{answered:?}");
    let location = answered.location.unwrap_or_default();
    assert!(
        location.starts_with(&format!("../../../workflows/{exec}?flash=Answer")),
        "{location}"
    );
    wait_state(&client, &exec, "COMPLETED").await;
    let run = get(&client, &format!("/workflows/{exec}")).await.json();
    assert_eq!(
        run["execution"]["output"],
        json!({ "verdict": "approve" }),
        "the decoded answer lands: {run}"
    );
    assert_eq!(naming(&client, &exec, "tool_approval:0:0:c1").await, 1);
    assert_replays(&client, &exec, __autumn_workflow_info_ui_approval_wait()).await;

    let rows = audit_rows(&client, autumn_harvest::audit::OP_WORKFLOW_AGENT_ANSWER).await;
    assert_eq!(rows.len(), 3, "one row per request: {rows:?}");
    for row in &rows {
        assert_eq!(row["source"], "ui", "{row}");
    }
    let summaries: Vec<&str> = rows
        .iter()
        .filter_map(|row| row["error_summary"].as_str())
        .collect();
    assert!(summaries.contains(&"answer_kind_mismatch"), "{rows:?}");
    assert!(summaries.contains(&"undecodable_answer"), "{rows:?}");
    assert!(
        rows.iter().any(|row| row["status"] == "succeeded"
            && row["route_or_command"].as_str().is_some_and(
                |route| route.ends_with("/agent-answers/approval/tool_approval:0:0:c1")
            )),
        "{rows:?}"
    );
}

/// Twin of `answer_form_is_refused_for_a_non_admin_session`. Outside `dev`,
/// an anonymous caller never sees the answer form, and its post is a `401`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_answer_form_is_refused_for_a_non_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_with(dir.path(), "test");
    let bogus = uuid::Uuid::new_v4();
    for kind in ["approval", "authorization"] {
        let refused = post_form(
            &client,
            &format!("/ui/workflows/{bogus}/agent-answers/{kind}"),
            "signal_name=tool_approval%3A0%3A0%3Ac1&payload=%7B%22verdict%22%3A%22approve%22%7D",
        )
        .await;
        assert_eq!(refused.status, 401, "{kind}: {refused:?}");
    }
}

// ── Build routing ────────────────────────────────────────────────────────────

/// Twins of `build_routing_page_is_reachable_via_nav` and
/// `build_routing_empty_state_shows_docs_link`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_build_routing_page_renders_the_empty_state() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let page = get(&client, "/ui/build-routing").await;
    assert_eq!(page.status, 200, "{page:?}");
    for needle in ["Build Routing", "workers", "schedules", "dead-letters"] {
        assert!(page.text.contains(needle), "{needle}: {page:?}");
    }
    assert!(
        page.text.contains("safe-deploy") || page.text.contains("No build routing configured"),
        "{page:?}"
    );
    let flashed = get(
        &client,
        "/ui/build-routing?flash=Policy%20updated%20successfully",
    )
    .await;
    assert!(
        flashed.text.contains("Policy updated successfully"),
        "{flashed:?}"
    );
}

/// The build routing forms set a policy, declare and revoke a compat pair
/// and check a retire, as on Postgres. Each write lands on the JSON routes
/// and writes one audit row with the actor `ui` and the source `ui`.
#[tokio::test(flavor = "multi_thread")]
async fn ui_build_routing_forms_write_the_routing_and_audit() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());

    let set = post_form(
        &client,
        "/ui/build-routing/set-policy",
        "queue_name=default&build_id=sha-v2&deployment_name=prod-v2",
    )
    .await;
    assert_eq!(set.status, 303, "{set:?}");
    assert_eq!(
        set.location.as_deref(),
        Some(
            "../build-routing?flash=Build%20policy%20for%20queue%20%27default%27%20set%20to%20%27sha-v2%27"
        )
    );
    let declared = post_form(
        &client,
        "/ui/build-routing/declare-compat",
        "build_id=sha-v2&compatible_with=sha-v1",
    )
    .await;
    assert_eq!(declared.status, 303, "{declared:?}");
    assert!(
        declared
            .location
            .as_deref()
            .is_some_and(|to| to.starts_with("../build-routing?flash=Declared")),
        "{declared:?}"
    );

    let page = get(&client, "/ui/build-routing").await;
    assert_eq!(page.status, 200, "{page:?}");
    for needle in [
        "sha-v2",
        "sha-v1",
        "prod-v2",
        "default",
        "set-policy",
        "declare-compat",
        "Compatibility",
        "Revoke",
    ] {
        assert!(page.text.contains(needle), "{needle}: {page:?}");
    }
    let routing = get(&client, "/admin/build-routing").await.json();
    assert_eq!(routing["policies"][0]["build_id"], "sha-v2", "{routing}");

    let revoked = post_form(
        &client,
        "/ui/build-routing/revoke-compat",
        "build_id=sha-v2&compatible_with=sha-v1",
    )
    .await;
    assert_eq!(revoked.status, 303, "{revoked:?}");
    assert!(
        revoked
            .location
            .as_deref()
            .is_some_and(|to| to.contains("Revoked%20compatibility")),
        "{revoked:?}"
    );
    let compat = get(&client, "/admin/build-routing/compat").await.json();
    assert_eq!(compat["entries"], json!([]), "{compat}");

    let retire = post_form(&client, "/ui/build-routing/retire", "build_id=sha-v1").await;
    assert_eq!(retire.status, 303, "{retire:?}");
    assert!(
        retire
            .location
            .as_deref()
            .is_some_and(|to| to.contains("safe%20to%20retire")),
        "{retire:?}"
    );

    assert_one_ui_audit_row(
        &client,
        autumn_harvest::audit::OP_BUILD_POLICY_SET,
        "POST /ui/build-routing/set-policy",
    )
    .await;
    assert_one_ui_audit_row(
        &client,
        autumn_harvest::audit::OP_BUILD_COMPAT_DECLARE,
        "POST /ui/build-routing/declare-compat",
    )
    .await;
    assert_one_ui_audit_row(
        &client,
        autumn_harvest::audit::OP_BUILD_COMPAT_REVOKE,
        "POST /ui/build-routing/revoke-compat",
    )
    .await;
}

/// A set policy form with an empty queue goes back to the page with the
/// error and the entered values, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn ui_build_routing_set_policy_with_an_empty_queue_echoes_the_form() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let empty = post_form(
        &client,
        "/ui/build-routing/set-policy",
        "queue_name=&build_id=sha-v3",
    )
    .await;
    assert_eq!(empty.status, 303, "{empty:?}");
    assert!(
        empty
            .location
            .as_deref()
            .is_some_and(|to| to.contains("must%20not%20be%20empty")),
        "{empty:?}"
    );

    let to = empty.location.unwrap();
    let to = to
        .strip_prefix("../")
        .expect("a redirect relative to the form");
    let echoed = get(&client, &format!("/ui/{to}")).await;
    assert_eq!(echoed.status, 200, "{echoed:?}");
    assert!(echoed.text.contains("sha-v3"), "{echoed:?}");
    assert!(echoed.text.contains("must not be empty"), "{echoed:?}");
}

/// Assert one succeeded audit row of `operation` on `route`, with the actor
/// and the source `ui`.
async fn assert_one_ui_audit_row(client: &TestClient, operation: &str, route: &str) {
    let rows = audit_rows(client, operation).await;
    let ui: Vec<&Value> = rows
        .iter()
        .filter(|row| row["route_or_command"] == route)
        .collect();
    assert_eq!(ui.len(), 1, "{operation}: {rows:?}");
    assert_eq!(ui[0]["source"], "ui", "{operation}: {rows:?}");
    assert_eq!(ui[0]["actor"], "ui", "{operation}: {rows:?}");
    assert_eq!(ui[0]["status"], "succeeded", "{operation}: {rows:?}");
}

/// The build routing forms need an admin, as on Postgres. The page stays
/// open.
#[tokio::test(flavor = "multi_thread")]
async fn ui_build_routing_forms_require_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app_with(dir.path(), "test");
    for (path, body) in [
        ("set-policy", "queue_name=default&build_id=sha-v2"),
        ("declare-compat", "build_id=sha-v2&compatible_with=sha-v1"),
        ("revoke-compat", "build_id=sha-v2&compatible_with=sha-v1"),
        ("retire", "build_id=sha-v1"),
    ] {
        let refused = post_form(&client, &format!("/ui/build-routing/{path}"), body).await;
        assert_eq!(refused.status, 401, "{path}: {refused:?}");
    }
    let page = get(&client, "/ui/build-routing").await;
    assert_eq!(page.status, 200, "{page:?}");
}

// ── The page guard ───────────────────────────────────────────────────────────

/// The source of the Postgres Vantage router. The guard reads its routes from
/// it, so a new Postgres page joins the guard by itself.
const POSTGRES_UI_ROUTER: &str = include_str!("../../src/ui/router.rs");

/// The JSON route behind each Postgres Vantage route, relative to the API
/// mount. A page may stay unserved on SQLite only while its JSON route is in
/// `route_parity::ROUTE_GAPS`.
const PAGE_BACKING: &[(&str, &str)] = &[
    ("GET /", "GET /workflows"),
    ("GET /dags", "GET /dags"),
    ("GET /dags/{dag_name}", "GET /dags/{dag_name}/runs"),
    (
        "GET /dags/{dag_name}/runs/{run_exec_id}/retry",
        "POST /dags/{dag_name}/runs/{run_exec_id}/retry",
    ),
    (
        "POST /dags/{dag_name}/runs/{run_exec_id}/retry",
        "POST /dags/{dag_name}/runs/{run_exec_id}/retry",
    ),
    ("GET /workflows", "GET /workflows"),
    ("GET /assets/live.js", "GET /workflows/changes/stream"),
    ("GET /workflows/{id}", "GET /workflows/{id}"),
    (
        "GET /workflows/{id}/timeline",
        "GET /workflows/{id}/timeline",
    ),
    (
        "GET /workflows/{id}/archived-history",
        "GET /workflows/{id}/archived-history",
    ),
    ("POST /workflows/{id}/cancel", "POST /workflows/{id}/cancel"),
    (
        "POST /workflows/{id}/terminate",
        "POST /workflows/{id}/terminate",
    ),
    ("POST /workflows/{id}/pause", "POST /workflows/{id}/pause"),
    ("POST /workflows/{id}/resume", "POST /workflows/{id}/resume"),
    (
        "POST /workflows/{id}/signal",
        "POST /workflows/{id}/signal/{signal_name}",
    ),
    (
        "POST /workflows/{id}/agent-answers/{kind}",
        "POST /workflows/{id}/agent-answers/approval/{signal_name}",
    ),
    ("POST /workflows/{id}/reset", "POST /workflows/{id}/reset"),
    (
        "POST /workflows/{id}/trigger-update",
        "POST /workflows/{id}/update/{update_name}",
    ),
    ("GET /workers", "GET /workers"),
    ("GET /dead-letters", "GET /dead-letters"),
    ("GET /build-routing", "GET /admin/build-routing"),
    (
        "POST /build-routing/set-policy",
        "POST /admin/build-routing/policies",
    ),
    (
        "POST /build-routing/declare-compat",
        "POST /admin/build-routing/compat",
    ),
    (
        "POST /build-routing/revoke-compat",
        "DELETE /admin/build-routing/compat/{build_id}/{compat_with}",
    ),
    (
        "POST /build-routing/retire",
        "POST /admin/build-routing/retire",
    ),
    ("GET /schedules", "GET /admin/schedules"),
    (
        "POST /schedules/bulk-pause",
        "POST /admin/schedules/{id}/pause",
    ),
    (
        "POST /schedules/bulk-resume",
        "POST /admin/schedules/{id}/resume",
    ),
    (
        "POST /schedules/{id}/pause",
        "POST /admin/schedules/{id}/pause",
    ),
    (
        "POST /schedules/{id}/resume",
        "POST /admin/schedules/{id}/resume",
    ),
    (
        "POST /schedules/{id}/delete",
        "DELETE /admin/schedules/{id}",
    ),
    (
        "POST /schedules/{id}/trigger-now",
        "POST /admin/schedules/{id}/trigger",
    ),
    (
        "GET /schedules/{id}/preview",
        "GET /admin/schedules/{id}/preview",
    ),
    ("GET /schedules/{id}/runs", "GET /admin/schedules/{id}/runs"),
    (
        "GET /schedules/{id}/backfill",
        "POST /admin/schedules/{id}/backfill",
    ),
    (
        "POST /schedules/{id}/backfill",
        "POST /admin/schedules/{id}/backfill",
    ),
    ("GET /admin/gates", "GET /admin/gates"),
    ("POST /admin/gates/{id}/lift", "DELETE /admin/gates/{id}"),
];

/// The first string literal of `text`.
fn first_literal(text: &str) -> Option<&str> {
    let start = text.find('"')? + 1;
    let len = text[start..].find('"')?;
    Some(&text[start..start + len])
}

/// Whether `text` calls the routing function `name`, as in `get(handler)`.
fn calls(text: &str, name: &str) -> bool {
    let pattern = format!("{name}(");
    text.match_indices(&pattern).any(|(at, _)| {
        text[..at]
            .chars()
            .next_back()
            .is_none_or(|c| !(c.is_alphanumeric() || c == '_'))
    })
}

/// Each `"METHOD /path"` of the Postgres Vantage router.
fn postgres_vantage_routes() -> BTreeSet<String> {
    let code: String = POSTGRES_UI_ROUTER
        .lines()
        .map(|line| line.split("//").next().unwrap_or_default())
        .collect::<Vec<_>>()
        .join("\n");
    let body = code
        .split_once("Router::new()")
        .expect("the router builds a Router")
        .1;
    let mut routes = BTreeSet::new();
    for chunk in body.split(".route(").skip(1) {
        let path = first_literal(chunk).expect("each route names its path");
        for (call, method) in [("get", "GET"), ("post", "POST")] {
            if calls(chunk, call) {
                routes.insert(format!("{method} {path}"));
            }
        }
    }
    routes
}

/// The Postgres Vantage routes that the guard reads, and their backing
/// routes, are real Postgres routes.
#[test]
fn every_vantage_route_names_a_postgres_backing_route() {
    let pages = postgres_vantage_routes();
    assert!(pages.contains("GET /workers"), "{pages:?}");
    assert!(pages.contains("POST /admin/gates/{id}/lift"), "{pages:?}");
    let backing: BTreeMap<&str, &str> = PAGE_BACKING.iter().copied().collect();
    let json: BTreeSet<String> = autumn_harvest_plugin::management_api_routes()
        .iter()
        .map(|(method, path)| format!("{method} {path}"))
        .collect();
    for page in &pages {
        let route = backing
            .get(page.as_str())
            .unwrap_or_else(|| panic!("PAGE_BACKING names no JSON route for {page}"));
        assert!(json.contains(*route), "{route} is not a Postgres route");
    }
    for (page, _) in PAGE_BACKING {
        assert!(
            pages.contains(*page),
            "{page} is not a Postgres Vantage route"
        );
    }
}

/// Each Postgres Vantage route is served on SQLite, or the JSON route behind
/// it is in `ROUTE_GAPS`. The list of pages that may stay unserved derives
/// from `ROUTE_GAPS`, so this guard adds no gap list.
#[tokio::test(flavor = "multi_thread")]
async fn every_postgres_vantage_route_is_served_or_backed_by_a_listed_route_gap() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let backing: BTreeMap<&str, &str> = PAGE_BACKING.iter().copied().collect();
    let gaps: BTreeSet<&str> = super::route_parity::ROUTE_GAPS
        .iter()
        .map(|(route, _)| *route)
        .collect();
    let mut unserved = Vec::new();
    for page in postgres_vantage_routes() {
        let (method, path) = page.split_once(' ').expect("a method and a path");
        let uri = format!("/harvest/ui{}", super::route_parity::concrete(path));
        let request = match method {
            "GET" => client.get(&uri),
            _ => client
                .post(&uri)
                .header("content-type", "application/x-www-form-urlencoded")
                .body(""),
        };
        let status = request.send().await.status.as_u16();
        let listed = backing
            .get(page.as_str())
            .is_some_and(|route| gaps.contains(route));
        if matches!(status, 501 | 405) && !listed {
            unserved.push(format!("    {page}: {status}"));
        }
    }
    assert!(
        unserved.is_empty(),
        "the SQLite plugin does not serve these Postgres Vantage routes, and \
         ROUTE_GAPS does not list their JSON routes. Port the page:\n{}",
        unserved.join("\n")
    );
}
