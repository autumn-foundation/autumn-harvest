//! The dead-letter routes on the SQLite plugin.
//!
//! Each test mirrors a test of `dlq_bulk_integration.rs`,
//! `dlq_aggregate_integration.rs` or `dlq_redrive_integration.rs`. So the
//! two backends answer the same status codes, bodies and audit rows.
//!
//! A history cap is the one writer of a dead letter on this backend. So each
//! test stores its rows in the Harvest file, as the Postgres tests insert
//! theirs. One file is one shard: shard `0`.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, Instant};

use autumn_harvest::dlq_model::DeadLetterReason;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient, TestResponse};
use serde_json::{Value, json};

const ERROR_SIG1: &str = "stripe: rate limited";
const ERROR_SIG2: &str = "db timeout after 30000ms connecting";
const SIG1: &str = "stripe: rate limited";
const SIG2: &str = "db timeout after <NUM>ms connecting";

/// The runbook of `onboarding`. The list names it on each row of a run.
const RUNBOOK: &str = "https://runbooks.example/onboarding";

/// Waits for `go`, so it stays `RUNNING`.
#[workflow(runbook = "https://runbooks.example/onboarding")]
async fn onboarding(ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Waits for `go`, so it stays `RUNNING`.
#[workflow]
async fn billing(ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Waits for `go`, so it stays `RUNNING`.
#[workflow]
async fn reporting(ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Completes at once with its input.
#[workflow]
async fn dl_done(_ctx: &WorkflowContext, n: Value) -> Result<Value, String> {
    Ok(n)
}

/// Always fails, so its run ends `FAILED`.
#[workflow]
async fn dl_broken(_ctx: &WorkflowContext, _n: Value) -> Result<Value, String> {
    Err("connection refused".to_owned())
}

/// Set once the downstream of `dl_flaky` is back.
static HEALED: AtomicBool = AtomicBool::new(false);

/// Fails until [`HEALED`] is set. Only one test starts it.
#[workflow]
async fn dl_flaky(_ctx: &WorkflowContext, n: Value) -> Result<Value, String> {
    if HEALED.load(Ordering::SeqCst) {
        Ok(n)
    } else {
        Err("connection refused".to_owned())
    }
}

fn app(dir: &Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![
                    onboarding, billing, reporting, dl_done, dl_broken, dl_flaky
                ])
                .api("/harvest"),
        )
        .build()
}

/// One answer: the status, the `Location` header and the JSON body.
#[derive(Debug)]
struct Answer {
    status: u16,
    location: Option<String>,
    body: Value,
}

fn answer(response: &TestResponse) -> Answer {
    Answer {
        status: response.status.as_u16(),
        location: response.header("location").map(ToOwned::to_owned),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

async fn get(client: &TestClient, path: &str) -> Answer {
    answer(&client.get(&format!("/harvest{path}")).send().await)
}

async fn post(client: &TestClient, path: &str, body: &Value) -> Answer {
    answer(
        &client
            .post(&format!("/harvest{path}"))
            .json(body)
            .send()
            .await,
    )
}

async fn post_form(client: &TestClient, path: &str, body: &str) -> Answer {
    answer(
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
    started.body["execution_id"].as_str().unwrap().to_owned()
}

/// Poll the run `exec` until its state is `state`.
async fn wait_state(client: &TestClient, exec: &str, state: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let read = get(client, &format!("/workflows/{exec}")).await;
        if read.body["execution"]["state"] == state {
            return;
        }
        assert!(Instant::now() < deadline, "{exec} never {state}: {read:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A run of `workflow` that ended in `state`.
async fn ended(client: &TestClient, workflow: &str, state: &str) -> String {
    let exec = start(client, workflow).await;
    wait_state(client, &exec, state).await;
    exec
}

/// Each stored row fails one microsecond after the one before, so the
/// order of the rows is the order of the writes.
static CLOCK: AtomicI64 = AtomicI64::new(0);

/// One dead letter to store.
struct Row<'a> {
    exec: &'a str,
    activity: Option<&'a str>,
    task_type: &'a str,
    error: &'a str,
    attempts: i64,
    owner: Option<&'a str>,
    queue: &'a str,
}

impl<'a> Row<'a> {
    const fn of(exec: &'a str) -> Self {
        Self {
            exec,
            activity: None,
            task_type: "ACTIVITY",
            error: "boom",
            attempts: 3,
            owner: None,
            queue: "default",
        }
    }

    const fn activity(mut self, name: &'a str) -> Self {
        self.activity = Some(name);
        self
    }

    const fn error(mut self, error: &'a str) -> Self {
        self.error = error;
        self
    }

    const fn queue(mut self, queue: &'a str) -> Self {
        self.queue = queue;
        self
    }

    const fn attempts(mut self, attempts: i64) -> Self {
        self.attempts = attempts;
        self
    }

    const fn owner(mut self, owner: &'a str) -> Self {
        self.owner = Some(owner);
        self
    }

    const fn task_type(mut self, task_type: &'a str) -> Self {
        self.task_type = task_type;
        self
    }
}

/// Store `row` in the Harvest file under `dir`. Return its id.
fn store(dir: &Path, row: &Row<'_>) -> String {
    store_in(&dir.join("app.harvest.db"), row)
}

/// Store `row` in the Harvest file `file`. Return its id.
fn store_in(file: &Path, row: &Row<'_>) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let failed_at = jiff::Timestamp::now().as_microsecond() + CLOCK.fetch_add(1, Ordering::SeqCst);
    let conn = rusqlite::Connection::open(file).unwrap();
    conn.execute(
        "INSERT INTO harvest_dead_letters \
           (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
            input_json, error, attempts, failed_at, owner, severity, workflow_name, \
            quota_key) \
         SELECT ?1, ?2, ?3, ?4, ?5, ?6, '{\"test\":true}', ?7, ?8, ?9, ?10, NULL, \
                (SELECT workflow_name FROM harvest_executions WHERE exec_id = ?5), NULL",
        rusqlite::params![
            id,
            uuid::Uuid::new_v4().to_string(),
            row.queue,
            row.task_type,
            row.exec,
            row.activity,
            row.error,
            row.attempts,
            failed_at,
            row.owner,
        ],
    )
    .unwrap();
    id
}

/// Store `count` copies of `row`.
fn store_many(dir: &Path, row: &Row<'_>, count: usize) {
    for _ in 0..count {
        store(dir, row);
    }
}

/// The number of stored dead letters, or of those of `activity`.
fn stored(dir: &Path, activity: Option<&str>) -> i64 {
    rusqlite::Connection::open(dir.join("app.harvest.db"))
        .unwrap()
        .query_row(
            "SELECT COUNT(*) FROM harvest_dead_letters \
             WHERE ?1 IS NULL OR activity_name = ?1",
            [activity],
            |r| r.get(0),
        )
        .unwrap()
}

/// The audit rows of `operation`.
async fn audit_rows(client: &TestClient, operation: &str) -> Vec<Value> {
    let rows = get(client, &format!("/admin/audit?operation={operation}")).await;
    assert_eq!(rows.status, 200, "{rows:?}");
    rows.body.as_array().cloned().expect("audit rows")
}

fn poison_pill_error() -> String {
    DeadLetterReason::PoisonPill {
        crash_strikes: 3,
        last_worker_id: Some("worker-7".to_owned()),
    }
    .to_string()
}

fn task_timeout_error() -> String {
    DeadLetterReason::WorkflowTaskTimeout {
        task_timeout_strikes: 3,
        timeout_secs: 30,
    }
    .to_string()
}

fn callback_exhausted_error() -> String {
    DeadLetterReason::CallbackDeliveryExhausted {
        delivery_id: uuid::Uuid::new_v4(),
        attempts: 10,
        last_status: Some(503),
        target: "https://hooks.example.com/x".to_owned(),
    }
    .to_string()
}

// ── List (dlq.rs) ────────────────────────────────────────────────────────────

/// The list reads the newest rows first, in the Postgres row shape with its
/// `runbook_url`. `limit` and `owner` narrow it.
#[tokio::test(flavor = "multi_thread")]
async fn the_list_reads_newest_first_in_the_postgres_shape() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "onboarding").await;
    let older = store(dir.path(), &Row::of(&exec).owner("team-a"));
    let newer = store(dir.path(), &Row::of(&exec).owner("team-b"));

    let list = get(&client, "/dead-letters").await;
    assert_eq!(list.status, 200, "{list:?}");
    let rows = list.body.as_array().expect("a plain array");
    assert_eq!(rows.len(), 2, "{list:?}");
    assert_eq!(rows[0]["id"], newer.as_str());
    assert_eq!(rows[1]["id"], older.as_str());
    for key in [
        "id",
        "original_task_id",
        "queue_name",
        "task_type",
        "workflow_exec_id",
        "activity_name",
        "input",
        "error",
        "attempts",
        "failed_at",
        "owner",
        "severity",
        "workflow_name",
        "quota_key",
        "runbook_url",
    ] {
        assert!(rows[0].get(key).is_some(), "{key} missing: {}", rows[0]);
    }
    assert_eq!(rows[0]["workflow_exec_id"], exec.as_str());
    assert_eq!(rows[0]["workflow_name"], "onboarding");
    assert_eq!(rows[0]["input"], json!({ "test": true }));
    assert_eq!(rows[0]["runbook_url"], RUNBOOK);

    let one = get(&client, "/dead-letters?limit=1").await;
    assert_eq!(one.body.as_array().map(Vec::len), Some(1), "{one:?}");
    assert_eq!(one.body[0]["id"], newer.as_str());

    let owned = get(&client, "/dead-letters?owner=team-a").await;
    assert_eq!(owned.body.as_array().map(Vec::len), Some(1), "{owned:?}");
    assert_eq!(owned.body[0]["id"], older.as_str());
}

/// Each dead-letter route needs harvest admin, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn the_dead_letter_routes_need_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "test");

    for path in [
        "/dead-letters",
        "/dead-letters/aggregate?group_by=queue_name",
    ] {
        let read = get(&client, path).await;
        assert_eq!(read.status, 401, "{path}: {read:?}");
    }
    let id = uuid::Uuid::new_v4();
    for (path, body) in [
        (
            "/dead-letters/replay".to_owned(),
            json!({ "queue_name": "q" }),
        ),
        (
            "/dead-letters/discard".to_owned(),
            json!({ "queue_name": "q" }),
        ),
        (format!("/dead-letters/{id}/replay"), json!({})),
        ("/dlq/redrive".to_owned(), json!({ "queue": "default" })),
    ] {
        let write = post(&client, &path, &body).await;
        assert!(
            write.status == 401 || write.status == 403,
            "{path}: {write:?}"
        );
    }
}

// ── Aggregate (dlq_aggregate_integration.rs) ─────────────────────────────────

/// The 50-row fixture of the Postgres aggregate tests.
///
/// It crosses `workflow_name` with `failure_signature`. Onboarding has 20
/// rows of sig1 and 5 of sig2. Billing has 10 and 8. Reporting has 4 and 3.
async fn seed_fixture(client: &TestClient, dir: &Path) {
    let onboarding = start(client, "onboarding").await;
    let billing = start(client, "billing").await;
    let reporting = start(client, "reporting").await;
    let row = |exec, activity, error| Row::of(exec).activity(activity).error(error);
    store_many(dir, &row(&onboarding, "charge_card", ERROR_SIG1), 20);
    store_many(dir, &row(&onboarding, "load_profile", ERROR_SIG2), 5);
    store_many(dir, &row(&billing, "charge_card", ERROR_SIG1), 10);
    store_many(dir, &row(&billing, "settle", ERROR_SIG2), 8);
    store_many(dir, &row(&reporting, "charge_card", ERROR_SIG1), 4);
    store_many(dir, &row(&reporting, "render", ERROR_SIG2), 3);
}

/// The 10-row cause fixture: three quarantine reasons and a plain retry
/// exhaustion cohort.
async fn seed_cause_fixture(client: &TestClient, dir: &Path) {
    let exec = start(client, "billing").await;
    let row = |error| Row::of(&exec).activity("a").error(error);
    let (poison, timeout, callback) = (
        poison_pill_error(),
        task_timeout_error(),
        callback_exhausted_error(),
    );
    store_many(dir, &row(&poison), 4);
    store_many(dir, &row(&timeout), 2);
    store_many(dir, &row(&callback), 1);
    store_many(dir, &row("connection refused"), 3);
}

/// Map a `groups` array into name -> count for one dimension.
fn counts_by(groups: &[Value], dim: &str) -> std::collections::BTreeMap<String, i64> {
    groups
        .iter()
        .map(|group| {
            (
                group["key"][dim].as_str().unwrap_or("<null>").to_owned(),
                group["count"].as_i64().unwrap_or(0),
            )
        })
        .collect()
}

fn sum_group_counts(groups: &[Value]) -> i64 {
    groups
        .iter()
        .map(|group| group["count"].as_i64().unwrap_or(0))
        .sum()
}

/// The groups of `body`.
fn groups(body: &Value) -> &[Value] {
    body["groups"].as_array().expect("groups array")
}

#[tokio::test(flavor = "multi_thread")]
async fn aggregate_group_by_workflow_name() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    seed_fixture(&client, dir.path()).await;

    let agg = get(&client, "/dead-letters/aggregate?group_by=workflow_name").await;
    assert_eq!(agg.status, 200, "{agg:?}");
    assert_eq!(agg.body["total"], 50);
    assert_eq!(agg.body["filtered_total"], 50);
    assert_eq!(agg.body["status"], "complete");
    assert_eq!(agg.body["unavailable_shards"], json!([]));
    let counts = counts_by(groups(&agg.body), "workflow_name");
    assert_eq!(counts.get("onboarding"), Some(&25));
    assert_eq!(counts.get("billing"), Some(&18));
    assert_eq!(counts.get("reporting"), Some(&7));
    assert_eq!(sum_group_counts(groups(&agg.body)), 50);
    assert_eq!(agg.body["truncated"], false);
}

#[tokio::test(flavor = "multi_thread")]
async fn aggregate_group_by_failure_signature_and_activity_name() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    seed_fixture(&client, dir.path()).await;

    let agg = get(
        &client,
        "/dead-letters/aggregate?group_by=failure_signature",
    )
    .await;
    assert_eq!(agg.status, 200, "{agg:?}");
    let counts = counts_by(groups(&agg.body), "failure_signature");
    assert_eq!(counts.get(SIG1), Some(&34), "{counts:?}");
    assert_eq!(counts.get(SIG2), Some(&16), "{counts:?}");

    let agg = get(&client, "/dead-letters/aggregate?group_by=activity_name").await;
    assert_eq!(agg.status, 200, "{agg:?}");
    let counts = counts_by(groups(&agg.body), "activity_name");
    assert_eq!(counts.get("charge_card"), Some(&34), "{counts:?}");
    assert_eq!(sum_group_counts(groups(&agg.body)), 50);
}

#[tokio::test(flavor = "multi_thread")]
async fn aggregate_hierarchical_filtered_sampled_and_rolled_up() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    seed_fixture(&client, dir.path()).await;

    let agg = get(
        &client,
        "/dead-letters/aggregate?group_by=workflow_name&group_by=failure_signature",
    )
    .await;
    assert_eq!(agg.status, 200, "{agg:?}");
    let all = groups(&agg.body);
    assert_eq!(all.len(), 6, "{all:?}");
    let onboarding_sig1 = all
        .iter()
        .find(|g| {
            g["key"]["workflow_name"] == "onboarding" && g["key"]["failure_signature"] == SIG1
        })
        .expect("onboarding × sig1");
    assert_eq!(onboarding_sig1["count"], 20);

    let filtered = get(
        &client,
        "/dead-letters/aggregate?workflow_name=onboarding&group_by=failure_signature",
    )
    .await;
    assert_eq!(filtered.body["total"], 50, "{filtered:?}");
    assert_eq!(filtered.body["filtered_total"], 25);
    let counts = counts_by(groups(&filtered.body), "failure_signature");
    assert_eq!(counts.get(SIG1), Some(&20));
    assert_eq!(counts.get(SIG2), Some(&5));

    let sampled = get(
        &client,
        "/dead-letters/aggregate?group_by=workflow_name&samples_per_group=2",
    )
    .await;
    for group in groups(&sampled.body) {
        let picked = group["sample_dead_letter_ids"].as_array().expect("samples");
        assert!(!picked.is_empty() && picked.len() <= 2, "{picked:?}");
    }

    let rolled = get(
        &client,
        "/dead-letters/aggregate?group_by=workflow_name&group_by=failure_signature&limit_groups=2",
    )
    .await;
    assert_eq!(rolled.body["truncated"], true, "{rolled:?}");
    let rolled_groups = groups(&rolled.body);
    assert_eq!(rolled_groups.len(), 3);
    assert_eq!(rolled_groups[2]["key"]["_other"], true);
    assert_eq!(sum_group_counts(rolled_groups), 50);
}

#[tokio::test(flavor = "multi_thread")]
async fn aggregate_refuses_a_bad_query_with_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    for (query, detail) in [
        ("group_by=tenant_id", "unknown group_by dimension"),
        ("limit_groups=10", "at least one group_by"),
        ("group_by=queue_name&limit_groups=9999", "limit_groups"),
    ] {
        let agg = get(&client, &format!("/dead-letters/aggregate?{query}")).await;
        assert_eq!(agg.status, 400, "{query}: {agg:?}");
        assert!(
            agg.body["detail"].as_str().unwrap_or("").contains(detail),
            "{query}: {agg:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn aggregate_group_by_dlq_reason_orders_by_count() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    seed_cause_fixture(&client, dir.path()).await;

    let agg = get(&client, "/dead-letters/aggregate?group_by=dlq_reason").await;
    assert_eq!(agg.status, 200, "{agg:?}");
    let counts = counts_by(groups(&agg.body), "dlq_reason");
    assert_eq!(counts.get("poison_pill"), Some(&4), "{counts:?}");
    assert_eq!(counts.get("workflow_task_timeout"), Some(&2), "{counts:?}");
    assert_eq!(
        counts.get("callback_delivery_exhausted"),
        Some(&1),
        "{counts:?}"
    );
    assert_eq!(counts.get("retry_exhaustion"), Some(&3), "{counts:?}");
    assert_eq!(agg.body["filtered_total"], 10);
    assert_eq!(groups(&agg.body)[0]["key"]["dlq_reason"], "poison_pill");

    let agg = get(&client, "/dead-letters/aggregate?group_by=error_class").await;
    let counts = counts_by(groups(&agg.body), "error_class");
    assert_eq!(counts.get("PoisonPill"), Some(&4), "{counts:?}");
    assert_eq!(counts.get("WorkflowTaskTimeout"), Some(&2), "{counts:?}");
    assert_eq!(
        counts.get("CallbackDeliveryExhausted"),
        Some(&1),
        "{counts:?}"
    );
    assert_eq!(counts.get("connection"), Some(&3), "{counts:?}");
}

// ── Bulk replay and discard (dlq_bulk_integration.rs) ───────────────────────

/// An empty filter is a `400` on both routes, with a failed audit row.
#[tokio::test(flavor = "multi_thread")]
async fn bulk_with_empty_filter_returns_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    for (route, operation) in [
        ("/dead-letters/replay", "dlq.replay.bulk"),
        ("/dead-letters/discard", "dlq.discard.bulk"),
    ] {
        let refused = post(&client, route, &json!({})).await;
        assert_eq!(refused.status, 400, "{route}: {refused:?}");
        assert!(
            refused.body["error"]
                .as_str()
                .unwrap_or("")
                .contains("bulk filter must specify at least one criterion"),
            "{route}: {refused:?}"
        );
        let rows = audit_rows(&client, operation).await;
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0]["status"], "failed");
        assert_eq!(rows[0]["error_summary"], "empty bulk filter");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn bulk_replay_dry_run_previews_without_writing() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "onboarding").await;
    store_many(dir.path(), &Row::of(&exec).activity("preview_task"), 3);

    let preview = post(
        &client,
        "/dead-letters/replay",
        &json!({ "activity_name": "preview_task", "dry_run": true }),
    )
    .await;
    assert_eq!(preview.status, 200, "{preview:?}");
    super::wire_contract::dead_letter_bulk_shape(&preview.body);
    assert_eq!(preview.body["matched"], 3);
    assert_eq!(preview.body["acted_on"], 0);
    assert_eq!(preview.body["dry_run"], true);
    assert_eq!(preview.body["ids"].as_array().map(Vec::len), Some(3));
    assert_eq!(stored(dir.path(), None), 3, "a dry run writes nothing");
    assert_eq!(
        audit_rows(&client, "dlq.replay.bulk").await,
        Vec::<Value>::new()
    );
}

/// A replay of the rows of a running run drains them. The drive pass
/// already drives the run, so the run stays `RUNNING`.
#[tokio::test(flavor = "multi_thread")]
async fn bulk_replay_drains_the_rows_and_audits_once() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "onboarding").await;
    store_many(dir.path(), &Row::of(&exec).activity("replay_task"), 3);

    let replay = post(
        &client,
        "/dead-letters/replay",
        &json!({ "activity_name": "replay_task" }),
    )
    .await;
    assert_eq!(replay.status, 200, "{replay:?}");
    super::wire_contract::dead_letter_bulk_shape(&replay.body);
    assert_eq!(replay.body["matched"], 3);
    assert_eq!(replay.body["acted_on"], 3);
    assert_eq!(replay.body["skipped"], 0);
    assert_eq!(replay.body["dry_run"], false);
    assert_eq!(replay.body["failures"], json!([]));
    assert_eq!(stored(dir.path(), None), 0, "the replay drains the rows");
    wait_state(&client, &exec, "RUNNING").await;
    let rows = audit_rows(&client, "dlq.replay.bulk").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    assert_eq!(rows[0]["target_type"], "dead_letter");

    let again = post(
        &client,
        "/dead-letters/replay",
        &json!({ "activity_name": "replay_task" }),
    )
    .await;
    assert_eq!(again.status, 200, "{again:?}");
    assert_eq!(again.body["matched"], 0, "no rows remain to match");
    assert_eq!(again.body["ids"], json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn bulk_discard_removes_entries() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "onboarding").await;
    store_many(dir.path(), &Row::of(&exec).activity("discard_task"), 3);

    let discard = post(
        &client,
        "/dead-letters/discard",
        &json!({ "activity_name": "discard_task" }),
    )
    .await;
    assert_eq!(discard.status, 200, "{discard:?}");
    assert_eq!(discard.body["matched"], 3);
    assert_eq!(discard.body["acted_on"], 3);
    assert_eq!(discard.body["failures"], json!([]));
    assert_eq!(stored(dir.path(), None), 0);
    let rows = audit_rows(&client, "dlq.discard.bulk").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
}

/// A row whose run cannot take a replay fails alone. The other rows go,
/// and the route answers `200`.
#[tokio::test(flavor = "multi_thread")]
async fn bulk_replay_per_row_failure_does_not_halt_other_rows() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let running = start(&client, "onboarding").await;
    let done = ended(&client, "dl_done", "COMPLETED").await;
    store(dir.path(), &Row::of(&running).activity("mixed_task"));
    let bad = store(dir.path(), &Row::of(&done).activity("mixed_task"));
    store(dir.path(), &Row::of(&running).activity("mixed_task"));

    let replay = post(
        &client,
        "/dead-letters/replay",
        &json!({ "activity_name": "mixed_task" }),
    )
    .await;
    assert_eq!(replay.status, 200, "{replay:?}");
    assert_eq!(replay.body["matched"], 3);
    assert_eq!(replay.body["acted_on"], 2);
    assert_eq!(replay.body["skipped"], 0);
    let failures = replay.body["failures"].as_array().expect("failures");
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(failures[0]["id"], bad.as_str());
    assert_eq!(stored(dir.path(), None), 1, "the refused row stays");
    let rows = audit_rows(&client, "dlq.replay.bulk").await;
    assert_eq!(rows[0]["status"], "failed", "{rows:?}");
    assert_eq!(rows[0]["error_summary"], "1 failures");
}

/// The bulk dry-run match of a cause cohort equals its aggregate facet.
#[tokio::test(flavor = "multi_thread")]
async fn bulk_cause_dry_run_count_equals_aggregate_facet() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "billing").await;
    store_many(
        dir.path(),
        &Row::of(&exec).activity("pp").error(&poison_pill_error()),
        4,
    );
    store_many(
        dir.path(),
        &Row::of(&exec).activity("plain").error("connection refused"),
        3,
    );

    let agg = get(&client, "/dead-letters/aggregate?group_by=dlq_reason").await;
    let facet = groups(&agg.body)
        .iter()
        .find(|g| g["key"]["dlq_reason"] == "poison_pill")
        .expect("poison_pill facet")["count"]
        .as_i64()
        .expect("count");
    assert_eq!(facet, 4);
    for route in ["/dead-letters/discard", "/dead-letters/replay"] {
        let preview = post(
            &client,
            route,
            &json!({ "dlq_reason": "poison_pill", "dry_run": true }),
        )
        .await;
        assert_eq!(preview.status, 200, "{route}: {preview:?}");
        assert_eq!(preview.body["matched"], facet, "{route}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn bulk_discard_error_class_deletes_only_matching() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "billing").await;
    store_many(
        dir.path(),
        &Row::of(&exec).activity("pp").error(&poison_pill_error()),
        4,
    );
    store_many(
        dir.path(),
        &Row::of(&exec).activity("plain").error("connection refused"),
        3,
    );

    let discard = post(
        &client,
        "/dead-letters/discard",
        &json!({ "error_class": "PoisonPill" }),
    )
    .await;
    assert_eq!(discard.status, 200, "{discard:?}");
    assert_eq!(discard.body["matched"], 4);
    assert_eq!(discard.body["acted_on"], 4);
    assert_eq!(stored(dir.path(), Some("pp")), 0);
    assert_eq!(stored(dir.path(), Some("plain")), 3);
}

/// The cause filter runs before the limit clips the rows.
#[tokio::test(flavor = "multi_thread")]
async fn bulk_cause_post_filter_precedes_limit() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "billing").await;
    let poison = poison_pill_error();
    for _ in 0..5 {
        store(dir.path(), &Row::of(&exec).activity("pp").error(&poison));
        store(
            dir.path(),
            &Row::of(&exec).activity("plain").error("connection refused"),
        );
    }

    let discard = post(
        &client,
        "/dead-letters/discard",
        &json!({ "dlq_reason": "poison_pill", "limit": 3 }),
    )
    .await;
    assert_eq!(discard.status, 200, "{discard:?}");
    assert_eq!(discard.body["matched"], 5);
    assert_eq!(discard.body["acted_on"], 3);
    assert_eq!(stored(dir.path(), Some("pp")), 2);
    assert_eq!(stored(dir.path(), Some("plain")), 5);
}

/// An empty cause value is a `400` in JSON and in a form. A cause-only
/// filter is substantive.
#[tokio::test(flavor = "multi_thread")]
async fn bulk_cause_filter_edges() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    for value in ["", "   "] {
        let refused = post(
            &client,
            "/dead-letters/discard",
            &json!({ "dlq_reason": value }),
        )
        .await;
        assert_eq!(refused.status, 400, "{value:?}: {refused:?}");
    }
    let form = post_form(
        &client,
        "/dead-letters/discard",
        "dlq_reason=&workflow_name=x",
    )
    .await;
    assert_eq!(form.status, 400, "{form:?}");
    let cause_only = post(
        &client,
        "/dead-letters/discard",
        &json!({ "dlq_reason": "poison_pill", "dry_run": true }),
    )
    .await;
    assert_eq!(cause_only.status, 200, "{cause_only:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn bulk_min_attempts_filter_narrows_and_refuses_below_one() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "billing").await;
    store_many(dir.path(), &Row::of(&exec).activity("few").attempts(1), 2);
    store_many(dir.path(), &Row::of(&exec).activity("many").attempts(5), 3);

    let preview = post(
        &client,
        "/dead-letters/discard",
        &json!({ "min_attempts": 3, "dry_run": true }),
    )
    .await;
    assert_eq!(preview.status, 200, "{preview:?}");
    assert_eq!(preview.body["matched"], 3);

    for value in [0, -1] {
        let refused = post(
            &client,
            "/dead-letters/discard",
            &json!({ "min_attempts": value }),
        )
        .await;
        assert_eq!(refused.status, 400, "{value}: {refused:?}");
    }
}

/// `dead_letter_id`, `task_type` and `shard_id` select rows, as on Postgres.
/// One file is shard `0`, so another shard matches nothing.
#[tokio::test(flavor = "multi_thread")]
async fn bulk_selects_by_id_task_type_and_shard() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "billing").await;
    let one = store(dir.path(), &Row::of(&exec).activity("sel"));
    store(
        dir.path(),
        &Row::of(&exec).activity("sel").task_type("WORKFLOW"),
    );

    let by_id = post(
        &client,
        "/dead-letters/discard",
        &json!({ "dead_letter_id": one, "dry_run": true }),
    )
    .await;
    assert_eq!(by_id.body["matched"], 1, "{by_id:?}");
    assert_eq!(by_id.body["ids"], json!([one]));

    let by_type = post(
        &client,
        "/dead-letters/discard",
        &json!({ "task_type": "workflow", "dry_run": true }),
    )
    .await;
    assert_eq!(by_type.body["matched"], 1, "{by_type:?}");
    let bad_type = post(
        &client,
        "/dead-letters/discard",
        &json!({ "task_type": "timer" }),
    )
    .await;
    assert_eq!(bad_type.status, 400, "{bad_type:?}");

    let other_shard = post(
        &client,
        "/dead-letters/discard",
        &json!({ "activity_name": "sel", "shard_id": 1 }),
    )
    .await;
    assert_eq!(other_shard.status, 200, "{other_shard:?}");
    assert_eq!(other_shard.body["matched"], 0);
    assert_eq!(stored(dir.path(), None), 2);
    let this_shard = post(
        &client,
        "/dead-letters/discard",
        &json!({ "activity_name": "sel", "shard_id": 0 }),
    )
    .await;
    assert_eq!(this_shard.body["acted_on"], 2, "{this_shard:?}");
    let rows = audit_rows(&client, "dlq.discard.bulk").await;
    assert!(rows.iter().any(|row| row["shard_id"] == 0), "{rows:?}");
}

/// A form post from the Vantage page answers a redirect with a flash, as on
/// Postgres. A preview writes nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_form_post_redirects_with_a_flash() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "billing").await;
    let id = store(dir.path(), &Row::of(&exec).activity("form"));

    let preview = post_form(
        &client,
        "/dead-letters/discard",
        &format!("dead_letter_id={id}&dry_run=true"),
    )
    .await;
    assert_eq!(preview.status, 303, "{preview:?}");
    assert_eq!(
        preview.location.as_deref(),
        Some("../ui/dead-letters?flash=0%20dead-letter%20entries%20previewed")
    );
    let discard = post_form(
        &client,
        "/dead-letters/discard",
        &format!("dead_letter_id={id}"),
    )
    .await;
    assert_eq!(discard.status, 303, "{discard:?}");
    assert_eq!(
        discard.location.as_deref(),
        Some("../ui/dead-letters?flash=1%20dead-letter%20entry%20discarded")
    );
    assert_eq!(stored(dir.path(), None), 0);
    let rows = audit_rows(&client, "dlq.discard.bulk").await;
    assert_eq!(rows[0]["source"], "ui", "{rows:?}");
}

// ── Single replay (dlq.rs) ──────────────────────────────────────────────────

/// A replay of the row of a running run answers `202` and drains the row.
/// A run here has no task row, so `task_id` names the run.
#[tokio::test(flavor = "multi_thread")]
async fn a_single_replay_of_a_running_run_is_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start(&client, "onboarding").await;
    let id = store(dir.path(), &Row::of(&exec));

    let replay = post(&client, &format!("/dead-letters/{id}/replay"), &json!({})).await;
    assert_eq!(replay.status, 202, "{replay:?}");
    super::wire_contract::dead_letter_replay_shape(&replay.body);
    assert_eq!(
        replay.body,
        json!({ "ok": true, "dead_letter_id": id, "task_id": exec })
    );
    assert_eq!(stored(dir.path(), None), 0);
    let rows = audit_rows(&client, "dlq.replay").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");
    assert_eq!(rows[0]["target_id"], id.as_str());
}

/// A malformed id is a `400`, an unknown id a `404`, and a row of a run that
/// is not running a `409`. Each writes a failed audit row.
#[tokio::test(flavor = "multi_thread")]
async fn a_single_replay_refuses_with_the_postgres_statuses() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let done = ended(&client, "dl_done", "COMPLETED").await;
    let id = store(dir.path(), &Row::of(&done));

    let malformed = post(&client, "/dead-letters/not-a-uuid/replay", &json!({})).await;
    assert_eq!(malformed.status, 400, "{malformed:?}");
    let unknown = uuid::Uuid::new_v4();
    let missing = post(
        &client,
        &format!("/dead-letters/{unknown}/replay"),
        &json!({}),
    )
    .await;
    assert_eq!(missing.status, 404, "{missing:?}");
    let refused = post(&client, &format!("/dead-letters/{id}/replay"), &json!({})).await;
    assert_eq!(refused.status, 409, "{refused:?}");
    assert_eq!(
        refused.body["detail"],
        format!("workflow not running: {done}"),
        "{refused:?}"
    );
    assert_eq!(stored(dir.path(), None), 1, "a refusal writes nothing");

    let rows = audit_rows(&client, "dlq.replay").await;
    assert_eq!(rows.len(), 3, "{rows:?}");
    assert!(rows.iter().all(|row| row["status"] == "failed"), "{rows:?}");
    assert!(
        rows.iter().any(|row| row["target_id"] == "not-a-uuid"
            && row["error_summary"] == "malformed dead-letter id"),
        "{rows:?}"
    );
}

/// A replay of a dead letter whose run is gone answers `404` and names the
/// run, as on Postgres. The dead letter stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_single_replay_of_a_dead_letter_whose_run_is_gone_is_404() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let gone = uuid::Uuid::new_v4().to_string();
    let id = store(dir.path(), &Row::of(&gone).task_type("WORKFLOW"));

    let replay = post(&client, &format!("/dead-letters/{id}/replay"), &json!({})).await;
    assert_eq!(replay.status, 404, "{replay:?}");
    assert_eq!(
        replay.body["detail"],
        format!("execution not found: {gone}"),
        "{replay:?}"
    );
    assert_eq!(stored(dir.path(), None), 1, "a refusal writes nothing");
}

/// A bulk replay counts a dead letter whose run is gone as a failure that
/// names the run, as on Postgres. The other rows go.
#[tokio::test(flavor = "multi_thread")]
async fn a_bulk_replay_counts_a_dead_letter_whose_run_is_gone_as_a_failure() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let running = start(&client, "onboarding").await;
    let gone = uuid::Uuid::new_v4().to_string();
    let bad = store(
        dir.path(),
        &Row::of(&gone).task_type("WORKFLOW").queue("gonebulkq"),
    );
    store(dir.path(), &Row::of(&running).queue("gonebulkq"));

    let replay = post(
        &client,
        "/dead-letters/replay",
        &json!({ "queue_name": "gonebulkq" }),
    )
    .await;
    assert_eq!(replay.status, 200, "{replay:?}");
    assert_eq!(replay.body["matched"], 2, "{replay:?}");
    assert_eq!(replay.body["acted_on"], 1, "{replay:?}");
    assert_eq!(replay.body["skipped"], 0, "{replay:?}");
    let failures = replay.body["failures"].as_array().expect("failures");
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert_eq!(failures[0]["id"], bad.as_str());
    assert_eq!(
        failures[0]["reason"],
        format!("execution not found: {gone}"),
        "{failures:?}"
    );
    assert_eq!(stored(dir.path(), None), 1, "the refused row stays");
}

// ── Redrive (dlq_redrive_integration.rs) ─────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn redrive_empty_filter_returns_400() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let refused = post(&client, "/dlq/redrive", &json!({})).await;
    assert_eq!(refused.status, 400, "{refused:?}");
    let rows = audit_rows(&client, "dlq.redrive").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["error_summary"], "empty bulk filter");
}

#[tokio::test(flavor = "multi_thread")]
async fn redrive_dry_run_previews_without_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = ended(&client, "dl_broken", "FAILED").await;
    store(dir.path(), &Row::of(&exec).queue("dryq"));

    let preview = post(
        &client,
        "/dlq/redrive",
        &json!({ "queue": "dryq", "dry_run": true }),
    )
    .await;
    super::wire_contract::dlq_redrive_shape(&preview.body);
    assert_eq!(preview.status, 200, "{preview:?}");
    assert_eq!(preview.body["dry_run"], true);
    assert_eq!(preview.body["matched"], 1);
    assert_eq!(preview.body["redriven"], 0);
    assert_eq!(preview.body["ids"].as_array().map(Vec::len), Some(1));
    wait_state(&client, &exec, "FAILED").await;
    assert_eq!(stored(dir.path(), None), 1);
}

/// A redrive reopens the `FAILED` run, which then completes. It writes one
/// audit row, and the history replays.
#[tokio::test(flavor = "multi_thread")]
async fn redrive_real_reactivates_and_writes_audit() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = ended(&client, "dl_flaky", "FAILED").await;
    store(dir.path(), &Row::of(&exec).error("connection refused"));
    HEALED.store(true, Ordering::SeqCst);

    let redrive = post(
        &client,
        "/dlq/redrive",
        &json!({ "error_contains": "connection", "reason": "fixed" }),
    )
    .await;
    assert_eq!(redrive.status, 200, "{redrive:?}");
    assert_eq!(redrive.body["redriven"], 1);
    assert_eq!(redrive.body["failed"], 0);
    wait_state(&client, &exec, "COMPLETED").await;
    assert_eq!(stored(dir.path(), None), 0);
    let rows = audit_rows(&client, "dlq.redrive").await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["status"], "succeeded");

    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    let events = handle
        .history(exec.parse().expect("an execution id"))
        .await
        .expect("history");
    assert!(
        events
            .iter()
            .any(|event| matches!(event, WorkflowEvent::WorkflowRedriven { .. })),
        "{events:?}"
    );
    let report = WorkflowReplayer::new()
        .register(vec![dl_flaky_info()])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn redrive_max_caps_matched_vs_redriven() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    for _ in 0..4 {
        let exec = ended(&client, "dl_broken", "FAILED").await;
        store(dir.path(), &Row::of(&exec).queue("capq"));
    }

    let redrive = post(
        &client,
        "/dlq/redrive",
        &json!({ "queue": "capq", "max": 2 }),
    )
    .await;
    assert_eq!(redrive.status, 200, "{redrive:?}");
    assert_eq!(redrive.body["matched"], 4);
    assert_eq!(redrive.body["redriven"], 2);

    let other_shard = post(
        &client,
        "/dlq/redrive",
        &json!({ "queue": "capq", "shard_id": 1, "dry_run": true }),
    )
    .await;
    assert_eq!(other_shard.body["matched"], 0, "{other_shard:?}");
}

/// A completed run is not resurrectable. Its row is a failure, and a call
/// with no redrive answers `500`.
#[tokio::test(flavor = "multi_thread")]
async fn redrive_terminal_execution_surfaces_as_failure() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = ended(&client, "dl_done", "COMPLETED").await;
    store(dir.path(), &Row::of(&exec).queue("termq"));

    let redrive = post(&client, "/dlq/redrive", &json!({ "queue": "termq" })).await;
    assert_eq!(redrive.status, 500, "{redrive:?}");
    assert_eq!(redrive.body["redriven"], 0);
    assert_eq!(redrive.body["failed"], 1);
    assert!(
        redrive.body["failures"][0]["reason"]
            .as_str()
            .unwrap_or("")
            .to_lowercase()
            .contains("not resurrectable"),
        "{redrive:?}"
    );
    let rows = audit_rows(&client, "dlq.redrive").await;
    assert_eq!(rows[0]["status"], "failed", "{rows:?}");
    assert_eq!(rows[0]["error_summary"], "1 failures");
}
