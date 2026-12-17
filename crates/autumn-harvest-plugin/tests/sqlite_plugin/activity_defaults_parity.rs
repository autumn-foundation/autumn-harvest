//! `GET` and `PATCH /admin/activity-types/{activity_name}/defaults` on the
//! SQLite plugin.
//!
//! Each test mirrors a test of `activity_defaults_integration.rs` or
//! `activity_cap_override_integration.rs`. Both backends call the shared
//! shape checks of `support/wire_contract.rs`. The override and its audit
//! row live in the control file, as they live on the default shard of
//! Postgres.
//!
//! The Postgres tests enqueue task rows with no worker. Here each raw task
//! row sits on a queue that no worker polls, so no claim moves it. A change
//! of the cap rewrites the stored cap of each live row, as on Postgres.

// The `#[workflow]` macro reads the unused `_ctx` through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use autumn_harvest::policy::{JitterPolicy, RetryPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

use super::wire_contract;

/// A remote activity that declares all five defaults.
const CHARGE: &str = "ad_charge_card";
/// A remote activity that declares none.
const PLAIN: &str = "ad_send_receipt";
/// A local activity with a retry policy and a `start_to_close`.
const LOCAL: &str = "ad_checksum";
/// A remote activity with a code cap of 3 under its own key.
const CAPPED: &str = "ad_call_partner";
/// A remote activity with no code cap.
const UNCAPPED: &str = "ad_send_mail";
/// Two remote activities that share one key.
const SHARED_A: &str = "ad_sync_orders";
const SHARED_B: &str = "ad_sync_refunds";
/// A local activity with a code cap.
const LOCAL_CAPPED: &str = "ad_hash_inline";
/// Calls [`CHARGE`] once.
const CHARGE_WF: &str = "ad_charge_flow";

const CODE_CAP: u32 = 3;
const OPERATION: &str = "activity_type.defaults";
/// A queue that no worker of the test app polls.
const PARKED: &str = "ad_parked";

/// The code retry policy of [`CHARGE`] and [`LOCAL`], as on Postgres.
fn code_policy() -> RetryPolicy {
    RetryPolicy {
        max_attempts: 5,
        initial_interval: Duration::from_millis(250),
        backoff_coefficient: 2.0,
        max_interval: Duration::from_secs(10),
        non_retryable_errors: vec!["Fatal".to_string()],
        jitter: JitterPolicy::None,
    }
}

#[activity(
    retry = code_policy(),
    start_to_close = "30s",
    heartbeat_timeout = "2s",
    schedule_to_start = "60s",
    schedule_to_close = "600s"
)]
async fn ad_charge_card(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

#[activity]
async fn ad_send_receipt(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

#[activity(local = true, retry = code_policy(), start_to_close = "30s")]
async fn ad_checksum(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

#[activity(start_to_close = "30s", max_concurrent = 3)]
async fn ad_call_partner(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

#[activity(start_to_close = "30s")]
async fn ad_send_mail(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

#[activity(
    start_to_close = "30s",
    max_concurrent = 2,
    concurrency_key = "partner_api"
)]
async fn ad_sync_orders(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

#[activity(
    start_to_close = "30s",
    max_concurrent = 2,
    concurrency_key = "partner_api"
)]
async fn ad_sync_refunds(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

#[activity(local = true, start_to_close = "30s", max_concurrent = 2)]
async fn ad_hash_inline(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

#[workflow]
async fn ad_charge_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity(&ad_charge_card_info(), input)
        .await
        .map_err(|e| e.to_string())
}

fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![ad_charge_flow])
        .activities(activities![
            ad_charge_card,
            ad_send_receipt,
            ad_checksum,
            ad_call_partner,
            ad_send_mail,
            ad_sync_orders,
            ad_sync_refunds,
            ad_hash_inline,
        ])
        .api("/harvest")
}

/// A `dev` app, whose every caller is an admin.
fn admin_app(dir: &Path) -> TestClient {
    app(dir, "dev")
}

fn app(dir: &Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin())
        .build()
}

fn harvest_file(dir: &Path) -> PathBuf {
    dir.join("app.harvest.db")
}

fn route(name: &str) -> String {
    format!("/harvest/admin/activity-types/{name}/defaults")
}

/// One answer: the status and the JSON body, or `null`.
async fn get(client: &TestClient, path: &str) -> (u16, Value) {
    let response = client.get(path).send().await;
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (response.status.as_u16(), body)
}

async fn patch(client: &TestClient, name: &str, body: Value) -> (u16, Value) {
    let response = client.patch(&route(name)).json(&body).send().await;
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (response.status.as_u16(), body)
}

/// The audit rows of the route, oldest first.
async fn audit_rows(client: &TestClient) -> Vec<Value> {
    let (status, body) = get(
        client,
        &format!("/harvest/admin/audit?operation={OPERATION}"),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let mut rows = body.as_array().cloned().unwrap_or_default();
    rows.reverse();
    rows
}

fn raw(dir: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(harvest_file(dir)).expect("open the Harvest file");
    conn.busy_timeout(Duration::from_secs(5))
        .expect("busy timeout");
    conn
}

/// Insert a live task row of [`CAPPED`] under the code cap, on a queue that
/// no worker polls. Returns its id.
fn enqueue(dir: &Path, state: &str) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    raw(dir)
        .execute(
            "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, queue, \
             state, attempt, run_at, seq, scheduled_at, concurrency_key, concurrency_cap) \
             VALUES (?1, ?2, ?3, ?4, 'null', ?5, ?6, 0, 0, \
                     (SELECT COALESCE(MAX(seq), 0) + 1 FROM harvest_tasks), 0, ?4, ?7)",
            rusqlite::params![
                id,
                uuid::Uuid::new_v4().to_string(),
                uuid::Uuid::new_v4().to_string(),
                CAPPED,
                PARKED,
                state,
                CODE_CAP
            ],
        )
        .expect("insert a task row");
    id
}

/// The state and the stored cap of each row, in the order of `ids`.
fn rows(dir: &Path, ids: &[&str]) -> Vec<(String, Option<i64>)> {
    let conn = raw(dir);
    ids.iter()
        .map(|id| {
            conn.query_row(
                "SELECT state, concurrency_cap FROM harvest_tasks WHERE task_id = ?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("a row")
        })
        .collect()
}

/// Start one run of [`CHARGE_WF`], wait for it to complete and return the
/// stored `start_to_close_ms` of its task. The history replays on the core.
async fn charge_once(client: &TestClient, dir: &Path) -> Option<i64> {
    let response = client
        .post(&format!("/harvest/workflows/{CHARGE_WF}/start"))
        .json(&json!({ "input": 7 }))
        .send()
        .await;
    assert!(
        response.status.is_success(),
        "start: {} {}",
        response.status,
        String::from_utf8_lossy(&response.body)
    );
    let body: Value = response.json();
    let exec = body["execution_id"].as_str().expect("an id").to_owned();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (status, body) = get(client, &format!("/harvest/workflows/{exec}")).await;
        if status == 200 && body["execution"]["state"] == "COMPLETED" {
            break;
        }
        assert!(Instant::now() < deadline, "timed out waiting on {exec}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_replays(client, &exec).await;
    raw(dir)
        .query_row(
            "SELECT start_to_close_ms FROM harvest_tasks WHERE exec_id = ?1",
            [&exec],
            |row| row.get(0),
        )
        .expect("the task row")
}

/// The history of `exec` replays on the core.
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
        .register(vec![ad_charge_flow_info()])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "the history must replay on the core engine:\n{report}"
    );
}

// ── activity_defaults_integration.rs ─────────────────────────────────────────

/// Mirrors `get_reports_the_code_override_and_effective_values`.
#[tokio::test(flavor = "multi_thread")]
async fn get_reports_the_code_override_and_effective_values() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, body) = get(&client, &route(CHARGE)).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::activity_defaults_view_shape(&body, CHARGE);
    assert_eq!(body["activity_name"], CHARGE);
    assert_eq!(body["local"], false);
    assert_eq!(body["code"]["retry_max_attempts"], 5);
    assert_eq!(body["code"]["retry_initial_interval_ms"], 250);
    assert_eq!(body["code"]["retry_max_interval_ms"], 10_000);
    assert_eq!(body["code"]["start_to_close_ms"], 30_000);
    assert_eq!(body["code"]["heartbeat_timeout_ms"], 2_000);
    assert_eq!(body["code"]["schedule_to_start_ms"], 60_000);
    assert_eq!(body["code"]["schedule_to_close_ms"], 600_000);
    assert_eq!(body["override"], Value::Null);
    assert_eq!(body["effective"], body["code"]);

    let (status, body) = get(&client, &route("no_such_activity")).await;
    assert_eq!(status, 404, "{body}");
}

/// Mirrors `a_patch_applies_at_once_and_a_clear_restores_the_code_values`.
///
/// Postgres reads the cache of the registry. Here a run of the activity
/// shows the write-through: its task stores the override at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_patch_applies_at_once_and_a_clear_restores_the_code_values() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, body) = patch(
        &client,
        CHARGE,
        json!({
            "retry_max_attempts": 1,
            "start_to_close_ms": 90_000,
            "heartbeat_timeout_ms": 4_000,
            "reason": "INC-77 downstream is slow",
        }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    wire_contract::activity_defaults_patch_shape(&body, CHARGE);
    assert_eq!(body["override"]["retry_max_attempts"], 1);
    assert_eq!(body["override"]["start_to_close_ms"], 90_000);
    assert_eq!(body["override"]["schedule_to_start_ms"], Value::Null);
    assert_eq!(body["override"]["reason"], "INC-77 downstream is slow");
    assert!(body["override"]["updated_by"].is_string(), "{body}");
    assert_eq!(body["effective"]["retry_max_attempts"], 1);
    assert_eq!(body["effective"]["retry_initial_interval_ms"], 250);
    assert_eq!(body["effective"]["start_to_close_ms"], 90_000);
    assert_eq!(body["effective"]["heartbeat_timeout_ms"], 4_000);
    assert_eq!(body["effective"]["schedule_to_start_ms"], 60_000);
    assert_eq!(body["code"]["start_to_close_ms"], 30_000);
    assert_eq!(
        charge_once(&client, dir.path()).await,
        Some(90_000),
        "the write-through reaches the next schedule"
    );

    let (status, body) = patch(&client, CHARGE, json!({ "start_to_close_ms": null })).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::activity_defaults_patch_shape(&body, CHARGE);
    assert_eq!(body["override"]["start_to_close_ms"], Value::Null);
    assert_eq!(
        body["override"]["retry_max_attempts"], 1,
        "an unnamed field stays"
    );
    assert_eq!(body["effective"]["start_to_close_ms"], 30_000);

    let (status, body) = patch(&client, CHARGE, json!({ "clear_override": true })).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::activity_defaults_patch_shape(&body, CHARGE);
    assert_eq!(body["override"], Value::Null);
    assert_eq!(body["effective"], body["code"]);
    assert_eq!(charge_once(&client, dir.path()).await, Some(30_000));

    let (status, body) = get(&client, &route(CHARGE)).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::activity_defaults_view_shape(&body, CHARGE);
    assert_eq!(body["override"], Value::Null);

    let rows = audit_rows(&client).await;
    assert_eq!(rows.len(), 3, "one audit row per change: {rows:?}");
    for row in rows {
        assert_eq!(row["status"], "succeeded", "{row}");
        assert_eq!(row["target_id"], CHARGE, "{row}");
        assert_eq!(row["error_summary"], Value::Null, "{row}");
    }
}

/// Mirrors `each_refused_change_is_audited_and_stores_nothing`.
#[tokio::test(flavor = "multi_thread")]
async fn each_refused_change_is_audited_and_stores_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let cases = [
        (PLAIN, json!({ "retry_max_attempts": 2 }), "retry_policy"),
        (
            PLAIN,
            json!({ "heartbeat_timeout_ms": 1_000 }),
            "heartbeat_timeout",
        ),
        (LOCAL, json!({ "schedule_to_start_ms": 1_000 }), "local"),
        (LOCAL, json!({ "schedule_to_close_ms": 1_000 }), "local"),
        (LOCAL, json!({ "heartbeat_timeout_ms": 1_000 }), "local"),
        (CHARGE, json!({ "start_to_close_ms": 0 }), "at least"),
        (
            CHARGE,
            json!({ "retry_initial_interval_ms": 5_000, "retry_max_interval_ms": 1_000 }),
            "retry_max_interval_ms",
        ),
        (CHARGE, json!({}), "empty patch"),
        (CHARGE, json!({ "bogus": 1 }), "invalid request body"),
        (
            "__harvest_session_acquire",
            json!({ "start_to_close_ms": 1_000 }),
            "reserved",
        ),
        (
            "__harvest_canary_probe_activity",
            json!({ "schedule_to_start_ms": 1 }),
            "reserved",
        ),
    ];
    for (name, body, needle) in &cases {
        let (status, response) = patch(&client, name, body.clone()).await;
        assert_eq!(status, 400, "{name} {body}: {response}");
        let text = response.to_string();
        assert!(
            text.contains(needle),
            "{name} {body}: {text} lacks {needle}"
        );
    }
    let (status, _) = patch(
        &client,
        "no_such_activity",
        json!({ "start_to_close_ms": 1_000 }),
    )
    .await;
    assert_eq!(status, 404);

    let rows = audit_rows(&client).await;
    assert_eq!(rows.len(), cases.len() + 1, "{rows:?}");
    assert!(
        rows.iter()
            .all(|row| row["status"] == "failed" && row["error_summary"].is_string()),
        "{rows:?}"
    );
    for name in [CHARGE, PLAIN, LOCAL] {
        let (_, body) = get(&client, &route(name)).await;
        assert_eq!(body["override"], Value::Null, "{name}");
    }
    assert_eq!(
        charge_once(&client, dir.path()).await,
        Some(30_000),
        "the cache holds no override"
    );
}

/// Mirrors `a_local_activity_takes_its_two_supported_fields`.
#[tokio::test(flavor = "multi_thread")]
async fn a_local_activity_takes_its_two_supported_fields() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, body) = patch(
        &client,
        LOCAL,
        json!({ "retry_max_attempts": 2, "start_to_close_ms": 5_000 }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    wire_contract::activity_defaults_patch_shape(&body, LOCAL);
    assert_eq!(body["local"], true);
    assert_eq!(body["effective"]["retry_max_attempts"], 2);
    assert_eq!(body["effective"]["start_to_close_ms"], 5_000);
    assert!(body.get("cap_rewrite").is_none(), "{body}");
}

/// Mirrors `the_override_list_names_each_activity_override`.
#[tokio::test(flavor = "multi_thread")]
async fn the_override_list_names_each_activity_override() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, body) = get(&client, "/harvest/admin/overrides").await;
    assert_eq!(status, 200, "{body}");
    wire_contract::overrides_view_shape(&body);
    assert_eq!(body["activity_default_overrides"], json!([]));

    let (status, body) = patch(
        &client,
        CHARGE,
        json!({ "schedule_to_close_ms": 1_200_000, "reason": "longer" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let (status, body) = get(&client, "/harvest/admin/overrides").await;
    assert_eq!(status, 200, "{body}");
    wire_contract::overrides_view_shape(&body);
    let entry = &body["activity_default_overrides"][0];
    assert_eq!(entry["activity_name"], CHARGE);
    assert_eq!(entry["schedule_to_close_ms"], 1_200_000);
    assert_eq!(entry["reason"], "longer");
    assert!(entry["updated_at"].is_string(), "{entry}");
    assert_eq!(body["unavailable_shards"], json!([]));

    let (status, body) = get(&client, "/harvest/admin/config").await;
    assert_eq!(status, 200, "{body}");
    wire_contract::override_counts_shape(&body["overrides"]);
    assert_eq!(body["overrides"]["activity_default_overrides"], json!(1));
}

/// The routes need harvest admin, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn the_routes_require_admin_auth() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "test");
    let (status, _) = get(&client, &route(CHARGE)).await;
    assert_eq!(status, 401);
    let (status, _) = patch(&client, CHARGE, json!({ "start_to_close_ms": 1_000 })).await;
    assert_eq!(status, 401);
}

/// A change and its success audit row commit in one writer turn, as in
/// `commit_change` on Postgres. A failed audit insert rolls the change back
/// and answers `500`. As on Postgres, the route then writes no failed row.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_audit_insert_stores_no_override() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    // The startup hook creates the table. A read waits for it.
    let (status, _) = get(&client, &route(CHARGE)).await;
    assert_eq!(status, 200);
    raw(dir.path())
        .execute_batch(
            "CREATE TRIGGER refuse_activity_defaults_success BEFORE INSERT ON harvest_audit_log \
             WHEN NEW.operation = 'activity_type.defaults' AND NEW.status = 'succeeded' \
             BEGIN SELECT RAISE(ABORT, 'the audit insert is refused'); END;",
        )
        .expect("install the refusing trigger");

    let (status, body) = patch(&client, CHARGE, json!({ "start_to_close_ms": 90_000 })).await;
    assert!(status >= 500, "{status}: {body}");
    let (status, body) = get(&client, &route(CHARGE)).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        body["override"],
        Value::Null,
        "the change rolled back: {body}"
    );
    assert_eq!(
        charge_once(&client, dir.path()).await,
        Some(30_000),
        "the cache keeps the code value"
    );
    assert_eq!(
        audit_rows(&client).await,
        Vec::<Value>::new(),
        "the success row rolled back, and the route writes no failed row"
    );
}

/// A failed read of the stored activity overrides names shard `0` in
/// `GET /admin/overrides` and counts it in `GET /admin/config`, as a failed
/// default shard does on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_override_read_names_the_control_shard() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, body) = patch(&client, CHARGE, json!({ "start_to_close_ms": 90_000 })).await;
    assert_eq!(status, 200, "{body}");
    raw(dir.path())
        .execute_batch("DROP TABLE harvest_activity_default_overrides")
        .expect("drop the override table");

    let (status, body) = get(&client, "/harvest/admin/overrides").await;
    assert_eq!(status, 200, "{body}");
    wire_contract::overrides_view_shape(&body);
    assert_eq!(body["activity_default_overrides"], json!([]));
    assert_eq!(
        body["unavailable_shards"][0]["shard_id"],
        json!(0),
        "{body}"
    );
    let (status, body) = get(&client, "/harvest/admin/config").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["overrides"]["unavailable_shards"], json!(1), "{body}");
}

// ── activity_cap_override_integration.rs ─────────────────────────────────────

/// Mirrors `get_reports_the_code_override_and_effective_cap`.
#[tokio::test(flavor = "multi_thread")]
async fn get_reports_the_code_override_and_effective_cap() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, body) = get(&client, &route(CAPPED)).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::activity_defaults_view_shape(&body, CAPPED);
    assert_eq!(body["code"]["max_concurrent"], CODE_CAP);
    assert_eq!(body["effective"]["max_concurrent"], CODE_CAP);
    assert_eq!(body["override"], Value::Null);
    let (_, body) = get(&client, &route(UNCAPPED)).await;
    assert_eq!(body["code"]["max_concurrent"], Value::Null);
}

/// Mirrors `a_lower_cap_rewrites_the_live_rows_and_a_clear_restores_the_code_cap`.
#[tokio::test(flavor = "multi_thread")]
async fn a_lower_cap_rewrites_the_live_rows_and_a_clear_restores_the_code_cap() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, _) = get(&client, &route(CAPPED)).await;
    assert_eq!(status, 200);
    let running = enqueue(dir.path(), "RUNNING");
    let pending = enqueue(dir.path(), "PENDING");

    let (status, body) = patch(
        &client,
        CAPPED,
        json!({ "max_concurrent": 1, "reason": "INC-91 partner throttles" }),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    wire_contract::activity_defaults_patch_shape(&body, CAPPED);
    assert_eq!(body["override"]["max_concurrent"], 1);
    assert_eq!(body["effective"]["max_concurrent"], 1);
    assert_eq!(body["code"]["max_concurrent"], CODE_CAP);
    assert_eq!(body["cap_rewrite"]["rewritten_tasks"], 2, "{body}");
    assert_eq!(body["cap_rewrite"]["unresolved_tasks"], 0, "{body}");
    assert_eq!(body["cap_rewrite"]["unavailable_shards"], json!([]));
    assert_eq!(body["cap_rewrite"]["superseded"], false);
    assert_eq!(
        rows(dir.path(), &[&running, &pending]),
        vec![
            ("RUNNING".to_string(), Some(1)),
            ("PENDING".to_string(), Some(1)),
        ],
        "each live row takes the cap, and the task in flight runs on"
    );

    let (status, body) = patch(&client, CAPPED, json!({ "clear_override": true })).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::activity_defaults_patch_shape(&body, CAPPED);
    assert_eq!(body["override"], Value::Null);
    assert_eq!(body["effective"]["max_concurrent"], CODE_CAP);
    assert_eq!(body["cap_rewrite"]["rewritten_tasks"], 2, "{body}");
    assert_eq!(
        rows(dir.path(), &[&running, &pending]),
        vec![
            ("RUNNING".to_string(), Some(3)),
            ("PENDING".to_string(), Some(3)),
        ],
        "a clear restores the code cap"
    );

    let audit = audit_rows(&client).await;
    assert_eq!(audit.len(), 2, "one audit row per change: {audit:?}");
    for row in audit {
        assert_eq!(row["status"], "succeeded", "{row}");
        assert_eq!(row["target_id"], CAPPED, "{row}");
        assert_eq!(row["error_summary"], Value::Null, "{row}");
    }
}

/// Mirrors `only_a_change_that_names_the_cap_rewrites_rows`.
#[tokio::test(flavor = "multi_thread")]
async fn only_a_change_that_names_the_cap_rewrites_rows() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, _) = get(&client, &route(CAPPED)).await;
    assert_eq!(status, 200);
    let id = enqueue(dir.path(), "PENDING");

    let (status, body) = patch(&client, CAPPED, json!({ "start_to_close_ms": 90_000 })).await;
    assert_eq!(status, 200, "{body}");
    wire_contract::activity_defaults_patch_shape(&body, CAPPED);
    assert_eq!(body["cap_rewrite"], Value::Null, "{body}");

    let (status, body) = patch(&client, CAPPED, json!({ "max_concurrent": 2 })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["override"]["start_to_close_ms"], 90_000);
    assert_eq!(body["cap_rewrite"]["rewritten_tasks"], 1, "{body}");
    assert_eq!(rows(dir.path(), &[&id])[0].1, Some(2));

    let (status, body) = patch(&client, CAPPED, json!({ "max_concurrent": null })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["override"]["max_concurrent"], Value::Null);
    assert_eq!(
        body["override"]["start_to_close_ms"], 90_000,
        "an unnamed field stays"
    );
    assert_eq!(body["cap_rewrite"]["rewritten_tasks"], 1, "{body}");
    assert_eq!(rows(dir.path(), &[&id])[0].1, Some(3));

    // A clear when no cap is stored still runs the pass, which finds
    // nothing to change.
    let (status, body) = patch(&client, CAPPED, json!({ "clear_override": true })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["cap_rewrite"]["rewritten_tasks"], 0, "{body}");
    assert_eq!(rows(dir.path(), &[&id])[0].1, Some(3));
}

/// Mirrors `a_settle_pass_rewrites_a_row_stored_under_the_old_cap`.
///
/// Postgres sets a short settle wait on its API state. The SQLite app keeps
/// the default wait, so the first settle pass runs after 10 seconds.
#[tokio::test(flavor = "multi_thread")]
async fn a_settle_pass_rewrites_a_row_stored_under_the_old_cap() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, body) = patch(&client, CAPPED, json!({ "max_concurrent": 1 })).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["cap_rewrite"]["rewritten_tasks"], 0);

    let stale = enqueue(dir.path(), "PENDING");
    assert_eq!(rows(dir.path(), &[&stale])[0].1, Some(3));
    tokio::time::timeout(Duration::from_secs(30), async {
        while rows(dir.path(), &[&stale])[0].1 != Some(1) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("a settle pass rewrites the stale row");
}

/// Mirrors `each_refused_cap_is_audited_and_stores_nothing`.
#[tokio::test(flavor = "multi_thread")]
async fn each_refused_cap_is_audited_and_stores_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let cases = [
        (
            UNCAPPED,
            json!({ "max_concurrent": 1 }),
            "declares no max_concurrent",
        ),
        (LOCAL_CAPPED, json!({ "max_concurrent": 1 }), "local"),
        (SHARED_A, json!({ "max_concurrent": 1 }), SHARED_B),
        (CAPPED, json!({ "max_concurrent": 0 }), "max_concurrent"),
        (
            CAPPED,
            json!({ "max_concurrent": 2_147_483_648_u64 }),
            "max_concurrent",
        ),
        (
            CAPPED,
            json!({ "max_concurrent": -1 }),
            "invalid request body",
        ),
    ];
    for (name, body, needle) in &cases {
        let (status, response) = patch(&client, name, body.clone()).await;
        assert_eq!(status, 400, "{name} {body}: {response}");
        let text = response.to_string();
        assert!(
            text.contains(needle),
            "{name} {body}: {text} lacks {needle}"
        );
    }
    let audit = audit_rows(&client).await;
    assert_eq!(audit.len(), cases.len(), "{audit:?}");
    assert!(
        audit
            .iter()
            .all(|row| row["status"] == "failed" && row["error_summary"].is_string()),
        "{audit:?}"
    );
    for name in [CAPPED, UNCAPPED, SHARED_A, LOCAL_CAPPED] {
        let (_, body) = get(&client, &route(name)).await;
        assert_eq!(body["override"], Value::Null, "{name}");
    }
}

/// Mirrors `the_override_list_shows_the_cap`.
#[tokio::test(flavor = "multi_thread")]
async fn the_override_list_shows_the_cap() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, body) = patch(&client, CAPPED, json!({ "max_concurrent": 2 })).await;
    assert_eq!(status, 200, "{body}");
    let (status, body) = get(&client, "/harvest/admin/overrides").await;
    assert_eq!(status, 200, "{body}");
    wire_contract::overrides_view_shape(&body);
    let entry = &body["activity_default_overrides"][0];
    assert_eq!(entry["activity_name"], CAPPED);
    assert_eq!(entry["max_concurrent"], 2);
}

/// Mirrors `a_pool_of_one_connection_runs_the_rewrite`.
///
/// The file has one writer. The route frees the token and audit store
/// before the pass, and each batch is one driver turn. So the rewrite
/// waits on no connection that the route holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_pool_of_one_connection_runs_the_rewrite() {
    let dir = tempfile::tempdir().unwrap();
    let client = admin_app(dir.path());
    let (status, _) = get(&client, &route(CAPPED)).await;
    assert_eq!(status, 200);
    let id = enqueue(dir.path(), "PENDING");
    let (status, body) = tokio::time::timeout(
        Duration::from_secs(20),
        patch(&client, CAPPED, json!({ "max_concurrent": 1 })),
    )
    .await
    .expect("the PATCH does not wait on its own connection");
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["cap_rewrite"]["rewritten_tasks"], 1, "{body}");
    assert_eq!(rows(dir.path(), &[&id])[0].1, Some(1));
}
