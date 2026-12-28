//! The admin read models and the replay diagnosis on the SQLite plugin.
//!
//! Each test mirrors a Postgres test of `openapi_spec.rs`,
//! `effective_config_http_tests.rs`, `run_defaults_integration.rs`,
//! `preflight_integration.rs` or `usage_integration.rs`. So the two backends
//! answer the same status codes and bodies.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::time::Duration;

use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient, TestResponse};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

/// Doubles its input.
#[activity]
async fn double(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n * 2)
}

/// Runs one activity, then completes.
#[workflow]
async fn billed(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&double_info(), n)
        .await
        .map_err(|error| error.to_string())
}

/// Sleeps 50 ms, then returns its input. The sleep gives the attempt a
/// measurable span.
#[activity]
async fn pause_briefly(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    tokio::time::sleep(Duration::from_millis(50)).await;
    Ok(n)
}

/// Sleeps 20 ms, then fails on each of its two attempts.
#[activity(retry = RetryPolicy::fixed(2, Duration::from_millis(10)).with_jitter(autumn_harvest::policy::JitterPolicy::None))]
async fn always_refuse(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    tokio::time::sleep(Duration::from_millis(20)).await;
    Err("the downstream refuses".to_owned())
}

/// Runs `pause_briefly` once, then completes.
#[workflow]
async fn metered_run(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&pause_briefly_info(), n)
        .await
        .map_err(|error| error.to_string())
}

/// Runs `always_refuse` until its retries run out, then fails.
#[workflow]
async fn doomed_run(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&always_refuse_info(), n)
        .await
        .map_err(|error| error.to_string())
}

/// Completes at once. A code schedule starts it.
#[workflow]
async fn nightly(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// The plugin of each test: two workflows, one activity and a code schedule
/// that fires once a day.
fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![billed, nightly, metered_run, doomed_run])
        .activities(activities![double, pause_briefly, always_refuse])
        .workflow_schedule(
            WorkflowSchedule::new("nightly", Schedule::Cron("0 9 * * *".to_owned()))
                .with_input(json!(1)),
        )
        .api("/harvest")
}

fn app(dir: &Path, profile: &str) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin())
        .build()
}

/// One answer: the status and the JSON body.
#[derive(Debug)]
struct Answer {
    status: u16,
    body: Value,
}

fn answer(response: &TestResponse) -> Answer {
    Answer {
        status: response.status.as_u16(),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

async fn get(client: &TestClient, path: &str) -> Answer {
    answer(&client.get(&format!("/harvest{path}")).send().await)
}

/// Start `billed` with `input` and the search attributes `attrs`. Return the
/// execution id.
async fn start_billed(client: &TestClient, workflow_id: &str, attrs: &Value) -> String {
    let response = client
        .post("/harvest/workflows/billed/start")
        .json(&json!({ "workflow_id": workflow_id, "input": 2, "search_attrs": attrs }))
        .send()
        .await;
    let started = answer(&response);
    assert_eq!(started.status, 201, "{started:?}");
    started.body["execution_id"].as_str().unwrap().to_owned()
}

/// Start the workflow `name` with the input `1`. Return the execution id.
async fn start_run(client: &TestClient, name: &str, workflow_id: &str) -> String {
    let response = client
        .post(&format!("/harvest/workflows/{name}/start"))
        .json(&json!({ "workflow_id": workflow_id, "input": 1 }))
        .send()
        .await;
    let started = answer(&response);
    assert_eq!(started.status, 201, "{started:?}");
    started.body["execution_id"].as_str().unwrap().to_owned()
}

/// The usage group `name` of the default window.
async fn usage_group(client: &TestClient, name: &str) -> Value {
    let usage = get(client, &usage_path(None)).await;
    super::wire_contract::usage_shape(&usage.body);
    assert_eq!(usage.status, 200, "{usage:?}");
    usage.body["groups"]
        .as_array()
        .expect("groups")
        .iter()
        .find(|group| group["group"] == name)
        .cloned()
        .unwrap_or_else(|| panic!("no group {name}: {usage:?}"))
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

/// An RFC 3339 instant with whole seconds, as the Postgres tests send it.
fn instant(at: Timestamp) -> String {
    autumn_harvest::time::rfc3339_opts(at, autumn_harvest::time::SecondsFormat::Secs, true)
}

/// The usage path of the window from one hour ago to one minute ahead.
fn usage_path(group_by: Option<&str>) -> String {
    let now = Timestamp::now();
    let from = instant(now - SignedDuration::from_hours(1));
    let to = instant(now + SignedDuration::from_mins(1));
    group_by.map_or_else(
        || format!("/admin/usage?from={from}&to={to}"),
        |group_by| format!("/admin/usage?from={from}&to={to}&group_by={group_by}"),
    )
}

// ── OpenAPI document (openapi_spec.rs) ──────────────────────────────────────

/// The served document is the Postgres document, byte for byte, with its
/// content type. The route needs no credential, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn the_openapi_document_is_the_postgres_document() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "test");

    let response = client.get("/harvest/openapi.json").send().await;
    super::wire_contract::openapi_shape(&serde_json::from_slice(&response.body).expect("JSON"));

    assert_eq!(response.status.as_u16(), 200);
    let content_type = response
        .headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("content-type"))
        .map(|(_, value)| value.clone())
        .unwrap_or_default();
    assert_eq!(content_type, "application/json");
    assert_eq!(
        response.body.as_slice(),
        autumn_harvest_plugin::openapi::openapi_json().as_bytes()
    );
}

// ── Effective config (effective_config_http_tests.rs) ───────────────────────

/// The plugin captures the config at boot, so the route answers with each
/// section and no set call. It reports one shard of one pool.
#[tokio::test(flavor = "multi_thread")]
async fn effective_config_served_from_installed_runtime_without_a_set_call() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let config = get(&client, "/admin/config").await;

    assert_eq!(config.status, 200, "{config:?}");
    for section in [
        "worker",
        "payload_caps",
        "shard_topology",
        "features",
        "pool",
        "overrides",
        "tls",
    ] {
        assert!(
            config.body.get(section).is_some(),
            "{section} missing: {config:?}"
        );
    }
    assert_eq!(config.body["shard_topology"]["readable_shards"], json!([0]));
    assert_eq!(config.body["shard_topology"]["default_shard"], json!(0));
    assert_eq!(config.body["pool"]["shard_pool_count"], json!(1));
    assert!(
        config.body["worker"]["poll_interval_ms"].is_u64(),
        "{config:?}"
    );
    assert_eq!(
        config.body["payload_caps"]["usage_window_ceiling_ms"],
        json!(90_u64 * 24 * 3600 * 1000)
    );
    assert_eq!(config.body["tls"]["stored"], Value::Null);
    super::wire_contract::override_counts_shape(&config.body["overrides"]);
    assert_eq!(
        config.body["overrides"],
        json!({
            "schedule_overrides": 0,
            "run_default_overrides": 0,
            "activity_default_overrides": 0,
            "unavailable_shards": 0
        })
    );
}

// ── Override list (run_defaults_integration.rs) ─────────────────────────────

/// Mirrors `the_override_list_names_actor_reason_and_time` for an override
/// that the schedule route stores. The list names each schedule,
/// run-default and activity default override with its fields, actor, reason
/// and time, and `GET /admin/config` counts each one.
/// `run_defaults_parity.rs` holds the full twin.
#[tokio::test(flavor = "multi_thread")]
async fn the_override_list_names_each_schedule_override() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let empty = get(&client, "/admin/overrides").await;
    assert_eq!(empty.status, 200, "{empty:?}");
    assert_eq!(empty.body["schedule_overrides"], json!([]));
    assert_eq!(empty.body["run_default_overrides"], json!([]));
    assert_eq!(empty.body["activity_default_overrides"], json!([]));
    assert_eq!(empty.body["unavailable_shards"], json!([]));

    let schedules = super::wait_for(&client, "/harvest/admin/schedules", |body| {
        body.as_array().is_some_and(|rows| rows.len() == 1)
    })
    .await;
    let id = schedules[0]["id"].as_str().unwrap().to_owned();
    let patched = answer(
        &client
            .patch(&format!("/harvest/admin/schedules/{id}"))
            .json(&json!({ "max_active_runs": 4, "reason": "backfill week" }))
            .send()
            .await,
    );
    assert_eq!(patched.status, 200, "{patched:?}");
    let patched = answer(
        &client
            .patch("/harvest/admin/workflow-types/billed/run-defaults")
            .json(&json!({ "sla_secs": 60, "reason": "tighter" }))
            .send()
            .await,
    );
    assert_eq!(patched.status, 200, "{patched:?}");
    let patched = answer(
        &client
            .patch("/harvest/admin/activity-types/always_refuse/defaults")
            .json(&json!({ "retry_max_attempts": 1, "reason": "flaky partner" }))
            .send()
            .await,
    );
    assert_eq!(patched.status, 200, "{patched:?}");

    let listed = get(&client, "/admin/overrides").await;
    assert_eq!(listed.status, 200, "{listed:?}");
    super::wire_contract::overrides_view_shape(&listed.body);
    let run_default = &listed.body["run_default_overrides"][0];
    assert_eq!(run_default["workflow_name"], json!("billed"));
    assert_eq!(run_default["sla_secs"], json!(60));
    assert_eq!(run_default["reason"], json!("tighter"));
    assert!(run_default["updated_by"].is_string(), "{run_default}");
    let entry = &listed.body["schedule_overrides"][0];
    assert_eq!(entry["kind"], json!("workflow"));
    assert_eq!(entry["name"], json!("nightly"));
    assert_eq!(entry["fields"], json!({ "max_active_runs": 4 }));
    assert_eq!(entry["reason"], json!("backfill week"));
    assert!(entry["updated_by"].is_string(), "{entry}");
    assert!(entry["created_at"].is_string(), "{entry}");
    assert!(entry["updated_at"].is_string(), "{entry}");
    assert_eq!(entry["shard_ids"], json!([0]));
    let activity = &listed.body["activity_default_overrides"][0];
    assert_eq!(activity["activity_name"], json!("always_refuse"));
    assert_eq!(activity["retry_max_attempts"], json!(1));
    assert_eq!(activity["reason"], json!("flaky partner"));
    assert!(activity["updated_by"].is_string(), "{activity}");
    assert_eq!(listed.body["unavailable_shards"], json!([]));

    let config = get(&client, "/admin/config").await;
    assert_eq!(config.status, 200, "{config:?}");
    assert_eq!(
        config.body["overrides"],
        json!({
            "schedule_overrides": 1,
            "run_default_overrides": 1,
            "activity_default_overrides": 1,
            "unavailable_shards": 0
        })
    );
}

// ── Preflight (preflight_integration.rs) ────────────────────────────────────

/// A healthy file passes every check. The report names one shard, the file.
#[tokio::test(flavor = "multi_thread")]
async fn preflight_endpoint_returns_all_green_single_shard_report() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let report = get(&client, "/admin/preflight").await;
    super::wire_contract::preflight_shape(&report.body);

    assert_eq!(report.status, 200, "{report:?}");
    assert_eq!(report.body["overall_status"], "pass", "{report:?}");
    assert!(report.body["observed_at"].is_string());
    assert_eq!(report.body["version"]["package"], "autumn-harvest-plugin");
    let checks = report.body["checks"].as_array().expect("checks");
    let names: Vec<&str> = checks
        .iter()
        .filter_map(|check| check["name"].as_str())
        .collect();
    for name in [
        "api_reachability",
        "migrations",
        "shard_availability",
        "writer_lock",
        "catalog_consistency",
        "schedule_resolvability",
        "worker_coverage",
        "dlq_read_access",
        "retention_visibility",
        "admin_auth_boundary",
        "history_ceiling_config",
        "scanner_liveness",
    ] {
        assert!(names.contains(&name), "{name} missing: {names:?}");
    }
    for check in checks {
        assert_eq!(check["status"], "pass", "{check}");
        assert_eq!(check["affected_shards"], json!([]), "{check}");
    }
    let shards = checks
        .iter()
        .find(|check| check["name"] == "shard_availability")
        .expect("shard_availability");
    assert_eq!(shards["details"]["shards"][0]["shard_id"], json!(0));
    assert_eq!(shards["details"]["shards"][0]["writable"], json!(true));
}

/// The `name` check of `report`.
fn named_check(report: &Answer, name: &str) -> Value {
    report.body["checks"]
        .as_array()
        .expect("checks")
        .iter()
        .find(|check| check["name"] == name)
        .cloned()
        .unwrap_or_else(|| panic!("no {name} check: {report:?}"))
}

/// The catalog check reads the registrations of the plugin, as the
/// Postgres check reads the registry.
#[tokio::test(flavor = "multi_thread")]
async fn preflight_checks_the_catalog_of_the_plugin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let catalog = named_check(
        &get(&client, "/admin/preflight").await,
        "catalog_consistency",
    );

    assert_eq!(catalog["status"], "pass", "{catalog}");
    assert_eq!(
        catalog["details"],
        json!({ "workflow_count": 4, "activity_count": 3, "dag_count": 0, "failures": [] })
    );
}

/// The code schedule resolves, and the driver fires it.
#[tokio::test(flavor = "multi_thread")]
async fn preflight_resolves_the_code_schedule() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let schedules = named_check(
        &get(&client, "/admin/preflight").await,
        "schedule_resolvability",
    );

    assert_eq!(schedules["status"], "pass", "{schedules}");
    assert_eq!(schedules["details"]["runtime_schedule_count"], 1);
    assert_eq!(schedules["details"]["database_schedule_count"], 0);
    assert_eq!(
        schedules["details"]["scheduler"],
        json!({ "running": true })
    );
}

/// A stored schedule of a workflow that no code registers fails the check,
/// as on Postgres. The report names the shard of the file.
#[tokio::test(flavor = "multi_thread")]
async fn schedule_referencing_missing_runtime_registration_fails() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    // The boot upserts the code schedule, so its row is there to copy.
    get(&client, "/admin/preflight").await;
    rusqlite::Connection::open(dir.path().join("app.harvest.db"))
        .unwrap()
        .execute(
            "INSERT INTO harvest_schedules \
               (workflow_name, schedule_json, input_json, overlap_policy, max_active_runs) \
             SELECT 'missing_workflow', schedule_json, input_json, overlap_policy, \
                    max_active_runs \
             FROM harvest_schedules WHERE workflow_name = 'nightly'",
            [],
        )
        .unwrap();

    let report = get(&client, "/admin/preflight").await;

    assert_eq!(report.body["overall_status"], "fail", "{report:?}");
    let schedules = named_check(&report, "schedule_resolvability");
    assert_eq!(schedules["status"], "fail", "{schedules}");
    assert_eq!(schedules["affected_shards"], json!([0]));
    assert_eq!(
        schedules["details"]["failures"],
        json!([{
            "kind": "workflow",
            "name": "missing_workflow",
            "source": "database",
            "shard_id": 0,
        }])
    );
}

/// The retention check reports the retention configuration of the file, and
/// the ceiling check reports the history policy of the driver.
#[tokio::test(flavor = "multi_thread")]
async fn preflight_reports_the_retention_and_the_history_ceiling() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let report = get(&client, "/admin/preflight").await;

    let retention = named_check(&report, "retention_visibility");
    assert_eq!(retention["status"], "pass", "{retention}");
    assert_eq!(
        retention["details"]["config"],
        serde_json::to_value(autumn_harvest::retention::RetentionConfig::default()).unwrap()
    );
    let ceiling = named_check(&report, "history_ceiling_config");
    assert_eq!(ceiling["status"], "pass", "{ceiling}");
    let policy = autumn_harvest::WorkflowHistoryPolicy::default();
    assert_eq!(
        ceiling["details"]["continue_as_new_threshold"],
        json!(policy.continue_as_new_threshold())
    );
    assert_eq!(
        ceiling["details"]["ceiling_enabled"],
        json!(policy.event_hard_cap().is_some())
    );
}

/// Store one dead letter of a gone run in the Harvest file under `dir`.
fn dead_letter(dir: &Path) {
    rusqlite::Connection::open(dir.join("app.harvest.db"))
        .unwrap()
        .execute(
            "INSERT INTO harvest_dead_letters \
               (id, original_task_id, queue_name, task_type, exec_id, activity_name, \
                input_json, error, attempts, failed_at, owner, severity, workflow_name, \
                quota_key) \
             VALUES (?1, ?2, 'default', 'workflow', ?3, NULL, '{}', 'boom', 1, 0, \
                     NULL, NULL, 'billed', NULL)",
            rusqlite::params![
                uuid::Uuid::new_v4().to_string(),
                uuid::Uuid::new_v4().to_string(),
                uuid::Uuid::new_v4().to_string(),
            ],
        )
        .unwrap();
}

/// The `dlq_read_access` check of `report`.
fn dlq_check(report: &Answer) -> Value {
    report.body["checks"]
        .as_array()
        .expect("checks")
        .iter()
        .find(|check| check["name"] == "dlq_read_access")
        .cloned()
        .unwrap_or_else(|| panic!("no dlq_read_access check: {report:?}"))
}

/// The preflight reads the dead letters of the file, as the Postgres check
/// reads each shard. It reports the depth of the one shard.
#[tokio::test(flavor = "multi_thread")]
async fn preflight_reports_the_dead_letter_check() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let empty = dlq_check(&get(&client, "/admin/preflight").await);
    assert_eq!(empty["status"], "pass", "{empty}");
    assert_eq!(
        empty["summary"],
        "dead-letter queue read access is available on every configured shard"
    );
    assert_eq!(empty["affected_shards"], json!([]));
    assert_eq!(
        empty["details"]["shards"],
        json!([{ "shard_id": 0, "status": "pass", "dead_letter_count": 0 }])
    );

    dead_letter(dir.path());
    dead_letter(dir.path());
    let report = get(&client, "/admin/preflight").await;
    assert_eq!(report.body["overall_status"], "pass", "{report:?}");
    let check = dlq_check(&report);
    assert_eq!(check["details"]["shards"][0]["dead_letter_count"], json!(2));
}

// ── Usage (usage_integration.rs) ────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn empty_fleet_returns_complete_zero_groups() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let usage = get(&client, &usage_path(None)).await;

    assert_eq!(usage.status, 200, "{usage:?}");
    assert_eq!(usage.body["status"], "complete");
    assert_eq!(usage.body["group_by"], "workflow_name");
    assert_eq!(usage.body["groups"], json!([]));
    assert_eq!(usage.body["unavailable_shards"], json!([]));
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_from_is_bad_request() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let usage = get(&client, "/admin/usage?to=2026-01-01T00:00:00Z").await;

    assert_eq!(usage.status, 400, "{usage:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn window_wider_than_ceiling_is_bad_request_naming_ceiling() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");

    let usage = get(
        &client,
        "/admin/usage?from=2026-01-01T00:00:00Z&to=2026-06-01T00:00:00Z",
    )
    .await;

    assert_eq!(usage.status, 400, "{usage:?}");
    let detail = usage.body["detail"].as_str().unwrap_or_default();
    assert!(
        detail.contains("90"),
        "error should name the ceiling: {detail}"
    );
}

/// A completed run counts one start and one completion in its group. A
/// `search_attr` group puts a run without the key in `(unattributed)`.
#[tokio::test(flavor = "multi_thread")]
async fn a_completed_run_counts_in_its_group() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let acme = start_billed(&client, "bill-1", &json!({ "tenant_id": "acme" })).await;
    let other = start_billed(&client, "bill-2", &json!({})).await;
    super::wait_completed(&client, &acme).await;
    super::wait_completed(&client, &other).await;
    assert_replays(&client, &acme, billed_info()).await;

    let by_name = get(&client, &usage_path(None)).await;
    assert_eq!(by_name.status, 200, "{by_name:?}");
    assert_eq!(by_name.body["status"], "complete");
    let group = &by_name.body["groups"][0];
    assert_eq!(group["group"], "billed", "{by_name:?}");
    assert_eq!(group["workflow_starts"], json!(2));
    assert_eq!(group["completed"], json!(2));
    assert_eq!(group["failed"], json!(0));
    assert_eq!(group["llm_calls"], json!(0));
    assert_eq!(
        group["activity_executions"],
        json!(2),
        "each run dispatched one activity attempt: {by_name:?}"
    );
    assert_eq!(group["activity_executions_failed"], json!(0));
    assert!(
        group["activity_compute_seconds"].as_f64() >= Some(0.0),
        "{by_name:?}"
    );
    assert_eq!(by_name.body["groups"].as_array().map(Vec::len), Some(1));

    let by_tenant = get(&client, &usage_path(Some("search_attr:tenant_id"))).await;
    assert_eq!(by_tenant.status, 200, "{by_tenant:?}");
    assert_eq!(by_tenant.body["group_by"], "search_attr:tenant_id");
    let groups: Vec<(&str, u64)> = by_tenant.body["groups"]
        .as_array()
        .expect("groups")
        .iter()
        .map(|group| {
            (
                group["group"].as_str().unwrap_or_default(),
                group["workflow_starts"].as_u64().unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(groups, [("(unattributed)", 1), ("acme", 1)]);
}

/// Mirrors `a_real_completed_activity_counts_one_execution_and_its_span`.
/// One completed attempt counts one execution and no failure. Its compute
/// time covers the 50 ms sleep of the body.
#[tokio::test(flavor = "multi_thread")]
async fn a_real_completed_activity_counts_one_execution_and_its_span() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start_run(&client, "metered_run", "metered-1").await;
    super::wait_completed(&client, &exec).await;

    let group = usage_group(&client, "metered_run").await;
    assert_eq!(group["completed"], json!(1), "{group}");
    assert_eq!(group["activity_executions"], json!(1), "{group}");
    assert_eq!(group["activity_executions_failed"], json!(0), "{group}");
    let seconds = group["activity_compute_seconds"]
        .as_f64()
        .unwrap_or_default();
    assert!(seconds >= 0.05, "the span covers the sleep: {group}");
    assert_replays(&client, &exec, metered_run_info()).await;
}

/// Mirrors `a_real_retried_failing_activity_counts_each_attempt_and_one_failure`.
/// Each of the two attempts counts one execution. Only the terminal failure
/// counts as failed, and its span covers the sleep of the final attempt.
#[tokio::test(flavor = "multi_thread")]
async fn a_real_retried_failing_activity_counts_each_attempt_and_one_failure() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev");
    let exec = start_run(&client, "doomed_run", "doomed-1").await;
    super::wait_for(&client, &format!("/harvest/workflows/{exec}"), |body| {
        body["execution"]["state"] == "FAILED"
    })
    .await;

    let group = usage_group(&client, "doomed_run").await;
    assert_eq!(group["failed"], json!(1), "{group}");
    assert_eq!(group["activity_executions"], json!(2), "{group}");
    assert_eq!(group["activity_executions_failed"], json!(1), "{group}");
    let seconds = group["activity_compute_seconds"]
        .as_f64()
        .unwrap_or_default();
    assert!(seconds >= 0.02, "the span covers the final sleep: {group}");
}

// ── Admin gate ──────────────────────────────────────────────────────────────

/// Each admin read sits behind the admin guard, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn the_admin_reads_require_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "test");
    let usage = usage_path(None);
    for path in [
        "/admin/config",
        "/admin/overrides",
        "/admin/preflight",
        usage.as_str(),
    ] {
        let refused = get(&client, path).await;
        assert_eq!(refused.status, 401, "{path}: {refused:?}");
    }
}
