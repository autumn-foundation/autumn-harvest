//! `GET /admin/canary` and `HarvestPlugin::synthetic_canary` on the SQLite
//! plugin.
//!
//! The route tests mirror `canary_integration.rs`. Each one seeds canary
//! runs with a raw `INSERT` on `harvest_executions`, as the Postgres tests
//! insert rows. The run table is not append-only. The first probe of a
//! 30 s interval fires 30 s after the boot, so no real probe runs in these
//! tests.
//!
//! The end to end test boots the canary on a 10 s interval. It waits for a
//! real probe, reads its report and replays its history on the core.

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::canary::{CanaryConfig, canary_workflow_info};
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::test::{TestApp, TestClient, TestResponse};
use serde_json::{Value, json};

use super::wire_contract;

/// The probe of the `default` queue.
const CANARY_WORKFLOW: &str = "__harvest_canary_probe__default";

/// A plugin with the canary on, firing every `interval`.
fn plugin(canary: Option<CanaryConfig>) -> HarvestPlugin {
    let plugin = HarvestPlugin::new()
        .workflows(vec![super::greet_info()])
        .activities(vec![super::shout_info()])
        .api("/harvest");
    match canary {
        Some(config) => plugin.synthetic_canary(config),
        None => plugin,
    }
}

/// The canary of the Postgres tests: a 30 s interval, so a 60 s staleness
/// window, on the `default` queue.
fn thirty_seconds() -> CanaryConfig {
    CanaryConfig::new(Duration::from_secs(30))
}

fn app(dir: &Path, profile: &str, canary: Option<CanaryConfig>) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin(canary))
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

/// `GET /admin/canary`, with the shared shape check on a `200`.
async fn canary(client: &TestClient) -> Answer {
    let reply = get(client, "/admin/canary").await;
    if reply.status == 200 {
        wire_contract::canary_report_shape(&reply.body);
    }
    reply
}

/// The Harvest file of the app.
fn raw(dir: &Path) -> rusqlite::Connection {
    let raw = rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap();
    raw.busy_timeout(Duration::from_secs(5)).unwrap();
    raw
}

/// Seed one run of `workflow` in `state`. `completed_ago_secs = Some(n)`
/// closes it `n` seconds ago, one second after its start, as the Postgres
/// seed does.
fn seed(dir: &Path, workflow: &str, state: &str, completed_ago_secs: Option<i64>) -> String {
    let exec = uuid::Uuid::new_v4().to_string();
    let now = jiff::Timestamp::now().as_microsecond();
    let (started, closed) = completed_ago_secs.map_or((now, None), |ago| {
        (now - (ago + 1) * 1_000_000, Some(now - ago * 1_000_000))
    });
    raw(dir)
        .execute(
            "INSERT INTO harvest_executions \
             (exec_id, workflow_name, workflow_id, input_json, state, started_at, closed_at) \
             VALUES (?1, ?2, ?1, '{\"queue\":\"default\"}', ?3, ?4, ?5)",
            rusqlite::params![exec, workflow, state, started, closed],
        )
        .unwrap();
    exec
}

fn probe_for<'a>(body: &'a Value, queue: &str) -> &'a Value {
    body["probes"]
        .as_array()
        .expect("probes array")
        .iter()
        .find(|p| p["queue"] == queue)
        .unwrap_or_else(|| panic!("expected a probe for queue {queue}: {body}"))
}

// ── canary_integration.rs ───────────────────────────────────────────────────

/// Mirrors `admin_canary_requires_admin`.
#[tokio::test(flavor = "multi_thread")]
async fn admin_canary_requires_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "test", Some(thirty_seconds()));
    let reply = canary(&client).await;
    assert_eq!(reply.status, 401, "{reply:?}");
}

/// Mirrors `admin_canary_reports_fresh_probe`.
#[tokio::test(flavor = "multi_thread")]
async fn admin_canary_reports_fresh_probe() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev", Some(thirty_seconds()));
    seed(dir.path(), CANARY_WORKFLOW, "COMPLETED", Some(1));

    let reply = canary(&client).await;
    assert_eq!(reply.status, 200, "{reply:?}");
    let body = &reply.body;
    assert_eq!(body["status"], "complete");
    assert_eq!(body["staleness_window_secs"], 60);
    let probe = probe_for(body, "default");
    assert_eq!(probe["stale"], false, "a fresh probe must not be stale");
    assert_eq!(probe["shard"], 0);
    assert!(probe["last_success_at"].is_string(), "{probe}");
    assert_eq!(probe["success_count"], 1);
    assert_eq!(probe["failure_count"], 0);
    assert!(probe["last_roundtrip_ms"].as_i64().unwrap() >= 0, "{probe}");
    assert_eq!(body["unavailable_shards"], json!([]));
}

/// Mirrors `admin_canary_reports_stale_probe_for_old_success`.
#[tokio::test(flavor = "multi_thread")]
async fn admin_canary_reports_stale_probe_for_old_success() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev", Some(thirty_seconds()));
    seed(dir.path(), CANARY_WORKFLOW, "COMPLETED", Some(3600));

    let reply = canary(&client).await;
    assert_eq!(reply.status, 200, "{reply:?}");
    let probe = probe_for(&reply.body, "default");
    assert_eq!(probe["stale"], true, "an hour-old success must be stale");
    assert!(probe["age_of_last_success_secs"].as_i64().unwrap() >= 3600);
    assert_eq!(probe["success_count"], 1);
}

/// Mirrors `admin_canary_reports_stale_probe_for_never_succeeded`.
#[tokio::test(flavor = "multi_thread")]
async fn admin_canary_reports_stale_probe_for_never_succeeded() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev", Some(thirty_seconds()));
    seed(dir.path(), CANARY_WORKFLOW, "FAILED", Some(2));

    let reply = canary(&client).await;
    assert_eq!(reply.status, 200, "{reply:?}");
    let probe = probe_for(&reply.body, "default");
    assert_eq!(probe["stale"], true);
    assert!(probe["last_success_at"].is_null());
    assert_eq!(probe["success_count"], 0);
    assert_eq!(probe["failure_count"], 1);
}

/// Mirrors `admin_canary_disabled_returns_empty_report`.
#[tokio::test(flavor = "multi_thread")]
async fn admin_canary_disabled_returns_empty_report() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev", None);

    let reply = canary(&client).await;
    assert_eq!(reply.status, 200, "{reply:?}");
    assert_eq!(reply.body["status"], "complete");
    assert_eq!(reply.body["probes"], json!([]), "{reply:?}");
}

/// A configured queue with no run is a stale probe, and a run of a queue
/// that is no longer configured still shows. Each probe is on shard `0`.
#[tokio::test(flavor = "multi_thread")]
async fn a_configured_queue_with_no_run_is_stale_and_a_leftover_queue_shows() {
    let dir = tempfile::tempdir().unwrap();
    let config = CanaryConfig::new(Duration::from_secs(30))
        .with_queues(vec!["default".to_string(), "email".to_string()]);
    let client = app(dir.path(), "dev", Some(config));
    seed(dir.path(), CANARY_WORKFLOW, "COMPLETED", Some(1));
    seed(
        dir.path(),
        "__harvest_canary_probe__gone",
        "COMPLETED",
        Some(1),
    );

    let reply = canary(&client).await;
    assert_eq!(reply.status, 200, "{reply:?}");
    let grid: Vec<(&str, i64, bool)> = reply.body["probes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| {
            (
                p["queue"].as_str().unwrap(),
                p["shard"].as_i64().unwrap(),
                p["stale"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        grid,
        [
            ("default", 0, false),
            ("email", 0, true),
            ("gone", 0, false)
        ]
    );
}

// ── The run list and the count (api/tests.rs, execution/counts.rs) ─────────

/// Mirrors `exclude_canary_from_list_hides_canaries_by_default` and
/// `exclude_canary_from_list_includes_canaries_when_explicitly_filtered`.
#[tokio::test(flavor = "multi_thread")]
async fn the_run_list_hides_canaries_unless_the_filter_names_one() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev", Some(thirty_seconds()));
    let probe = seed(dir.path(), CANARY_WORKFLOW, "COMPLETED", Some(1));
    let plain = seed(dir.path(), "greet", "COMPLETED", Some(1));

    let ids = |body: &Value| -> Vec<String> {
        body.as_array()
            .expect("a bare array")
            .iter()
            .map(|row| row["id"].as_str().unwrap().to_owned())
            .collect()
    };
    let all = get(&client, "/workflows").await;
    assert_eq!(all.status, 200, "{all:?}");
    assert_eq!(ids(&all.body), std::slice::from_ref(&plain));
    let named = get(
        &client,
        &format!("/workflows?workflow_name={CANARY_WORKFLOW}"),
    )
    .await;
    assert_eq!(named.status, 200, "{named:?}");
    assert_eq!(ids(&named.body), [probe]);
    let other = get(&client, "/workflows?workflow_name=greet").await;
    assert_eq!(ids(&other.body), [plain]);
}

/// Mirrors `count_where_clause_excludes_the_canary_prefix`. The count
/// leaves out every canary run, even when the filter names a probe.
#[tokio::test(flavor = "multi_thread")]
async fn the_count_never_counts_a_canary_run() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path(), "dev", Some(thirty_seconds()));
    seed(dir.path(), CANARY_WORKFLOW, "COMPLETED", Some(1));
    seed(dir.path(), "greet", "COMPLETED", Some(1));

    let count = get(&client, "/workflows/count?group_by=workflow_name").await;
    assert_eq!(count.status, 200, "{count:?}");
    wire_contract::count_shape(&count.body);
    assert_eq!(count.body["total"], 1, "{count:?}");
    assert_eq!(
        wire_contract::count_of(&count.body, None, Some(CANARY_WORKFLOW)),
        0
    );
    let named = get(
        &client,
        &format!("/workflows/count?workflow_name={CANARY_WORKFLOW}"),
    )
    .await;
    assert_eq!(named.status, 200, "{named:?}");
    assert_eq!(named.body["total"], 0, "{named:?}");
}

// ── End to end ───────────────────────────────────────────────────────────────

/// The probe of a 10 s canary fires, completes and reports the `default`
/// queue fresh on shard `0`. Its history replays on the core.
#[tokio::test(flavor = "multi_thread")]
async fn a_booted_canary_probe_completes_and_reports_fresh() {
    let dir = tempfile::tempdir().unwrap();
    let config = CanaryConfig::new(Duration::from_secs(10));
    let timeout = config.per_probe_timeout();
    let client = app(dir.path(), "dev", Some(config));

    let deadline = Instant::now() + Duration::from_secs(45);
    let body = loop {
        let reply = canary(&client).await;
        assert_eq!(reply.status, 200, "{reply:?}");
        if probe_for(&reply.body, "default")["stale"] == false {
            break reply.body;
        }
        assert!(Instant::now() < deadline, "no probe completed: {reply:?}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    assert_eq!(body["status"], "complete", "{body}");
    assert_eq!(body["staleness_window_secs"], 20, "{body}");
    let probe = probe_for(&body, "default");
    assert_eq!(probe["shard"], 0, "{probe}");
    assert!(probe["success_count"].as_i64().unwrap() >= 1, "{probe}");
    assert!(
        probe["last_roundtrip_ms"].as_i64().unwrap() >= 1_000,
        "{probe}"
    );

    let runs = get(
        &client,
        &format!("/workflows?workflow_name={CANARY_WORKFLOW}&state=COMPLETED"),
    )
    .await;
    let exec = runs.body[0]["id"]
        .as_str()
        .expect("one probe run")
        .to_owned();
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    let events = handle
        .history(exec.parse().expect("an execution id"))
        .await
        .expect("history");
    let report = WorkflowReplayer::new()
        .register(vec![canary_workflow_info(
            CANARY_WORKFLOW.to_string(),
            timeout,
        )])
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// Mirrors `a_fired_probe_runs_on_its_probe_queue`. The probe of the
/// `email` queue starts its run on `email`. This app sets no worker queue
/// list and no task market, so its driver serves each queue. The test
/// reads only the queue of the stored run.
#[tokio::test(flavor = "multi_thread")]
async fn a_fired_probe_runs_on_its_probe_queue() {
    let dir = tempfile::tempdir().unwrap();
    let config = CanaryConfig::new(Duration::from_secs(10)).with_queues(vec!["email".to_owned()]);
    let client = app(dir.path(), "dev", Some(config));
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    let probe = "__harvest_canary_probe__email";

    let deadline = Instant::now() + Duration::from_secs(45);
    let run = loop {
        let page = handle
            .list(autumn_harvest_plugin::sqlite::ExecutionFilter::new().workflow_name(probe))
            .await
            .expect("list the probe runs");
        if let Some(run) = page.executions.into_iter().next() {
            break run;
        }
        assert!(Instant::now() < deadline, "no probe of {probe} fired");
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    assert_eq!(
        run.queue_name.value().map(String::as_str),
        Some("email"),
        "{run:?}"
    );
}
