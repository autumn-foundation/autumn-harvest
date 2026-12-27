//! `GET /workflows/summaries` and the summary tier of retention on SQLite.
//!
//! The list tests mirror `workflow_summaries_integration.rs`. Each seeds rows
//! into `harvest_execution_summaries` of the Harvest file, as the Postgres
//! tests seed the Postgres table. The retention test runs a real pass with a
//! summary policy and reads the demoted run back over HTTP.

use std::collections::{BTreeMap, HashSet};
use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::RetentionConfig;
use autumn_harvest::prelude::*;
use autumn_harvest::retention::SummaryPolicy;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

use super::wire_contract;

/// Completes at once with its input.
#[workflow]
async fn sum_tick(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![sum_tick])
        .api("/harvest")
}

fn boot(dir: &Path, profile: &str, plugin: HarvestPlugin) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile(profile)
        .plugin(plugin)
        .build()
}

/// A connection on the Harvest file of the app in `dir`.
fn raw(dir: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap()
}

/// Seed one summary row and return its execution id.
fn seed_summary(
    dir: &Path,
    workflow_name: &str,
    workflow_id: &str,
    state: &str,
    completed_at: Timestamp,
    search_attrs: Option<Value>,
    result: Option<Value>,
) -> String {
    let id = ExecutionId::new().to_string();
    let completed = completed_at.as_microsecond();
    raw(dir)
        .execute(
            "INSERT INTO harvest_execution_summaries (exec_id, workflow_name, workflow_id, \
             state, started_at, completed_at, duration_ms, search_attrs, result, error, \
             summarized_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 5000, ?7, ?8, NULL, ?6)",
            rusqlite::params![
                id,
                workflow_name,
                workflow_id,
                state,
                completed - 5_000_000,
                completed,
                search_attrs.map(|v| v.to_string()),
                result.map(|v| v.to_string()),
            ],
        )
        .unwrap();
    id
}

async fn get(client: &TestClient, path: &str) -> (u16, Value) {
    let response = client.get(&format!("/harvest{path}")).send().await;
    let status = response.status.as_u16();
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (status, body)
}

/// `GET path` until `done` accepts the answer, or fail after 10 s.
async fn eventually(client: &TestClient, path: &str, done: impl Fn(u16, &Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let (status, body) = get(client, path).await;
        if done(status, &body) {
            return body;
        }
        assert!(Instant::now() < deadline, "timed out on {path}: {body}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The summaries of a page.
fn items(body: &Value) -> &Vec<Value> {
    body["summaries"].as_array().expect("a summaries array")
}

#[tokio::test(flavor = "multi_thread")]
async fn list_returns_summaries_with_flags() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", plugin());
    let now = Timestamp::now();
    seed_summary(
        dir.path(),
        "sum_wf",
        "sum-1",
        "COMPLETED",
        now - SignedDuration::from_mins(2),
        Some(json!({"tenant": "acme"})),
        Some(json!({"ok": true})),
    );
    let newest = seed_summary(
        dir.path(),
        "sum_wf",
        "sum-2",
        "FAILED",
        now - SignedDuration::from_mins(1),
        Some(json!({"tenant": "globex"})),
        None,
    );

    let (status, body) = get(&client, "/workflows/summaries").await;
    assert_eq!(status, 200, "{body}");
    let rows = items(&body);
    assert_eq!(rows.len(), 2, "{body}");
    assert_eq!(rows[0]["workflow_id"], "sum-2");
    assert_eq!(rows[0]["execution_id"], newest);
    assert_eq!(rows[0]["summarized"], true);
    assert_eq!(rows[0]["history_available"], false);
    assert_eq!(rows[0]["state"], "FAILED");
    assert_eq!(rows[0]["shard_id"], 0);
    assert_eq!(rows[0]["duration_ms"], 5000);
    assert_eq!(rows[0]["search_attrs"], json!({"tenant": "globex"}));
    assert_eq!(rows[1]["workflow_id"], "sum-1");
    assert_eq!(rows[1]["result"], json!({"ok": true}));
    assert!(body["next_cursor"].is_null(), "{body}");
    wire_contract::summaries_shape(&body);
}

#[tokio::test(flavor = "multi_thread")]
async fn list_applies_filters() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", plugin());
    let now = Timestamp::now();
    let acme = Some(json!({"tenant": "acme"}));
    seed_summary(
        dir.path(),
        "billing",
        "b-1",
        "COMPLETED",
        now - SignedDuration::from_hours(3),
        acme.clone(),
        None,
    );
    seed_summary(
        dir.path(),
        "billing",
        "b-2",
        "FAILED",
        now - SignedDuration::from_mins(30),
        acme,
        None,
    );
    seed_summary(
        dir.path(),
        "onboarding",
        "o-1",
        "COMPLETED",
        now - SignedDuration::from_mins(10),
        Some(json!({"tenant": "globex"})),
        None,
    );

    let (status, body) = get(&client, "/workflows/summaries?workflow_name=billing").await;
    assert_eq!(status, 200);
    assert_eq!(items(&body).len(), 2, "{body}");

    let (_, body) = get(&client, "/workflows/summaries?state=FAILED").await;
    assert_eq!(items(&body).len(), 1);
    assert_eq!(items(&body)[0]["workflow_id"], "b-2");

    let (_, body) = get(&client, "/workflows/summaries?search_attr=tenant:globex").await;
    assert_eq!(items(&body).len(), 1);
    assert_eq!(items(&body)[0]["workflow_id"], "o-1");

    let (_, body) = get(&client, "/workflows/summaries?workflow_id=b-1").await;
    assert_eq!(items(&body).len(), 1);
    assert_eq!(items(&body)[0]["workflow_id"], "b-1");

    let cutoff = autumn_harvest::time::rfc3339_opts(
        now - SignedDuration::from_hours(1),
        autumn_harvest::time::SecondsFormat::Secs,
        true,
    );
    let (status, body) = get(
        &client,
        &format!("/workflows/summaries?completed_after={cutoff}"),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(items(&body).len(), 2, "{body}");
    let (_, body) = get(
        &client,
        &format!("/workflows/summaries?completed_before={cutoff}"),
    )
    .await;
    assert_eq!(items(&body).len(), 1, "{body}");
    assert_eq!(items(&body)[0]["workflow_id"], "b-1");
}

#[tokio::test(flavor = "multi_thread")]
async fn list_paginates_with_keyset_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", plugin());
    let now = Timestamp::now();
    let expected: Vec<String> = (0..5)
        .map(|i| {
            seed_summary(
                dir.path(),
                "page_wf",
                &format!("p-{i}"),
                "COMPLETED",
                now - SignedDuration::from_mins(i),
                None,
                None,
            )
        })
        .collect();

    let mut seen = Vec::new();
    let mut uri = "/workflows/summaries?limit=2".to_owned();
    let mut pages = Vec::new();
    loop {
        let (status, body) = get(&client, &uri).await;
        assert_eq!(status, 200, "{body}");
        pages.push(items(&body).len());
        seen.extend(
            items(&body)
                .iter()
                .map(|row| row["execution_id"].as_str().unwrap().to_owned()),
        );
        match body["next_cursor"].as_str() {
            Some(cursor) => uri = format!("/workflows/summaries?limit=2&cursor={cursor}"),
            None => break,
        }
    }
    assert_eq!(pages, [2, 2, 1], "three pages of two, two and one");
    assert_eq!(seen, expected, "newest first, no gap and no duplicate");
}

#[tokio::test(flavor = "multi_thread")]
async fn list_paginates_across_identical_completed_at() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", plugin());
    let at = Timestamp::now() - SignedDuration::from_mins(5);
    let expected: HashSet<String> = (0..4)
        .map(|i| {
            seed_summary(
                dir.path(),
                "tie_wf",
                &format!("t-{i}"),
                "COMPLETED",
                at,
                None,
                None,
            )
        })
        .collect();

    let mut seen = Vec::new();
    let mut uri = "/workflows/summaries?limit=1".to_owned();
    loop {
        let (status, body) = get(&client, &uri).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(items(&body).len(), 1, "one row per page: {body}");
        seen.push(items(&body)[0]["execution_id"].as_str().unwrap().to_owned());
        match body["next_cursor"].as_str() {
            Some(cursor) => uri = format!("/workflows/summaries?limit=1&cursor={cursor}"),
            None => break,
        }
    }
    assert_eq!(seen.len(), 4, "every row once: {seen:?}");
    assert_eq!(seen.iter().cloned().collect::<HashSet<_>>(), expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn list_order_asc_and_desc() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", plugin());
    let now = Timestamp::now();
    for i in 0..5 {
        seed_summary(
            dir.path(),
            "ord_wf",
            &format!("o-{i}"),
            "COMPLETED",
            now - SignedDuration::from_mins(i),
            None,
            None,
        );
    }
    let ids = |body: &Value| -> Vec<String> {
        items(body)
            .iter()
            .map(|row| row["workflow_id"].as_str().unwrap().to_owned())
            .collect()
    };

    let (_, body) = get(&client, "/workflows/summaries?order=desc").await;
    assert_eq!(ids(&body), ["o-0", "o-1", "o-2", "o-3", "o-4"]);
    let (status, body) = get(&client, "/workflows/summaries?order=asc").await;
    assert_eq!(status, 200);
    assert_eq!(ids(&body), ["o-4", "o-3", "o-2", "o-1", "o-0"]);

    let mut seen = Vec::new();
    let mut uri = "/workflows/summaries?order=asc&limit=2".to_owned();
    loop {
        let (_, body) = get(&client, &uri).await;
        seen.extend(ids(&body));
        match body["next_cursor"].as_str() {
            Some(cursor) => uri = format!("/workflows/summaries?order=asc&limit=2&cursor={cursor}"),
            None => break,
        }
    }
    assert_eq!(seen, ["o-4", "o-3", "o-2", "o-1", "o-0"]);

    let (status, _) = get(&client, "/workflows/summaries?order=sideways").await;
    assert_eq!(status, 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn list_requires_admin() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "test", plugin());
    let (status, _) = get(&client, "/workflows/summaries").await;
    assert_eq!(status, 401);
}

#[tokio::test(flavor = "multi_thread")]
async fn list_rejects_malformed_params() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", plugin());
    for query in ["state=BOGUS", "completed_after=nope", "cursor=garbage"] {
        let (status, body) = get(&client, &format!("/workflows/summaries?{query}")).await;
        assert_eq!(status, 400, "{query}: {body}");
    }
}

/// A retention pass with a summary policy demotes the run. `GET
/// /admin/retention` reports the summary count, and the list serves the row.
#[tokio::test(flavor = "multi_thread")]
async fn a_retention_pass_demotes_the_run_into_a_summary() {
    let dir = tempfile::tempdir().unwrap();
    let config = RetentionConfig {
        max_age_secs: Some(1),
        overrides: BTreeMap::from([("sum_tick".to_owned(), 1)]),
        tick_interval_secs: 3600,
        ..RetentionConfig::default()
    }
    .with_summary_retention(SummaryPolicy::for_days(30).with_payload_capture());
    let client = boot(dir.path(), "dev", plugin().retention(config));
    let response = client
        .post("/harvest/workflows/sum_tick/start")
        .json(&json!({ "input": 7, "workflow_id": "s-1" }))
        .send()
        .await;
    response.assert_status(201);
    let exec = response.json::<Value>()["execution_id"]
        .as_str()
        .unwrap()
        .to_owned();
    eventually(&client, &format!("/workflows/{exec}"), |status, body| {
        status == 200 && body["execution"]["state"] == "COMPLETED"
    })
    .await;
    // The age counts on the real clock, from the close of the run.
    tokio::time::sleep(Duration::from_millis(1500)).await;

    client
        .post("/harvest/admin/retention/run-now")
        .send()
        .await
        .assert_ok();
    let status = eventually(&client, "/admin/retention", |status, body| {
        status == 200 && body["per_shard"][0]["deleted_count"] == 1
    })
    .await;
    assert_eq!(status["per_shard"][0]["summarized_count"], 1, "{status}");
    let (status, _) = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(status, 404, "the run is gone");

    let (status, body) = get(&client, "/workflows/summaries").await;
    assert_eq!(status, 200, "{body}");
    let rows = items(&body);
    assert_eq!(rows.len(), 1, "{body}");
    assert_eq!(rows[0]["execution_id"], exec);
    assert_eq!(rows[0]["workflow_name"], "sum_tick");
    assert_eq!(rows[0]["workflow_id"], "s-1");
    assert_eq!(rows[0]["state"], "COMPLETED");
    assert_eq!(rows[0]["result"], 7, "the policy captures the result");
    wire_contract::summaries_shape(&body);
}

// ── The completion trigger fire GC ──────────────────────────────────────────

/// A summary age of one hour, with no history age, as the Postgres fire GC
/// tests use.
fn fire_gc_config(dry_run: bool) -> RetentionConfig {
    RetentionConfig {
        tick_interval_secs: 3600,
        dry_run,
        ..RetentionConfig::default()
    }
    .with_summary_retention(SummaryPolicy::for_duration(Duration::from_secs(3_600)))
}

/// Seed one fire of a run that no row holds, at `fired_at`. Returns the
/// source id.
fn seed_orphan_fire(dir: &Path, fired_at: Timestamp) -> String {
    let source = ExecutionId::new().to_string();
    raw(dir)
        .execute(
            "INSERT INTO harvest_completion_trigger_fires \
               (source_exec_id, trigger_id, fired_at_us) VALUES (?1, 'trigger', ?2)",
            rusqlite::params![source, fired_at.as_microsecond()],
        )
        .unwrap();
    source
}

/// The source ids of the fire rows, in order.
fn fire_sources(dir: &Path) -> Vec<String> {
    let conn = raw(dir);
    let mut stmt = conn
        .prepare("SELECT source_exec_id FROM harvest_completion_trigger_fires ORDER BY 1")
        .unwrap();
    stmt.query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Ask for a pass, and wait for the end of a pass that started after `since`.
async fn run_pass_after(client: &TestClient, since: Timestamp) -> Value {
    client
        .post("/harvest/admin/retention/run-now")
        .send()
        .await
        .assert_ok();
    eventually(client, "/admin/retention", |status, body| {
        status == 200
            && body["per_shard"][0]["ran_at"]
                .as_str()
                .and_then(|at| at.parse::<Timestamp>().ok())
                .is_some_and(|at| at > since)
    })
    .await
}

/// A retention pass with a summary policy deletes a fire past the summary
/// age, and keeps a young fire. The Postgres twin is
/// `summary_gc_prunes_a_delivered_fire_past_the_horizon`.
#[tokio::test(flavor = "multi_thread")]
async fn a_retention_pass_deletes_an_expired_trigger_fire() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", plugin().retention(fire_gc_config(false)));
    let now = Timestamp::now();
    seed_orphan_fire(dir.path(), now - SignedDuration::from_hours(48));
    let young = seed_orphan_fire(dir.path(), now - SignedDuration::from_mins(5));

    let status = run_pass_after(&client, Timestamp::now()).await;
    assert_eq!(
        status["per_shard"][0]["last_error"],
        Value::Null,
        "{status}"
    );
    assert_eq!(
        fire_sources(dir.path()),
        vec![young],
        "only the young fire stays"
    );
}

/// A dry run deletes no fire. The Postgres twin is
/// `fire_gc_does_nothing_in_dry_run`.
#[tokio::test(flavor = "multi_thread")]
async fn a_dry_run_retention_pass_keeps_an_expired_trigger_fire() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", plugin().retention(fire_gc_config(true)));
    let old = seed_orphan_fire(
        dir.path(),
        Timestamp::now() - SignedDuration::from_hours(48),
    );

    run_pass_after(&client, Timestamp::now()).await;
    assert_eq!(
        fire_sources(dir.path()),
        vec![old],
        "a dry run keeps the fire"
    );
}

/// An erasure of a run that only a summary keeps answers `200`. It
/// tombstones the result and the search attributes of the summary.
#[tokio::test(flavor = "multi_thread")]
async fn erase_scrubs_summary_only_execution() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), "dev", plugin());
    let exec = seed_summary(
        dir.path(),
        "erase_wf",
        "e-1",
        "COMPLETED",
        Timestamp::now() - SignedDuration::from_mins(5),
        Some(json!({"pii": "secret-attr"})),
        Some(json!({"pii": "secret-result"})),
    );

    let response = client
        .post(&format!("/harvest/workflows/{exec}/erase-payloads"))
        .json(&json!({}))
        .send()
        .await;
    let status = response.status.as_u16();
    let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    assert_eq!(status, 200, "a summary-only erase succeeds: {body}");
    assert_eq!(body["summary_scrubbed"], true, "{body}");

    let (_, list) = get(&client, "/workflows/summaries?workflow_name=erase_wf").await;
    let rows = items(&list);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["result"], json!({"_harvest_erased": true}));
    assert_eq!(rows[0]["search_attrs"], json!({"_harvest_erased": true}));
    let text = list.to_string();
    assert!(
        !text.contains("secret-attr") && !text.contains("secret-result"),
        "no original data survives: {text}"
    );
}

// ── The history archiver ─────────────────────────────────────────────────────

/// An archiver that records each document. With `hang`, each archive marks
/// `entered` and then waits far past the test.
#[derive(Default)]
struct RecordingArchiver {
    docs: std::sync::Mutex<Vec<autumn_harvest::history_export::HistoryExportDocument>>,
    hang: bool,
    entered: std::sync::atomic::AtomicBool,
}

/// A shared [`RecordingArchiver`], so the test reads what the plugin wrote.
#[derive(Clone, Default)]
struct SharedArchiver(std::sync::Arc<RecordingArchiver>);

impl autumn_harvest::HistoryArchiver for SharedArchiver {
    fn archive(
        &self,
        doc: &autumn_harvest::history_export::HistoryExportDocument,
    ) -> autumn_harvest::ArchiverFuture<'_> {
        let doc = doc.clone();
        Box::pin(async move {
            self.0
                .entered
                .store(true, std::sync::atomic::Ordering::SeqCst);
            if self.0.hang {
                tokio::time::sleep(Duration::from_secs(3600)).await;
            }
            self.0.docs.lock().unwrap().push(doc);
            Ok(())
        })
    }
}

/// A one-second retention with `archiver`, timed out after `timeout_secs`.
fn archived_plugin(archiver: SharedArchiver, timeout_secs: u64) -> HarvestPlugin {
    plugin()
        .retention(RetentionConfig {
            max_age_secs: Some(1),
            tick_interval_secs: 3600,
            archival_timeout_secs: timeout_secs,
            ..RetentionConfig::default()
        })
        .history_archiver(archiver)
}

/// Start one `sum_tick` run and wait for its end. Returns its id.
async fn completed_run(client: &TestClient, n: i64) -> String {
    let response = client
        .post("/harvest/workflows/sum_tick/start")
        .json(&json!({ "input": n }))
        .send()
        .await;
    response.assert_status(201);
    let exec = response.json::<Value>()["execution_id"]
        .as_str()
        .unwrap()
        .to_owned();
    eventually(client, &format!("/workflows/{exec}"), |status, body| {
        status == 200 && body["execution"]["state"] == "COMPLETED"
    })
    .await;
    exec
}

/// A builder archiver receives each run that a retention pass removes, as
/// the Postgres retention loop sends it.
#[tokio::test(flavor = "multi_thread")]
async fn a_builder_archiver_receives_each_purged_run() {
    let dir = tempfile::tempdir().unwrap();
    let archiver = SharedArchiver::default();
    let client = boot(dir.path(), "dev", archived_plugin(archiver.clone(), 30));
    let exec = completed_run(&client, 7).await;
    // The age counts on the real clock, from the close of the run.
    tokio::time::sleep(Duration::from_millis(1500)).await;

    client
        .post("/harvest/admin/retention/run-now")
        .send()
        .await
        .assert_ok();
    eventually(&client, "/admin/retention", |status, body| {
        status == 200 && body["per_shard"][0]["deleted_count"] == 1
    })
    .await;
    let (status, _) = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(status, 404, "the run is gone");
    let docs = archiver.0.docs.lock().unwrap().clone();
    assert_eq!(docs.len(), 1, "the archiver got the run first");
    assert_eq!(docs[0].execution_id.to_string(), exec);
    assert_eq!(docs[0].workflow_name, "sum_tick");
    assert_eq!(docs[0].status.state, "COMPLETED");
}

/// The archive runs off the driver task. A hung archiver keeps its run, and
/// the driver still drives new runs.
#[tokio::test(flavor = "multi_thread")]
async fn the_driver_keeps_driving_while_the_archiver_hangs() {
    let dir = tempfile::tempdir().unwrap();
    let archiver = SharedArchiver(std::sync::Arc::new(RecordingArchiver {
        hang: true,
        ..RecordingArchiver::default()
    }));
    let client = boot(dir.path(), "dev", archived_plugin(archiver.clone(), 3600));
    let kept = completed_run(&client, 1).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;

    client
        .post("/harvest/admin/retention/run-now")
        .send()
        .await
        .assert_ok();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !archiver.0.entered.load(std::sync::atomic::Ordering::SeqCst) {
        assert!(Instant::now() < deadline, "the archiver never ran");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // A new run completes while the archive hangs.
    completed_run(&client, 2).await;
    let (status, _) = get(&client, &format!("/workflows/{kept}")).await;
    assert_eq!(status, 200, "a hung archive keeps its run");
}
