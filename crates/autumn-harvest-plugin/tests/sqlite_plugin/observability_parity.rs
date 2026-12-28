//! Metrics, `GET /admin/metrics` and the SLA fields on the SQLite plugin.
//!
//! Each test mirrors a Postgres test. The scrape tests mirror
//! `metrics_scrape_http_tests.rs`. The `/admin/metrics` test mirrors
//! `scaling_api_tests.rs`. The SLA tests read the fields that the Postgres
//! describe serializes, and the `sla_breached` list filter. The scrape tests
//! need the `metrics` feature, as on Postgres.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

#[activity]
async fn obs_ping(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n + 1)
}

/// Runs one activity, then waits on a one-second timer.
#[workflow]
async fn obs_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    let next: i64 = ctx
        .execute_activity(&obs_ping_info(), n)
        .await
        .map_err(|e| e.to_string())?;
    ctx.timer("nap", 1).await.map_err(|e| e.to_string())?;
    Ok(next)
}

/// Waits for `go` with a one-hour SLA.
#[workflow(sla = "1h")]
async fn obs_sla(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Waits for `go` with no SLA.
#[workflow]
async fn obs_plain(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

/// Completes at once. A schedule fires it.
#[workflow]
async fn obs_tick(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

fn plugin() -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![obs_flow, obs_sla, obs_plain, obs_tick])
        .activities(activities![obs_ping])
        .api("/harvest")
}

fn boot(dir: &Path, plugin: HarvestPlugin) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(plugin)
        .build()
}

/// A connection on the Harvest file of the app in `dir`.
fn raw(dir: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap()
}

/// Start `workflow` and return its execution id.
async fn start(client: &TestClient, workflow: &str) -> String {
    let response = client
        .post(&format!("/harvest/workflows/{workflow}/start"))
        .json(&json!({ "input": 1 }))
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    body["execution_id"].as_str().unwrap().to_owned()
}

/// Poll `path` until `done` accepts the status and the body, or fail.
async fn eventually(client: &TestClient, path: &str, done: impl Fn(u16, &Value) -> bool) -> Value {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let response = client.get(path).send().await;
        let status = response.status.as_u16();
        let body: Value = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
        if done(status, &body) {
            return body;
        }
        assert!(
            Instant::now() < deadline,
            "timed out on {path}: {status} {body}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The execution object of `exec`.
async fn describe(client: &TestClient, exec: &str) -> Value {
    let response = client
        .get(&format!("/harvest/workflows/{exec}"))
        .send()
        .await;
    response.assert_ok();
    response.json::<Value>()["execution"].clone()
}

/// Move the SLA deadline of `exec` one second into the past. The next pass
/// of the driver flags the breach.
fn backdate_sla(dir: &Path, exec: &str) {
    let past = jiff::Timestamp::now().as_millisecond() - 1_000;
    let changed = raw(dir)
        .execute(
            "UPDATE harvest_executions SET sla_deadline_at = ?1 WHERE exec_id = ?2",
            rusqlite::params![past, exec],
        )
        .unwrap();
    assert_eq!(changed, 1);
}

/// Wait until the driver flags the breach of `exec`.
async fn breached(client: &TestClient, exec: &str) -> Value {
    let body = eventually(client, &format!("/harvest/workflows/{exec}"), |_, body| {
        body["execution"]["sla_breached"] == true
    })
    .await;
    body["execution"].clone()
}

// ── GET /admin/metrics ───────────────────────────────────────────────────────

/// Insert one task of a run that does not exist. No drive claims it.
fn seed_task(conn: &rusqlite::Connection, queue: &str, state: &str, run_at: i64) {
    let id = uuid::Uuid::new_v4().to_string();
    conn.execute(
        "INSERT INTO harvest_tasks (task_id, exec_id, activity_id, name, input_json, queue, \
         state, attempt, run_at, seq, scheduled_at) \
         VALUES (?1, ?2, ?3, 'seeded', 'null', ?4, ?5, 0, ?6, \
         (SELECT COALESCE(MAX(seq), 0) + 1 FROM harvest_tasks), ?6)",
        rusqlite::params![
            id,
            uuid::Uuid::new_v4().to_string(),
            uuid::Uuid::new_v4().to_string(),
            queue,
            state,
            run_at
        ],
    )
    .unwrap();
}

/// `GET /admin/metrics` renders the four queue families, as on Postgres.
/// This app sets no worker queue list and no task market, so its one driver
/// serves each queue. So each listed queue has one active worker.
#[tokio::test(flavor = "multi_thread")]
async fn admin_metrics_renders_the_queue_families() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), plugin());
    // The handle is up once a read answers.
    eventually(&client, "/harvest/workflows", |status, _| status == 200).await;
    let now = jiff::Timestamp::now().as_millisecond();
    let conn = raw(dir.path());
    seed_task(&conn, "queue-a", "PENDING", now - 5_000);
    seed_task(&conn, "queue-a", "PENDING", now + 3_600_000);
    seed_task(&conn, "queue-a", "RUNNING", now);
    seed_task(&conn, "queue-a", "RUNNING", now);
    seed_task(&conn, "queue-b", "PENDING", now - 1_000);
    seed_task(&conn, "queue-b", "PENDING", now - 2_000);
    seed_task(&conn, "queue-b", "PENDING", now - 3_000);
    seed_task(&conn, "queue-b", "RUNNING", now);
    seed_task(&conn, "queue\"\\\\a", "PENDING", now - 5_000);

    let response = client.get("/harvest/admin/metrics").send().await;
    super::wire_contract::prometheus_text_shape(&String::from_utf8_lossy(&response.body));
    assert_eq!(response.status.as_u16(), 200);
    assert_eq!(
        response.header("content-type"),
        Some("text/plain; version=0.0.4; charset=utf-8")
    );
    let text = String::from_utf8(response.body).unwrap();
    for expected in [
        "# TYPE harvest_queue_backlog gauge",
        "# TYPE harvest_queue_in_flight gauge",
        "# TYPE harvest_queue_scheduled gauge",
        "# TYPE harvest_queue_active_workers gauge",
        "harvest_queue_backlog{queue=\"queue-a\"} 1",
        "harvest_queue_in_flight{queue=\"queue-a\"} 2",
        "harvest_queue_scheduled{queue=\"queue-a\"} 1",
        "harvest_queue_active_workers{queue=\"queue-a\"} 1",
        "harvest_queue_backlog{queue=\"queue-b\"} 3",
        "harvest_queue_in_flight{queue=\"queue-b\"} 1",
        "harvest_queue_scheduled{queue=\"queue-b\"} 0",
        "harvest_queue_active_workers{queue=\"queue-b\"} 1",
        "harvest_queue_backlog{queue=\"queue\\\"\\\\\\\\a\"} 1",
        "harvest_queue_active_workers{queue=\"queue\\\"\\\\\\\\a\"} 1",
    ] {
        assert!(text.contains(expected), "missing `{expected}` in:\n{text}");
    }
}

// ── The SLA wire fields ──────────────────────────────────────────────────────

/// The describe of a run carries the four SLA fields with the Postgres
/// types: `sla` as `[seconds, nanoseconds]`, the times as RFC 3339 text.
#[tokio::test(flavor = "multi_thread")]
async fn describe_carries_the_sla_fields() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), plugin());
    let with_sla = start(&client, "obs_sla").await;
    let without = start(&client, "obs_plain").await;

    let execution = describe(&client, &with_sla).await;
    assert_eq!(execution["sla"], json!([3600, 0]), "{execution}");
    let deadline = execution["sla_deadline_at"].as_str().expect("a deadline");
    deadline.parse::<jiff::Timestamp>().unwrap();
    assert_eq!(execution["sla_breached"], false);
    assert_eq!(execution["sla_breached_at"], Value::Null);

    let execution = describe(&client, &without).await;
    assert_eq!(execution["sla"], Value::Null, "{execution}");
    assert_eq!(execution["sla_deadline_at"], Value::Null);
    assert_eq!(execution["sla_breached"], false);
    assert_eq!(execution["sla_breached_at"], Value::Null);

    backdate_sla(dir.path(), &with_sla);
    let execution = breached(&client, &with_sla).await;
    let at = execution["sla_breached_at"]
        .as_str()
        .expect("a breach time");
    at.parse::<jiff::Timestamp>().unwrap();
    assert_eq!(execution["state"], "RUNNING", "a breach never ends the run");
}

/// `GET /workflows?sla_breached=true` lists only the breached runs, as on
/// Postgres. `false` filters nothing.
#[tokio::test(flavor = "multi_thread")]
async fn the_list_filters_breached_runs() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path(), plugin());
    let late = start(&client, "obs_sla").await;
    let on_time = start(&client, "obs_sla").await;
    let plain = start(&client, "obs_plain").await;
    backdate_sla(dir.path(), &late);
    breached(&client, &late).await;

    let response = client
        .get("/harvest/workflows?sla_breached=true")
        .send()
        .await;
    response.assert_ok();
    let ids: Vec<String> = response
        .json::<Value>()
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(ids, vec![late.clone()]);

    let response = client
        .get("/harvest/workflows?sla_breached=false")
        .send()
        .await;
    response.assert_ok();
    let all = response.json::<Value>();
    let all: Vec<&str> = all
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap())
        .collect();
    for exec in [&late, &on_time, &plain] {
        assert!(all.contains(&exec.as_str()), "{exec} missing from {all:?}");
    }
}

// ── The scrape (`with_metrics_scrape`) ───────────────────────────────────────

#[cfg(feature = "metrics")]
mod scrape {
    use super::*;
    use autumn_harvest::policy::{Schedule, WorkflowSchedule};
    use autumn_harvest::retention::RetentionConfig;
    use std::collections::BTreeMap;

    async fn scrape(client: &TestClient) -> String {
        let response = client.get("/actuator/prometheus").send().await;
        response.assert_ok();
        String::from_utf8(response.body).unwrap()
    }

    /// A retention that keeps each run for an hour, and `obs_tick` runs for
    /// one second. Only `run-now` starts a pass.
    fn retention() -> RetentionConfig {
        RetentionConfig {
            max_age_secs: Some(3600),
            tick_interval_secs: 3600,
            overrides: BTreeMap::from([("obs_tick".to_owned(), 1)]),
            ..RetentionConfig::default()
        }
    }

    /// A run, a schedule and a retention pass fill the catalogue families of
    /// the scrape, as `scrape_endpoint_renders_all_catalogue_metrics_after_recording`
    /// checks on Postgres.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_scrape_renders_the_catalogue_after_real_work() {
        let dir = tempfile::tempdir().unwrap();
        let schedule =
            WorkflowSchedule::new("obs_tick", Schedule::Interval(Duration::from_secs(1)))
                .with_input(json!(7));
        let client = boot(
            dir.path(),
            plugin()
                .with_metrics_scrape()
                .workflow_schedule(schedule)
                .retention(retention()),
        );
        let exec = start(&client, "obs_flow").await;
        super::super::wait_completed(&client, &exec).await;
        eventually(
            &client,
            "/harvest/workflows?workflow_name=obs_tick&state=COMPLETED",
            |status, body| status == 200 && body.as_array().is_some_and(|r| !r.is_empty()),
        )
        .await;
        // The age counts on the real clock, from the close of the run.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        client
            .post("/harvest/admin/retention/run-now")
            .send()
            .await
            .assert_ok();
        eventually(&client, "/harvest/admin/retention", |status, body| {
            status == 200
                && body["per_shard"][0]["deleted_by_workflow"]["obs_tick"]
                    .as_u64()
                    .is_some_and(|n| n >= 1)
        })
        .await;

        let body = scrape(&client).await;
        for expected in [
            "# TYPE harvest_workflow_started_total counter",
            "harvest_workflow_started_total{queue=\"default\",workflow=\"obs_flow\"} 1",
            "# TYPE harvest_workflow_duration_count counter",
            "harvest_workflow_duration_count{build_id=\"none\",queue=\"default\",status=\"completed\",workflow=\"obs_flow\"} 1",
            "# TYPE harvest_workflow_duration_sum counter",
            "harvest_workflow_duration_sum{build_id=\"none\",queue=\"default\",status=\"completed\",workflow=\"obs_flow\"}",
            "# TYPE harvest_activity_duration_count counter",
            "harvest_activity_duration_count{activity=\"obs_ping\",build_id=\"none\",queue=\"default\",status=\"completed\"} 1",
            "# TYPE harvest_activity_duration_sum counter",
            "# TYPE harvest_timer_started_total counter",
            "harvest_timer_started_total 1",
            "# TYPE harvest_schedule_runs_total counter",
            "harvest_schedule_runs_total{kind=\"workflow\",name=\"obs_tick\"}",
            "# TYPE harvest_retention_deleted_total counter",
            "harvest_retention_deleted_total{workflow=\"obs_tick\"}",
        ] {
            assert!(body.contains(expected), "missing `{expected}` in:\n{body}");
        }
        assert!(
            !body.contains("execution.id") && !body.contains("execution_id"),
            "execution.id leaked into scrape:\n{body}"
        );
        assert!(body.contains("autumn_http_requests_total"));
    }

    /// Each heartbeat sets the outlier gauge of the process, as the Postgres
    /// heartbeat does. A process with no peer is no outlier, so each
    /// dimension reads `0`.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_heartbeat_sets_the_outlier_gauge_of_the_process() {
        let dir = tempfile::tempdir().unwrap();
        let client = boot(dir.path(), plugin().with_metrics_scrape());
        let expected = [
            "harvest_worker_outlier{dimension=\"failure_ratio\"} 0",
            "harvest_worker_outlier{dimension=\"latency_p99\"} 0",
        ];
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let body = loop {
            let body = scrape(&client).await;
            if expected.iter().all(|line| body.contains(line))
                || std::time::Instant::now() >= deadline
            {
                break body;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        for line in expected {
            assert!(body.contains(line), "missing `{line}` in:\n{body}");
        }
    }

    /// A breach shows once in the scrape, with the `default` queue.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_scrape_counts_a_breach_once() {
        let dir = tempfile::tempdir().unwrap();
        let client = boot(dir.path(), plugin().with_metrics_scrape());
        let exec = start(&client, "obs_sla").await;
        backdate_sla(dir.path(), &exec);
        breached(&client, &exec).await;
        // More passes run. None of them counts the breach again.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let body = scrape(&client).await;
        assert!(
            body.contains(
                "harvest_workflow_sla_breached_total{queue=\"default\",workflow=\"obs_sla\"} 1"
            ),
            "{body}"
        );
    }

    /// With no `with_metrics_scrape`, the scrape has no Harvest family,
    /// even after a run. It mirrors
    /// `scrape_endpoint_omits_harvest_families_when_metrics_source_not_registered`.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_scrape_has_no_harvest_family_without_the_option() {
        let dir = tempfile::tempdir().unwrap();
        let client = boot(dir.path(), plugin());
        let exec = start(&client, "obs_flow").await;
        super::super::wait_completed(&client, &exec).await;
        let body = scrape(&client).await;
        assert!(!body.contains("harvest_"), "{body}");
        assert!(body.contains("autumn_http_requests_total"));
    }

    /// A drive pass samples the dead-letter depth of the file, as the
    /// Postgres sampler samples each shard. So the scrape renders the
    /// gauge, as `dlq_entries_is_a_gauge_labeled_by_shard` checks.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_scrape_renders_the_dead_letter_depth() {
        let dir = tempfile::tempdir().unwrap();
        let client = boot(dir.path(), plugin().with_metrics_scrape());
        let exec = start(&client, "obs_tick").await;
        super::super::wait_completed(&client, &exec).await;
        let body = scrape(&client).await;
        for expected in [
            "# TYPE harvest_dlq_entries gauge",
            "harvest_dlq_entries{shard=\"0\"} 0",
        ] {
            assert!(body.contains(expected), "missing `{expected}` in:\n{body}");
        }
    }

    /// A family that nothing recorded is not rendered. It mirrors
    /// `no_family_emitted_for_a_metric_that_was_never_recorded`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_family_that_nothing_recorded_is_absent() {
        let dir = tempfile::tempdir().unwrap();
        let client = boot(dir.path(), plugin().with_metrics_scrape());
        eventually(&client, "/harvest/workflows", |status, _| status == 200).await;
        let body = scrape(&client).await;
        assert!(!body.contains("harvest_workflow_started_total"), "{body}");
        assert!(!body.contains("harvest_queue_depth"), "{body}");
    }
}
