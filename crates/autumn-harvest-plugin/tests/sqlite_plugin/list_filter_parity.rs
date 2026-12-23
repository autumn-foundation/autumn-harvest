//! The `GET /workflows` filter keys of Postgres on SQLite.
//!
//! Each test is the twin of a test of `workflow_filter_integration.rs` or
//! `history_bloat_integration.rs`. The Postgres suites seed rows. Here a
//! real run makes each row, and the fixture then sets a column of the run.

use std::path::Path;
use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// Completes at once with its input.
#[workflow]
async fn lf_quick(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

fn app(dir: &Path) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![lf_quick])
                .api("/harvest"),
        )
        .build()
}

fn raw(dir: &Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn
}

/// Start `workflow` with the business id `id` and the start body `extra`,
/// wait until it is `COMPLETED`, and return the execution id.
async fn done(client: &TestClient, workflow: &str, id: &str, extra: Value) -> String {
    let mut body = json!({ "workflow_id": id, "input": 1 });
    if let (Value::Object(fields), Value::Object(more)) = (&mut body, extra) {
        fields.extend(more);
    }
    let response = client
        .post(&format!("/harvest/workflows/{workflow}/start"))
        .json(&body)
        .send()
        .await;
    response.assert_status(201);
    let started: Value = response.json();
    let exec = started["execution_id"].as_str().unwrap().to_owned();
    super::wait_completed(client, &exec).await;
    exec
}

/// Set the start time of `exec` to `at`.
fn set_started_at(dir: &Path, exec: &str, at: jiff::Timestamp) {
    raw(dir)
        .execute(
            "UPDATE harvest_executions SET started_at = ?2 WHERE exec_id = ?1",
            rusqlite::params![exec, at.as_microsecond()],
        )
        .unwrap();
}

async fn get(client: &TestClient, path: &str) -> (u16, Value) {
    let response = client.get(&format!("/harvest{path}")).send().await;
    let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
    (response.status.as_u16(), body)
}

/// The workflow ids of a list, as a bare array or in its envelope.
fn workflow_ids(body: &Value) -> Vec<String> {
    body.as_array()
        .or_else(|| body["workflows"].as_array())
        .unwrap_or_else(|| panic!("a workflow list: {body}"))
        .iter()
        .map(|row| row["workflow_id"].as_str().expect("workflow_id").to_owned())
        .collect()
}

/// The `detail` of a problem body, or the body as text.
fn detail(body: &Value) -> String {
    body["detail"]
        .as_str()
        .map_or_else(|| body.to_string(), str::to_owned)
}

/// Twin of `workflow_list_started_after_before_filters_are_applied`. The
/// bound of `started_before` is inclusive, as the Postgres `<=` is.
#[tokio::test(flavor = "multi_thread")]
async fn the_started_range_filters_the_list() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let old = done(&client, "lf_quick", "wf-old", json!({})).await;
    done(&client, "lf_quick", "wf-new", json!({})).await;
    let old_at: jiff::Timestamp = "2025-01-01T00:00:00Z".parse().unwrap();
    set_started_at(dir.path(), &old, old_at);

    let (status, body) = get(&client, "/workflows?started_after=2026-01-01T00:00:00Z").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(workflow_ids(&body), ["wf-new"]);

    let (status, body) = get(&client, "/workflows?started_before=2026-01-01T00:00:00Z").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(workflow_ids(&body), ["wf-old"]);

    // The bound itself is in the range, at both ends.
    let (_, body) = get(&client, "/workflows?started_before=2025-01-01T00:00:00Z").await;
    assert_eq!(workflow_ids(&body), ["wf-old"]);
    let (_, body) = get(
        &client,
        "/workflows?started_after=2025-01-01T00:00:00Z&started_before=2025-01-01T00:00:00Z",
    )
    .await;
    assert_eq!(workflow_ids(&body), ["wf-old"]);

    let (status, body) = get(&client, "/workflows?started_after=yesterday").await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        detail(&body),
        "invalid started_after 'yesterday'; expected RFC 3339 (e.g. 2026-01-01T00:00:00Z)"
    );
    let (status, body) = get(&client, "/workflows?started_before=soon").await;
    assert_eq!(status, 400, "{body}");
    assert!(
        detail(&body).starts_with("invalid started_before 'soon'"),
        "{body}"
    );
}

/// Twin of `workflow_list_exec_id_prefix_filter_applied`. The match
/// ignores case, as the Postgres `ILIKE` does.
#[tokio::test(flavor = "multi_thread")]
async fn the_exec_id_prefix_filters_the_list() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let exec = done(&client, "lf_quick", "wf-prefix-test", json!({})).await;
    done(&client, "lf_quick", "wf-other", json!({})).await;
    let prefix = &exec[..8];

    let (status, body) = get(&client, &format!("/workflows?exec_id_prefix={prefix}")).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(workflow_ids(&body), ["wf-prefix-test"]);

    let upper = exec[..13].to_ascii_uppercase();
    let (_, body) = get(&client, &format!("/workflows?exec_id_prefix={upper}")).await;
    assert_eq!(workflow_ids(&body), ["wf-prefix-test"]);

    let (status, body) = get(&client, "/workflows?exec_id_prefix=00000000").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body, json!([]));

    // A blank prefix is no filter, as on Postgres.
    let (_, body) = get(&client, "/workflows?exec_id_prefix=+").await;
    assert_eq!(workflow_ids(&body).len(), 2, "{body}");
}

/// Twin of `workflow_list_pagination_asc_order`. `order` asks for the
/// envelope, as `page_size` and `cursor` do.
#[tokio::test(flavor = "multi_thread")]
async fn the_ascending_order_pages_oldest_first() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    for i in 0..4 {
        done(&client, "lf_quick", &format!("wf-asc-{i:02}"), json!({})).await;
    }

    let (status, page1) = get(&client, "/workflows?page_size=2&order=asc").await;
    assert_eq!(status, 200, "{page1}");
    assert_eq!(workflow_ids(&page1), ["wf-asc-00", "wf-asc-01"]);
    let cursor = page1["next_cursor"].as_str().expect("a next cursor");

    let (status, page2) = get(
        &client,
        &format!("/workflows?page_size=2&order=asc&cursor={cursor}"),
    )
    .await;
    assert_eq!(status, 200, "{page2}");
    assert_eq!(workflow_ids(&page2), ["wf-asc-02", "wf-asc-03"]);
    assert!(page2["next_cursor"].is_null(), "{page2}");

    // `order=desc` alone is the default order, in the envelope.
    let (status, body) = get(&client, "/workflows?order=DESC").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["status"], "complete", "{body}");
    assert_eq!(
        workflow_ids(&body),
        ["wf-asc-03", "wf-asc-02", "wf-asc-01", "wf-asc-00"]
    );

    let (status, body) = get(&client, "/workflows?order=sideways").await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        detail(&body),
        "invalid order 'sideways'; expected 'asc' or 'desc'"
    );
}

/// Set the start source of `exec` to `source`, or to NULL.
fn set_start_source(dir: &Path, exec: &str, source: Option<&str>) {
    raw(dir)
        .execute(
            "UPDATE harvest_executions SET start_source = ?2 WHERE exec_id = ?1",
            rusqlite::params![exec, source],
        )
        .unwrap();
}

/// Twin of `workflow_list_filter_failure_cause`. The key matches the
/// `failure_cause` search attribute, and a blank value is no filter.
#[tokio::test(flavor = "multi_thread")]
async fn failure_cause_filters_the_list() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let nd = json!({ "search_attrs": {
        "failure_cause": "non_determinism",
        "event_index": 3,
        "expected": "ActivityScheduled",
        "actual": "TimerStarted",
    }});
    done(&client, "lf_quick", "wf-failed-nd", nd).await;
    let other = json!({ "search_attrs": { "tenant": "acme" } });
    done(&client, "lf_quick", "wf-failed-other", other).await;

    let (status, body) = get(&client, "/workflows?failure_cause=non_determinism").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(workflow_ids(&body), ["wf-failed-nd"]);

    let (_, body) = get(&client, "/workflows?failure_cause=timeout").await;
    assert_eq!(body, json!([]));
    let (_, body) = get(&client, "/workflows?failure_cause=+").await;
    assert_eq!(workflow_ids(&body).len(), 2, "{body}");
}

/// Twin of `list_filter_by_start_source_narrows_results` and
/// `list_filter_rejects_invalid_start_source_with_400`. `unknown` matches
/// a run with no stored source and a stored `unknown`.
#[tokio::test(flavor = "multi_thread")]
async fn start_source_filters_the_list() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let mut sources = Vec::new();
    for (id, source) in [
        ("wf-s1", Some("schedule")),
        ("wf-s2", Some("schedule")),
        ("wf-a1", Some("api")),
        // A run of a file older than the source column has none.
        ("wf-u1", None),
        ("wf-u2", Some("unknown")),
    ] {
        let exec = done(&client, "lf_quick", id, json!({})).await;
        sources.push((exec, source));
    }
    for (exec, source) in &sources {
        set_start_source(dir.path(), exec, *source);
    }

    let (status, body) = get(&client, "/workflows?start_source=schedule").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(workflow_ids(&body), ["wf-s2", "wf-s1"]);
    // The value ignores the letter case, as on Postgres.
    let (_, body) = get(&client, "/workflows?start_source=SCHEDULE").await;
    assert_eq!(workflow_ids(&body), ["wf-s2", "wf-s1"]);
    let (_, body) = get(&client, "/workflows?start_source=unknown").await;
    assert_eq!(workflow_ids(&body), ["wf-u2", "wf-u1"]);
    let (_, body) = get(&client, "/workflows?start_source=api").await;
    assert_eq!(workflow_ids(&body), ["wf-a1"]);
    let (_, body) = get(&client, "/workflows?start_source=+").await;
    assert_eq!(workflow_ids(&body).len(), 5, "{body}");

    let (status, body) = get(&client, "/workflows?start_source=bogus").await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        detail(&body),
        "invalid start_source 'bogus'; expected a known source or 'unknown'"
    );
}
