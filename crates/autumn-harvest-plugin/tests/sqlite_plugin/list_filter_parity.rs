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

/// Records `pads` side effects, then waits for a signal that no test sends.
#[workflow]
async fn lf_padded(ctx: &WorkflowContext, pads: i64) -> Result<i64, String> {
    for pad in 0..pads {
        ctx.side_effect(&format!("pad-{pad}"), || pad)
            .map_err(|e| e.to_string())?;
    }
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(pads)
}

fn bloat_app(dir: &Path) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![lf_quick, lf_padded])
                .api("/harvest"),
        )
        .build()
}

/// A run of `lf_padded` with `pads` side effects that waits for its
/// signal. Returns the execution id and the number of its events.
async fn padded(dir: &Path, client: &TestClient, id: &str, pads: i64) -> (String, i64) {
    let response = client
        .post("/harvest/workflows/lf_padded/start")
        .json(&json!({ "workflow_id": id, "input": pads }))
        .send()
        .await;
    response.assert_status(201);
    let started: Value = response.json();
    let exec = started["execution_id"].as_str().unwrap().to_owned();
    super::wait_for(
        client,
        &format!("/harvest/workflows/{exec}/diagnose"),
        |body| body["blocked_on"]["type"] == "awaiting_signal",
    )
    .await;
    let events = raw(dir)
        .query_row(
            "SELECT COUNT(*) FROM harvest_events WHERE exec_id = ?1",
            rusqlite::params![exec],
            |row| row.get(0),
        )
        .unwrap();
    (exec, events)
}

/// Set the state of `exec` to `state`.
fn force_state(dir: &Path, exec: &str, state: &str) {
    raw(dir)
        .execute(
            "UPDATE harvest_executions SET state = ?2 WHERE exec_id = ?1",
            rusqlite::params![exec, state],
        )
        .unwrap();
}

/// The `history_event_count` of the row of `id` in the bare array `body`.
fn count_of(body: &Value, id: &str) -> Option<i64> {
    body.as_array()
        .unwrap_or_else(|| panic!("a bare array: {body}"))
        .iter()
        .find(|row| row["workflow_id"] == id)
        .unwrap_or_else(|| panic!("no row {id} in {body}"))
        .get("history_event_count")
        .map(|count| count.as_i64().expect("a count"))
}

/// Twin of `history_bloat_min_events_returns_live_executions_sorted_by_size_descending`,
/// `history_bloat_min_events_zero_returns_every_live_execution` and
/// `history_bloat_min_events_excludes_every_terminal_state`.
#[tokio::test(flavor = "multi_thread")]
async fn history_bloat_lists_the_live_runs_by_size() {
    let dir = tempfile::tempdir().unwrap();
    let client = bloat_app(dir.path());
    let (_, small) = padded(dir.path(), &client, "hb-small", 1).await;
    let (_, medium) = padded(dir.path(), &client, "hb-medium", 4).await;
    let (_, large) = padded(dir.path(), &client, "hb-large", 7).await;
    let (huge, _) = padded(dir.path(), &client, "hb-terminal-huge", 20).await;
    force_state(dir.path(), &huge, "COMPLETED");
    assert!(small < medium && medium < large, "{small} {medium} {large}");

    let (status, body) = get(
        &client,
        &format!("/workflows?history_bloat_min_events={medium}"),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(workflow_ids(&body), ["hb-large", "hb-medium"]);
    assert_eq!(count_of(&body, "hb-large"), Some(large));
    assert_eq!(count_of(&body, "hb-medium"), Some(medium));

    let (status, body) = get(&client, "/workflows?history_bloat_min_events=0").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(workflow_ids(&body), ["hb-large", "hb-medium", "hb-small"]);
    assert_eq!(count_of(&body, "hb-small"), Some(small));

    // The limit keeps the largest histories.
    let (_, body) = get(&client, "/workflows?history_bloat_min_events=0&limit=1").await;
    assert_eq!(workflow_ids(&body), ["hb-large"]);

    // A state filter narrows the live runs, and a terminal state finds none.
    let (_, body) = get(
        &client,
        "/workflows?history_bloat_min_events=0&state=COMPLETED",
    )
    .await;
    assert_eq!(body, json!([]));

    // Every other list omits the count, `min_history_events` included.
    let (_, body) = get(&client, "/workflows?min_history_events=1").await;
    assert!(count_of(&body, "hb-large").is_none(), "{body}");
}

/// Twin of the `400` tests of `history_bloat_integration.rs`: a bad value,
/// a negative value, each pagination key and `no_progress_minutes`.
#[tokio::test(flavor = "multi_thread")]
async fn history_bloat_refuses_what_postgres_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let client = bloat_app(dir.path());
    for (query, text) in [
        (
            "history_bloat_min_events=not_a_number",
            "invalid history_bloat_min_events 'not_a_number'; expected a non-negative integer",
        ),
        (
            "history_bloat_min_events=-5",
            "invalid history_bloat_min_events '-5'; expected a non-negative integer",
        ),
        (
            "min_history_events=x",
            "invalid min_history_events 'x'; expected a non-negative integer",
        ),
        (
            "history_bloat_min_events=1&page_size=10",
            "history_bloat_min_events is not supported together with cursor/page_size/order \
             pagination; results are sorted by current history size, which has no keyset cursor",
        ),
        (
            "history_bloat_min_events=1&order=asc",
            "history_bloat_min_events is not supported together with cursor/page_size/order \
             pagination; results are sorted by current history size, which has no keyset cursor",
        ),
        (
            "history_bloat_min_events=1&cursor=5",
            "history_bloat_min_events is not supported together with cursor/page_size/order \
             pagination; results are sorted by current history size, which has no keyset cursor",
        ),
        (
            "history_bloat_min_events=1&no_progress_minutes=5",
            "no_progress_minutes and history_bloat_min_events are two separate discovery paths \
             (stalled-workflow vs. history-bloat) and cannot be combined in one request",
        ),
    ] {
        let (status, body) = get(&client, &format!("/workflows?{query}")).await;
        assert_eq!(status, 400, "{query}: {body}");
        assert_eq!(detail(&body), text, "{query}");
    }
}

/// Twin of `min_history_events_composes_with_state_including_terminal`,
/// `min_history_events_composes_with_page_size_pagination`,
/// `min_history_events_composes_with_order_pagination` and
/// `min_history_events_exact_boundary_and_off_by_one_are_precise`.
#[tokio::test(flavor = "multi_thread")]
async fn min_history_events_composes_with_state_and_pages() {
    let dir = tempfile::tempdir().unwrap();
    let client = bloat_app(dir.path());
    let (completed, large) = padded(dir.path(), &client, "mhe-completed-large", 9).await;
    force_state(dir.path(), &completed, "COMPLETED");
    let (_, small) = padded(dir.path(), &client, "mhe-running-small", 1).await;
    padded(dir.path(), &client, "mhe-running-large", 9).await;

    let (status, body) = get(
        &client,
        &format!("/workflows?state=COMPLETED&min_history_events={large}"),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert!(body.is_array(), "{body}");
    assert_eq!(workflow_ids(&body), ["mhe-completed-large"]);

    let (_, body) = get(
        &client,
        &format!("/workflows?min_history_events={large}&page_size=10"),
    )
    .await;
    assert_eq!(
        workflow_ids(&body),
        ["mhe-running-large", "mhe-completed-large"]
    );
    let (_, body) = get(
        &client,
        &format!("/workflows?min_history_events={large}&order=asc"),
    )
    .await;
    assert_eq!(
        workflow_ids(&body),
        ["mhe-completed-large", "mhe-running-large"]
    );

    // The bound is inclusive, and one more event is past it.
    let (_, body) = get(&client, &format!("/workflows?min_history_events={small}")).await;
    assert_eq!(workflow_ids(&body).len(), 3, "{body}");
    let (_, body) = get(
        &client,
        &format!("/workflows?min_history_events={}", small + 1),
    )
    .await;
    assert_eq!(workflow_ids(&body).len(), 2, "{body}");
    let (_, body) = get(
        &client,
        &format!("/workflows?min_history_events={}", large + 1),
    )
    .await;
    assert_eq!(body, json!([]));
    // Zero is no bound.
    let (_, body) = get(&client, "/workflows?min_history_events=0").await;
    assert_eq!(workflow_ids(&body).len(), 3, "{body}");
}

/// Twin of `history_bloat_min_events_composes_with_failure_cause` and
/// `history_bloat_min_events_composes_with_min_history_events`.
#[tokio::test(flavor = "multi_thread")]
async fn history_bloat_composes_with_the_cause_and_the_other_bound() {
    let dir = tempfile::tempdir().unwrap();
    let client = bloat_app(dir.path());
    let (matching, count) = padded(dir.path(), &client, "hb-cause-match", 9).await;
    let (other, _) = padded(dir.path(), &client, "hb-cause-other", 9).await;
    let (_, smaller) = padded(dir.path(), &client, "hb-smaller", 4).await;
    for (exec, cause) in [(&matching, "non_determinism"), (&other, "timeout")] {
        raw(dir.path())
            .execute(
                "UPDATE harvest_executions SET search_attrs = ?2 WHERE exec_id = ?1",
                rusqlite::params![exec, json!({ "failure_cause": cause }).to_string()],
            )
            .unwrap();
    }

    let (status, body) = get(
        &client,
        "/workflows?history_bloat_min_events=1&failure_cause=non_determinism",
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(workflow_ids(&body), ["hb-cause-match"]);

    // The stricter bound wins, whichever key sets it.
    for query in [
        format!("history_bloat_min_events=1&min_history_events={count}"),
        format!("history_bloat_min_events={count}&min_history_events=1"),
    ] {
        let (_, body) = get(&client, &format!("/workflows?{query}")).await;
        let mut ids = workflow_ids(&body);
        ids.sort();
        assert_eq!(ids, ["hb-cause-match", "hb-cause-other"], "{query}");
    }
    let (_, body) = get(
        &client,
        &format!("/workflows?history_bloat_min_events={smaller}&min_history_events={smaller}"),
    )
    .await;
    assert_eq!(workflow_ids(&body).len(), 3, "{body}");
}

/// Move each event of `exec` back by `hours`. The guard of the event log
/// refuses an update, so the fixture turns it off for one transaction.
fn age(dir: &Path, exec: &str, hours: i64) {
    let shift = hours * 3_600 * 1_000_000;
    autumn_harvest_sqlite::append_only::with_guard_off(&mut raw(dir), |tx| {
        tx.execute(
            "UPDATE harvest_events SET recorded_at = recorded_at - ?2 WHERE exec_id = ?1",
            rusqlite::params![exec, shift],
        )
    })
    .unwrap();
}

/// Twin of
/// `no_progress_minutes_composed_with_min_history_events_never_leaks_history_event_count`.
/// The bound filters the stalled list, and its rows carry no count.
#[tokio::test(flavor = "multi_thread")]
async fn the_stalled_list_reads_min_history_events_as_a_filter() {
    let dir = tempfile::tempdir().unwrap();
    let client = bloat_app(dir.path());
    let (big, count) = padded(dir.path(), &client, "st-big", 6).await;
    let (small, _) = padded(dir.path(), &client, "st-small", 0).await;
    age(dir.path(), &big, 2);
    age(dir.path(), &small, 2);

    let (status, body) = get(
        &client,
        &format!("/workflows?no_progress_minutes=30&min_history_events={count}"),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(workflow_ids(&body), ["st-big"]);
    assert!(count_of(&body, "st-big").is_none(), "{body}");
    assert_eq!(body[0]["stall_reason"], "no_pending_work", "{body}");
}

/// Twin of `test_failure_cause_filters_the_stalled_list`. The stalled list
/// reads `failure_cause`, as the plain list and the history size list do.
#[tokio::test(flavor = "multi_thread")]
async fn the_stalled_list_reads_failure_cause() {
    let dir = tempfile::tempdir().unwrap();
    let client = bloat_app(dir.path());
    let matching = parked_with(&client, "st-cause-match", json!({})).await;
    let other = parked_with(&client, "st-cause-other", json!({})).await;
    for (exec, cause) in [(&matching, "non_determinism"), (&other, "timeout")] {
        raw(dir.path())
            .execute(
                "UPDATE harvest_executions SET search_attrs = ?2 WHERE exec_id = ?1",
                rusqlite::params![exec, json!({ "failure_cause": cause }).to_string()],
            )
            .unwrap();
        age(dir.path(), exec, 1);
    }

    let (status, body) = get(
        &client,
        "/workflows?no_progress_minutes=5&failure_cause=non_determinism",
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(workflow_ids(&body), ["st-cause-match"]);
    let (_, body) = get(&client, "/workflows?no_progress_minutes=5&failure_cause=+").await;
    assert_eq!(sorted_ids(&body), ["st-cause-match", "st-cause-other"]);
}

/// The row of `id` in the bare array `body`.
fn row_of<'a>(body: &'a Value, id: &str) -> &'a Value {
    body.as_array()
        .unwrap_or_else(|| panic!("a bare array: {body}"))
        .iter()
        .find(|row| row["workflow_id"] == id)
        .unwrap_or_else(|| panic!("no row {id} in {body}"))
}

/// Twin of `list_filter_by_start_source_narrows_results`, which reads
/// `start_source` from each list row. A run with no stored source reads
/// `unknown`, and a row with no reference has no `start_source_ref`, as on
/// Postgres. The stalled list and the history size list flatten the run, so
/// their rows carry both fields too.
#[tokio::test(flavor = "multi_thread")]
async fn each_list_row_carries_the_start_source() {
    let dir = tempfile::tempdir().unwrap();
    let client = bloat_app(dir.path());
    let forked = parked_with(&client, "src-fork", json!({})).await;
    let bare = parked_with(&client, "src-none", json!({})).await;
    raw(dir.path())
        .execute(
            "UPDATE harvest_executions SET start_source = 'fork', start_source_ref = ?2 \
             WHERE exec_id = ?1",
            rusqlite::params![forked, bare],
        )
        .unwrap();
    set_start_source(dir.path(), &bare, None);
    age(dir.path(), &forked, 1);
    age(dir.path(), &bare, 1);

    for path in ["", "no_progress_minutes=5", "history_bloat_min_events=1"] {
        let (status, body) = get(&client, &format!("/workflows?{path}")).await;
        assert_eq!(status, 200, "{path}: {body}");
        let fork = row_of(&body, "src-fork");
        assert_eq!(fork["start_source"], "fork", "{path}: {fork}");
        assert_eq!(fork["start_source_ref"], json!(bare), "{path}: {fork}");
        let none = row_of(&body, "src-none");
        assert_eq!(none["start_source"], "unknown", "{path}: {none}");
        assert!(none.get("start_source_ref").is_none(), "{path}: {none}");
    }
}

/// Twin of `api_start_records_api_source`. A run of the start route reads
/// `api` on each list and on the run describe. The `start_source` filter
/// finds it, as it finds a Postgres run of that route.
#[tokio::test(flavor = "multi_thread")]
async fn a_route_start_reads_the_api_source() {
    let dir = tempfile::tempdir().unwrap();
    let client = bloat_app(dir.path());
    let exec = parked_with(&client, "src-api", json!({})).await;
    age(dir.path(), &exec, 1);

    for path in ["", "no_progress_minutes=5", "history_bloat_min_events=1"] {
        let (status, body) = get(&client, &format!("/workflows?{path}")).await;
        assert_eq!(status, 200, "{path}: {body}");
        let row = row_of(&body, "src-api");
        assert_eq!(row["start_source"], "api", "{path}: {row}");
        assert!(row.get("start_source_ref").is_none(), "{path}: {row}");
    }
    let (status, body) = get(&client, &format!("/workflows/{exec}")).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["execution"]["start_source"], "api", "{body}");
    let (_, body) = get(&client, "/workflows?start_source=api").await;
    assert_eq!(workflow_ids(&body), ["src-api"]);
}

/// Percent-encode `raw` for a query value.
fn enc(raw: &str) -> String {
    raw.bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
                char::from(b).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

/// The workflow ids of a list, sorted.
fn sorted_ids(body: &Value) -> Vec<String> {
    let mut ids = workflow_ids(body);
    ids.sort();
    ids
}

/// A run of `lf_padded` with no side effect and the search attributes
/// `attrs`, that waits for its signal.
async fn parked_with(client: &TestClient, id: &str, attrs: Value) -> String {
    let response = client
        .post("/harvest/workflows/lf_padded/start")
        .json(&json!({ "workflow_id": id, "input": 0, "search_attrs": attrs }))
        .send()
        .await;
    response.assert_status(201);
    let started: Value = response.json();
    let exec = started["execution_id"].as_str().unwrap().to_owned();
    super::wait_for(
        client,
        &format!("/harvest/workflows/{exec}/diagnose"),
        |body| body["blocked_on"]["type"] == "awaiting_signal",
    )
    .await;
    exec
}

/// Twin of the `search_attr` steps of
/// `workflow_list_filters_match_expected_subsets` and
/// `workflow_list_invalid_filters_return_400`. Each value is a string, and
/// repeated keys combine with AND.
#[tokio::test(flavor = "multi_thread")]
async fn search_attr_filters_the_list() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    for (id, tenant, customer) in [
        ("wf-onboarding-acme", "acme", "42"),
        ("wf-onboarding-beta", "beta", "99"),
        ("wf-billing-acme", "acme", "42"),
    ] {
        let attrs = json!({ "search_attrs": { "tenant": tenant, "customer_id": customer } });
        done(&client, "lf_quick", id, attrs).await;
    }

    let (status, body) = get(&client, "/workflows?search_attr=tenant:acme").await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(sorted_ids(&body), ["wf-billing-acme", "wf-onboarding-acme"]);
    let (_, body) = get(
        &client,
        "/workflows?search_attr=tenant:acme&search_attr=customer_id:42",
    )
    .await;
    assert_eq!(sorted_ids(&body), ["wf-billing-acme", "wf-onboarding-acme"]);
    let (_, body) = get(
        &client,
        "/workflows?search_attr=tenant:acme&search_attr=tenant:beta",
    )
    .await;
    assert_eq!(body, json!([]));
    // A legacy value is a string, so it never matches a number.
    let (_, body) = get(&client, "/workflows?search_attr=customer_id:4").await;
    assert_eq!(body, json!([]));

    for (query, text) in [
        (
            "search_attr=tenant",
            "invalid search_attr 'tenant'; expected 'key:value'",
        ),
        ("search_attr=:acme", "search_attr ':acme' is missing a key"),
    ] {
        let (status, body) = get(&client, &format!("/workflows?{query}")).await;
        assert_eq!(status, 400, "{query}: {body}");
        assert_eq!(detail(&body), text, "{query}");
    }
}

/// Twin of `workflow_search_attr_predicate_comparison_and_set` and
/// `workflow_search_attr_predicate_invalid_returns_400`.
#[tokio::test(flavor = "multi_thread")]
async fn search_attr_filter_compares_and_tests_sets() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    for (id, attrs) in [
        (
            "wf-big",
            json!({ "amount": 15000, "phase": "blocked", "retry_count": 5 }),
        ),
        (
            "wf-mid",
            json!({ "amount": 100, "phase": "awaiting_approval", "retry_count": 3 }),
        ),
        (
            "wf-small",
            json!({ "amount": 20, "phase": "running", "retry_count": 0 }),
        ),
        (
            "wf-str-amount",
            json!({ "amount": "99999", "phase": "blocked", "retry_count": 9 }),
        ),
    ] {
        done(&client, "lf_quick", id, json!({ "search_attrs": attrs })).await;
    }

    for (query, expected) in [
        ("amount:gt:10000", vec!["wf-big"]),
        ("amount:gt:20", vec!["wf-big", "wf-mid"]),
        (
            "phase:in:blocked,awaiting_approval",
            vec!["wf-big", "wf-mid", "wf-str-amount"],
        ),
        (
            "phase:exists",
            vec!["wf-big", "wf-mid", "wf-small", "wf-str-amount"],
        ),
        ("amount:lt:100", vec!["wf-small"]),
        ("phase:ne:blocked", vec!["wf-mid", "wf-small"]),
        ("amount:eq:100.0", vec!["wf-mid"]),
        ("amount:eq:99999", vec![]),
        ("amount:gte:1.5e4", vec!["wf-big"]),
    ] {
        let (status, body) = get(&client, &format!("/workflows?search_attr_filter={query}")).await;
        assert_eq!(status, 200, "{query}: {body}");
        assert_eq!(sorted_ids(&body), expected, "{query}");
    }
    let (_, body) = get(
        &client,
        "/workflows?search_attr_filter=retry_count:gte:3&search_attr_filter=phase:eq:blocked",
    )
    .await;
    assert_eq!(sorted_ids(&body), ["wf-big", "wf-str-amount"]);

    for (query, needle) in [
        ("amount:between:1", "between"),
        ("amount:gt:lots", "numeric"),
        ("a.b:eq:1", "nested"),
        ("amount:eq", "requires a value"),
    ] {
        let (status, body) = get(&client, &format!("/workflows?search_attr_filter={query}")).await;
        assert_eq!(status, 400, "{query}: {body}");
        assert!(detail(&body).contains(needle), "{query}: {body}");
    }
}

/// Twin of `workflow_search_attr_predicate_keeps_every_digit_and_long_sets`.
/// JSON1 reads a stored integer exactly, so a bound with more digits than a
/// float holds keeps the Postgres rows. A long `IN` list still prepares.
#[tokio::test(flavor = "multi_thread")]
async fn search_attr_filter_keeps_every_digit_and_long_sets() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    for (id, attrs) in [
        (
            "wf-int",
            json!({ "amount": 100, "n": 9_007_199_254_740_993_i64, "customer": "c7" }),
        ),
        (
            "wf-real",
            json!({ "amount": 0.1, "n": 1.5, "customer": "x" }),
        ),
    ] {
        done(&client, "lf_quick", id, json!({ "search_attrs": attrs })).await;
    }

    let names: Vec<String> = (0..600).map(|i| format!("c{i}")).collect();
    let mut numbers: Vec<String> = (0..500).map(|i| i.to_string()).collect();
    numbers.push("9007199254740993".to_owned());
    for (query, expected) in [
        ("amount:gte:100.000000000000000001".to_owned(), vec![]),
        (
            "amount:lt:100.000000000000000001".to_owned(),
            vec!["wf-int", "wf-real"],
        ),
        ("amount:lte:0.1".to_owned(), vec!["wf-real"]),
        ("amount:eq:0.1".to_owned(), vec!["wf-real"]),
        ("n:eq:9007199254740993.0".to_owned(), vec!["wf-int"]),
        ("n:ne:9007199254740993.0".to_owned(), vec!["wf-real"]),
        (format!("customer:in:{}", names.join(",")), vec!["wf-int"]),
        (format!("n:in:{}", numbers.join(",")), vec!["wf-int"]),
    ] {
        let (status, body) = get(&client, &format!("/workflows?search_attr_filter={query}")).await;
        assert_eq!(status, 200, "{query}: {body}");
        assert_eq!(sorted_ids(&body), expected, "{query}");
    }
    for (filter, expected) in [
        ("attrs.n = 9007199254740993.0", vec!["wf-int"]),
        ("attrs.amount >= 100.000000000000000001", vec![]),
        (
            "attrs.amount < 100.000000000000000001",
            vec!["wf-int", "wf-real"],
        ),
    ] {
        let (status, body) = get(&client, &format!("/workflows?filter={}", enc(filter))).await;
        assert_eq!(status, 200, "{filter}: {body}");
        assert_eq!(sorted_ids(&body), expected, "{filter}");
    }
}

/// Twin of `filter_or_precedence_and_grouping`.
#[tokio::test(flavor = "multi_thread")]
async fn the_filter_key_keeps_the_precedence_of_postgres() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    for (id, attrs) in [
        ("w-a", json!({ "a": 1 })),
        ("w-ac", json!({ "a": 1, "c": 1 })),
        ("w-b", json!({ "b": 1 })),
        ("w-bc", json!({ "b": 1, "c": 1 })),
        ("w-c", json!({ "c": 1 })),
    ] {
        done(&client, "lf_quick", id, json!({ "search_attrs": attrs })).await;
    }
    let other = done(&client, "lf_quick", "w-other", json!({})).await;
    raw(dir.path())
        .execute(
            "UPDATE harvest_executions SET workflow_name = 'other' WHERE exec_id = ?1",
            rusqlite::params![other],
        )
        .unwrap();
    let list = |filter: &str| format!("/workflows?filter={}", enc(filter));

    for (filter, expected) in [
        (
            "attrs.a = 1 OR attrs.b = 1 AND attrs.c = 1",
            vec!["w-a", "w-ac", "w-bc"],
        ),
        (
            "attrs.a = 1 AND attrs.c = 1 OR attrs.b = 1",
            vec!["w-ac", "w-b", "w-bc"],
        ),
        (
            "(attrs.a = 1 OR attrs.b = 1) AND attrs.c = 1",
            vec!["w-ac", "w-bc"],
        ),
        (
            "workflow_name = 'other' OR attrs.b = 1",
            vec!["w-b", "w-bc", "w-other"],
        ),
        ("attrs.c EXISTS AND attrs.a != 2", vec!["w-ac"]),
        (
            "workflow_name IN ('other') OR attrs.a IN (1)",
            vec!["w-a", "w-ac", "w-other"],
        ),
        ("attrs.a = '1'", vec![]),
        ("attrs.a >= 1 AND attrs.c < 2", vec!["w-ac"]),
        (
            "workflow_name = 'lf_quick' AND state != 'FAILED'",
            vec!["w-a", "w-ac", "w-b", "w-bc", "w-c"],
        ),
        ("workflow_name = 'lf_quick' AND state = 'RUNNING'", vec![]),
        (
            "workflow_name = 'lf_quick' AND started_at > '2000-01-01T00:00:00Z'",
            vec!["w-a", "w-ac", "w-b", "w-bc", "w-c"],
        ),
        (
            "workflow_name = 'lf_quick' AND started_at < '2000-01-01T00:00:00Z'",
            vec![],
        ),
        (
            "workflow_id IN ('w-a', 'w-c') AND attrs.a EXISTS",
            vec!["w-a"],
        ),
    ] {
        let (status, body) = get(&client, &list(filter)).await;
        assert_eq!(status, 200, "{filter}: {body}");
        assert_eq!(sorted_ids(&body), expected, "{filter}");
    }

    // Several values combine with AND, and with the other keys.
    let uri = format!(
        "{}&filter={}&workflow_name=lf_quick",
        list("attrs.a = 1 OR attrs.b = 1"),
        enc("attrs.c = 1")
    );
    let (_, body) = get(&client, &uri).await;
    assert_eq!(sorted_ids(&body), ["w-ac", "w-bc"]);

    // A page walk returns each match once.
    let base = format!("{}&page_size=2", list("attrs.c = 1 OR attrs.a = 1"));
    let (_, first) = get(&client, &base).await;
    assert_eq!(
        first["workflows"].as_array().map(Vec::len),
        Some(2),
        "{first}"
    );
    let cursor = first["next_cursor"].as_str().expect("a second page");
    let (_, next) = get(&client, &format!("{base}&cursor={}", enc(cursor))).await;
    let mut both = workflow_ids(&first);
    both.extend(workflow_ids(&next));
    both.sort();
    assert_eq!(both, ["w-a", "w-ac", "w-bc", "w-c"]);
}

/// Twin of `filter_errors_return_400`.
#[tokio::test(flavor = "multi_thread")]
async fn the_filter_key_refuses_what_postgres_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    for (filter, needle) in [
        ("attrs.a = 1 OR state = 'RUNNING'", "index"),
        ("(attrs.a = 1", "')'"),
        ("attrs.a.b = 1", "nested"),
        ("phase = 'x'", "unknown field"),
        ("state = 'MIGRATED'", "state=MIGRATED"),
        ("attrs.a > 1e-2000000000", "out of range"),
    ] {
        let (status, body) = get(&client, &format!("/workflows?filter={}", enc(filter))).await;
        assert_eq!(status, 400, "{filter:?}: {body}");
        assert!(detail(&body).contains(needle), "{filter:?}: {body}");
    }

    let uri = format!(
        "/workflows?filter={}&filter={}",
        enc("attrs.tenant = 'x'"),
        enc("state = 'RUNNING' OR owner = 'alice'")
    );
    let (status, body) = get(&client, &uri).await;
    assert_eq!(status, 200, "{body}");
    let uri = format!(
        "/workflows?filter={}&filter={}",
        enc("state = 'RUNNING'"),
        enc("state = 'RUNNING' OR owner = 'alice'")
    );
    let (status, body) = get(&client, &uri).await;
    assert_eq!(status, 400, "{body}");

    let (status, body) = get(&client, "/workflows?filter=%20").await;
    assert_eq!(status, 200, "{body}");

    let many = (0..33)
        .map(|i| format!("filter={}", enc(&format!("attrs.k{i} EXISTS"))))
        .collect::<Vec<_>>()
        .join("&");
    let (status, body) = get(&client, &format!("/workflows?{many}")).await;
    assert_eq!(status, 400, "{body}");
    assert!(detail(&body).contains("more than 32 predicates"), "{body}");
}

/// Twin of `stalled_workflow_path_applies_search_attr_predicate`,
/// `filter_applies_on_the_stalled_path_and_across_shards` and
/// `filter_applies_on_the_history_bloat_path`.
#[tokio::test(flavor = "multi_thread")]
async fn the_attribute_keys_filter_the_stalled_and_the_bloat_lists() {
    let dir = tempfile::tempdir().unwrap();
    let client = bloat_app(dir.path());
    let blocked = parked_with(
        &client,
        "wf-stalled-blocked",
        json!({ "phase": "blocked", "amount": 50000 }),
    )
    .await;
    let open = parked_with(
        &client,
        "wf-stalled-open",
        json!({ "phase": "open", "amount": 10 }),
    )
    .await;
    age(dir.path(), &blocked, 1);
    age(dir.path(), &open, 1);

    for (query, expected) in [
        (
            "search_attr_filter=phase:eq:blocked",
            vec!["wf-stalled-blocked"],
        ),
        (
            "search_attr_filter=amount:gt:1000",
            vec!["wf-stalled-blocked"],
        ),
        ("search_attr=phase:open", vec!["wf-stalled-open"]),
        (
            "filter=attrs.phase%20%3D%20%27blocked%27%20OR%20attrs.amount%20%3C%2020",
            vec!["wf-stalled-blocked", "wf-stalled-open"],
        ),
        ("", vec!["wf-stalled-blocked", "wf-stalled-open"]),
    ] {
        for path in ["no_progress_minutes=5", "history_bloat_min_events=1"] {
            let (status, body) = get(&client, &format!("/workflows?{path}&{query}")).await;
            assert_eq!(status, 200, "{path}&{query}: {body}");
            assert_eq!(sorted_ids(&body), expected, "{path}&{query}");
        }
    }
}

/// Twin of `filter_that_names_a_canary_workflow_shows_it`.
#[tokio::test(flavor = "multi_thread")]
async fn a_filter_that_names_a_canary_shows_it() {
    let dir = tempfile::tempdir().unwrap();
    let client = app(dir.path());
    let canary = autumn_harvest::canary::CANARY_WORKFLOW_NAME_PREFIX;
    let probe = done(
        &client,
        "lf_quick",
        "c-1",
        json!({ "search_attrs": { "x": 1 } }),
    )
    .await;
    raw(dir.path())
        .execute(
            "UPDATE harvest_executions SET workflow_name = ?2 WHERE exec_id = ?1",
            rusqlite::params![probe, canary],
        )
        .unwrap();
    done(
        &client,
        "lf_quick",
        "f-1",
        json!({ "search_attrs": { "x": 1 } }),
    )
    .await;

    for filter in [
        format!("workflow_name = '{canary}'"),
        format!("workflow_name IN ('{canary}') OR attrs.y = 1"),
    ] {
        let (status, body) = get(&client, &format!("/workflows?filter={}", enc(&filter))).await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(sorted_ids(&body), ["c-1"], "{filter}");
    }
    let (_, body) = get(
        &client,
        &format!("/workflows?filter={}", enc("attrs.x = 1")),
    )
    .await;
    assert_eq!(sorted_ids(&body), ["f-1"]);
    let filter = format!("workflow_name = '{canary}' OR attrs.x = 1");
    let (_, body) = get(&client, &format!("/workflows?filter={}", enc(&filter))).await;
    assert_eq!(sorted_ids(&body), ["c-1", "f-1"]);
}
