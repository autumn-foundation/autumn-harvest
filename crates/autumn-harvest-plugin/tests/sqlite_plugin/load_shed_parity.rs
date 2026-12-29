//! Load shedding on SQLite.
//!
//! The Postgres twins are in `load_shed_localpg.rs`:
//! `backlog_sheds_new_starts_and_clears_after_drain`,
//! `other_start_routes_shed_fresh_creates` and `no_policy_never_sheds`.
//! The sampler reads the backlog of each Harvest file. A shedding queue
//! refuses each fresh create of an API route with the Postgres `429` and
//! `Retry-After`. The trip and the clear each write the Postgres audit row.

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::load_shed::{LoadShedConfig, LoadShedPolicy};
use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

#[workflow]
async fn shed_plain(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// Waits for `go`, so it stays live. `add` admits one update.
#[workflow]
async fn shed_waiting(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.register_update_handler_no_validator("add", |input: Value| async move {
        Ok(json!({ "added": input }))
    });
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// Calls an activity that the app does not register, so its task stays
/// pending on `default`.
#[workflow]
async fn shed_backlog(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity_raw("charge_card", input, "default")
        .await
        .map_err(|e| e.to_string())
}

const ACTOR: &str = "ops@example.com";

/// Boot an app. With `shed`, the `default` queue trips at 60 s, clears
/// below 10 s and asks for a retry after 7 s. The sampler runs each second.
fn app(dir: &Path, shed: bool) -> TestClient {
    let mut plugin = HarvestPlugin::new()
        .workflows(workflows![shed_plain, shed_waiting, shed_backlog])
        .api("/harvest");
    if shed {
        let policy = LoadShedPolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(10),
            Duration::from_secs(7),
        )
        .expect("a valid policy");
        plugin = plugin.load_shed(
            LoadShedConfig::new()
                .with_sample_interval(Duration::from_secs(1))
                .queue("default", policy),
        );
    }
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(plugin)
        .build()
}

/// One answer: the status, the `Retry-After` header and the JSON body.
struct Reply {
    status: u16,
    retry_after: Option<String>,
    body: Value,
}

async fn send(client: &TestClient, method: &str, path: &str, body: Option<Value>) -> Reply {
    send_with(client, method, path, body, None).await
}

async fn send_with(
    client: &TestClient,
    method: &str,
    path: &str,
    body: Option<Value>,
    key: Option<&str>,
) -> Reply {
    let uri = format!("/harvest{path}");
    let request = match method {
        "GET" => client.get(&uri),
        "POST" => client.post(&uri),
        other => panic!("no method {other}"),
    };
    let mut request = request.header("x-harvest-actor", ACTOR);
    if let Some(key) = key {
        request = request.header("idempotency-key", key);
    }
    let request = match body {
        Some(body) => request.json(&body),
        None => request,
    };
    let response = request.send().await;
    Reply {
        status: response.status.as_u16(),
        retry_after: response.header("retry-after").map(str::to_owned),
        body: serde_json::from_slice(&response.body).unwrap_or(Value::Null),
    }
}

/// Assert the Postgres `429` shape of a shed start.
#[track_caller]
fn assert_shed(reply: &Reply, what: &str) {
    assert_eq!(reply.status, 429, "{what}: {}", reply.body);
    assert_eq!(reply.retry_after.as_deref(), Some("7"), "{what}");
    assert_eq!(reply.body["error"], "load shed", "{what}: {}", reply.body);
    assert_eq!(reply.body["queue"], "default", "{what}");
    assert_eq!(reply.body["retry_after_secs"], 7, "{what}");
    let age = reply.body["oldest_pending_age_secs"].as_u64();
    assert!(age.is_some_and(|age| age >= 60), "{what}: {}", reply.body);
}

/// Move each task of the file `secs` seconds into the past.
fn age_backlog(dir: &Path, secs: i64) {
    let conn = rusqlite::Connection::open(dir.join("app.harvest.db")).expect("the file");
    let at = jiff::Timestamp::now().as_millisecond() - secs * 1000;
    let moved = conn
        .execute(
            "UPDATE harvest_tasks SET run_at = ?1, scheduled_at = ?1",
            rusqlite::params![at],
        )
        .expect("the update");
    assert!(moved > 0, "the backlog has a task");
}

/// Delete each task of the file.
fn drain_backlog(dir: &Path) {
    let conn = rusqlite::Connection::open(dir.join("app.harvest.db")).expect("the file");
    conn.execute("DELETE FROM harvest_tasks", [])
        .expect("the delete");
}

/// Start `shed_plain` until the answer meets `done`, or fail after 20 s.
async fn start_until(client: &TestClient, what: &str, done: impl Fn(&Reply) -> bool) -> Reply {
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut n = 0;
    loop {
        n += 1;
        let body = json!({ "workflow_id": format!("probe-{what}-{n}"), "input": n });
        let reply = send(client, "POST", "/workflows/shed_plain/start", Some(body)).await;
        if done(&reply) {
            return reply;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: {} {}",
            reply.status,
            reply.body
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The audit rows of `operation`.
async fn audit_rows(client: &TestClient, operation: &str) -> Vec<Value> {
    let reply = send(
        client,
        "GET",
        &format!("/admin/audit?operation={operation}"),
        None,
    )
    .await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    reply.body.as_array().cloned().unwrap_or_default()
}

/// Wait until `operation` has a row, and return the rows.
async fn wait_audit(client: &TestClient, operation: &str) -> Vec<Value> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let rows = audit_rows(client, operation).await;
        if !rows.is_empty() || Instant::now() >= deadline {
            return rows;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Assert one sampler row of `operation`.
#[track_caller]
fn assert_sampler_row(rows: &[Value], operation: &str) {
    assert_eq!(rows.len(), 1, "{operation}: {rows:?}");
    let row = &rows[0];
    assert_eq!(row["actor"], "system", "{row}");
    assert_eq!(row["target_type"], "queue", "{row}");
    assert_eq!(row["target_id"], "default", "{row}");
    assert_eq!(
        row["route_or_command"], "background.load_shed_sampler",
        "{row}"
    );
    assert_eq!(row["status"], "succeeded", "{row}");
    let summary = row["error_summary"].as_str().unwrap_or_default();
    assert!(summary.starts_with("oldest pending age "), "{row}");
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // one scenario, as in the Postgres twin
async fn a_backlog_sheds_each_fresh_api_create_and_clears_after_a_drain() {
    let dir = tempfile::tempdir().expect("temp dir");
    let client = app(dir.path(), true);

    // A completed run for the rerun, a live run for the attaches, and one
    // pending task for the backlog.
    let source = send(
        &client,
        "POST",
        "/workflows/shed_plain/start",
        Some(json!({})),
    )
    .await;
    assert_eq!(source.status, 201, "{}", source.body);
    let source = source.body["execution_id"]
        .as_str()
        .expect("an id")
        .to_owned();
    super::wait_completed(&client, &source).await;
    let live = json!({ "workflow_id": "live", "input": 1 });
    let live = send(&client, "POST", "/workflows/shed_waiting/start", Some(live)).await;
    assert_eq!(live.status, 201, "{}", live.body);
    let live = live.body["execution_id"]
        .as_str()
        .expect("an id")
        .to_owned();
    let backlog = send(
        &client,
        "POST",
        "/workflows/shed_backlog/start",
        Some(json!({ "input": 1 })),
    )
    .await;
    assert_eq!(backlog.status, 201, "{}", backlog.body);
    let deadline = Instant::now() + Duration::from_secs(10);
    let conn = rusqlite::Connection::open(dir.path().join("app.harvest.db")).expect("the file");
    while conn
        .query_row("SELECT count(*) FROM harvest_tasks", [], |row| {
            row.get::<_, i64>(0)
        })
        .expect("the count")
        == 0
    {
        assert!(Instant::now() < deadline, "the backlog task never landed");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // The backlog is older than the trip age, so a sample trips the queue.
    age_backlog(dir.path(), 120);
    let reply = start_until(&client, "trip", |reply| reply.status == 429).await;
    assert_shed(&reply, "plain start");
    assert_sampler_row(&wait_audit(&client, "load_shed.trip").await, "trip");

    // A keyed start sheds too, and keeps no key.
    let keyed = Some(json!({ "workflow_id": "keyed" }));
    let reply = send_with(
        &client,
        "POST",
        "/workflows/shed_plain/start",
        keyed.clone(),
        Some("k-1"),
    )
    .await;
    assert_shed(&reply, "keyed start");

    // Each fresh create of another API route sheds.
    let sws = json!({ "workflow_id": "sws-new", "signal_name": "go" });
    let reply = send(
        &client,
        "POST",
        "/workflows/shed_waiting/signal-with-start",
        Some(sws),
    )
    .await;
    assert_shed(&reply, "signal-with-start create");
    let uws = json!({ "workflow_id": "uws-new", "update_name": "add" });
    let reply = send(
        &client,
        "POST",
        "/workflows/shed_waiting/update-with-start",
        Some(uws),
    )
    .await;
    assert_shed(&reply, "update-with-start create");
    let rerun = send(
        &client,
        "POST",
        &format!("/workflows/{source}/rerun"),
        Some(json!({})),
    )
    .await;
    assert_shed(&rerun, "rerun");

    // A best-effort batch rejects each item. An atomic batch asks for a
    // retry and starts nothing.
    let items = json!([
        { "workflow_name": "shed_plain", "workflow_id": "b-1" },
        { "workflow_name": "shed_plain", "workflow_id": "b-2" },
    ]);
    let batch = json!({ "atomic": false, "items": items });
    let reply = send(&client, "POST", "/workflows/batch_start", Some(batch)).await;
    assert_eq!(reply.status, 200, "{}", reply.body);
    for item in reply.body["results"].as_array().expect("results") {
        assert_eq!(item["status"], "rejected", "{item}");
        let error = item["error"].as_str().unwrap_or_default();
        assert!(error.starts_with("load shed on queue 'default'"), "{item}");
    }
    let batch = json!({ "atomic": true, "items": items });
    let reply = send(&client, "POST", "/workflows/batch_start", Some(batch)).await;
    assert_eq!(reply.status, 429, "{}", reply.body);
    assert_eq!(reply.retry_after.as_deref(), Some("7"));

    // A call that reaches the live run creates nothing, so it passes.
    let attach = json!({ "workflow_id": "live", "id_reuse_policy": "allow_duplicate" });
    let reply = send(
        &client,
        "POST",
        "/workflows/shed_waiting/start",
        Some(attach),
    )
    .await;
    assert!(
        reply.status < 300,
        "attach: {} {}",
        reply.status,
        reply.body
    );
    assert_eq!(reply.body["execution_id"], live.as_str());
    let uws = json!({ "workflow_id": "live", "update_name": "add", "update_args": 2 });
    let reply = send(
        &client,
        "POST",
        "/workflows/shed_waiting/update-with-start",
        Some(uws),
    )
    .await;
    assert!(
        reply.status < 300,
        "update attach: {} {}",
        reply.status,
        reply.body
    );
    let sws = json!({ "workflow_id": "live", "signal_name": "go" });
    let reply = send(
        &client,
        "POST",
        "/workflows/shed_waiting/signal-with-start",
        Some(sws),
    )
    .await;
    assert!(
        reply.status < 300,
        "signal attach: {} {}",
        reply.status,
        reply.body
    );

    // The shed start writes the Postgres failed row.
    let starts = audit_rows(&client, autumn_harvest::audit::OP_WORKFLOW_START).await;
    assert!(
        starts.iter().any(|row| row["status"] == "failed"
            && row["error_summary"] == "load shed"
            && row["target_id"] == "shed_plain"),
        "{starts:?}"
    );

    // The backlog drains, so a sample clears the queue.
    drain_backlog(dir.path());
    let reply = start_until(&client, "clear", |reply| reply.status == 201).await;
    assert_eq!(reply.retry_after, None);
    assert_sampler_row(&wait_audit(&client, "load_shed.clear").await, "clear");
    let reply = send_with(
        &client,
        "POST",
        "/workflows/shed_plain/start",
        keyed,
        Some("k-1"),
    )
    .await;
    assert_eq!(reply.status, 201, "the shed key starts now: {}", reply.body);
}

/// With no policy, an old backlog sheds nothing and the app writes no
/// sampler row.
#[tokio::test(flavor = "multi_thread")]
async fn no_policy_never_sheds() {
    let dir = tempfile::tempdir().expect("temp dir");
    let client = app(dir.path(), false);
    let backlog = send(
        &client,
        "POST",
        "/workflows/shed_backlog/start",
        Some(json!({ "input": 1 })),
    )
    .await;
    assert_eq!(backlog.status, 201, "{}", backlog.body);
    tokio::time::sleep(Duration::from_millis(500)).await;
    age_backlog(dir.path(), 3600);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let reply = send(
        &client,
        "POST",
        "/workflows/shed_plain/start",
        Some(json!({})),
    )
    .await;
    assert_eq!(reply.status, 201, "{}", reply.body);
    assert_eq!(audit_rows(&client, "load_shed.trip").await.len(), 0);
}
