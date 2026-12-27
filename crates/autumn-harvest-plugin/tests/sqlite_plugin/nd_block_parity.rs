//! The replay-divergence block in the list and the describe on SQLite.
//!
//! Each test is the twin of a Postgres test. The list test mirrors
//! `workflow_list_filter_nd_blocked` in `workflow_filter_integration.rs`.
//! The describe test reads the three block fields that the Postgres row
//! serializes. The runbook `docs/runbooks/nondeterminism-block.md` tells an
//! operator to read both.
//!
//! A real divergence needs two builds of one workflow. An update of a row
//! makes the block, as the Postgres test does. The driver stops first, so
//! no clean cycle clears the stamp.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;

use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::HarvestSqlite;
use autumn_web::AppState;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// Waits for `go`.
#[workflow]
async fn nd_waiter(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

fn boot(dir: &Path) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![nd_waiter])
                .api("/harvest"),
        )
        .build()
}

/// Stop the driver as the shutdown hook would. The app keeps serving reads.
async fn stop_driver(client: &TestClient) {
    let state: &AppState = client.state();
    state
        .extension::<HarvestSqlite>()
        .expect("the SQLite handle")
        .shutdown()
        .await
        .expect("the driver stops");
}

/// Start `nd_waiter` with the business id `workflow_id`.
async fn start(client: &TestClient, workflow_id: &str) -> String {
    let response = client
        .post("/harvest/workflows/nd_waiter/start")
        .json(&json!({ "input": 1, "workflow_id": workflow_id }))
        .send()
        .await;
    response.assert_status(201);
    let body: Value = response.json();
    body["execution_id"].as_str().unwrap().to_owned()
}

/// Stamp the block columns of `exec`, as a divergent cycle does, and set its
/// state.
fn stamp(dir: &Path, exec: &str, state: &str, reason: &str, count: i64) {
    let conn = rusqlite::Connection::open(dir.join("app.harvest.db")).unwrap();
    let changed = conn
        .execute(
            "UPDATE harvest_executions SET state = ?2, nd_blocked_at = ?3, \
             nd_block_reason = ?4, nd_block_count = ?5 WHERE exec_id = ?1",
            rusqlite::params![
                exec,
                state,
                jiff::Timestamp::now().as_microsecond(),
                reason,
                count
            ],
        )
        .unwrap();
    assert_eq!(changed, 1);
}

/// The business ids of a bare list body.
fn workflow_ids(body: &Value) -> Vec<String> {
    body.as_array()
        .expect("an array body")
        .iter()
        .map(|row| row["workflow_id"].as_str().unwrap().to_owned())
        .collect()
}

/// Twin of `workflow_list_filter_nd_blocked`. `?nd_blocked=true` lists only
/// the `RUNNING` runs that a divergence blocks. A healthy run and an ended
/// run with a stale marker stay out. The block columns are on the row.
#[tokio::test(flavor = "multi_thread")]
async fn workflow_list_filter_nd_blocked() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path());
    let blocked = start(&client, "wf-nd-blocked").await;
    start(&client, "wf-nd-healthy").await;
    let stale = start(&client, "wf-nd-stale").await;
    stop_driver(&client).await;
    stamp(
        dir.path(),
        &blocked,
        "RUNNING",
        "non-deterministic replay: activity mismatch",
        2,
    );
    stamp(
        dir.path(),
        &stale,
        "CANCELLED",
        "non-deterministic replay: timer mismatch",
        1,
    );

    let response = client
        .get("/harvest/workflows?nd_blocked=true")
        .send()
        .await;
    response.assert_ok();
    let body: Value = response.json();
    assert_eq!(
        workflow_ids(&body),
        vec!["wf-nd-blocked".to_owned()],
        "only the RUNNING blocked row matches: {body}"
    );
    let row = &body[0];
    row["nd_blocked_at"]
        .as_str()
        .expect("the block time")
        .parse::<jiff::Timestamp>()
        .unwrap();
    assert_eq!(
        row["nd_block_reason"],
        "non-deterministic replay: activity mismatch"
    );
    assert_eq!(row["nd_block_count"], 2);

    // `false` filters nothing, as on Postgres.
    let response = client
        .get("/harvest/workflows?nd_blocked=false")
        .send()
        .await;
    response.assert_ok();
    assert_eq!(workflow_ids(&response.json()).len(), 3);
    let response = client.get("/harvest/workflows?limit=10").send().await;
    response.assert_ok();
    assert_eq!(workflow_ids(&response.json()).len(), 3);
}

/// The describe carries `nd_blocked_at`, `nd_block_reason` and
/// `nd_block_count` on the execution object, as the Postgres row does. A run
/// with no block reads `null`, `null` and `0`.
#[tokio::test(flavor = "multi_thread")]
async fn describe_carries_the_nd_block_fields() {
    let dir = tempfile::tempdir().unwrap();
    let client = boot(dir.path());
    let blocked = start(&client, "wf-nd-described").await;
    let healthy = start(&client, "wf-nd-clean").await;
    stop_driver(&client).await;
    stamp(
        dir.path(),
        &blocked,
        "RUNNING",
        "non-deterministic replay: timer mismatch",
        3,
    );

    let describe = |exec: String| {
        let client = &client;
        async move {
            let response = client
                .get(&format!("/harvest/workflows/{exec}"))
                .send()
                .await;
            response.assert_ok();
            response.json::<Value>()["execution"].clone()
        }
    };
    let execution = describe(blocked).await;
    execution["nd_blocked_at"]
        .as_str()
        .expect("the block time")
        .parse::<jiff::Timestamp>()
        .unwrap();
    assert_eq!(
        execution["nd_block_reason"],
        "non-deterministic replay: timer mismatch"
    );
    assert_eq!(execution["nd_block_count"], 3);

    let execution = describe(healthy).await;
    assert_eq!(execution["nd_blocked_at"], Value::Null, "{execution}");
    assert_eq!(execution["nd_block_reason"], Value::Null);
    assert_eq!(execution["nd_block_count"], 0);
}
