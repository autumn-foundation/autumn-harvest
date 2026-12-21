//! Completion triggers in code on the SQLite plugin.
//!
//! `HarvestPlugin::completion_triggers` puts each trigger on the builder.
//! The SQLite driver syncs them into each Harvest file at open, as the
//! Postgres runner syncs them into each shard. The terminal commit of a
//! source run then starts its target. The build refuses a trigger with an
//! unknown workflow, as `try_build` refuses it on Postgres.
//!
//! The routes of `/admin/completion-triggers` come in a later slice. The
//! tests mirror `completion_triggers_integration.rs`. Each history here
//! replays on the core `WorkflowReplayer`.

use std::path::Path;
use std::time::{Duration, Instant};

use autumn_harvest::completion_trigger::CompletionTrigger;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::{HarvestSqlite, StartOptions};
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// The source type. It returns its input.
#[workflow]
async fn ctp_order(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// The target type. It wraps its input.
#[workflow]
async fn ctp_receipt(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(json!({ "receipt": input }))
}

fn plugin(triggers: Vec<CompletionTrigger>) -> HarvestPlugin {
    HarvestPlugin::new()
        .workflows(workflows![ctp_order, ctp_receipt])
        .completion_triggers(triggers)
        .api("/harvest")
}

fn app(dir: &Path, triggers: Vec<CompletionTrigger>) -> TestClient {
    TestApp::new()
        .config(super::config(dir))
        .plugin(plugin(triggers))
        .build()
}

fn handle(client: &TestClient) -> std::sync::Arc<HarvestSqlite> {
    client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle")
}

/// The run of `(workflow_name, workflow_id)`, once it exists.
async fn wait_run(handle: &HarvestSqlite, workflow_name: &str, workflow_id: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(exec) = handle.resolve_by_id(workflow_name, workflow_id).await {
            return exec.to_string();
        }
        assert!(
            Instant::now() < deadline,
            "no run of {workflow_name}/{workflow_id}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn assert_replays(handle: &HarvestSqlite, exec: &str, info: WorkflowInfo) {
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
        "the history must replay on the core engine:\n{report}"
    );
}

/// Mirrors `test_completion_trigger_via_worker_run` and
/// `test_static_trigger_sync_and_cleanup`. A code trigger is a static row
/// of the file, and the drive loop starts and runs its target.
#[tokio::test(flavor = "multi_thread")]
async fn a_code_trigger_starts_its_target_when_the_source_completes() {
    let dir = tempfile::tempdir().unwrap();
    let trigger = CompletionTrigger::new("ctp_order", "ctp_receipt");
    let client = app(dir.path(), vec![trigger.clone()]);
    let handle = handle(&client);

    let source = handle
        .start("ctp_order", json!({ "order": 7 }), StartOptions::default())
        .await
        .unwrap()
        .exec_id;
    super::wait_completed(&client, &source.to_string()).await;
    let workflow_id = format!("completion-trigger-{}-{source}", trigger.id);
    let target = wait_run(&handle, "ctp_receipt", &workflow_id).await;
    let execution = super::wait_completed(&client, &target).await;
    assert_eq!(execution["output"], json!({ "receipt": { "order": 7 } }));

    let conn = rusqlite::Connection::open(handle.path()).unwrap();
    let is_static: i64 = conn
        .query_row(
            "SELECT is_static FROM harvest_completion_triggers WHERE id = ?1",
            [trigger.id.to_string()],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(is_static, 1, "a code trigger is static");
    let (source_kind, source_ref): (String, String) = conn
        .query_row(
            "SELECT start_source, start_source_ref FROM harvest_executions WHERE exec_id = ?1",
            [&target],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(source_kind, "completion_trigger");
    assert_eq!(source_ref, source.to_string());

    assert_replays(&handle, &source.to_string(), ctp_order_info()).await;
    assert_replays(&handle, &target, ctp_receipt_info()).await;
}

/// A code trigger with an unknown target fails the build, as `try_build`
/// fails it on Postgres.
#[test]
fn a_code_trigger_with_an_unknown_target_fails_the_build() {
    let dir = tempfile::tempdir().unwrap();
    let trigger = CompletionTrigger::new("ctp_order", "ctp_missing");
    let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        TestApp::new()
            .config(super::config(dir.path()))
            .plugin(plugin(vec![trigger]))
    }));
    let payload = built.err().expect("the build refuses the trigger");
    let message = payload
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_default();
    assert!(message.contains("ctp_missing"), "{message}");
}
