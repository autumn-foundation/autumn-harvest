//! A `SQLite` drive never reads the Postgres process router.
//!
//! This binary builds the core with its `db` feature, as an app that links
//! both backends does. A Postgres runtime installs a process router at boot.
//! A `SQLite` context gets an explicit router or none, so a non-default
//! child placement keeps the refusal of a context with no router. It never
//! lands a child on a Postgres shard.

use autumn_harvest::prelude::*;
use autumn_harvest::shard::{ChildPlacement, ShardRouter};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::{ExecutionId, SqliteRuntime};
use serde_json::{Value, json};

/// Completes with its input.
#[workflow]
async fn global_router_child(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Spawns `global_router_child` with a `Distributed` placement. It completes
/// with the refusal text, so the test can read it.
#[workflow]
async fn global_router_parent(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    match ctx
        .spawn_child_workflow_raw_placed(
            "global_router_child",
            json!(n),
            &ChildPlacement::Distributed,
        )
        .await
    {
        Ok(output) => Ok(json!({ "child": output })),
        Err(error) => Ok(json!({ "refused": error.to_string() })),
    }
}

/// The started children in the history of `exec`.
fn children(runtime: &SqliteRuntime, exec: ExecutionId) -> Vec<ExecutionId> {
    runtime
        .load_history(exec)
        .unwrap()
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ChildWorkflowStarted { child_id, .. } => Some(*child_id),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn a_postgres_global_router_never_reaches_a_sqlite_child() {
    // A three-shard Postgres router. A `Distributed` child placed by it
    // lands on shard 0, 1 or 2.
    let shards = vec![ShardId::new(0), ShardId::new(1), ShardId::new(2)];
    autumn_harvest::shard::install_global_router(ShardRouter::new(
        shards.clone(),
        shards,
        ShardId::new(0),
    ));

    let dir = tempfile::tempdir().unwrap();
    let mut runtime = SqliteRuntime::open(dir.path().join("global.harvest.db")).unwrap();
    runtime.register_workflow(&global_router_parent_info());
    runtime.register_workflow(&global_router_child_info());
    let parent = runtime
        .start_workflow("global_router_parent", json!(1))
        .unwrap();
    runtime.run_until_idle().await.unwrap();

    assert!(children(&runtime, parent).is_empty(), "no child starts");
    let output = runtime
        .load_history(parent)
        .unwrap()
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::WorkflowCompleted { output } => Some(output.clone()),
            _ => None,
        })
        .expect("the parent completes");
    let refusal = output["refused"].as_str().unwrap_or_default();
    assert!(
        refusal.contains("requires an installed ShardRouter"),
        "{output}"
    );

    // The core replayer reads the process router on a fresh child spawn. So
    // the test clears it before the replay of the refused spawn.
    if let Ok(mut global) = autumn_harvest::shard::GLOBAL_SHARD_ROUTER.write() {
        *global = None;
    }
    let report = WorkflowReplayer::new()
        .register_fn("global_router_parent", global_router_parent_info().handler)
        .replay_from_events(runtime.load_history(parent).unwrap())
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}
