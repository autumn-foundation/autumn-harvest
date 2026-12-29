//! What a child start and a cancel read from the runtime, at each site.
//!
//! Five commit paths build a composition registry from the runtime. They are
//! the suspending, the completing, the failing, the continuing and the
//! cancelled cycle. Each test here runs all five, so one path cannot drop a
//! field that the others pass.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::completion_trigger::{CompletionTrigger, TerminalState};
use autumn_harvest::prelude::*;
use autumn_harvest::shard::{ChildPlacement, ShardRouter};
use autumn_harvest::types::{ParentClosePolicy, ShardId};
use autumn_harvest_sqlite::{FleetOccupancy, RunCeilings, SlotFileOccupancy, SqliteRuntime};
use serde_json::{Value, json};

use crate::admission::{Rejected, T0, rejected, runtime as memory_runtime};

const OWN: ShardId = ShardId::new(0);
const OTHER: ShardId = ShardId::new(8192);

/// How the cycle that carries the commands ends.
const ENDS: [&str; 5] = ["suspend", "complete", "fail", "continue", "cancel"];

/// Ends the cycle as `input["end"]` names. A successor waits.
async fn end_cycle(ctx: &WorkflowContext, input: &Value) -> Result<Value, String> {
    match input["end"].as_str().unwrap_or_default() {
        "fail" => Err("the parent gives up".to_string()),
        "continue" => ctx
            .continue_as_new(json!({ "end": "successor" }))
            .await
            .map(|()| json!(null))
            .map_err(|e| e.to_string()),
        "suspend" => ctx.wait_for_signal("go").await.map_err(|e| e.to_string()),
        _ => Ok(json!("done")),
    }
}

/// Spawns one detached `kept_child`, then ends the cycle. The `cancel` run
/// parks first, and spawns in the cycle that sees the cancel request.
#[workflow]
async fn spawns_then_ends(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let waits = input["end"] == json!("cancel") && ctx.cancellation_reason().is_none();
    if waits || input["end"] == json!("successor") {
        return ctx.wait_for_signal("go").await.map_err(|e| e.to_string());
    }
    let placement = input["slot"]
        .as_i64()
        .map_or(ChildPlacement::ParentShard, |slot| {
            ChildPlacement::Shard(ShardId::new(i32::try_from(slot).unwrap()))
        });
    ctx.spawn_child_workflow_detached_raw_placed(
        "kept_child",
        json!({ "tenant": "acme" }),
        ParentClosePolicy::Abandon,
        &placement,
    )
    .map_err(|e| e.to_string())?;
    end_cycle(ctx, &input).await
}

/// Waits for `go`. Its type declares ten attempts and one active run for
/// each tenant.
#[workflow(
    quota(key = "input.tenant", max_active_executions = 1),
    retry = RetryPolicy::fixed(10, Duration::from_secs(1))
)]
async fn kept_child(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Loses a race against a child deadline, then ends the cycle that cancels
/// the child.
#[workflow]
async fn drops_a_child_then_ends(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    if input["end"] == json!("successor") {
        return ctx.wait_for_signal("go").await.map_err(|e| e.to_string());
    }
    let won = ctx
        .spawn_child_workflow_timeout("raced_child", json!(0), Duration::from_secs(60))
        .await
        .map_err(|e| e.to_string())?;
    assert!(won.is_none(), "the deadline wins");
    end_cycle(ctx, &input).await
}

/// Asks the parked run `victim` to cancel, in a suspending cycle.
#[workflow]
async fn cancels_a_run(ctx: &WorkflowContext, victim: ExecutionId) -> Result<(), String> {
    ctx.request_cancel_external_workflow(victim)
        .await
        .map_err(|e| e.to_string())
}

#[workflow]
async fn raced_child(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// The target of the completion trigger on a cancelled `raced_child`.
#[workflow]
async fn trigger_target(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

fn fixtures() -> [WorkflowInfo; 6] {
    [
        spawns_then_ends_info(),
        kept_child_info(),
        drops_a_child_then_ends_info(),
        cancels_a_run_info(),
        raced_child_info(),
        trigger_target_info(),
    ]
}

/// The one value of `sql` in the file at `path`.
fn read<T: rusqlite::types::FromSql>(path: &Path, sql: &str) -> T {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(sql, [], |row| row.get(0)).unwrap()
}

/// Run `spawns_then_ends` until the cycle with the spawn has ended as `end`.
async fn spawn_in(rt: &mut SqliteRuntime, end: &str, slot: Option<ShardId>) -> ExecutionId {
    let input = json!({ "end": end, "slot": slot.map(ShardId::as_i32) });
    let parent = rt.start_workflow("spawns_then_ends", input).unwrap();
    if end == "cancel" {
        rt.run_until_blocked(parent).await.unwrap();
        rt.cancel(parent, "ops").unwrap();
    }
    // A refused child fails the cycle, so a caller reads the store instead.
    let _ = rt.run_until_blocked(parent).await;
    parent
}

/// The state that the parent of an `end` cycle has afterwards.
fn assert_ended(path: &Path, parent: ExecutionId, end: &str) {
    let state: String = read(
        path,
        &format!("SELECT state FROM harvest_executions WHERE exec_id = '{parent}'"),
    );
    let expected = match end {
        "suspend" => "RUNNING",
        "complete" => "COMPLETED",
        "fail" => "FAILED",
        "continue" => "CONTINUED_AS_NEW",
        _ => "CANCELLED",
    };
    assert_eq!(state, expected, "the parent of the `{end}` cycle");
}

/// A runtime on the file of slot `OWN`. With `fleet`, it sits in slot mode
/// beside the file of slot `OTHER`.
fn slot_runtime(dir: &Path, fleet: bool) -> (SqliteRuntime, std::path::PathBuf) {
    let path = dir.join("own.db");
    let mut rt = SqliteRuntime::open(&path).unwrap();
    for info in fixtures() {
        rt.register_workflow(&info);
    }
    rt.claim_shard(OWN, "slot-00000").unwrap();
    let slots = vec![OWN, OTHER];
    let router = ShardRouter::new(slots.clone(), slots, OWN);
    rt.set_shard_router(Some(router.clone()));
    if fleet {
        let files = vec![(OWN, path.clone()), (OTHER, dir.join("other.db"))];
        let probe = SlotFileOccupancy::new(router, files, |_| true);
        rt.set_fleet_occupancy(Some(Arc::new(probe) as Arc<dyn FleetOccupancy>));
    }
    (rt, path)
}

const CHILD_ROWS: &str =
    "SELECT COUNT(*) FROM harvest_executions WHERE workflow_name = 'kept_child'";
const RELAY_ROWS: &str = "SELECT COUNT(*) FROM harvest_cross_shard_children";

/// The child runs in the slot of its parent. Its row holds the retry policy
/// of its type under the fleet ceiling. So each path passes the handlers, the
/// policies, the ceilings and the slot of the file.
#[tokio::test]
async fn each_cycle_end_starts_a_child_with_the_policy_and_the_ceilings() {
    for end in ENDS {
        let dir = tempfile::tempdir().unwrap();
        let (mut rt, path) = slot_runtime(dir.path(), false);
        rt.set_run_ceilings(RunCeilings {
            max_workflow_attempts: Some(3),
            ..RunCeilings::default()
        });

        let parent = spawn_in(&mut rt, end, None).await;

        assert_ended(&path, parent, end);
        assert_eq!(read::<i64>(&path, CHILD_ROWS), 1, "`{end}`: one child");
        let policy: String = read(
            &path,
            "SELECT retry_policy_json FROM harvest_executions WHERE workflow_name = 'kept_child'",
        );
        let policy: Value = serde_json::from_str(&policy).unwrap();
        assert_eq!(policy["max_attempts"], json!(3), "`{end}`: {policy}");
    }
}

/// In slot mode, a child of another slot becomes one relay row.
#[tokio::test]
async fn each_cycle_end_relays_a_child_of_another_slot_in_a_fleet() {
    for end in ENDS {
        let dir = tempfile::tempdir().unwrap();
        let (mut rt, path) = slot_runtime(dir.path(), true);

        let parent = spawn_in(&mut rt, end, Some(OTHER)).await;

        assert_ended(&path, parent, end);
        assert_eq!(read::<i64>(&path, RELAY_ROWS), 1, "`{end}`: one relay row");
        assert_eq!(read::<i64>(&path, CHILD_ROWS), 0, "`{end}`: no child run");
    }
}

/// A slot file with no fleet has no relay, so it refuses the same child.
#[tokio::test]
async fn each_cycle_end_refuses_a_child_of_another_slot_with_no_fleet() {
    for end in ENDS {
        let dir = tempfile::tempdir().unwrap();
        let (mut rt, path) = slot_runtime(dir.path(), false);

        spawn_in(&mut rt, end, Some(OTHER)).await;

        assert_eq!(read::<i64>(&path, RELAY_ROWS), 0, "`{end}`: no relay row");
        assert_eq!(read::<i64>(&path, CHILD_ROWS), 0, "`{end}`: no child run");
    }
}

/// A child over the quota of its key counts on the recorder of the runtime.
#[tokio::test]
async fn each_cycle_end_counts_a_quota_refusal_of_a_child() {
    for end in ENDS {
        let (mut rt, _clock) = memory_runtime(&fixtures());
        let metrics = Rejected::install(&mut rt);
        rt.start_workflow("kept_child", json!({ "tenant": "acme" }))
            .unwrap();
        assert_eq!(metrics.take(), Vec::new());

        spawn_in(&mut rt, end, None).await;

        assert_eq!(
            metrics.take(),
            rejected("kept_child", "active_executions"),
            "`{end}`"
        );
    }
}

/// Put a trigger that starts `trigger_target` for each cancelled
/// `raced_child`.
fn trigger_on_cancelled(rt: &mut SqliteRuntime) {
    let mut trigger = CompletionTrigger::new("raced_child", "trigger_target");
    trigger.terminal_states = vec![TerminalState::Cancelled];
    rt.put_completion_trigger(&trigger).unwrap();
}

/// The count of `trigger_target` runs that `rt` holds.
fn fired(rt: &SqliteRuntime) -> usize {
    rt.list_executions(&autumn_harvest_sqlite::ExecutionFilter {
        workflow_name: Some("trigger_target".to_string()),
        ..Default::default()
    })
    .unwrap()
    .executions
    .len()
}

/// A cycle that cancels a race loser fires the completion triggers of the
/// loser.
#[tokio::test]
async fn each_cycle_end_fires_the_trigger_of_a_cancelled_race_loser() {
    for end in ENDS {
        let (mut rt, clock) = memory_runtime(&fixtures());
        trigger_on_cancelled(&mut rt);
        let parent = rt
            .start_workflow("drops_a_child_then_ends", json!({ "end": end }))
            .unwrap();
        rt.run_until_blocked(parent).await.unwrap();
        assert_eq!(fired(&rt), 0, "`{end}`: the child still runs");

        clock.set(61_000);
        if end == "cancel" {
            rt.cancel(parent, "ops").unwrap();
        }
        rt.run_until_blocked(parent).await.unwrap();

        assert_eq!(fired(&rt), 1, "`{end}`: one fire at {T0}");
    }
}

/// An outbound cancel fires the completion triggers of the run that it ends.
#[tokio::test]
async fn an_outbound_cancel_fires_the_trigger_of_its_target() {
    let (mut rt, _clock) = memory_runtime(&fixtures());
    trigger_on_cancelled(&mut rt);
    let victim = rt.start_workflow("raced_child", json!(0)).unwrap();
    rt.run_until_blocked(victim).await.unwrap();

    let caller = rt.start_workflow("cancels_a_run", json!(victim)).unwrap();
    rt.run_until_blocked(caller).await.unwrap();

    assert_eq!(fired(&rt), 1);
}
