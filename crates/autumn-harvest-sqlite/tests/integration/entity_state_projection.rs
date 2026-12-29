//! The keyed-entity state projection of the `SQLite` backend (issue #2259).
//!
//! The Postgres engine keeps the newest snapshot of each entity key in
//! `harvest_entity_state`. This backend keeps the same table. A reader then
//! reads one row, not a walk of the events of a long run.

use std::path::Path;
use std::time::Duration;

use autumn_harvest::entity::{ENTITY_OP_SIGNAL, Entity, EntityMessage};
use autumn_harvest::prelude::*;
use autumn_harvest::{ExecutionId, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{
    ExecutionFilter, ExecutionSummary, PurgePolicy, RunState, SignalWithStart, SqliteReader,
    SqliteRuntime,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

/// The state: each applied op.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
struct Ops {
    ops: Vec<String>,
    #[serde(skip)]
    cut: bool,
}

/// An entity whose op `cut` ends the run at a checkpoint.
#[workflow]
async fn projected(ctx: &WorkflowContext, input: serde_json::Value) -> Result<Ops, String> {
    Entity::<Ops>::from_input(ctx, input)
        .run_with_wakes_and_checkpoints(
            |mut state: Ops, op: String| async move {
                state.cut = op == "cut";
                state.ops.push(op);
                Ok(state)
            },
            |_: &Ops| None,
            |state: &mut Ops| std::mem::take(&mut state.cut),
        )
        .await
        .map_err(|err| err.to_string())
}

const NAME: &str = "projected";
const KEY: &str = "ops-1";

fn runtime(path: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&projected_info());
    rt
}

fn stage(rt: &mut SqliteRuntime, message: EntityMessage<String>) {
    rt.signal_with_start(SignalWithStart {
        workflow_name: NAME,
        workflow_id: KEY,
        input: json!({}),
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        signal_name: ENTITY_OP_SIGNAL,
        signal_payload: serde_json::to_value(message).unwrap(),
        idempotency_key: None,
        tenant: None,
        queue: None,
        load_shed: false,
    })
    .unwrap();
}

/// Every run of the key, oldest first.
fn runs(rt: &SqliteRuntime) -> Vec<ExecutionId> {
    let filter = ExecutionFilter::new().workflow_id(KEY);
    let mut runs: Vec<_> = rt
        .list_executions(&filter)
        .unwrap()
        .executions
        .iter()
        .filter_map(ExecutionSummary::execution_id)
        .collect();
    runs.reverse();
    runs
}

/// Drive the live run of the key, and each run after it, until it blocks.
async fn drive(rt: &mut SqliteRuntime) -> RunState {
    let mut exec = *runs(rt).last().unwrap();
    loop {
        match rt.run_until_blocked(exec).await.unwrap() {
            RunState::ContinuedAsNew(next) => exec = next,
            other => return other,
        }
    }
}

async fn send(rt: &mut SqliteRuntime, ops: &[&str]) {
    for op in ops {
        stage(rt, EntityMessage::op((*op).to_owned()));
    }
    drive(rt).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_projection_holds_the_newest_snapshot_of_the_running_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lg.db");
    let mut rt = runtime(&path);
    assert_eq!(rt.entity_state(NAME, KEY).unwrap(), None, "no run yet");

    send(&mut rt, &["a", "b"]).await;
    let row = rt.entity_state(NAME, KEY).unwrap().unwrap();
    assert_eq!(row.snapshot["state"]["ops"], json!(["a", "b"]));
    assert_eq!(row.run_state, "RUNNING");
    assert!(!row.deleted);
    let first = runs(&rt)[0].to_string();
    assert_eq!(row.exec_id, first);

    // A reader beside the live runtime reads the same row.
    let reader = SqliteReader::open(&path).unwrap();
    assert_eq!(reader.entity_state(NAME, KEY).unwrap(), Some(row));
    assert_eq!(reader.entity_state(NAME, "other").unwrap(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_projection_follows_the_key_to_its_next_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("lg.db"));
    send(&mut rt, &["a", "cut", "b"]).await;
    let runs = runs(&rt);
    assert_eq!(runs.len(), 2, "the op `cut` ends the first run");
    let row = rt.entity_state(NAME, KEY).unwrap().unwrap();
    assert_eq!(row.exec_id, runs[1].to_string());
    assert_eq!(row.run_state, "RUNNING");
    assert_eq!(row.snapshot["state"]["ops"], json!(["a", "cut", "b"]));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delete_marks_the_row_and_retention_removes_it_with_its_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut rt = runtime(&dir.path().join("lg.db"));
    send(&mut rt, &["a"]).await;
    stage(&mut rt, EntityMessage::delete());
    let ended = drive(&mut rt).await;
    assert!(matches!(ended, RunState::Completed(_)), "{ended:?}");
    let row = rt.entity_state(NAME, KEY).unwrap().unwrap();
    assert!(row.deleted);
    assert_eq!(row.run_state, "COMPLETED");

    let later = jiff::Timestamp::now() + jiff::SignedDuration::from_hours(2);
    let policy = PurgePolicy::new().max_age(Duration::from_secs(3_600));
    let report = rt.purge_with_as_of(later, &policy).unwrap();
    assert_eq!(report.removed, 1);
    assert_eq!(rt.entity_state(NAME, KEY).unwrap(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reader_of_a_file_without_the_projection_finds_no_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("old.db");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("CREATE TABLE harvest_executions (exec_id TEXT PRIMARY KEY);")
        .unwrap();
    drop(conn);
    let reader = SqliteReader::open(&path).unwrap();
    assert_eq!(reader.entity_state(NAME, KEY).unwrap(), None);
}

/// Every other event skips the trigger, so the table holds one row per key.
#[tokio::test(flavor = "multi_thread")]
async fn only_snapshot_events_reach_the_projection() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lg.db");
    let mut rt = runtime(&path);
    send(&mut rt, &["a", "b", "c"]).await;
    drop(rt);
    let conn = rusqlite::Connection::open(&path).unwrap();
    let rows: i64 = conn
        .query_row("SELECT count(*) FROM harvest_entity_state", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(rows, 1);
}

/// A snapshot event of kind `EntityState`, as the entity loop records it.
fn snapshot_event(n: u32) -> String {
    json!({
        "type": "SideEffectRecorded",
        "data": {"kind": "EntityState", "name": "harvest.entity.state", "value": {"n": n}}
    })
    .to_string()
}

/// The row commits with its event or not at all, and an older event of a
/// run never replaces a newer one.
#[tokio::test(flavor = "multi_thread")]
async fn the_row_commits_with_its_event_and_only_moves_forward() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lg.db");
    drop(runtime(&path));
    let mut conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute(
        "INSERT INTO harvest_executions (exec_id, workflow_name, workflow_id, input_json, state) \
         VALUES ('r1', ?1, ?2, '{}', 'RUNNING')",
        rusqlite::params![NAME, KEY],
    )
    .unwrap();
    let insert = "INSERT INTO harvest_events (exec_id, seq, event_json) VALUES ('r1', ?1, ?2)";

    // A crash before the commit leaves neither the event nor the row.
    let tx = conn.transaction().unwrap();
    tx.execute(insert, rusqlite::params![1, snapshot_event(1)])
        .unwrap();
    drop(tx);
    let reader = SqliteReader::open(&path).unwrap();
    assert_eq!(reader.entity_state(NAME, KEY).unwrap(), None);

    conn.execute(insert, rusqlite::params![5, snapshot_event(5)])
        .unwrap();
    conn.execute(insert, rusqlite::params![3, snapshot_event(3)])
        .unwrap();
    let row = reader.entity_state(NAME, KEY).unwrap().unwrap();
    assert_eq!(row.seq, 5);
    assert_eq!(row.snapshot, json!({"n": 5}));

    // A reopen keeps the row.
    drop(conn);
    let rt = runtime(&path);
    assert_eq!(rt.entity_state(NAME, KEY).unwrap().unwrap().seq, 5);
}
