//! Ephemeral progress on the `SQLite` backend.
//!
//! `ctx.publish_progress` chunks of a workflow go to the progress sink of the
//! runtime after their cycle commits. Activity chunks go to the sink while the
//! attempt runs. Nothing reaches the history or `harvest_stream_chunks`.
//!
//! Each test that names a Postgres test mirrors it from
//! `publish_progress_tests.rs` or `activity_progress_db_tests.rs`. Postgres
//! listens on the progress channel. These tests read a capture sink.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]
// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use autumn_harvest::activity_progress::{
    ACTIVITY_PROGRESS_KEY, ActivityProgress, ActivityProgressSink, WorkflowProgressSink,
};
use autumn_harvest::prelude::*;
use autumn_harvest::progress::PROGRESS_MAX_CHUNKS_PER_CYCLE;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{ProgressSink, RunState, SqliteRuntime};
use rusqlite::{Connection, params};
use serde_json::{Value, json};

/// The marker text of the live activity chunks.
const LIVE_MARKER: &str = "sqlite-live-activity-chunk";

/// What a sink got, in order.
#[derive(Default)]
struct Capture {
    workflow: Mutex<Vec<(ExecutionId, u64, Value)>>,
    activity: Mutex<Vec<ActivityProgress>>,
    durable: Mutex<Vec<ExecutionId>>,
}

impl Capture {
    fn workflow(&self, exec: ExecutionId) -> Vec<(u64, Value)> {
        self.workflow
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .filter(|(id, _, _)| *id == exec)
            .map(|(_, seq, chunk)| (*seq, chunk.clone()))
            .collect()
    }

    fn activity(&self) -> Vec<ActivityProgress> {
        self.activity
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn durable(&self) -> Vec<ExecutionId> {
        self.durable
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl WorkflowProgressSink for Capture {
    fn publish_workflow(&self, execution_id: ExecutionId, seq: u64, chunk: Value) {
        self.workflow
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((execution_id, seq, chunk));
    }
}

impl ActivityProgressSink for Capture {
    fn publish(&self, progress: ActivityProgress) {
        self.activity
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(progress);
    }
}

impl ProgressSink for Capture {
    fn wake_durable(&self, execution_id: ExecutionId) {
        self.durable
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(execution_id);
    }
}

// ── Workflows and activities ─────────────────────────────────────────────────

#[activity]
async fn step_one(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    Ok(json!("result_one"))
}

#[activity]
async fn step_two(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    Ok(json!("result_two"))
}

/// The `publish_progress_tests.rs` shape: a chunk before, between and after
/// two activities.
#[workflow]
async fn publish_progress_workflow(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.publish_progress(json!({"phase": "starting", "pct": 0}))
        .map_err(|e| e.to_string())?;
    let r1: Value = ctx
        .execute_activity(&step_one_info(), Value::Null)
        .await
        .map_err(|e| e.to_string())?;
    ctx.publish_progress(json!({"phase": "mid", "pct": 50}))
        .map_err(|e| e.to_string())?;
    let r2: Value = ctx
        .execute_activity(&step_two_info(), Value::Null)
        .await
        .map_err(|e| e.to_string())?;
    ctx.publish_progress(json!({"phase": "done", "pct": 100}))
        .map_err(|e| e.to_string())?;
    Ok(json!({"first": r1, "second": r2}))
}

/// The same shape with no progress call.
#[workflow]
async fn no_progress_workflow(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let r1: Value = ctx
        .execute_activity(&step_one_info(), Value::Null)
        .await
        .map_err(|e| e.to_string())?;
    let r2: Value = ctx
        .execute_activity(&step_two_info(), Value::Null)
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!({"first": r1, "second": r2}))
}

/// Two chunks, a signal wait, then one more chunk. A signal splits the
/// cycles, where the Postgres stream test uses a timer.
#[workflow]
async fn progress_across_cycles(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.publish_progress(json!("a"))
        .map_err(|e| e.to_string())?;
    ctx.publish_progress(json!("b"))
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    ctx.publish_progress(json!("c"))
        .map_err(|e| e.to_string())?;
    Ok(json!("done"))
}

/// Publishes three chunks over the cycle cap, then completes.
#[workflow]
async fn over_the_cycle_cap(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    for n in 0..PROGRESS_MAX_CHUNKS_PER_CYCLE + 3 {
        ctx.publish_progress(json!(n)).map_err(|e| e.to_string())?;
    }
    Ok(json!("done"))
}

/// Publishes a live and a durable chunk before each step, forever. A low
/// event cap rolls back the cycle that breaches it.
#[workflow]
async fn progress_until_the_cap(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    let mut n = 0_u64;
    loop {
        ctx.publish_progress(json!(n)).map_err(|e| e.to_string())?;
        ctx.publish_durable_progress(json!(n))
            .map_err(|e| e.to_string())?;
        let _: Value = ctx
            .execute_activity(&step_one_info(), Value::Null)
            .await
            .map_err(|e| e.to_string())?;
        n += 1;
    }
}

/// Publishes a chunk and fails in the same cycle.
#[workflow]
async fn fails_after_a_chunk(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.publish_progress(json!({"last": "words"}))
        .map_err(|e| e.to_string())?;
    Err("boom".to_string())
}

/// Two durable chunks, a signal wait, then two more.
#[workflow]
async fn durable_across_cycles(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.publish_durable_progress(json!(0))
        .map_err(|e| e.to_string())?;
    ctx.publish_durable_progress(json!(1))
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    ctx.publish_durable_progress(json!(2))
        .map_err(|e| e.to_string())?;
    Ok(json!("done"))
}

static RELEASE: AtomicBool = AtomicBool::new(false);

/// Sends two chunks, then waits until the test has read them.
#[activity]
async fn live_step(ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    ctx.publish_progress(json!({"text": LIVE_MARKER, "n": 0}))
        .map_err(|e| e.to_string())?;
    ctx.publish_progress(json!({"text": LIVE_MARKER, "n": 1}))
        .map_err(|e| e.to_string())?;
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !RELEASE.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(json!("done"))
}

#[workflow]
async fn wf_live(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.execute_activity(&live_step_info(), json!({}))
        .await
        .map_err(|e| e.to_string())
}

/// Sends a chunk, and fails its first attempt.
#[activity(retry = RetryPolicy::exponential(2, Duration::from_millis(100)).with_jitter(autumn_harvest::policy::JitterPolicy::None))]
async fn flaky_live_step(ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    let attempt = ctx.info().attempt;
    ctx.publish_progress(json!({"attempt_seen": attempt}))
        .map_err(|e| e.to_string())?;
    if attempt == 1 {
        return Err("a transient fault".to_owned());
    }
    Ok(json!("done"))
}

#[workflow]
async fn wf_flaky(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    ctx.execute_activity(&flaky_live_step_info(), json!({}))
        .await
        .map_err(|e| e.to_string())
}

// ── Helpers ──────────────────────────────────────────────────────────────────

fn runtime(path: &Path, sink: &Arc<Capture>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&publish_progress_workflow_info());
    rt.register_workflow(&no_progress_workflow_info());
    rt.register_workflow(&progress_across_cycles_info());
    rt.register_workflow(&over_the_cycle_cap_info());
    rt.register_workflow(&progress_until_the_cap_info());
    rt.register_workflow(&fails_after_a_chunk_info());
    rt.register_workflow(&durable_across_cycles_info());
    rt.register_workflow(&wf_live_info());
    rt.register_workflow(&wf_flaky_info());
    rt.register_activity(&step_one_info());
    rt.register_activity(&step_two_info());
    rt.register_activity(&live_step_info());
    rt.register_activity(&flaky_live_step_info());
    rt.set_progress_sink(Some(Arc::clone(sink) as Arc<dyn ProgressSink>));
    rt
}

async fn assert_replays(
    history: Vec<WorkflowEvent>,
    name: &'static str,
    handler: autumn_harvest::WorkflowHandlerFn,
) {
    let report = WorkflowReplayer::new()
        .register_fn(name, handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "progress chunks are replay-neutral, got: {report}"
    );
}

/// Drive `exec` until it ends. A retry back-off parks the run between drives.
async fn drive_to_end(rt: &mut SqliteRuntime, exec: ExecutionId) -> RunState {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let state = rt.run_until_blocked(exec).await.unwrap();
        if matches!(state, RunState::Completed(_) | RunState::Failed(_)) {
            return state;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the run did not end: {state:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn count(path: &Path, sql: &str, exec: ExecutionId) -> i64 {
    let conn = Connection::open(path).unwrap();
    conn.query_row(sql, params![exec.to_string()], |row| row.get(0))
        .unwrap()
}

// ── Workflow chunks ──────────────────────────────────────────────────────────

/// The twin of `publish_progress_leaves_zero_event_footprint`. The sink gets
/// each chunk, and the history matches the run with no chunk.
#[tokio::test]
async fn publish_progress_leaves_zero_event_footprint() {
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(Capture::default());
    let mut rt = runtime(&dir.path().join("footprint.db"), &sink);
    let progress = rt
        .start_workflow("publish_progress_workflow", json!(0))
        .unwrap();
    let plain = rt.start_workflow("no_progress_workflow", json!(0)).unwrap();
    let progress_state = rt.run_until_blocked(progress).await.unwrap();
    let plain_state = rt.run_until_blocked(plain).await.unwrap();
    assert_eq!(
        format!("{progress_state:?}"),
        format!("{plain_state:?}"),
        "publish_progress must not alter the workflow result"
    );

    let types = |exec| {
        rt.load_history(exec)
            .unwrap()
            .iter()
            .map(WorkflowEvent::type_name)
            .collect::<Vec<_>>()
    };
    let progress_types = types(progress);
    assert_eq!(
        progress_types,
        types(plain),
        "publish_progress must leave zero footprint in harvest_events"
    );
    assert!(
        progress_types
            .iter()
            .all(|name| !name.to_ascii_lowercase().contains("progress")),
        "no progress event is ever recorded"
    );
    let phases: Vec<Value> = sink
        .workflow(progress)
        .into_iter()
        .map(|(_, chunk)| chunk["phase"].clone())
        .collect();
    assert_eq!(phases, vec![json!("starting"), json!("mid"), json!("done")]);
    assert!(
        sink.workflow(plain).is_empty(),
        "a run with no chunk sends none"
    );
}

/// The twin of `publish_progress_replays_with_zero_divergence`, on a stored
/// history.
#[tokio::test]
async fn publish_progress_replays_with_zero_divergence() {
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(Capture::default());
    let mut rt = runtime(&dir.path().join("replay.db"), &sink);
    let exec = rt
        .start_workflow("publish_progress_workflow", json!(0))
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(sink.workflow(exec).len(), 3);
    assert_replays(
        rt.load_history(exec).unwrap(),
        "publish_progress_workflow",
        publish_progress_workflow_info().handler,
    )
    .await;
}

/// The twin of `progress_stream_seq_strictly_increases_across_decision_cycles`
/// at the sink. Each later cycle replays the earlier calls and sends nothing
/// for them.
#[tokio::test]
async fn workflow_seq_values_strictly_increase_across_decision_cycles() {
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(Capture::default());
    let mut rt = runtime(&dir.path().join("seq.db"), &sink);
    let exec = rt
        .start_workflow("progress_across_cycles", json!(0))
        .unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(sink.workflow(exec).len(), 2, "the parked cycle commits two");
    rt.send_signal(exec, "go", json!(null)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    let chunks = sink.workflow(exec);
    let values: Vec<Value> = chunks.iter().map(|(_, chunk)| chunk.clone()).collect();
    assert_eq!(values, vec![json!("a"), json!("b"), json!("c")]);
    let seqs: Vec<u64> = chunks.iter().map(|(seq, _)| *seq).collect();
    assert!(
        seqs.windows(2).all(|pair| pair[0] < pair[1]),
        "seq must strictly increase: {seqs:?}"
    );
    assert_replays(
        rt.load_history(exec).unwrap(),
        "progress_across_cycles",
        progress_across_cycles_info().handler,
    )
    .await;
}

/// The cycle cap of the Postgres worker holds: the first chunks go, the
/// rest drop.
#[tokio::test]
async fn the_per_cycle_cap_holds_at_ten_thousand() {
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(Capture::default());
    let mut rt = runtime(&dir.path().join("cap.db"), &sink);
    let exec = rt.start_workflow("over_the_cycle_cap", json!(0)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    let chunks = sink.workflow(exec);
    assert_eq!(chunks.len(), PROGRESS_MAX_CHUNKS_PER_CYCLE);
    assert_eq!(chunks[0].1, json!(0));
    assert_eq!(
        chunks[PROGRESS_MAX_CHUNKS_PER_CYCLE - 1].1,
        json!(PROGRESS_MAX_CHUNKS_PER_CYCLE - 1),
        "the first chunks go, the newest drop"
    );
}

/// A cycle that breaches the event cap rolls back. Its live chunk and its
/// durable wake never go out, as a rolled-back `NOTIFY` never does.
#[tokio::test]
async fn a_cycle_that_rolls_back_delivers_no_chunk() {
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(Capture::default());
    let mut rt = runtime(&dir.path().join("rollback.db"), &sink);
    rt.set_history_event_hard_cap(Some(10));
    let exec = rt
        .start_workflow("progress_until_the_cap", json!(0))
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");

    // Three steps fill ten events. The fourth cycle breaches and rolls back.
    let values: Vec<Value> = sink
        .workflow(exec)
        .into_iter()
        .map(|(_, chunk)| chunk)
        .collect();
    assert_eq!(values, vec![json!(0), json!(1), json!(2)]);
    assert_eq!(
        sink.durable(),
        vec![exec; 3],
        "one durable wake for each committed cycle"
    );
}

/// The terminal cycle sends the chunks it published before its outcome.
#[tokio::test]
async fn a_terminal_cycle_delivers_the_chunks_it_published_before_its_outcome() {
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(Capture::default());
    let mut rt = runtime(&dir.path().join("terminal.db"), &sink);
    let exec = rt.start_workflow("fails_after_a_chunk", json!(0)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let values: Vec<Value> = sink
        .workflow(exec)
        .into_iter()
        .map(|(_, chunk)| chunk)
        .collect();
    assert_eq!(values, vec![json!({"last": "words"})]);
    assert_replays(
        rt.load_history(exec).unwrap(),
        "fails_after_a_chunk",
        fails_after_a_chunk_info().handler,
    )
    .await;
}

/// The twin of `the_listener_wakes_on_commit_only_and_merges_wakes` at the
/// runtime: each committed cycle with durable chunks wakes once, after its
/// chunks are stored.
#[tokio::test]
async fn each_committed_cycle_with_durable_chunks_wakes_once() {
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(Capture::default());
    let mut rt = runtime(&dir.path().join("durable_wake.db"), &sink);
    let exec = rt
        .start_workflow("durable_across_cycles", json!(0))
        .unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(sink.durable(), vec![exec]);
    assert_eq!(rt.stream_chunks_after(exec, None, 10).unwrap().len(), 2);
    rt.send_signal(exec, "go", json!(null)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(sink.durable(), vec![exec, exec]);
    assert_eq!(rt.stream_chunks_after(exec, None, 10).unwrap().len(), 3);
    assert!(
        sink.workflow(exec).is_empty(),
        "a durable chunk is not a live chunk"
    );
    assert_replays(
        rt.load_history(exec).unwrap(),
        "durable_across_cycles",
        durable_across_cycles_info().handler,
    )
    .await;
}

// ── Activity chunks ──────────────────────────────────────────────────────────

/// The twin of `a_live_chunk_arrives_before_the_activity_completes_and_is_never_stored`.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_chunk_arrives_before_the_activity_completes_and_is_never_stored() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live.db");
    let sink = Arc::new(Capture::default());
    let mut rt = runtime(&path, &sink);
    let exec = rt.start_workflow("wf_live", json!(0)).unwrap();
    let drive = tokio::spawn(async move {
        let state = drive_to_end(&mut rt, exec).await;
        (rt, state)
    });

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while sink.activity().len() < 2 {
        assert!(std::time::Instant::now() < deadline, "no live chunk came");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let completed = count(
        &path,
        "SELECT count(*) FROM harvest_events \
          WHERE exec_id = ?1 AND event_json LIKE '%ActivityCompleted%'",
        exec,
    );
    assert_eq!(completed, 0, "the chunk came while the activity ran");
    let chunks = sink.activity();
    assert_eq!(chunks[0].execution_id, exec);
    assert_eq!(chunks[0].attempt, 1);
    assert_eq!(chunks[0].index, 0);
    assert_eq!(chunks[1].index, 1);
    let wire = chunks[0].wire_chunk();
    assert_eq!(wire[ACTIVITY_PROGRESS_KEY]["attempt"], 1);
    assert_eq!(wire["data"]["text"], LIVE_MARKER);

    RELEASE.store(true, Ordering::SeqCst);
    let (rt, state) = drive.await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    assert!(
        rt.stream_chunks_after(exec, None, 10).unwrap().is_empty(),
        "a live chunk is never stored"
    );
    let stored = count(
        &path,
        &format!(
            "SELECT count(*) FROM harvest_events \
              WHERE exec_id = ?1 AND event_json LIKE '%{LIVE_MARKER}%'"
        ),
        exec,
    );
    assert_eq!(stored, 0, "no event holds the live text");
    assert!(
        sink.workflow(exec).is_empty(),
        "an activity chunk is not a workflow chunk"
    );
    assert_replays(
        rt.load_history(exec).unwrap(),
        "wf_live",
        wf_live_info().handler,
    )
    .await;
}

/// The twin of `a_retried_attempt_tags_its_chunks_with_the_new_attempt`.
#[tokio::test]
async fn a_retried_attempt_tags_its_chunks_with_the_new_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(Capture::default());
    let mut rt = runtime(&dir.path().join("retry.db"), &sink);
    let exec = rt.start_workflow("wf_flaky", json!(0)).unwrap();
    let state = drive_to_end(&mut rt, exec).await;
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    let chunks = sink.activity();
    assert_eq!(chunks.len(), 2, "{chunks:?}");
    assert_eq!(chunks[0].attempt, 1);
    assert_eq!(chunks[1].attempt, 2);
    assert_eq!(chunks[1].index, 0, "a retry counts from 0");
    assert_eq!(chunks[1].chunk["attempt_seen"], 2);
    assert_replays(
        rt.load_history(exec).unwrap(),
        "wf_flaky",
        wf_flaky_info().handler,
    )
    .await;
}
