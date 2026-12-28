//! The relay of the live chunks of a remote attempt.
//!
//! A serving process seals the chunks of a remote body, and the task
//! market carries them to the driver of the file. The driver hands them to
//! its progress sink, so a stream reader of the run gets them as it gets
//! an inline chunk. Each chunk goes once and in order, also when a batch
//! repeats the chunks of the batch before it.
//!
//! A local activity sends its chunks to the same sink, inline or on a
//! remote decider. The last tests of this suite prove it.

// A `#[workflow]` or `#[activity]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]
// The macros read the unused `_n` input through their expansion.
#![allow(clippy::used_underscore_binding)]

use std::sync::{Arc, Mutex};

use autumn_harvest::activity_progress::{
    ActivityProgress, ActivityProgressSink, WorkflowProgressSink,
};
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::prelude::*;
use autumn_harvest::{ActivityExecId, ExecutionId};
use autumn_harvest_sqlite::remote_wire::seal_progress;
use autumn_harvest_sqlite::{ProgressSink, RunState, SqliteRuntime, StartOptions};
use serde_json::json;

/// Keeps the index of each activity chunk that it gets, and the attempt
/// and the data of each chunk.
#[derive(Default)]
struct Capture(Mutex<Vec<u64>>, Mutex<Vec<(u32, serde_json::Value)>>);

impl WorkflowProgressSink for Capture {
    fn publish_workflow(&self, _exec: ExecutionId, _seq: u64, _chunk: serde_json::Value) {}
}

impl ActivityProgressSink for Capture {
    fn publish(&self, progress: ActivityProgress) {
        self.0.lock().unwrap().push(progress.index);
        self.1
            .lock()
            .unwrap()
            .push((progress.attempt, progress.chunk));
    }
}

impl ProgressSink for Capture {
    fn wake_durable(&self, _exec: ExecutionId) {}
}

fn chunks(
    exec: ExecutionId,
    activity: ActivityExecId,
    indexes: std::ops::Range<u64>,
) -> Vec<ActivityProgress> {
    indexes
        .map(|index| ActivityProgress {
            execution_id: exec,
            activity_id: activity,
            activity_type: "speak".to_owned(),
            attempt: 1,
            index,
            chunk: json!({ "token": index }),
        })
        .collect()
}

/// A batch hands each chunk past `after` to the sink, in order. A batch
/// that repeats the chunks of the last batch hands only the new ones. Twin
/// of the Postgres sink, which sends each chunk once:
/// `activity_progress_db_tests::the_sink_sends_a_burst_in_order_and_gives_its_connection_back`.
#[test]
fn a_relayed_batch_hands_each_chunk_once_and_in_order() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let sink = Arc::new(Capture::default());
    rt.set_progress_sink(Some(sink.clone()));
    let codecs = PayloadCodecs::default();
    let (exec, activity) = (ExecutionId::new(), ActivityExecId::new());

    let first = seal_progress(&codecs, &chunks(exec, activity, 0..3)).unwrap();
    assert_eq!(rt.relay_remote_progress(&first, None), Some(2));
    let overlap = seal_progress(&codecs, &chunks(exec, activity, 1..5)).unwrap();
    assert_eq!(rt.relay_remote_progress(&overlap, Some(2)), Some(4));
    assert_eq!(rt.relay_remote_progress(&overlap, Some(4)), Some(4));
    assert_eq!(*sink.0.lock().unwrap(), [0, 1, 2, 3, 4]);
}

/// A batch that does not open hands over nothing, and the cursor stays.
#[test]
fn a_batch_that_does_not_open_hands_over_nothing() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let sink = Arc::new(Capture::default());
    rt.set_progress_sink(Some(sink.clone()));
    assert_eq!(
        rt.relay_remote_progress(&json!({ "no": "list" }), Some(7)),
        Some(7)
    );
    assert_eq!(*sink.0.lock().unwrap(), [] as [u64; 0]);
}

// ── Local activities ─────────────────────────────────────────────────────────

/// The queue that only the decider serves.
const FAR: &str = "far";

/// A local activity that sends two live chunks.
#[activity(local = true)]
async fn speaking_local(ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    ctx.publish_progress(json!({ "text": "hel" }))
        .map_err(|e| e.to_string())?;
    ctx.publish_progress(json!({ "text": "lo" }))
        .map_err(|e| e.to_string())?;
    Ok("spoken".to_owned())
}

/// Runs [`speaking_local`] once.
#[workflow]
async fn speaking_local_flow(ctx: &WorkflowContext, _n: i64) -> Result<String, String> {
    ctx.execute_local_activity(&speaking_local_info(), 0)
        .await
        .map_err(|e| e.to_string())
}

/// A local activity that sends one chunk and fails its first attempt.
#[activity(local = true, retry = RetryPolicy::fixed(2, std::time::Duration::ZERO))]
async fn flaky_local(ctx: &ActivityContext, _n: i64) -> Result<String, String> {
    let attempt = ctx.info().attempt;
    ctx.publish_progress(json!({ "attempt_seen": attempt }))
        .map_err(|e| e.to_string())?;
    if attempt == 1 {
        return Err("a transient fault".to_owned());
    }
    Ok("spoken".to_owned())
}

/// Runs [`flaky_local`] once.
#[workflow]
async fn flaky_local_flow(ctx: &WorkflowContext, _n: i64) -> Result<String, String> {
    ctx.execute_local_activity(&flaky_local_info(), 0)
        .await
        .map_err(|e| e.to_string())
}

/// A runtime of the file `path` that sends its live progress to `sink`.
fn local_runtime(path: &std::path::Path, sink: &Arc<Capture>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&speaking_local_flow_info());
    rt.set_progress_sink(Some(Arc::clone(sink) as Arc<dyn ProgressSink>));
    rt
}

/// The data of each chunk that `sink` got.
fn texts(sink: &Capture) -> Vec<serde_json::Value> {
    sink.1
        .lock()
        .unwrap()
        .iter()
        .map(|(_, c)| c.clone())
        .collect()
}

/// Drive `exec` on `rt`, and decide each of its cycles with `decide`.
/// Returns the last state and the count of decisions.
async fn drive_remote<F>(
    rt: &mut SqliteRuntime,
    exec: ExecutionId,
    mut decide: F,
) -> (RunState, u32)
where
    F: AsyncFnMut(&autumn_harvest_sqlite::RemoteDecision) -> autumn_harvest_sqlite::RemoteVerdict,
{
    let mut decided = 0;
    let mut state = rt.run_until_blocked(exec).await.unwrap();
    for _ in 0..8 {
        if !matches!(state, RunState::WaitingDelivery) {
            break;
        }
        for decision in rt.take_remote_decisions() {
            let verdict = decide(&decision).await;
            rt.apply_remote_decision(verdict).await.unwrap();
            decided += 1;
        }
        state = rt.run_until_blocked(exec).await.unwrap();
    }
    (state, decided)
}

/// A driver that publishes the decisions of the `far` queue.
fn remote_driver(path: &std::path::Path, sink: &Arc<Capture>) -> SqliteRuntime {
    let mut rt = local_runtime(path, sink);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// A decider that registers [`speaking_local_flow`], with no file.
fn decider() -> SqliteRuntime {
    let mut far = SqliteRuntime::open_in_memory().unwrap();
    far.register_workflow(&speaking_local_flow_info());
    far.register_activity(&speaking_local_info());
    far.set_worker_id("decider");
    far
}

/// An inline local body sends each chunk to the sink of its runtime, in
/// order, as a dispatched body does. Postgres twin:
/// `activity_progress_db_tests::a_local_activity_sends_its_live_chunks`.
#[tokio::test]
async fn an_inline_local_activity_hands_its_chunks_to_its_sink() {
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(Capture::default());
    let mut rt = local_runtime(&dir.path().join("inline.db"), &sink);
    rt.register_activity(&speaking_local_info());

    let exec = rt.start_workflow("speaking_local_flow", json!(0)).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();

    assert!(
        matches!(&state, RunState::Completed(out) if *out == json!("spoken")),
        "the run completes: {state:?}"
    );
    assert_eq!(*sink.0.lock().unwrap(), [0, 1]);
    assert_eq!(
        texts(&sink),
        [json!({ "text": "hel" }), json!({ "text": "lo" })]
    );
}

/// A retry of a local body gets a new attempt number, and its chunks count
/// from 0 again. So a reader can drop the partial output of the failed
/// attempt. Postgres twin:
/// `activity_progress_db_tests::a_retried_local_attempt_tags_its_chunks_with_the_new_attempt`.
#[tokio::test]
async fn a_retried_local_attempt_tags_its_chunks_with_the_new_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(Capture::default());
    let mut rt = local_runtime(&dir.path().join("retry.db"), &sink);
    rt.register_workflow(&flaky_local_flow_info());
    rt.register_activity(&flaky_local_info());

    let exec = rt.start_workflow("flaky_local_flow", json!(0)).unwrap();
    let mut state = rt.run_until_blocked(exec).await.unwrap();
    for _ in 0..4 {
        if !matches!(state, RunState::WaitingTimer) {
            break;
        }
        state = rt.run_until_blocked(exec).await.unwrap();
    }

    assert!(
        matches!(&state, RunState::Completed(out) if *out == json!("spoken")),
        "the run completes: {state:?}"
    );
    assert_eq!(*sink.0.lock().unwrap(), [0, 0], "a retry counts from 0");
    let attempts: Vec<u32> = sink.1.lock().unwrap().iter().map(|(a, _)| *a).collect();
    assert_eq!(attempts, [1, 2]);
    assert_eq!(texts(&sink)[1], json!({ "attempt_seen": 2 }));
}

/// A decider runs the local body of a remote cycle with the relay that the
/// serving process gives. So each chunk reaches the relay, in order, and
/// the sink of the decider runtime gets none. The task market carries the
/// relay to the driver of the file, as it carries the chunks of a remote
/// activity: `sqlite_plugin_processes::a_remote_decided_local_activity_chunk_reaches_a_stream_of_its_driver`.
#[tokio::test]
async fn a_remote_decided_local_activity_hands_its_chunks_to_the_relay() {
    let dir = tempfile::tempdir().unwrap();
    let driver_sink = Arc::new(Capture::default());
    let mut rt = remote_driver(&dir.path().join("driver.db"), &driver_sink);
    let own_sink = Arc::new(Capture::default());
    let mut far = decider();
    far.set_progress_sink(Some(Arc::clone(&own_sink) as Arc<dyn ProgressSink>));
    let relay = Arc::new(Capture::default());

    let exec = rt
        .start_workflow_with_options(
            "speaking_local_flow",
            json!(0),
            StartOptions::new().queue(FAR),
        )
        .unwrap()
        .exec_id;
    let (state, decided) = drive_remote(&mut rt, exec, async |decision| {
        let sink = Arc::clone(&relay) as Arc<dyn ActivityProgressSink>;
        far.decide_remote_relaying(decision, Some(sink)).await
    })
    .await;

    assert!(decided > 0, "the decider decides the run");
    assert!(
        matches!(&state, RunState::Completed(out) if *out == json!("spoken")),
        "the run completes: {state:?}"
    );
    assert_eq!(*relay.0.lock().unwrap(), [0, 1]);
    assert_eq!(
        texts(&relay),
        [json!({ "text": "hel" }), json!({ "text": "lo" })]
    );
    assert_eq!(*own_sink.0.lock().unwrap(), [] as [u64; 0]);
    assert_eq!(
        *driver_sink.0.lock().unwrap(),
        [] as [u64; 0],
        "with no market, nothing carries the chunks to the driver"
    );
}

/// With no relay, `decide_remote` sends the chunks of the local body to
/// the sink of the decider runtime, as an inline drive does.
#[tokio::test]
async fn a_remote_decided_local_activity_hands_its_chunks_to_the_decider_sink() {
    let dir = tempfile::tempdir().unwrap();
    let driver_sink = Arc::new(Capture::default());
    let mut rt = remote_driver(&dir.path().join("driver.db"), &driver_sink);
    let decider_sink = Arc::new(Capture::default());
    let mut far = decider();
    far.set_progress_sink(Some(Arc::clone(&decider_sink) as Arc<dyn ProgressSink>));

    let exec = rt
        .start_workflow_with_options(
            "speaking_local_flow",
            json!(0),
            StartOptions::new().queue(FAR),
        )
        .unwrap()
        .exec_id;
    let (state, decided) = drive_remote(&mut rt, exec, async |decision| {
        far.decide_remote(decision).await
    })
    .await;

    assert!(decided > 0, "the decider decides the run");
    assert!(
        matches!(&state, RunState::Completed(out) if *out == json!("spoken")),
        "the run completes: {state:?}"
    );
    assert_eq!(*decider_sink.0.lock().unwrap(), [0, 1]);
}
