//! The replay canary sample on the `SQLite` backend.
//!
//! The reader returns the running runs, newest first, with the replay input
//! of each run. The input decodes with the codecs of the reader, as a drive
//! does. Each sampled run replays clean on the core `WorkflowReplayer`. The
//! Postgres twins are in `replay_canary_tests.rs` of the core crate.

#![allow(clippy::used_underscore_binding)]

use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{HistorySnapshot, ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ActivitySpec, CanarySample, ExecutionId, RunState, SqliteReader, SqliteRuntime, StartOptions,
};
use serde_json::{Value, json};

/// Byte-reversal "encryption", as in the Postgres read-path tests.
#[derive(Debug)]
struct ReverseCodec;

impl PayloadCodec for ReverseCodec {
    fn codec_id(&self) -> &'static str {
        "reverse"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut bytes = raw.to_vec();
        bytes.reverse();
        Ok(bytes)
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        let mut bytes = encoded.to_vec();
        bytes.reverse();
        Ok(bytes)
    }
}

fn reverse_codecs() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    codecs
}

/// Runs `canary_seal` only for the plain input, then waits for `go`. An
/// input that is still a codec envelope takes `canary_other`.
#[workflow]
async fn canary_branch(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let name = if input == json!({ "secret": "plain" }) {
        "canary_seal"
    } else {
        "canary_other"
    };
    let _ = ctx
        .execute_activity_raw(name, input, "default")
        .await
        .map_err(|e| e.to_string())?;
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

/// Waits for `go`.
#[workflow]
async fn canary_wait(ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())
}

fn runtime(path: &std::path::Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.set_payload_codecs(reverse_codecs()).unwrap();
    rt.register_workflow(&canary_branch_info());
    rt.register_workflow(&canary_wait_info());
    for name in ["canary_seal", "canary_other"] {
        rt.register_activity_raw(name, ActivitySpec::new(1, Ok));
    }
    rt
}

/// Start `workflow` and drive it to its signal wait.
async fn parked(rt: &mut SqliteRuntime, workflow: &str) -> ExecutionId {
    let exec = rt
        .start_workflow(workflow, json!({ "secret": "plain" }))
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    // Each start gets its own microsecond, so the order is by start time.
    tokio::time::sleep(Duration::from_millis(2)).await;
    exec
}

fn snapshot(sample: &CanarySample) -> HistorySnapshot {
    let replay = sample.replay.as_ref().expect("the sample loads");
    let (execution_timeout, deadline_at) = replay.deadline();
    HistorySnapshot {
        workflow_name: replay.workflow_name().to_owned(),
        execution_id: sample.exec_id,
        parent_execution_id: replay.parent(),
        execution_timeout,
        deadline_at,
        events: replay.history().to_vec(),
        context_headers: None,
        start_provenance: None,
        workflow_id: Some(replay.workflow_id().to_owned()),
        queue_name: None,
    }
}

#[tokio::test]
async fn the_sample_is_newest_first_and_replays_with_the_reader_codecs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    let mut rt = runtime(&path);
    let first = parked(&mut rt, "canary_branch").await;
    let second = parked(&mut rt, "canary_wait").await;
    let third = parked(&mut rt, "canary_branch").await;
    let done = parked(&mut rt, "canary_wait").await;
    rt.send_signal(done, "go", json!(1)).unwrap();
    rt.run_until_blocked(done).await.unwrap();

    let reader = SqliteReader::open(&path).unwrap();
    reader.set_payload_codecs(reverse_codecs()).unwrap();
    let samples = reader.canary_sample(None, None, &[], 10).unwrap();

    let ids: Vec<ExecutionId> = samples.iter().map(|sample| sample.exec_id).collect();
    assert_eq!(ids, vec![third, second, first]);
    assert!(samples[0].started_at >= samples[1].started_at);
    let replayer = WorkflowReplayer::new().register(vec![canary_branch_info(), canary_wait_info()]);
    for sample in &samples {
        let report = replayer.replay_canary_snapshot(snapshot(sample)).await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }
}

#[tokio::test]
async fn the_sample_takes_the_limit_the_name_and_the_skipped_names() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    let mut rt = runtime(&path);
    let first = parked(&mut rt, "canary_branch").await;
    let _second = parked(&mut rt, "canary_wait").await;
    let third = parked(&mut rt, "canary_branch").await;

    let reader = SqliteReader::open(&path).unwrap();
    reader.set_payload_codecs(reverse_codecs()).unwrap();
    let ids = |samples: Vec<CanarySample>| -> Vec<ExecutionId> {
        samples.iter().map(|sample| sample.exec_id).collect()
    };

    assert_eq!(
        ids(reader.canary_sample(None, None, &[], 1).unwrap()),
        vec![third]
    );
    assert_eq!(
        ids(reader
            .canary_sample(Some("canary_branch"), None, &[], 10)
            .unwrap()),
        vec![third, first]
    );
    assert_eq!(
        ids(reader
            .canary_sample(None, None, &["canary_wait".to_owned()], 10)
            .unwrap()),
        vec![third, first]
    );
    assert!(
        reader
            .canary_sample(Some("unknown"), None, &[], 10)
            .unwrap()
            .is_empty()
    );
}

/// Twin of `the_queue_name_filter_samples_one_queue`. Each run keeps the
/// queue of its start, so `queue_name` samples the runs of that queue only.
#[tokio::test]
async fn the_sample_takes_the_queue_of_each_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    let mut rt = runtime(&path);
    let first = parked(&mut rt, "canary_wait").await;
    let billing = rt
        .start_workflow_with_options(
            "canary_wait",
            json!({ "secret": "plain" }),
            StartOptions::new().queue("billing"),
        )
        .unwrap()
        .exec_id;
    let state = rt.run_until_blocked(billing).await.unwrap();
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");

    let reader = SqliteReader::open(&path).unwrap();
    reader.set_payload_codecs(reverse_codecs()).unwrap();
    let ids = |queue: &str| -> Vec<ExecutionId> {
        reader
            .canary_sample(None, Some(queue), &[], 10)
            .unwrap()
            .iter()
            .map(|sample| sample.exec_id)
            .collect()
    };
    assert_eq!(ids("default"), vec![first]);
    assert_eq!(ids("billing"), vec![billing]);
    assert_eq!(ids("email"), Vec::<ExecutionId>::new());
}

/// A reader without the codec of the file cannot load a sample. The canary
/// never replays a run over its ciphertext. The failure stays with its own
/// run, so the sample still names it.
#[tokio::test]
async fn a_reader_without_the_codec_refuses_the_sample() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    let mut rt = runtime(&path);
    let exec = parked(&mut rt, "canary_branch").await;

    let reader = SqliteReader::open(&path).unwrap();
    let samples = reader.canary_sample(None, None, &[], 10).unwrap();
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].exec_id, exec);
    assert_eq!(samples[0].workflow_name, "canary_branch");
    assert!(samples[0].replay.is_err());
}
