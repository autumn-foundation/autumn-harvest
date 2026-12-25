//! The relay of the live chunks of a remote attempt.
//!
//! A serving process seals the chunks of a remote body, and the task
//! market carries them to the driver of the file. The driver hands them to
//! its progress sink, so a stream reader of the run gets them as it gets
//! an inline chunk. Each chunk goes once and in order, also when a batch
//! repeats the chunks of the batch before it.

use std::sync::{Arc, Mutex};

use autumn_harvest::activity_progress::{
    ActivityProgress, ActivityProgressSink, WorkflowProgressSink,
};
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::{ActivityExecId, ExecutionId};
use autumn_harvest_sqlite::remote_wire::seal_progress;
use autumn_harvest_sqlite::{ProgressSink, SqliteRuntime};
use serde_json::json;

/// Keeps the index of each activity chunk that it gets.
#[derive(Default)]
struct Capture(Mutex<Vec<u64>>);

impl WorkflowProgressSink for Capture {
    fn publish_workflow(&self, _exec: ExecutionId, _seq: u64, _chunk: serde_json::Value) {}
}

impl ActivityProgressSink for Capture {
    fn publish(&self, progress: ActivityProgress) {
        self.0.lock().unwrap().push(progress.index);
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
