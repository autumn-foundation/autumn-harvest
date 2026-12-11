//! Event-batched starts. Mirrors `event_batch_tests.rs` of the core crate.

#![allow(clippy::used_underscore_binding)]

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{
    Admission, ExecutionOutcome, PendingKind, SqliteError, SqliteRuntime, StartOptions,
};
use serde_json::{Value, json};

use super::{T0, assert_replays, runtime};

#[workflow(batch(key = "input.k", max_size = 3, max_wait = "10s"))]
async fn batched(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(
    batch(key = "input.k", max_size = 3, max_wait = "10s"),
    debounce(key = "input.k", window = "1s")
)]
async fn both(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

fn admit(rt: &mut SqliteRuntime, input: Value) -> Admission {
    rt.admit_start("batched", input, StartOptions::new())
        .unwrap()
}

fn batch_rows(rt: &SqliteRuntime) -> usize {
    rt.pending_starts()
        .unwrap()
        .iter()
        .filter(|row| row.kind == PendingKind::Batch)
        .count()
}

#[tokio::test]
async fn accumulation_and_size_flush() {
    let (mut rt, _clock) = runtime(&[batched_info()]);
    for n in 1..=2_u64 {
        let Admission::Batched(b) = admit(&mut rt, json!({ "k": "a", "n": n })) else {
            panic!("a keyed start must be batched");
        };
        assert_eq!(b.pending_count, n);
        assert_eq!(b.max_size, 3);
        assert!(b.flushed.is_none());
        assert_eq!(b.fire_at.as_millisecond(), T0 + 10_000);
    }
    let Admission::Batched(last) = admit(&mut rt, json!({ "k": "a", "n": 3 })) else {
        panic!("batched");
    };
    let exec = last.flushed.expect("the third admission flushes the batch");
    assert_eq!(batch_rows(&rt), 0, "the flush deletes the row");

    rt.run_until_blocked(exec).await.unwrap();
    let ExecutionOutcome::Completed(output) = rt.outcome(exec).unwrap() else {
        panic!("the batched run completes");
    };
    assert_eq!(
        output,
        json!([{ "k": "a", "n": 1 }, { "k": "a", "n": 2 }, { "k": "a", "n": 3 }]),
        "the run gets every buffered payload in order"
    );
    assert_replays(&rt, exec, &[batched_info()]).await;
}

#[tokio::test]
async fn time_flush_fires_a_partial_batch() {
    let (mut rt, clock) = runtime(&[batched_info()]);
    let Admission::Batched(b) = admit(&mut rt, json!({ "k": "a", "n": 1 })) else {
        panic!("batched");
    };
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 10_000));
    clock.set(9_999);
    rt.run_until_idle().await.unwrap();
    assert_eq!(batch_rows(&rt), 1, "no fire before max_wait");

    clock.set(10_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(batch_rows(&rt), 0);
    let exec = rt
        .newest_run_of_key("batched", &b.workflow_id)
        .unwrap()
        .expect("the fire starts the run");
    let ExecutionOutcome::Completed(output) = rt.outcome(exec).unwrap() else {
        panic!("completes");
    };
    assert_eq!(output, json!([{ "k": "a", "n": 1 }]));
    assert_replays(&rt, exec, &[batched_info()]).await;
}

#[tokio::test]
async fn the_deadline_is_fixed_by_the_first_event() {
    let (mut rt, clock) = runtime(&[batched_info()]);
    admit(&mut rt, json!({ "k": "a" }));
    clock.set(5_000);
    let Admission::Batched(b) = admit(&mut rt, json!({ "k": "a" })) else {
        panic!("batched");
    };
    assert_eq!(b.fire_at.as_millisecond(), T0 + 10_000, "no trailing edge");
}

#[tokio::test]
async fn the_first_workflow_id_wins() {
    let (mut rt, _clock) = runtime(&[batched_info()]);
    rt.admit_start(
        "batched",
        json!({ "k": "a" }),
        StartOptions::new().workflow_id("b-1"),
    )
    .unwrap();
    rt.admit_start(
        "batched",
        json!({ "k": "a" }),
        StartOptions::new().workflow_id("b-2"),
    )
    .unwrap();
    let Admission::Batched(b) = rt
        .admit_start(
            "batched",
            json!({ "k": "a" }),
            StartOptions::new().workflow_id("b-3"),
        )
        .unwrap()
    else {
        panic!("batched");
    };
    assert_eq!(b.workflow_id, "b-1");
    let exec = b.flushed.unwrap();
    assert_eq!(rt.newest_run_of_key("batched", "b-1").unwrap(), Some(exec));
}

#[tokio::test]
async fn independent_keys_buffer_independently() {
    let (mut rt, _clock) = runtime(&[batched_info()]);
    admit(&mut rt, json!({ "k": "a" }));
    admit(&mut rt, json!({ "k": "b" }));
    assert_eq!(batch_rows(&rt), 2);
    let rows = rt.pending_starts().unwrap();
    assert!(rows.iter().all(|row| row.pending_count == 1));
}

#[tokio::test]
async fn a_batch_over_the_input_cap_is_refused() {
    let (mut rt, _clock) = runtime(&[batched_info()]);
    let big = "x".repeat(1_200_000);
    admit(&mut rt, json!({ "k": "a", "pad": big }));
    let err = rt
        .admit_start(
            "batched",
            json!({ "k": "a", "pad": big }),
            StartOptions::new(),
        )
        .unwrap_err();
    assert!(
        matches!(err, SqliteError::PayloadTooLarge { .. }),
        "{err:?}"
    );
    let rows = rt.pending_starts().unwrap();
    assert_eq!(
        rows[0].pending_count, 1,
        "the refused payload is not buffered"
    );
}

#[tokio::test]
async fn batch_and_debounce_are_mutually_exclusive() {
    let (mut rt, _clock) = runtime(&[both_info()]);
    let err = rt
        .admit_start("both", json!({ "k": "a" }), StartOptions::new())
        .unwrap_err();
    assert!(matches!(err, SqliteError::InvalidAdmission(_)), "{err:?}");
}

#[tokio::test]
async fn a_plain_start_that_can_be_batched_is_refused() {
    let (mut rt, _clock) = runtime(&[batched_info()]);
    let err = rt
        .start_workflow("batched", json!({ "k": "a" }))
        .unwrap_err();
    assert!(
        matches!(err, SqliteError::DeferrableStart { feature, .. } if feature == "batch"),
        "{err:?}"
    );
}
