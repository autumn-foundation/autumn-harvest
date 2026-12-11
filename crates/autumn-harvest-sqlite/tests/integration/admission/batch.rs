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

/// Waits for `go`, so it stays active. The quota key is the tenant.
#[workflow(
    batch(key = "input.k", max_size = 2, max_wait = "10s"),
    quota(key = "input.tenant", max_active_executions = 1)
)]
async fn batched_quota(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

/// A debounce and a batch on different keys.
#[workflow(
    batch(key = "input.k", max_size = 3, max_wait = "10s"),
    debounce(key = "input.d", window = "1s")
)]
async fn split_keys(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(
    batch(key = "input.k", max_size = 3, max_wait = "10s"),
    throttle(rate = "1/s", burst = 1, key = "input.k")
)]
async fn batched_throttled(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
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

#[tokio::test]
async fn a_batch_run_takes_its_quota_key_from_the_first_payload() {
    let (mut rt, _clock) = runtime(&[batched_quota_info()]);
    let admit = |rt: &mut SqliteRuntime, k: &str, tenant: &str| {
        rt.admit_start(
            "batched_quota",
            json!({ "k": k, "tenant": tenant }),
            StartOptions::new(),
        )
    };
    admit(&mut rt, "a", "acme").unwrap();
    let Admission::Batched(full) = admit(&mut rt, "a", "globex").unwrap() else {
        panic!("batched");
    };
    let exec = full.flushed.expect("the second payload flushes the batch");

    // The run holds the slot of `acme`, the tenant of its first payload.
    admit(&mut rt, "b", "acme").unwrap();
    let err = admit(&mut rt, "b", "acme").unwrap_err();
    assert!(
        matches!(&err, SqliteError::QuotaExceeded { key, .. } if key == "acme"),
        "{err:?}"
    );
    admit(&mut rt, "c", "globex").unwrap();
    let Admission::Batched(other) = admit(&mut rt, "c", "globex").unwrap() else {
        panic!("batched");
    };
    assert!(other.flushed.is_some(), "globex has its own slot");

    rt.send_signal(exec, "go", json!(true)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_replays(&rt, exec, &[batched_quota_info()]).await;
}

#[tokio::test]
async fn a_debounce_and_a_batch_conflict_only_when_both_keys_resolve() {
    let (mut rt, _clock) = runtime(&[split_keys_info()]);
    let batched = rt
        .admit_start("split_keys", json!({ "k": "a" }), StartOptions::new())
        .unwrap();
    assert!(matches!(batched, Admission::Batched(_)), "{batched:?}");
    let err = rt
        .admit_start(
            "split_keys",
            json!({ "k": "a", "d": "x" }),
            StartOptions::new(),
        )
        .unwrap_err();
    assert!(
        matches!(&err, SqliteError::InvalidAdmission(m) if m == "debounce and batching are mutually exclusive"),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_throttle_and_a_batch_are_mutually_exclusive() {
    let (mut rt, _clock) = runtime(&[batched_throttled_info()]);
    let err = rt
        .admit_start(
            "batched_throttled",
            json!({ "k": "a" }),
            StartOptions::new(),
        )
        .unwrap_err();
    assert!(
        matches!(&err, SqliteError::InvalidAdmission(m)
            if m == "start throttle is mutually exclusive with debounce and batching"),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_batch_outside_the_postgres_bounds_is_refused() {
    let mut too_big = batched_info();
    too_big.batch.as_mut().unwrap().max_size = 1_001;
    let (mut rt, _clock) = runtime(&[too_big]);
    let err = rt
        .admit_start("batched", json!({ "k": "a" }), StartOptions::new())
        .unwrap_err();
    assert!(
        matches!(&err, SqliteError::InvalidAdmission(m) if m.starts_with("batch_max_size (1001)")),
        "{err:?}"
    );

    let mut too_long = batched_info();
    too_long.batch.as_mut().unwrap().max_wait = std::time::Duration::from_hours(25);
    let (mut rt, _clock) = runtime(&[too_long]);
    let err = rt
        .admit_start("batched", json!({ "k": "a" }), StartOptions::new())
        .unwrap_err();
    assert!(
        matches!(&err, SqliteError::InvalidAdmission(m) if m == "batch_max_wait cannot exceed 24 hours"),
        "{err:?}"
    );
}
