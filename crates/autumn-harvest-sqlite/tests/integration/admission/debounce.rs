//! Debounced starts. Mirrors `debounce_tests.rs` of the core crate.

#![allow(clippy::used_underscore_binding)]

use autumn_harvest::WorkflowIdReusePolicy;
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{
    Admission, ExecutionOutcome, PendingKind, SignalWithStart, SqliteError, SqliteRuntime,
    StartOptions,
};
use serde_json::{Value, json};

use super::{Rejected, T0, assert_replays, rejected, runtime};

#[workflow(debounce(key = "input.k", window = "2s"))]
async fn debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(debounce(key = "input.k", window = "1h", max_wait = "5s"))]
async fn capped(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// Waits for `go`, so it holds its quota slot.
#[workflow(
    debounce(key = "input.k", window = "1s"),
    quota(key = "input.k", max_active_executions = 1)
)]
async fn debounced_quota(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

#[workflow(debounce(key = "input.k", window = "1s"))]
async fn retired(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

fn admit(rt: &mut SqliteRuntime, input: Value) -> Admission {
    rt.admit_start("debounced", input, StartOptions::new())
        .unwrap()
}

fn debounce_rows(rt: &SqliteRuntime) -> usize {
    rt.pending_starts()
        .unwrap()
        .iter()
        .filter(|row| row.kind == PendingKind::Debounce)
        .count()
}

/// The one run that the fire of `workflow_id` started.
fn fired_run(rt: &SqliteRuntime, workflow_id: &str) -> autumn_harvest::ExecutionId {
    rt.newest_run_of_key("debounced", workflow_id)
        .unwrap()
        .expect("the fire must start one run")
}

#[tokio::test]
async fn burst_collapse_k_admissions_produce_one_row_and_one_execution() {
    let (mut rt, clock) = runtime(&[debounced_info()]);
    let mut workflow_id = String::new();
    for n in 1..=5_u64 {
        let Admission::Debounced(d) = admit(&mut rt, json!({ "k": "a", "n": n })) else {
            panic!("a keyed start must be debounced");
        };
        assert_eq!(d.pending_count, n);
        assert_eq!(d.debounce_key, "a");
        workflow_id = d.workflow_id;
    }
    assert_eq!(debounce_rows(&rt), 1);
    assert!(
        rt.newest_run_of_key("debounced", &workflow_id)
            .unwrap()
            .is_none()
    );

    clock.set(2_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(debounce_rows(&rt), 0, "the fire deletes the row");
    let exec = fired_run(&rt, &workflow_id);
    let page = rt
        .list_executions(&autumn_harvest_sqlite::ExecutionFilter::default())
        .unwrap();
    assert_eq!(page.executions.len(), 1, "exactly one run starts");
    assert!(matches!(
        rt.outcome(exec).unwrap(),
        ExecutionOutcome::Completed(_)
    ));
    assert_replays(&rt, exec, &[debounced_info()]).await;
}

#[tokio::test]
async fn trailing_edge_extends_the_deadline_and_the_drive_respects_it() {
    let (mut rt, clock) = runtime(&[debounced_info()]);
    let Admission::Debounced(first) = admit(&mut rt, json!({ "k": "a" })) else {
        panic!("debounced");
    };
    assert_eq!(first.fire_at.as_millisecond(), T0 + 2_000);
    clock.set(1_500);
    let Admission::Debounced(second) = admit(&mut rt, json!({ "k": "a" })) else {
        panic!("debounced");
    };
    assert_eq!(
        second.fire_at.as_millisecond(),
        T0 + 3_500,
        "the deadline moves"
    );
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 3_500));

    clock.set(3_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(debounce_rows(&rt), 1, "no fire before the moved deadline");

    clock.set(3_500);
    rt.run_until_idle().await.unwrap();
    assert_eq!(debounce_rows(&rt), 0);
    let exec = fired_run(&rt, &first.workflow_id);
    assert_replays(&rt, exec, &[debounced_info()]).await;
}

#[tokio::test]
async fn last_input_wins() {
    let (mut rt, clock) = runtime(&[debounced_info()]);
    admit(&mut rt, json!({ "k": "a", "value": 1 }));
    let Admission::Debounced(d) = admit(&mut rt, json!({ "k": "a", "value": 2 })) else {
        panic!("debounced");
    };
    clock.set(2_000);
    rt.run_until_idle().await.unwrap();
    let exec = fired_run(&rt, &d.workflow_id);
    let ExecutionOutcome::Completed(output) = rt.outcome(exec).unwrap() else {
        panic!("the fired run completes");
    };
    assert_eq!(output, json!({ "k": "a", "value": 2 }));
    assert_replays(&rt, exec, &[debounced_info()]).await;
}

#[tokio::test]
async fn independent_keys_produce_independent_executions() {
    let (mut rt, clock) = runtime(&[debounced_info()]);
    let Admission::Debounced(a) = admit(&mut rt, json!({ "k": "a" })) else {
        panic!("debounced");
    };
    let Admission::Debounced(b) = admit(&mut rt, json!({ "k": "b" })) else {
        panic!("debounced");
    };
    assert_ne!(a.workflow_id, b.workflow_id);
    assert_eq!(debounce_rows(&rt), 2);
    clock.set(2_000);
    rt.run_until_idle().await.unwrap();
    assert_ne!(
        fired_run(&rt, &a.workflow_id),
        fired_run(&rt, &b.workflow_id)
    );
}

#[tokio::test]
async fn max_wait_cap_prevents_endless_deferral() {
    let (mut rt, clock) = runtime(&[capped_info()]);
    let Admission::Debounced(d) = rt
        .admit_start("capped", json!({ "k": "a" }), StartOptions::new())
        .unwrap()
    else {
        panic!("debounced");
    };
    assert_eq!(
        d.fire_at.as_millisecond(),
        T0 + 5_000,
        "max_wait caps the window"
    );
    clock.set(4_000);
    rt.admit_start("capped", json!({ "k": "a" }), StartOptions::new())
        .unwrap();
    clock.set(10_000);
    rt.run_until_idle().await.unwrap();
    let exec = rt
        .newest_run_of_key("capped", &d.workflow_id)
        .unwrap()
        .expect("the cap fires the run");
    assert_replays(&rt, exec, &[capped_info()]).await;
}

#[tokio::test]
async fn a_start_with_no_key_uses_the_normal_start_path() {
    let (mut rt, _clock) = runtime(&[debounced_info()]);
    let admission = admit(&mut rt, json!({ "other": 1 }));
    let Admission::Started(outcome) = admission else {
        panic!("an unkeyed start is not debounced: {admission:?}");
    };
    assert!(outcome.created);
    assert_eq!(debounce_rows(&rt), 0);
}

#[tokio::test]
async fn pending_starts_surface_the_pending_record() {
    let (mut rt, _clock) = runtime(&[debounced_info()]);
    admit(&mut rt, json!({ "k": "a" }));
    admit(&mut rt, json!({ "k": "a" }));
    let rows = rt.pending_starts().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].workflow_name, "debounced");
    assert_eq!(rows[0].key, "a");
    assert_eq!(rows[0].pending_count, 2);
    assert_eq!(
        rows[0].fire_at.map(jiff::Timestamp::as_millisecond),
        Some(T0 + 2_000)
    );
}

#[tokio::test]
async fn a_caller_workflow_id_is_the_id_of_the_fired_run() {
    let (mut rt, clock) = runtime(&[debounced_info()]);
    let first = rt
        .admit_start(
            "debounced",
            json!({ "k": "a" }),
            StartOptions::new().workflow_id("order-1"),
        )
        .unwrap();
    let Admission::Debounced(first) = first else {
        panic!("debounced");
    };
    assert_eq!(first.workflow_id, "order-1");
    let Admission::Debounced(second) = rt
        .admit_start(
            "debounced",
            json!({ "k": "a" }),
            StartOptions::new().workflow_id("order-2"),
        )
        .unwrap()
    else {
        panic!("debounced");
    };
    assert_eq!(second.workflow_id, "order-1", "the first id wins");
    clock.set(2_000);
    rt.run_until_idle().await.unwrap();
    let exec = fired_run(&rt, "order-1");
    assert_replays(&rt, exec, &[debounced_info()]).await;
}

#[tokio::test]
async fn a_plain_start_that_can_be_debounced_is_refused() {
    let (mut rt, _clock) = runtime(&[debounced_info()]);
    let err = rt
        .start_workflow("debounced", json!({ "k": "a" }))
        .unwrap_err();
    assert!(
        matches!(err, SqliteError::DeferrableStart { feature, .. } if feature == "debounce"),
        "{err:?}"
    );
    // An unkeyed input cannot be debounced, so it starts.
    rt.start_workflow("debounced", json!({ "other": 1 }))
        .unwrap();
}

#[tokio::test]
async fn a_pending_debounce_survives_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("debounce.db");
    let workflow_id = {
        let mut rt = SqliteRuntime::open(&path).unwrap();
        rt.register_workflow(&debounced_info());
        let Admission::Debounced(d) = admit(&mut rt, json!({ "k": "a" })) else {
            panic!("debounced");
        };
        d.workflow_id
    };
    let mut rt = SqliteRuntime::open(&path).unwrap();
    rt.register_workflow(&debounced_info());
    rt.set_clock(|| jiff::Timestamp::now() + jiff::SignedDuration::from_secs(3));
    rt.run_until_idle().await.unwrap();
    let exec = fired_run(&rt, &workflow_id);
    assert!(matches!(
        rt.outcome(exec).unwrap(),
        ExecutionOutcome::Completed(_)
    ));
}

#[tokio::test]
async fn signal_with_start_refuses_a_fresh_debounced_run_but_attaches() {
    let (mut rt, _clock) = runtime(&[debounced_info()]);
    let sws = |rt: &mut SqliteRuntime, id: &'static str, input: Value| {
        rt.signal_with_start(SignalWithStart {
            workflow_name: "debounced",
            workflow_id: id,
            input,
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            signal_name: "noop",
            signal_payload: json!(null),
            idempotency_key: None,
            tenant: None,
            queue: None,
            load_shed: false,
        })
    };
    let err = sws(&mut rt, "fresh", json!({ "k": "a" })).unwrap_err();
    assert!(
        matches!(err, SqliteError::DeferrableStart { feature, .. } if feature == "debounce"),
        "{err:?}"
    );
    assert!(
        rt.newest_run_of_key("debounced", "fresh")
            .unwrap()
            .is_none()
    );

    // An open run of the id gets the signal. The debounce does not apply.
    let open = rt
        .start_workflow_with_options(
            "debounced",
            json!({ "other": 1 }),
            StartOptions::new().workflow_id("open"),
        )
        .unwrap();
    let attached = sws(&mut rt, "open", json!({ "k": "a" })).unwrap();
    assert_eq!(attached.exec_id, open.exec_id);
    assert!(!attached.started_fresh);
}

#[tokio::test]
async fn a_quota_refusal_at_the_fire_holds_the_start_and_retries() {
    let (mut rt, clock) = runtime(&[debounced_quota_info()]);
    let metrics = Rejected::install(&mut rt);
    let admit = |rt: &mut SqliteRuntime| {
        rt.admit_start("debounced_quota", json!({ "k": "a" }), StartOptions::new())
            .unwrap()
    };
    let Admission::Debounced(first) = admit(&mut rt) else {
        panic!("debounced");
    };
    clock.set(1_000);
    rt.run_until_idle().await.unwrap();
    let incumbent = rt
        .newest_run_of_key("debounced_quota", &first.workflow_id)
        .unwrap()
        .expect("the first fire starts a run");

    let Admission::Debounced(second) = admit(&mut rt) else {
        panic!("debounced");
    };
    clock.set(2_000);
    rt.run_until_idle().await.unwrap();
    let held = rt.pending_starts().unwrap();
    assert_eq!(held.len(), 1, "the quota keeps the start held");
    assert_eq!(
        metrics.take(),
        rejected("debounced_quota", "active_executions"),
        "the refused fire counts once"
    );
    assert_eq!(
        held[0].fire_at.map(jiff::Timestamp::as_millisecond),
        Some(T0 + 7_000),
        "the start waits the Postgres backoff of 5 s"
    );
    assert!(
        rt.newest_run_of_key("debounced_quota", &second.workflow_id)
            .unwrap()
            .is_none()
    );

    rt.send_signal(incumbent, "go", json!(null)).unwrap();
    rt.run_until_blocked(incumbent).await.unwrap();
    clock.set(7_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(rt.pending_starts().unwrap().len(), 0);
    let exec = rt
        .newest_run_of_key("debounced_quota", &second.workflow_id)
        .unwrap()
        .expect("the retry starts the run once the slot is free");
    assert_eq!(
        metrics.take(),
        Vec::new(),
        "the admitted retry counts nothing"
    );
    rt.send_signal(exec, "go", json!(null)).unwrap();
    rt.run_until_blocked(exec).await.unwrap();
    assert_replays(&rt, incumbent, &[debounced_quota_info()]).await;
    assert_replays(&rt, exec, &[debounced_quota_info()]).await;
}

#[tokio::test]
async fn rows_of_an_unregistered_type_never_block_a_due_start() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("retired.db");
    {
        let mut rt = SqliteRuntime::open(&path).unwrap();
        rt.register_workflow(&retired_info());
        rt.set_clock(|| jiff::Timestamp::from_millisecond(T0).unwrap());
        for n in 0..150 {
            rt.admit_start("retired", json!({ "k": n }), StartOptions::new())
                .unwrap();
        }
    }
    let mut rt = SqliteRuntime::open(&path).unwrap();
    rt.register_workflow(&debounced_info());
    rt.set_clock(|| jiff::Timestamp::from_millisecond(T0 + 1).unwrap());
    let Admission::Debounced(d) = admit(&mut rt, json!({ "k": "a" })) else {
        panic!("debounced");
    };
    rt.set_clock(|| jiff::Timestamp::from_millisecond(T0 + 10_000).unwrap());
    rt.run_until_idle().await.unwrap();
    let exec = fired_run(&rt, &d.workflow_id);
    assert_replays(&rt, exec, &[debounced_info()]).await;
    assert_eq!(
        rt.pending_starts().unwrap().len(),
        150,
        "the rows of the unregistered type stay held"
    );
}

#[tokio::test]
async fn one_idle_call_drains_more_due_keys_than_one_scan_takes() {
    let (mut rt, clock) = runtime(&[debounced_info()]);
    let keys = usize::try_from(autumn_harvest::debounce::DEBOUNCE_FIRE_BATCH_SIZE).unwrap() + 5;
    for k in 0..keys {
        assert!(matches!(
            admit(&mut rt, json!({ "k": k })),
            Admission::Debounced { .. }
        ));
    }
    clock.set(2_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(debounce_rows(&rt), 0, "every due key fires in one call");
}
