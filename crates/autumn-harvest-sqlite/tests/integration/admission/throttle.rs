//! Start throttles. Mirrors `throttle_tests.rs` of the core crate.

#![allow(clippy::used_underscore_binding)]

use autumn_harvest::WorkflowIdReusePolicy;
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{
    Admission, ExecutionFilter, ExecutionOutcome, PendingKind, ScheduleTrigger, SignalWithStart,
    SqliteError, SqliteRuntime, StartOptions, ThrottleOverride,
};
use serde_json::{Value, json};

use super::{T0, assert_replays, runtime};

#[workflow(throttle(rate = "1/s", burst = 3, key = "input.k"))]
async fn paced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(throttle(rate = "1/s", burst = 1))]
async fn unkeyed(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(throttle(rate = "1/s", burst = 1, key = "input.k", schedule_to_start = "5s"))]
async fn expiring(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// Waits for `go`, so it stays active.
#[workflow(throttle(rate = "1/s", burst = 1, key = "input.k"))]
async fn waiting(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

#[workflow(throttle(rate = "1/h", burst = 1, key = "input.k"))]
async fn slow_keyed(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(throttle(rate = "1/s", burst = 1, key = "input.k"))]
async fn fast_keyed(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(throttle(rate = "1/h", burst = 1))]
async fn hourly(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(
    throttle(rate = "1/s", burst = 1, key = "input.k"),
    debounce(key = "input.k", window = "1s")
)]
async fn throttled_debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow]
async fn plain(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

fn admit_id(rt: &mut SqliteRuntime, name: &str, id: &str, input: Value) -> Admission {
    rt.admit_start(name, input, StartOptions::new().workflow_id(id))
        .unwrap()
}

fn throttle_rows(rt: &SqliteRuntime) -> usize {
    rt.pending_starts()
        .unwrap()
        .iter()
        .filter(|row| row.kind == PendingKind::Throttle)
        .count()
}

fn run_count(rt: &SqliteRuntime, name: &str) -> usize {
    rt.list_executions(&ExecutionFilter {
        workflow_name: Some(name.to_string()),
        ..ExecutionFilter::default()
    })
    .unwrap()
    .executions
    .len()
}

#[tokio::test]
async fn a_burst_paces_and_every_start_eventually_runs() {
    let (mut rt, clock) = runtime(&[paced_info()]);
    let mut started = 0;
    let mut deferred = 0;
    for n in 0..10 {
        match admit_id(
            &mut rt,
            "paced",
            &format!("p-{n}"),
            json!({ "k": "a", "n": n }),
        ) {
            Admission::Started(outcome) => {
                assert!(outcome.created);
                started += 1;
            }
            Admission::Throttled(t) => {
                assert!(t.fresh);
                assert_eq!(t.throttle_key, "a");
                deferred += 1;
            }
            other => panic!("unexpected admission {other:?}"),
        }
    }
    assert_eq!((started, deferred), (3, 7), "the burst admits three");
    rt.run_until_idle().await.unwrap();
    assert_eq!(run_count(&rt, "paced"), 3, "no token is left");
    assert_eq!(
        rt.next_wake_at().unwrap(),
        Some(T0 + 1_000),
        "one token refills"
    );

    let mut seconds = 0;
    while throttle_rows(&rt) > 0 {
        seconds += 1;
        assert!(
            seconds <= 7,
            "every deferred start fires within seven seconds"
        );
        let before = run_count(&rt, "paced");
        clock.set(seconds * 1_000);
        rt.run_until_idle().await.unwrap();
        assert_eq!(
            run_count(&rt, "paced"),
            before + 1,
            "one token fires one start"
        );
    }
    assert_eq!(run_count(&rt, "paced"), 10);
    let exec = rt.newest_run_of_key("paced", "p-9").unwrap().unwrap();
    assert!(matches!(
        rt.outcome(exec).unwrap(),
        ExecutionOutcome::Completed(_)
    ));
    assert_replays(&rt, exec, &[paced_info()]).await;
}

#[tokio::test]
async fn deferred_starts_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("throttle.db");
    {
        let mut rt = SqliteRuntime::open(&path).unwrap();
        rt.register_workflow(&unkeyed_info());
        admit_id(&mut rt, "unkeyed", "u-1", json!(1));
        let second = admit_id(&mut rt, "unkeyed", "u-2", json!(2));
        assert!(matches!(second, Admission::Throttled(_)), "{second:?}");
    }
    let mut rt = SqliteRuntime::open(&path).unwrap();
    rt.register_workflow(&unkeyed_info());
    rt.set_clock(|| jiff::Timestamp::now() + jiff::SignedDuration::from_secs(5));
    rt.run_until_idle().await.unwrap();
    assert!(rt.newest_run_of_key("unkeyed", "u-2").unwrap().is_some());
}

#[tokio::test]
async fn an_unkeyed_throttle_shares_one_bucket() {
    let (mut rt, _clock) = runtime(&[unkeyed_info()]);
    assert!(matches!(
        admit_id(&mut rt, "unkeyed", "a", json!(1)),
        Admission::Started(_)
    ));
    let Admission::Throttled(t) = admit_id(&mut rt, "unkeyed", "b", json!(2)) else {
        panic!("the second start waits for a token");
    };
    assert_eq!(t.throttle_key, "");
    assert_eq!(t.deferred_at.as_millisecond(), T0);
}

#[tokio::test]
async fn independent_keys_throttle_independently() {
    let (mut rt, _clock) = runtime(&[expiring_info()]);
    assert!(matches!(
        admit_id(&mut rt, "expiring", "a", json!({ "k": "a" })),
        Admission::Started(_)
    ));
    assert!(matches!(
        admit_id(&mut rt, "expiring", "b", json!({ "k": "b" })),
        Admission::Started(_)
    ));
    assert!(matches!(
        admit_id(&mut rt, "expiring", "c", json!({ "k": "a" })),
        Admission::Throttled(_)
    ));
}

#[tokio::test]
async fn a_retry_with_the_same_workflow_id_keeps_one_pending_row() {
    let (mut rt, _clock) = runtime(&[unkeyed_info()]);
    admit_id(&mut rt, "unkeyed", "a", json!(1));
    let Admission::Throttled(first) = admit_id(&mut rt, "unkeyed", "b", json!(2)) else {
        panic!("throttled");
    };
    assert!(first.fresh);
    let Admission::Throttled(retry) = admit_id(&mut rt, "unkeyed", "b", json!(2)) else {
        panic!("throttled");
    };
    assert!(!retry.fresh, "a retry finds its pending row");
    assert_eq!(throttle_rows(&rt), 1);
}

#[tokio::test]
async fn a_deferred_start_past_schedule_to_start_is_dropped() {
    let (mut rt, clock) = runtime(&[expiring_info()]);
    admit_id(&mut rt, "expiring", "a", json!({ "k": "a" }));
    let Admission::Throttled(_) = admit_id(&mut rt, "expiring", "b", json!({ "k": "a" })) else {
        panic!("throttled");
    };
    clock.set(5_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(throttle_rows(&rt), 0, "the expired row is dropped");
    assert!(rt.newest_run_of_key("expiring", "b").unwrap().is_none());
}

#[tokio::test]
async fn reject_duplicate_bypasses_the_throttle_for_an_active_run() {
    let (mut rt, _clock) = runtime(&[waiting_info()]);
    admit_id(&mut rt, "waiting", "w", json!({ "k": "a" }));
    let err = rt
        .admit_start(
            "waiting",
            json!({ "k": "a" }),
            StartOptions::new()
                .workflow_id("w")
                .reuse_policy(WorkflowIdReusePolicy::RejectDuplicate),
        )
        .unwrap_err();
    assert!(matches!(err, SqliteError::AlreadyExists { .. }), "{err:?}");
    assert_eq!(throttle_rows(&rt), 0, "a bypass writes no pending row");
    let attach = admit_id(&mut rt, "waiting", "w", json!({ "k": "a" }));
    assert!(
        matches!(attach, Admission::Started(ref o) if !o.created),
        "an attach takes no token: {attach:?}"
    );
}

#[tokio::test]
async fn terminate_if_running_never_bypasses() {
    let (mut rt, _clock) = runtime(&[waiting_info()]);
    admit_id(&mut rt, "waiting", "w", json!({ "k": "a" }));
    let admission = rt
        .admit_start(
            "waiting",
            json!({ "k": "a" }),
            StartOptions::new()
                .workflow_id("w")
                .reuse_policy(WorkflowIdReusePolicy::TerminateIfRunning),
        )
        .unwrap();
    assert!(
        matches!(admission, Admission::Throttled(_)),
        "{admission:?}"
    );
}

#[tokio::test]
async fn a_fire_that_finds_its_run_refunds_the_token() {
    let (mut rt, clock) = runtime(&[unkeyed_info()]);
    admit_id(&mut rt, "unkeyed", "a", json!(1));
    let Admission::Throttled(_) = rt
        .admit_start(
            "unkeyed",
            json!(2),
            StartOptions::new()
                .workflow_id("b")
                .reuse_policy(WorkflowIdReusePolicy::RejectDuplicate),
        )
        .unwrap()
    else {
        panic!("throttled");
    };
    // Signal-with-start does not consult the throttle, as on Postgres.
    rt.signal_with_start(SignalWithStart {
        workflow_name: "unkeyed",
        workflow_id: "b",
        input: json!(2),
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        signal_name: "noop",
        signal_payload: json!(null),
        idempotency_key: None,
        tenant: None,
        queue: None,
        load_shed: false,
    })
    .unwrap();
    clock.set(1_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(
        throttle_rows(&rt),
        0,
        "the fire drops a row whose run exists"
    );
    let next = admit_id(&mut rt, "unkeyed", "c", json!(3));
    assert!(
        matches!(next, Admission::Started(_)),
        "the refunded token admits the next start: {next:?}"
    );
}

#[tokio::test]
async fn a_plain_start_that_can_be_throttled_is_refused() {
    let (mut rt, _clock) = runtime(&[unkeyed_info()]);
    let err = rt.start_workflow("unkeyed", json!(1)).unwrap_err();
    assert!(
        matches!(err, SqliteError::DeferrableStart { feature, .. } if feature == "throttle"),
        "{err:?}"
    );
}

#[tokio::test]
async fn an_oversized_throttle_key_is_refused() {
    let (mut rt, _clock) = runtime(&[paced_info()]);
    let key = "k".repeat(autumn_harvest::throttle::THROTTLE_KEY_MAX_BYTES + 1);
    let err = rt
        .admit_start("paced", json!({ "k": key }), StartOptions::new())
        .unwrap_err();
    assert!(matches!(err, SqliteError::InvalidAdmission(_)), "{err:?}");
    assert_eq!(throttle_rows(&rt), 0);
    assert_eq!(run_count(&rt, "paced"), 0);
}

#[tokio::test]
async fn a_throttle_and_a_debounce_are_mutually_exclusive() {
    let (mut rt, _clock) = runtime(&[throttled_debounced_info()]);
    let err = rt
        .admit_start(
            "throttled_debounced",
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
async fn a_schedule_slot_takes_a_token_and_waits_for_one() {
    let (mut rt, clock) = runtime(&[hourly_info()]);
    assert!(matches!(
        admit_id(&mut rt, "hourly", "manual", json!(1)),
        Admission::Started(_)
    ));
    // Let the manual run end first. An active run of the type fills the run
    // limit of the schedule (issue #2951).
    rt.run_until_idle().await.unwrap();
    let schedule = WorkflowSchedule::new(
        "hourly",
        Schedule::Interval(std::time::Duration::from_secs(60)),
    )
    .with_input(json!("slot"));
    rt.upsert_schedule(&schedule).unwrap();
    let slot = rt
        .next_wake_at()
        .unwrap()
        .expect("the first slot is due later");
    clock.set(slot - T0);
    rt.run_until_idle().await.unwrap();
    assert_eq!(run_count(&rt, "hourly"), 1, "the slot waits for a token");
    assert_eq!(throttle_rows(&rt), 1, "the slot is held in order");

    clock.set(3_600_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(throttle_rows(&rt), 0);
    let page = rt
        .list_executions(&ExecutionFilter {
            workflow_name: Some("hourly".to_string()),
            ..ExecutionFilter::default()
        })
        .unwrap();
    assert_eq!(page.executions.len(), 2, "the held slot starts its run");
    for run in &page.executions {
        let exec: autumn_harvest::ExecutionId = run.exec_id.value().unwrap().parse().unwrap();
        assert_replays(&rt, exec, &[hourly_info()]).await;
    }
}

#[tokio::test]
async fn a_held_slot_counts_toward_the_run_limit_of_its_schedule() {
    let (mut rt, clock) = runtime(&[hourly_info()]);
    assert!(matches!(
        admit_id(&mut rt, "hourly", "manual", json!(1)),
        Admission::Started(_)
    ));
    // Let the manual run end first. An active run of the type fills the run
    // limit of the schedule (issue #2951).
    rt.run_until_idle().await.unwrap();
    let schedule = WorkflowSchedule::new(
        "hourly",
        Schedule::Interval(std::time::Duration::from_secs(60)),
    )
    .with_input(json!("slot"));
    rt.upsert_schedule(&schedule).unwrap();
    for _ in 0..3 {
        let slot = rt.next_wake_at().unwrap().expect("a slot is due later");
        clock.set(slot - T0);
        rt.run_until_idle().await.unwrap();
    }
    assert_eq!(
        throttle_rows(&rt),
        1,
        "a held slot fills the one run of the schedule, so later slots are dropped"
    );

    clock.set(3_600_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(throttle_rows(&rt), 0);
    assert_eq!(run_count(&rt, "hourly"), 2, "only the held slot starts");
}

#[tokio::test]
async fn a_manual_trigger_takes_a_token_and_waits_for_one() {
    let (mut rt, clock) = runtime(&[hourly_info()]);
    let schedule = WorkflowSchedule::new(
        "hourly",
        Schedule::Interval(std::time::Duration::from_secs(60)),
    )
    .with_input(json!("slot"));
    rt.upsert_schedule(&schedule).unwrap();
    let allow_all = Some(OverlapPolicy::AllowAll);
    assert!(matches!(
        rt.trigger_schedule("hourly", false, allow_all).unwrap(),
        ScheduleTrigger::Fired { .. }
    ));
    let ScheduleTrigger::Deferred { workflow_id } =
        rt.trigger_schedule("hourly", false, allow_all).unwrap()
    else {
        panic!("an empty bucket holds the trigger");
    };
    assert_eq!(
        run_count(&rt, "hourly"),
        1,
        "the held trigger starts no run"
    );
    assert_eq!(throttle_rows(&rt), 1);

    clock.set(3_600_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(throttle_rows(&rt), 0);
    let page = rt
        .list_executions(&ExecutionFilter {
            workflow_name: Some("hourly".to_string()),
            ..ExecutionFilter::default()
        })
        .unwrap();
    assert_eq!(page.executions.len(), 2, "the held trigger starts its run");
    assert!(
        page.executions
            .iter()
            .any(|run| run.workflow_id.value() == Some(&workflow_id)),
        "the run keeps the id of the trigger"
    );
    for run in &page.executions {
        let exec: autumn_harvest::ExecutionId = run.exec_id.value().unwrap().parse().unwrap();
        assert_replays(&rt, exec, &[hourly_info()]).await;
    }
}

#[tokio::test]
async fn exhausted_buckets_never_block_a_bucket_with_a_token() {
    let (mut rt, clock) = runtime(&[slow_keyed_info(), fast_keyed_info()]);
    // Ten exhausted buckets hold ten old rows each. They fill a scan of 100.
    for key in 0..10 {
        for n in 0..11 {
            rt.admit_start(
                "slow_keyed",
                json!({ "k": key, "n": n }),
                StartOptions::new(),
            )
            .unwrap();
        }
    }
    clock.set(1);
    admit_id(&mut rt, "fast_keyed", "f-1", json!({ "k": "f" }));
    let Admission::Throttled(_) = admit_id(&mut rt, "fast_keyed", "f-2", json!({ "k": "f" }))
    else {
        panic!("throttled");
    };
    clock.set(1_001);
    rt.run_until_idle().await.unwrap();
    let exec = rt
        .newest_run_of_key("fast_keyed", "f-2")
        .unwrap()
        .expect("the bucket with a token fires its row");
    assert_replays(&rt, exec, &[fast_keyed_info()]).await;
    assert_eq!(throttle_rows(&rt), 100, "the exhausted rows stay held");
}

/// An override of `rate` tokens per second, or of `burst`, for `ttl_secs`.
const fn pacing(rate: Option<f64>, burst: Option<f64>, ttl_secs: u64) -> ThrottleOverride {
    ThrottleOverride {
        refill_per_sec: rate,
        burst,
        ttl: std::time::Duration::from_secs(ttl_secs),
    }
}

#[tokio::test]
async fn an_override_slows_the_rate_and_the_wake_follows_it() {
    let (mut rt, clock) = runtime(&[unkeyed_info()]);
    assert!(matches!(
        admit_id(&mut rt, "unkeyed", "u-0", json!(0)),
        Admission::Started(_)
    ));
    assert!(matches!(
        admit_id(&mut rt, "unkeyed", "u-1", json!(1)),
        Admission::Throttled(_)
    ));
    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 1_000));

    let bucket = rt
        .set_throttle_override("unkeyed", pacing(Some(0.1), None, 30))
        .unwrap();

    assert_eq!(bucket.override_refill_rate, Some(0.1));
    let wake = rt.next_wake_at().unwrap().unwrap();
    assert!((T0 + 9_999..=T0 + 10_001).contains(&wake), "{wake}");
    clock.set(1_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(
        run_count(&rt, "unkeyed"),
        1,
        "the slower rate holds the start"
    );
    clock.set(10_001);
    rt.run_until_idle().await.unwrap();
    assert_eq!(run_count(&rt, "unkeyed"), 2);
}

#[tokio::test]
async fn an_override_raises_the_pace_until_it_expires() {
    let (mut rt, clock) = runtime(&[hourly_info()]);
    admit_id(&mut rt, "hourly", "h-0", json!(0));
    assert!(matches!(
        admit_id(&mut rt, "hourly", "h-1", json!(1)),
        Admission::Throttled(_)
    ));

    rt.set_throttle_override("hourly", pacing(Some(1.0), None, 60))
        .unwrap();

    assert_eq!(rt.next_wake_at().unwrap(), Some(T0 + 1_000));
    clock.set(1_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(
        run_count(&rt, "hourly"),
        2,
        "the override paced the held start"
    );
    clock.set(70_000);
    assert!(
        matches!(
            admit_id(&mut rt, "hourly", "h-2", json!(2)),
            Admission::Throttled(_)
        ),
        "the declared pace returns when the override ends"
    );
    let wake = rt.next_wake_at().unwrap().unwrap();
    assert!(wake > T0 + 3_000_000, "{wake}");
}

#[tokio::test]
async fn the_end_of_an_override_is_a_wake_for_a_held_start() {
    let (mut rt, clock) = runtime(&[unkeyed_info()]);
    admit_id(&mut rt, "unkeyed", "u-0", json!(0));
    admit_id(&mut rt, "unkeyed", "u-1", json!(1));

    rt.set_throttle_override("unkeyed", pacing(Some(1.0 / 3_600.0), None, 5))
        .unwrap();

    assert_eq!(
        rt.next_wake_at().unwrap(),
        Some(T0 + 5_000),
        "the declared rate returns at the end"
    );
    clock.set(5_000);
    rt.run_until_idle().await.unwrap();
    assert_eq!(run_count(&rt, "unkeyed"), 2);
}

#[tokio::test]
async fn clearing_an_override_caps_the_balance_at_the_declared_burst() {
    let (mut rt, _clock) = runtime(&[unkeyed_info()]);
    let raised = rt
        .set_throttle_override("unkeyed", pacing(None, Some(5.0), 60))
        .unwrap();
    assert_eq!(raised.override_burst, Some(5.0));

    let cleared = rt.clear_throttle_override("unkeyed").unwrap().unwrap();

    assert_eq!(
        (cleared.override_burst, cleared.override_expires_at),
        (None, None)
    );
    assert!(matches!(
        admit_id(&mut rt, "unkeyed", "u-0", json!(0)),
        Admission::Started(_)
    ));
    assert!(
        matches!(
            admit_id(&mut rt, "unkeyed", "u-1", json!(1)),
            Admission::Throttled(_)
        ),
        "the burst of five did not survive the clear"
    );
}

#[tokio::test]
async fn clearing_an_override_of_a_bucket_that_does_not_exist_is_a_no_op() {
    let (mut rt, _clock) = runtime(&[unkeyed_info()]);

    assert_eq!(rt.clear_throttle_override("unkeyed").unwrap(), None);
}

#[tokio::test]
async fn an_override_is_refused_as_postgres_refuses_it() {
    let (mut rt, _clock) = runtime(&[unkeyed_info(), paced_info(), plain_info()]);
    let refused = |rt: &mut SqliteRuntime, name: &str, over: ThrottleOverride| {
        rt.set_throttle_override(name, over).unwrap_err()
    };

    assert!(matches!(
        refused(&mut rt, "missing", pacing(Some(1.0), None, 60)),
        SqliteError::UnknownWorkflow(_)
    ));
    for (name, over, words) in [
        (
            "plain",
            pacing(Some(1.0), None, 60),
            "no declared start throttle",
        ),
        ("paced", pacing(Some(1.0), None, 60), "dynamic per-key"),
        ("unkeyed", pacing(Some(0.0), None, 60), "refill_per_sec"),
        ("unkeyed", pacing(None, Some(0.5), 60), "burst"),
        ("unkeyed", pacing(None, None, 60), "at least one"),
        ("unkeyed", pacing(Some(1.0), None, 0), "greater than zero"),
        ("unkeyed", pacing(Some(1.0), None, 86_401), "server cap"),
    ] {
        let SqliteError::InvalidAdmission(message) = refused(&mut rt, name, over) else {
            panic!("{name}: {over:?} is an invalid admission");
        };
        assert!(message.contains(words), "{message}");
    }
    assert!(matches!(
        rt.clear_throttle_override("paced").unwrap_err(),
        SqliteError::InvalidAdmission(_)
    ));
}
