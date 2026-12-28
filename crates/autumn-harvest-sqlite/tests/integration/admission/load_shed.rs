//! Load shedding on the `SQLite` runtime. Mirrors the shed checks of
//! `load_shed_localpg.rs` and the shed rule of `admit_fresh_start`.
//!
//! A start sheds only when its caller asks for it: the API routes set the
//! flag, and the engine never does. Only a start that creates a run sheds.
//! A start that attaches to a live run does not.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use autumn_harvest::admission_gate::GateScope;
use autumn_harvest::batch_start::{BatchStartItem, BatchStartItemStatus};
use autumn_harvest::fork_plan::WorkflowForkRequest;
use autumn_harvest::load_shed::{LoadShedConfig, LoadShedPolicy, LoadShedder};
use autumn_harvest::prelude::*;
use autumn_harvest::{UpdateId, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{
    Admission, BatchStartReport, BatchStartRequest, ExecutionFilter, PendingKind, SignalWithStart,
    SqliteError, SqliteRerunRequest, SqliteRuntime, StartOptions, UpdateWithStart,
};
use jiff::Timestamp;
use serde_json::{Value, json};

use super::{T0, assert_replays, file_runtime, runtime};

#[workflow]
async fn shed_plain(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// Waits for `go`, so it stays live. `add` admits one update.
#[workflow]
async fn shed_waiting(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.register_update_handler_no_validator("add", |input: Value| async move {
        Ok(json!({ "added": input }))
    });
    let _: Value = ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(input)
}

#[workflow(throttle(rate = "1/s", burst = 1, key = "input.k"))]
async fn shed_paced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[workflow(debounce(key = "input.k", window = "1s"))]
async fn shed_debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// Calls an activity on `payments` that no runtime of this file registers,
/// so its task stays pending.
#[workflow]
async fn shed_charge(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    ctx.execute_activity_raw("charge_card", input, "payments")
        .await
        .map_err(|e| e.to_string())
}

fn infos() -> Vec<WorkflowInfo> {
    vec![
        shed_plain_info(),
        shed_waiting_info(),
        shed_paced_info(),
        shed_debounced_info(),
        shed_charge_info(),
    ]
}

/// Records each `harvest.load_shed.rejected` sample.
#[derive(Default)]
struct ShedSpy(Mutex<Vec<String>>);

impl autumn_harvest::telemetry::MetricsRecorder for ShedSpy {
    fn record_load_shed_rejected(&self, queue: &str) {
        self.0.lock().unwrap().push(queue.to_owned());
    }
}

/// A shedder for `default`: trip at 60 s, clear below 10 s, retry after 7 s.
fn shedder() -> Arc<LoadShedder> {
    let policy = LoadShedPolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(10),
        Duration::from_secs(7),
    )
    .unwrap();
    let shedder = Arc::new(LoadShedder::new());
    shedder.configure(LoadShedConfig::new().queue("default", policy));
    shedder
}

/// A runtime whose `default` queue sheds, with its spy and its shedder.
fn shedding() -> (SqliteRuntime, super::Clock, Arc<ShedSpy>, Arc<LoadShedder>) {
    let (mut rt, clock) = runtime(&infos());
    let spy = Arc::new(ShedSpy::default());
    rt.set_metrics(spy.clone());
    let shedder = shedder();
    shedder.observe("default", 120.0, Instant::now());
    rt.set_load_shedder(Some(Arc::clone(&shedder)));
    (rt, clock, spy, shedder)
}

/// Assert that `result` is the Postgres shed refusal of `default`.
#[track_caller]
fn assert_shed<T: std::fmt::Debug>(result: Result<T, SqliteError>) {
    match result {
        Err(error @ SqliteError::LoadShed { .. }) => {
            assert_eq!(
                error.to_string(),
                "load shed on queue 'default': oldest pending task is 120s old; \
                 retry after 7s"
            );
        }
        other => panic!("expected a shed refusal, got {other:?}"),
    }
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

fn api() -> StartOptions {
    StartOptions::new().shed_on_load()
}

// ── The reader ───────────────────────────────────────────────────────────────

/// Mirrors `oldest_pending_ages` of the Postgres queue module: the age runs
/// from the due time of the oldest claimable task of each queue.
#[tokio::test]
async fn the_reader_reports_the_oldest_claimable_age_of_each_queue() {
    let dir = tempfile::tempdir().unwrap();
    let (mut rt, _clock, reader) = file_runtime(dir.path(), &infos());
    let exec = rt.start_workflow("shed_charge", json!(1)).unwrap();
    // The drive stores the task, then stops at the unregistered activity.
    let stopped = rt.run_until_blocked(exec).await;
    assert!(
        matches!(stopped, Err(SqliteError::UnregisteredActivity(_))),
        "{stopped:?}"
    );
    let queues = vec!["payments".to_owned(), "default".to_owned()];
    let at = Timestamp::from_millisecond(T0 + 90_000).unwrap();
    let ages = reader.oldest_pending_ages(at, &queues, &[]).unwrap();
    assert_eq!(ages.len(), 1, "an empty queue has no row: {ages:?}");
    assert_eq!(ages[0].0, "payments");
    assert!((ages[0].1 - 90.0).abs() < 1.0, "{ages:?}");

    let before = Timestamp::from_millisecond(T0 - 5_000).unwrap();
    let early = reader.oldest_pending_ages(before, &queues, &[]).unwrap();
    assert!(early.is_empty(), "a task that is not due yet has no age");

    rt.pause_workflow(exec, None, "ops").unwrap();
    let paused = reader.oldest_pending_ages(at, &queues, &[]).unwrap();
    assert!(paused.is_empty(), "a paused run holds its task: {paused:?}");
}

// ── The create paths ─────────────────────────────────────────────────────────

/// Mirrors `backlog_sheds_new_starts_and_clears_after_drain`: a plain and a
/// keyed API start shed while the queue sheds, and run once it clears.
#[tokio::test]
async fn a_plain_and_a_keyed_api_start_shed_until_the_queue_clears() {
    let (mut rt, _clock, spy, shedder) = shedding();
    assert_shed(rt.start_workflow_with_options("shed_plain", json!(1), api()));
    assert_shed(rt.start_workflow_with_options("shed_plain", json!(1), api().workflow_id("k")));
    assert_eq!(run_count(&rt, "shed_plain"), 0);
    assert_eq!(*spy.0.lock().unwrap(), ["default", "default"]);

    shedder.observe("default", 1.0, Instant::now());
    let exec = rt
        .start_workflow_with_options("shed_plain", json!(1), api().workflow_id("k"))
        .unwrap()
        .exec_id;
    rt.run_until_idle().await.unwrap();
    assert_replays(&rt, exec, &infos()).await;
}

/// The engine and the triggers never set the flag, so their starts run
/// while the queue sheds, as the Postgres internal producers do.
#[tokio::test]
async fn a_start_without_the_flag_never_sheds() {
    let (mut rt, _clock, spy, _shedder) = shedding();
    let exec = rt.start_workflow("shed_plain", json!(1)).unwrap();
    rt.start_workflow_with_options("shed_plain", json!(2), StartOptions::new())
        .unwrap();
    rt.run_until_idle().await.unwrap();
    assert_replays(&rt, exec, &infos()).await;
    assert!(spy.0.lock().unwrap().is_empty());
}

/// A queue with no policy and a runtime with no shedder never shed.
#[tokio::test]
async fn no_policy_never_sheds() {
    let (mut rt, _clock) = runtime(&infos());
    rt.start_workflow_with_options("shed_plain", json!(1), api())
        .unwrap();
    let shedder = shedder();
    shedder.observe("default", 120.0, Instant::now());
    rt.set_load_shedder(Some(shedder));
    let other = api().queue("other");
    rt.start_workflow_with_options("shed_plain", json!(2), other)
        .unwrap();
}

/// Mirrors the deferral point of the throttle: a shed start takes no token
/// and holds no row.
#[tokio::test]
async fn a_throttled_api_start_sheds_before_it_takes_a_token() {
    let (mut rt, _clock, _spy, _shedder) = shedding();
    let options = || api().workflow_id("t-1");
    assert_shed(rt.admit_start("shed_paced", json!({"k": "a"}), options()));
    let held = rt
        .pending_starts()
        .unwrap()
        .iter()
        .filter(|row| row.kind == PendingKind::Throttle)
        .count();
    assert_eq!(held, 0);
    let plain = StartOptions::new().workflow_id("t-1");
    let admitted = rt.admit_start("shed_paced", json!({"k": "a"}), plain);
    assert!(
        matches!(admitted, Ok(Admission::Started(_))),
        "{admitted:?}"
    );
}

/// A debounce arrival holds no run, so it does not shed, as on Postgres.
#[tokio::test]
async fn a_debounce_arrival_does_not_shed() {
    let (mut rt, _clock, _spy, _shedder) = shedding();
    let admitted = rt.admit_start("shed_debounced", json!({"k": "a"}), api());
    assert!(
        matches!(admitted, Ok(Admission::Debounced(_))),
        "{admitted:?}"
    );
}

fn item(id: &str) -> BatchStartItem {
    BatchStartItem {
        workflow_name: "shed_plain".to_string(),
        workflow_id: Some(id.to_string()),
        input: Some(json!(1)),
        search_attributes: None,
        idempotency_key: None,
        context_headers: None,
        priority: None,
        fairness_key: None,
    }
}

/// Mirrors the batch checks of the Postgres route. A best-effort batch
/// rejects each shed item. An atomic batch of shed items asks for a retry.
#[tokio::test]
async fn a_batch_rejects_each_shed_item() {
    let (mut rt, _clock, _spy, _shedder) = shedding();
    let report = rt
        .batch_start(&BatchStartRequest {
            items: vec![item("b-1"), item("b-2")],
            atomic: false,
        })
        .unwrap();
    let BatchStartReport::Results(results) = report else {
        panic!("{report:?}");
    };
    for result in &results {
        assert_eq!(result.status, BatchStartItemStatus::Rejected);
        assert_eq!(
            result.error.as_deref(),
            Some("load shed on queue 'default': oldest pending task is 120s old; retry after 7s")
        );
    }

    let report = rt
        .batch_start(&BatchStartRequest {
            items: vec![item("a-1"), item("a-2")],
            atomic: true,
        })
        .unwrap();
    let BatchStartReport::Rejected {
        message,
        rejected,
        retry_after_secs,
    } = report
    else {
        panic!("{report:?}");
    };
    assert_eq!(
        message,
        "2 of 2 items shed on queue 'default'; no executions inserted (atomic=true)"
    );
    assert_eq!(rejected.len(), 2);
    assert_eq!(retry_after_secs, Some(7));
    assert_eq!(run_count(&rt, "shed_plain"), 0);
}

/// Mirrors the gate-first order of the Postgres batch route. In an atomic
/// batch, an item that a gate and the shedder both refuse gets the gate
/// error. The batch then gets the conflict answer with no `Retry-After`,
/// so a caller does not retry an operator block.
#[tokio::test]
async fn an_atomic_batch_meets_the_gates_before_the_shedder() {
    let (mut rt, _clock, _spy, _shedder) = shedding();
    let gate = rt
        .create_admission_gate(
            &GateScope::WorkflowName("shed_plain".to_string()),
            "freeze",
            None,
            "ops",
            None,
        )
        .unwrap();
    let mut waiting = item("g-2");
    waiting.workflow_name = "shed_waiting".to_string();
    let report = rt
        .batch_start(&BatchStartRequest {
            items: vec![item("g-1"), waiting],
            atomic: true,
        })
        .unwrap();
    let BatchStartReport::Rejected {
        message,
        rejected,
        retry_after_secs,
    } = report
    else {
        panic!("{report:?}");
    };
    assert_eq!(
        message,
        "2 of 2 items blocked by admission gate; no executions inserted (atomic=true)"
    );
    assert_eq!(retry_after_secs, None);
    assert_eq!(rejected[0].index, 0);
    assert_eq!(
        rejected[0].error.as_deref(),
        Some(format!("admission blocked by gate {}: freeze", gate.id.0).as_str())
    );
    assert_eq!(rejected[1].index, 1);
    assert!(
        rejected[1]
            .error
            .as_deref()
            .is_some_and(|error| error.starts_with("load shed on queue 'default'")),
        "{rejected:?}"
    );
    assert_eq!(run_count(&rt, "shed_plain"), 0);
    assert_eq!(run_count(&rt, "shed_waiting"), 0);
}

/// Mirrors the idempotent bypass of the Postgres batch route. An atomic
/// batch item whose key has a live run admits no run, so it does not shed.
/// The batch reports the existing execution, not `429`.
#[tokio::test]
async fn an_atomic_batch_item_with_a_live_run_does_not_shed() {
    let (mut rt, _clock, _spy, _shedder) = shedding();
    let live = rt
        .start_workflow_with_reuse_policy(
            "shed_waiting",
            "live",
            json!(1),
            WorkflowIdReusePolicy::AllowDuplicate,
        )
        .unwrap()
        .exec_id;
    rt.run_until_idle().await.unwrap();
    let mut attach = item("live");
    attach.workflow_name = "shed_waiting".to_string();
    let report = rt
        .batch_start(&BatchStartRequest {
            items: vec![attach],
            atomic: true,
        })
        .unwrap();
    let BatchStartReport::Rejected {
        rejected,
        retry_after_secs,
        ..
    } = report
    else {
        panic!("{report:?}");
    };
    assert_eq!(retry_after_secs, None);
    assert_eq!(rejected.len(), 1);
    assert_eq!(
        rejected[0].execution_id.as_deref(),
        Some(live.to_string().as_str())
    );
    assert_eq!(run_count(&rt, "shed_waiting"), 1);
}

/// A rerun and a fork admit a fresh run, so they shed, as on Postgres.
#[tokio::test]
async fn a_rerun_and_a_fork_shed() {
    let (mut rt, _clock) = runtime(&infos());
    let source = rt.start_workflow("shed_plain", json!(1)).unwrap();
    rt.run_until_idle().await.unwrap();
    let shedder = shedder();
    shedder.observe("default", 120.0, Instant::now());
    rt.set_load_shedder(Some(Arc::clone(&shedder)));
    assert_shed(rt.rerun(source, SqliteRerunRequest::default()));
    assert_shed(rt.fork(source, WorkflowForkRequest::default()));
    assert_eq!(run_count(&rt, "shed_plain"), 1);

    shedder.observe("default", 1.0, Instant::now());
    let rerun = rt.rerun(source, SqliteRerunRequest::default()).unwrap();
    rt.run_until_idle().await.unwrap();
    assert_replays(&rt, rerun.exec_id, &infos()).await;
}

fn signal_with_start(workflow_id: &str) -> SignalWithStart<'_> {
    SignalWithStart {
        workflow_name: "shed_waiting",
        workflow_id,
        input: json!(1),
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        signal_name: "go",
        signal_payload: json!(true),
        idempotency_key: None,
        tenant: None,
        queue: None,
        load_shed: true,
    }
}

fn update_with_start(workflow_id: &str) -> UpdateWithStart<'_> {
    UpdateWithStart {
        workflow_name: "shed_waiting",
        workflow_id,
        input: json!(1),
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        update_name: "add",
        update_input: json!(2),
        update_id: UpdateId::new(),
        idempotency_key: None,
        tenant: None,
        queue: None,
        load_shed: true,
    }
}

/// Mirrors `other_start_routes_shed_fresh_creates`: a with-start call that
/// creates a run sheds. One that reaches a live run does not.
#[tokio::test]
async fn a_with_start_call_sheds_only_its_fresh_create() {
    let (mut rt, _clock, _spy, _shedder) = shedding();
    let live = rt
        .start_workflow_with_reuse_policy(
            "shed_waiting",
            "live",
            json!(1),
            WorkflowIdReusePolicy::AllowDuplicate,
        )
        .unwrap()
        .exec_id;
    rt.run_until_idle().await.unwrap();

    assert_shed(rt.signal_with_start(signal_with_start("fresh")));
    assert_shed(rt.update_with_start(update_with_start("fresh")).await);
    assert_eq!(run_count(&rt, "shed_waiting"), 1);

    // The update runs first: the signal ends the live run.
    let updated = rt.update_with_start(update_with_start("live")).await;
    assert!(updated.is_ok(), "{updated:?}");
    let signalled = rt.signal_with_start(signal_with_start("live")).unwrap();
    assert!(!signalled.started_fresh);
    assert_eq!(signalled.exec_id, live);
    rt.run_until_idle().await.unwrap();
    assert_replays(&rt, live, &infos()).await;
}
