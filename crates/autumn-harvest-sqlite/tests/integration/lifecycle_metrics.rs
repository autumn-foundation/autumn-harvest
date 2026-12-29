//! The saga, debounce, panic, breaker, payload, dead-letter, history and
//! retry metrics that the `SQLite` runtime records.
//!
//! The Postgres engine records each of them at one step:
//!
//! - A saga unwind records `harvest.saga.compensated`, and an unwind with a
//!   failed compensation records `harvest.saga.compensation_failed`.
//! - A debounced admission records `harvest.workflow.debounced`. Its fire
//!   records `harvest.workflow.debounce_fired` and an exempt gate bypass.
//! - A contained activity panic and a contained workflow panic each record
//!   their panic counter once for each entry.
//! - A breaker that trips or closes records its transition. An open `Defer`
//!   breaker records each deferral.
//! - An offloaded payload field records `harvest.payload.offloaded`.
//! - The dead-letter sampler records `harvest.dlq.entries` for each shard.
//! - A decision that ends a run records `harvest.workflow.history_size`. A
//!   timeout seal and a cancel seal record none.
//! - A requeued activity retry records `harvest.activity.retries`.
//!
//! This runtime records the same calls on the recorder of `set_metrics`.
//! Each run here starts on the queue `default`, so each `queue` label is
//! `default`. The `queue_labels` suite covers a run on another queue.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` or `#[activity]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::failure::ActivityFailure;
use autumn_harvest::payload_store::{
    PayloadOffloader, PayloadStore, PayloadStoreError, PayloadStoreFuture,
};
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::{MetricsRecorder, NoOpMetrics};
use autumn_harvest_sqlite::{Admission, RunState, SqliteError, SqliteRuntime, StartOptions};
use jiff::Timestamp;
use serde_json::{Value, json};

use super::dispatch_support::end_breaker_cooldown;

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;

/// The interval of the Postgres gauge samplers, in milliseconds.
const GAUGE_INTERVAL_MS: i64 = 15_000;

#[activity]
async fn lm_reserve(_ctx: &ActivityContext, _n: Value) -> Result<Value, String> {
    Ok(json!("seat"))
}

#[activity]
async fn lm_release(_ctx: &ActivityContext, _booking: Value) -> Result<Value, String> {
    Ok(Value::Null)
}

#[activity]
async fn lm_release_broken(_ctx: &ActivityContext, _booking: Value) -> Result<Value, String> {
    Err(ActivityFailure::non_retryable("Down", "the release failed").into_error_payload())
}

/// Books a seat, then fails. The unwind releases the seat with `release`.
async fn trip(ctx: &WorkflowContext, release: &'static str) -> Result<Value, String> {
    let mut saga = Saga::new(ctx);
    saga.step(
        || async {
            ctx.execute_activity_raw("lm_reserve", Value::Null, "default")
                .await
        },
        move |booking: Value| async move {
            ctx.execute_activity_raw(release, booking, "default")
                .await
                .map(|_| ())
        },
    )
    .await
    .map_err(|e| e.to_string())?;
    saga.step(
        || async {
            Err::<Value, _>(HarvestError::workflow_failed_untyped(
                "lm_trip",
                "tour sold out",
            ))
        },
        |_: Value| async { Ok::<_, HarvestError>(()) },
    )
    .await
    .map_err(|e| e.to_string())?;
    Ok(Value::Null)
}

/// A saga whose compensation succeeds.
#[workflow]
async fn lm_trip(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    trip(ctx, "lm_release").await
}

/// A saga whose compensation fails.
#[workflow]
async fn lm_trip_broken(ctx: &WorkflowContext, _n: i64) -> Result<Value, String> {
    trip(ctx, "lm_release_broken").await
}

/// A start that a two-second debounce holds.
#[workflow(debounce(key = "input.k", window = "2s"))]
async fn lm_debounced(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// An activity that panics on each attempt. It has three attempts.
#[activity(retry = RetryPolicy::fixed(3, Duration::ZERO))]
async fn lm_boom(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    panic!("the activity panics")
}

/// Runs `lm_boom` and reports its failure as a result.
#[workflow]
async fn lm_boom_flow(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&lm_boom_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(e) => Ok(format!("failed: {e}")),
    }
}

/// A local activity that panics on each attempt. It has two attempts.
#[activity(local = true, retry = RetryPolicy::fixed(2, Duration::ZERO))]
async fn lm_local_boom(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    panic!("the local activity panics")
}

/// Runs `lm_local_boom` and reports its failure as a result.
#[workflow]
async fn lm_local_boom_flow(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx
        .execute_local_activity::<_, i64>(&lm_local_boom_info(), n)
        .await
    {
        Ok(v) => Ok(format!("completed {v}")),
        Err(e) => Ok(format!("failed: {e}")),
    }
}

/// A workflow body that panics on each cycle.
#[workflow]
async fn lm_panics(_ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    panic!("the workflow panics")
}

/// An activity with a breaker that trips after two failures. An open
/// breaker defers the next task.
#[activity(circuit_breaker = CircuitBreakerPolicy::new(
    2,
    Duration::from_secs(30),
    Duration::from_secs(60)
))]
async fn lm_charge(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs `lm_charge` and reports its failure as a result.
#[workflow]
async fn lm_charge_flow(ctx: &WorkflowContext, n: i64) -> Result<String, String> {
    match ctx.execute_activity::<_, i64>(&lm_charge_info(), n).await {
        Ok(v) => Ok(format!("completed {v}")),
        Err(e) => Ok(format!("failed: {e}")),
    }
}

/// Echoes its input.
#[activity]
async fn lm_echo(_ctx: &ActivityContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Runs `lm_echo`, then waits on a one-second timer.
#[workflow]
async fn lm_flow(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let out: Value = ctx
        .execute_activity(&lm_echo_info(), input)
        .await
        .map_err(|e| e.to_string())?;
    ctx.timer("nap", 1).await.map_err(|e| e.to_string())?;
    Ok(out)
}

/// Phase 0 continues as new at once. Phase 1 completes.
#[workflow]
async fn lm_looper(ctx: &WorkflowContext, phase: i64) -> Result<i64, String> {
    if phase == 0 {
        ctx.continue_as_new(json!(1))
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(phase)
}

/// Returns its input.
#[workflow]
async fn lm_echo_flow(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// Completes at once.
#[workflow]
async fn lm_tick(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Waits for `go` and has a one-second execution timeout.
#[workflow(execution_timeout = "1s")]
async fn lm_bounded(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Waits for `go`, with no deadline.
#[workflow]
async fn lm_waiter(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Always fails. The run retries once, ten seconds later.
#[workflow(retry = RetryPolicy::fixed(2, Duration::from_secs(10)))]
async fn lm_retried(_ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    Err("broken".to_owned())
}

/// An activity that fails on each attempt. It has three attempts.
#[activity(retry = RetryPolicy::fixed(3, Duration::ZERO))]
async fn lm_flaky(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    Err("the downstream is down".to_owned())
}

/// An activity that fails with a non-retryable failure. It has three
/// attempts.
#[activity(retry = RetryPolicy::fixed(3, Duration::ZERO))]
async fn lm_fatal(_ctx: &ActivityContext, _n: i64) -> Result<i64, String> {
    Err(ActivityFailure::non_retryable("Fatal", "unrecoverable").into_error_payload())
}

/// Runs `lm_flaky`, then `lm_fatal`, and reports each failure.
#[workflow]
async fn lm_retry_flow(ctx: &WorkflowContext, n: i64) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    for info in [lm_flaky_info(), lm_fatal_info()] {
        match ctx.execute_activity::<_, i64>(&info, n).await {
            Ok(v) => out.push(format!("completed {v}")),
            Err(e) => out.push(format!("failed: {e}")),
        }
    }
    Ok(out)
}

/// One recorded call, in a form that a test compares.
#[derive(Debug, Clone, PartialEq)]
enum Call {
    SagaCompensated(String, String),
    SagaFailed(String, String),
    Debounced(String),
    DebounceFired(String, String),
    Bypassed(String),
    ActivityPanic(String, String),
    WorkflowPanic(String, String),
    Tripped(String),
    Closed(String),
    Deferred(String),
    Offloaded(String, String, u64),
    DlqEntries(u16, u64),
    HistorySize(String, u64),
    Retried(String, String),
}

/// Records each call of this slice.
#[derive(Default)]
struct Spy(Mutex<Vec<Call>>);

impl Spy {
    fn push(&self, call: Call) {
        self.0.lock().unwrap().push(call);
    }

    fn calls(&self) -> Vec<Call> {
        self.0.lock().unwrap().clone()
    }

    fn clear(&self) {
        self.0.lock().unwrap().clear();
    }

    fn select(&self, keep: impl Fn(&Call) -> bool) -> Vec<Call> {
        self.calls().into_iter().filter(|c| keep(c)).collect()
    }
}

impl MetricsRecorder for Spy {
    fn record_saga_compensated(&self, workflow_name: &str, queue: &str) {
        self.push(Call::SagaCompensated(
            workflow_name.to_owned(),
            queue.to_owned(),
        ));
    }

    fn record_saga_compensation_failed(&self, workflow_name: &str, queue: &str) {
        self.push(Call::SagaFailed(workflow_name.to_owned(), queue.to_owned()));
    }

    fn record_workflow_debounced(&self, workflow_name: &str) {
        self.push(Call::Debounced(workflow_name.to_owned()));
    }

    fn record_debounce_fired(&self, workflow_name: &str, queue: &str) {
        self.push(Call::DebounceFired(
            workflow_name.to_owned(),
            queue.to_owned(),
        ));
    }

    fn record_admission_bypassed(&self, producer: &str) {
        self.push(Call::Bypassed(producer.to_owned()));
    }

    fn record_activity_panic(&self, activity_name: &str, queue: &str) {
        self.push(Call::ActivityPanic(
            activity_name.to_owned(),
            queue.to_owned(),
        ));
    }

    fn record_workflow_panic(&self, workflow_name: &str, queue: &str) {
        self.push(Call::WorkflowPanic(
            workflow_name.to_owned(),
            queue.to_owned(),
        ));
    }

    fn record_circuit_tripped(&self, activity_name: &str) {
        self.push(Call::Tripped(activity_name.to_owned()));
    }

    fn record_circuit_closed(&self, activity_name: &str) {
        self.push(Call::Closed(activity_name.to_owned()));
    }

    fn record_circuit_deferred(&self, activity_name: &str) {
        self.push(Call::Deferred(activity_name.to_owned()));
    }

    fn record_payload_offloaded(&self, field: &str, store_id: &str, byte_len: u64) {
        self.push(Call::Offloaded(
            field.to_owned(),
            store_id.to_owned(),
            byte_len,
        ));
    }

    fn record_dlq_entries(&self, shard: u16, depth: u64) {
        self.push(Call::DlqEntries(shard, depth));
    }

    fn record_workflow_history_size(&self, workflow_name: &str, event_count: u64) {
        self.push(Call::HistorySize(workflow_name.to_owned(), event_count));
    }

    fn record_activity_retried(&self, activity_name: &str, queue: &str) {
        self.push(Call::Retried(activity_name.to_owned(), queue.to_owned()));
    }
}

/// A runtime on a file, with its clock in epoch milliseconds.
struct Fixture {
    _dir: tempfile::TempDir,
    clock: Arc<AtomicI64>,
    spy: Arc<Spy>,
    rt: SqliteRuntime,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = SqliteRuntime::open(dir.path().join("lm.db")).unwrap();
        for info in [
            lm_trip_info(),
            lm_trip_broken_info(),
            lm_debounced_info(),
            lm_boom_flow_info(),
            lm_local_boom_flow_info(),
            lm_panics_info(),
            lm_charge_flow_info(),
            lm_flow_info(),
            lm_looper_info(),
            lm_tick_info(),
            lm_echo_flow_info(),
            lm_retry_flow_info(),
            lm_bounded_info(),
            lm_waiter_info(),
            lm_retried_info(),
        ] {
            rt.register_workflow(&info);
        }
        for info in [
            lm_reserve_info(),
            lm_release_info(),
            lm_release_broken_info(),
            lm_boom_info(),
            lm_local_boom_info(),
            lm_echo_info(),
            lm_flaky_info(),
            lm_fatal_info(),
        ] {
            rt.register_activity(&info);
        }
        let clock = Arc::new(AtomicI64::new(T0));
        let ticks = clock.clone();
        rt.set_clock(move || Timestamp::from_millisecond(ticks.load(Ordering::SeqCst)).unwrap());
        let spy = Arc::new(Spy::default());
        rt.set_metrics(spy.clone());
        Self {
            _dir: dir,
            clock,
            spy,
            rt,
        }
    }

    fn now(&self) -> Timestamp {
        Timestamp::from_millisecond(self.clock.load(Ordering::SeqCst)).unwrap()
    }

    fn advance(&self, ms: i64) {
        self.clock.fetch_add(ms, Ordering::SeqCst);
    }
}

// ── Sagas ────────────────────────────────────────────────────────────────────

/// An unwind whose compensations succeed records the compensated counter
/// once, with the workflow and its queue. It mirrors
/// `worker_saga_unwind_emits_compensated_counter_exactly_once_across_decision_cycles`.
#[tokio::test]
async fn a_saga_unwind_records_its_compensated_counter_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("lm_trip", json!(1)).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    assert_eq!(
        f.spy
            .select(|c| matches!(c, Call::SagaCompensated(..) | Call::SagaFailed(..))),
        vec![Call::SagaCompensated("lm_trip".into(), "default".into())],
        "one unwind counts once over every cycle, and no compensation failed"
    );
}

/// An unwind with a failed compensation records both counters once.
#[tokio::test]
async fn a_failed_compensation_records_the_failed_counter_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("lm_trip_broken", json!(1)).unwrap();
    f.rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(
        f.spy
            .select(|c| matches!(c, Call::SagaCompensated(..) | Call::SagaFailed(..))),
        vec![
            Call::SagaCompensated("lm_trip_broken".into(), "default".into()),
            Call::SagaFailed("lm_trip_broken".into(), "default".into()),
        ]
    );
}

// ── Debounce ─────────────────────────────────────────────────────────────────

/// Each debounced admission records `harvest.workflow.debounced`, as the
/// Postgres start route does after its upsert. The fire records
/// `harvest.workflow.debounce_fired` and the exempt bypass of the
/// `debounce` producer, as the Postgres scanner does.
#[tokio::test]
async fn a_debounced_admission_and_its_fire_record_their_metrics() {
    let mut f = Fixture::new();
    for _ in 0..2 {
        let admission =
            f.rt.admit_start("lm_debounced", json!({ "k": "a" }), StartOptions::new())
                .unwrap();
        assert!(
            matches!(admission, Admission::Debounced(_)),
            "{admission:?}"
        );
    }
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    let debounce = |c: &Call| {
        matches!(
            c,
            Call::Debounced(..) | Call::DebounceFired(..) | Call::Bypassed(..)
        )
    };
    assert_eq!(
        f.spy.select(debounce),
        vec![
            Call::Debounced("lm_debounced".into()),
            Call::Debounced("lm_debounced".into()),
        ],
        "the window holds the start, so nothing fired"
    );

    f.spy.clear();
    f.advance(2_000);
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    assert_eq!(
        f.spy.select(debounce),
        vec![
            Call::DebounceFired("lm_debounced".into(), "default".into()),
            Call::Bypassed("debounce".into()),
        ]
    );
}

// ── Panics ───────────────────────────────────────────────────────────────────

/// Each panicking attempt records `harvest.activity.panic` once. It mirrors
/// the AC7 assertion of the Postgres panic containment suite.
#[tokio::test]
async fn a_panicking_activity_records_one_panic_per_attempt() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("lm_boom_flow", json!(1)).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let panic = Call::ActivityPanic("lm_boom".into(), "default".into());
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::ActivityPanic(..))),
        vec![panic.clone(), panic.clone(), panic],
        "record_activity_panic should fire once per panicking attempt"
    );
}

/// Each panicking local attempt records `harvest.activity.panic` once.
#[tokio::test]
async fn a_panicking_local_activity_records_one_panic_per_attempt() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("lm_local_boom_flow", json!(1)).unwrap();
    f.rt.run_until_blocked(exec).await.unwrap();
    let panic = Call::ActivityPanic("lm_local_boom".into(), "default".into());
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::ActivityPanic(..))),
        vec![panic.clone(), panic],
        "record_activity_panic should fire once per panicking local attempt"
    );
}

/// Each panic entry records `harvest.workflow.panic`: each strike under the
/// budget, and the strike that fails the run.
#[tokio::test]
async fn a_panicking_workflow_records_one_panic_per_entry() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("lm_panics", json!(1)).unwrap();
    let mut strikes = 0;
    loop {
        match f.rt.run_until_blocked(exec).await {
            Err(SqliteError::WorkflowPanicked { .. }) => strikes += 1,
            Ok(RunState::Failed(_)) => break,
            other => panic!("unexpected drive result: {other:?}"),
        }
    }
    let panic = Call::WorkflowPanic("lm_panics".into(), "default".into());
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::WorkflowPanic(..))),
        vec![panic; strikes + 1],
        "record_workflow_panic should fire once per panic entry"
    );
}

// ── Circuit breakers ─────────────────────────────────────────────────────────

/// Two failures trip the breaker once. The next task waits, and each wait
/// records a deferral. After the cooldown a probe succeeds, and the breaker
/// records its close.
#[tokio::test]
async fn a_breaker_records_its_trip_its_deferrals_and_its_close() {
    let mut f = Fixture::new();
    let failing = Arc::new(AtomicBool::new(true));
    let calls = Arc::new(AtomicU32::new(0));
    let (fail, count) = (Arc::clone(&failing), Arc::clone(&calls));
    f.rt.register_activity_with_body(&lm_charge_info(), move |input| {
        count.fetch_add(1, Ordering::SeqCst);
        if fail.load(Ordering::SeqCst) {
            Err("downstream is down".to_owned())
        } else {
            Ok(input)
        }
    });
    let circuit = |c: &Call| matches!(c, Call::Tripped(..) | Call::Closed(..) | Call::Deferred(..));

    for n in 0..2 {
        let exec = f.rt.start_workflow("lm_charge_flow", json!(n)).unwrap();
        f.rt.run_until_blocked(exec).await.unwrap();
    }
    assert_eq!(
        f.spy.select(circuit),
        vec![Call::Tripped("lm_charge".into())],
        "the second failure trips the breaker once"
    );

    let exec = f.rt.start_workflow("lm_charge_flow", json!(5)).unwrap();
    f.rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2, "the body did not run");
    assert_eq!(
        f.spy.select(circuit),
        vec![
            Call::Tripped("lm_charge".into()),
            Call::Deferred("lm_charge".into()),
        ],
        "an open breaker defers the task"
    );

    // The deferred task waits on the runtime clock, so that clock moves past
    // the cooldown too.
    failing.store(false, Ordering::SeqCst);
    end_breaker_cooldown(&f.rt, "lm_charge");
    f.advance(60_000);
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!("completed 5")),
        "{state:?}"
    );
    assert_eq!(
        f.spy.select(circuit),
        vec![
            Call::Tripped("lm_charge".into()),
            Call::Deferred("lm_charge".into()),
            Call::Closed("lm_charge".into()),
        ],
        "the probe success closes the breaker"
    );
}

// ── Payload offload ──────────────────────────────────────────────────────────

/// A store that keeps each blob in memory.
#[derive(Default)]
struct MemStore {
    blobs: Mutex<HashMap<String, Vec<u8>>>,
}

impl PayloadStore for MemStore {
    fn store_id(&self) -> &'static str {
        "lm-mem"
    }

    fn put(&self, bytes: &[u8]) -> PayloadStoreFuture<'_, String> {
        let mut blobs = self.blobs.lock().unwrap();
        let key = format!("blob-{}", blobs.len());
        blobs.insert(key.clone(), bytes.to_vec());
        drop(blobs);
        Box::pin(async move { Ok(key) })
    }

    fn get(&self, key: &str) -> PayloadStoreFuture<'_, Vec<u8>> {
        let found = self.blobs.lock().unwrap().get(key).cloned();
        let key = key.to_string();
        Box::pin(async move { found.ok_or_else(|| PayloadStoreError(format!("missing {key}"))) })
    }

    fn delete(&self, key: &str) -> PayloadStoreFuture<'_, ()> {
        self.blobs.lock().unwrap().remove(key);
        Box::pin(async move { Ok(()) })
    }
}

/// An offloaded field records `harvest.payload.offloaded` on the recorder
/// of the runtime, as on Postgres. The builder there gives the offloader
/// the recorder of the engine. So an offloader built with no recorder still
/// records on the recorder of `set_metrics`.
#[tokio::test]
async fn an_offloaded_field_records_on_the_recorder_of_the_runtime() {
    let mut f = Fixture::new();
    let store: Arc<dyn PayloadStore> = Arc::new(MemStore::default());
    let unbound = PayloadOffloader::new(store, 64, Arc::new(NoOpMetrics));
    f.rt.set_payload_offloader(Some(Arc::new(unbound))).unwrap();
    let exec =
        f.rt.start_workflow("lm_echo_flow", json!("x".repeat(200)))
            .unwrap();
    let offloaded = f.spy.select(|c| matches!(c, Call::Offloaded(..)));
    assert!(
        matches!(
            offloaded.as_slice(),
            [Call::Offloaded(field, store, len)]
                if field == "input" && store == "lm-mem" && *len > 200
        ),
        "the start offloads its input once: {offloaded:?}"
    );

    // A recorder set after the store gets the next offload too.
    let later = Arc::new(Spy::default());
    f.rt.set_metrics(later.clone());
    f.rt.run_until_blocked(exec).await.unwrap();
    assert!(
        later
            .calls()
            .iter()
            .any(|c| matches!(c, Call::Offloaded(_, store, _) if store == "lm-mem")),
        "the end of the run offloads its output: {:?}",
        later.calls()
    );
}

// ── Dead letters ─────────────────────────────────────────────────────────────

/// A pass samples `harvest.dlq.entries` for the shard of the file, at most
/// once per gauge interval, as the Postgres sampler does.
#[tokio::test]
async fn a_pass_samples_the_dead_letter_depth_once_per_interval() {
    let mut f = Fixture::new();
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::DlqEntries(..))),
        vec![Call::DlqEntries(0, 0)],
        "the first pass samples an empty queue"
    );

    f.rt.set_history_event_hard_cap(Some(1));
    let exec = f.rt.start_workflow("lm_tick", json!(1)).unwrap();
    let failed = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(failed, RunState::Failed(_)), "{failed:?}");
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::DlqEntries(..))),
        vec![Call::DlqEntries(0, 0)],
        "a pass inside the interval samples nothing"
    );

    f.advance(GAUGE_INTERVAL_MS);
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::DlqEntries(..))),
        vec![Call::DlqEntries(0, 0), Call::DlqEntries(0, 1)]
    );
}

// ── History size ─────────────────────────────────────────────────────────────

/// A run records its history size once, when its cycle ends it. The size
/// is the count of events in the closed history, as the Postgres terminal
/// count is with no decision boundary.
#[tokio::test]
async fn a_closed_run_records_its_history_size_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("lm_flow", json!(1)).unwrap();
    f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::HistorySize(..))),
        Vec::new(),
        "a waiting run records no history size"
    );
    f.advance(1_000);
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");
    let events = f.rt.load_history(exec).unwrap().len() as u64;
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::HistorySize(..))),
        vec![Call::HistorySize("lm_flow".into(), events)]
    );
}

/// A continue-as-new records the size of the closed history, as on
/// Postgres. The successor records its own size when it ends.
#[tokio::test]
async fn a_continue_as_new_records_the_size_of_each_run() {
    let mut f = Fixture::new();
    let first = f.rt.start_workflow("lm_looper", json!(0)).unwrap();
    f.rt.run_until_idle().await.unwrap();
    let sizes = f.spy.select(|c| matches!(c, Call::HistorySize(..)));
    let first_len = f.rt.load_history(first).unwrap().len() as u64;
    assert_eq!(sizes.len(), 2, "{sizes:?}");
    assert_eq!(sizes[0], Call::HistorySize("lm_looper".into(), first_len));
}

/// A run that a history cap fails records its history size, as the
/// Postgres hard-cap path does.
#[tokio::test]
async fn a_history_cap_failure_records_its_history_size() {
    let mut f = Fixture::new();
    f.rt.set_history_event_hard_cap(Some(1));
    let exec = f.rt.start_workflow("lm_tick", json!(1)).unwrap();
    let failed = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(failed, RunState::Failed(_)), "{failed:?}");
    let events = f.rt.load_history(exec).unwrap().len() as u64;
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::HistorySize(..))),
        vec![Call::HistorySize("lm_tick".into(), events)]
    );
}

/// A drive that finds a run past its deadline seals it outside a decision.
/// The Postgres timeout scan seals such a run and records no history size,
/// so this seal records none.
#[tokio::test]
async fn a_deadline_seal_records_no_history_size() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("lm_bounded", json!(1)).unwrap();
    let parked = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(parked, RunState::WaitingSignal(_)), "{parked:?}");
    f.advance(2_000);
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::TimedOut(_)), "{done:?}");
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::HistorySize(..))),
        Vec::new(),
        "a timeout seal is not a decision"
    );
}

/// A cancel ends a retry inside its backoff with no decision. The Postgres
/// cancel seals the run and records no history size, so this seal records
/// none. The first run records its own size when its decision fails it.
#[tokio::test]
async fn a_cancel_in_the_retry_backoff_records_no_history_size() {
    let mut f = Fixture::new();
    let first = f.rt.start_workflow("lm_retried", json!(1)).unwrap();
    let failed = f.rt.run_until_blocked_as_of(first, f.now()).await.unwrap();
    assert!(matches!(failed, RunState::Failed(_)), "{failed:?}");
    let first_len = f.rt.load_history(first).unwrap().len() as u64;
    let second = f.rt.successor(first).unwrap().expect("a retry");
    f.rt.cancel(second, "stop").unwrap();
    let done = f.rt.run_until_blocked_as_of(second, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Cancelled(_)), "{done:?}");
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::HistorySize(..))),
        vec![Call::HistorySize("lm_retried".into(), first_len)],
        "only the failed decision records a size"
    );
}

/// A cancel of a waiting run ends it in a cycle. Postgres seals a cancel
/// at its route, with no decision and no history size, so this seal
/// records none.
#[tokio::test]
async fn a_cancel_seal_records_no_history_size() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("lm_waiter", json!(1)).unwrap();
    let parked = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(parked, RunState::WaitingSignal(_)), "{parked:?}");
    f.rt.cancel(exec, "stop").unwrap();
    let done = f.rt.run_until_blocked_as_of(exec, f.now()).await.unwrap();
    assert!(matches!(done, RunState::Cancelled(_)), "{done:?}");
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::HistorySize(..))),
        Vec::new(),
        "a cancel seal is not a decision"
    );
}

// ── Activity retries ─────────────────────────────────────────────────────────

/// Each requeued retry records `harvest.activity.retries` once. A terminal
/// failure and a non-retryable failure record none. It mirrors
/// `r_retries_emit_r_retried_and_r_failed_attempts_no_terminal_failure`.
#[tokio::test]
async fn each_requeued_retry_records_the_retry_counter() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("lm_retry_flow", json!(1)).unwrap();
    let state = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let retried = Call::Retried("lm_flaky".into(), "default".into());
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::Retried(..))),
        vec![retried.clone(), retried],
        "three attempts make two retries, and the fatal failure makes none"
    );
}
