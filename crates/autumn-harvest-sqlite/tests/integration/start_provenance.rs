//! The start source of each run on the `SQLite` backend.
//!
//! Each test mirrors a Postgres test of `start_source_tests.rs`,
//! `integration_e2e.rs` or `workflow_retry_tests.rs`. Each start path
//! records how the run started in `start_source`, and the run it started
//! from in `start_source_ref`. A list row and the run describe read both.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::policy::{JitterPolicy, RetryPolicy, Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::types::StartSource;
use autumn_harvest::{UpdateId, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{
    Admission, RunState, ScheduleTrigger, SignalWithStart, SqliteRuntime, StartOptions,
    UpdateWithStart,
};
use jiff::Timestamp;
use serde_json::{Value, json};

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;

/// Waits for `go`.
#[workflow]
async fn pv_waiter(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Completes at once.
#[workflow]
async fn pv_tick(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Phase 0 continues as new at once. Phase 1 completes.
#[workflow]
async fn pv_looper(ctx: &WorkflowContext, phase: i64) -> Result<i64, String> {
    if phase == 0 {
        ctx.continue_as_new(json!(1))
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(phase)
}

/// Starts `pv_tick` as a child and returns its result.
#[workflow]
async fn pv_parent(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("pv_tick", json!(n))
        .await
        .map_err(|e| e.to_string())
}

/// Registers the `add` update, then waits for `go`.
#[workflow]
async fn pv_cart(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.register_update_handler_no_validator("add", |input: Value| async move {
        Ok(json!({ "added": input }))
    });
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Always fails. The run retries once, one second later.
#[workflow(retry = RetryPolicy {
    max_attempts: 2,
    initial_interval: Duration::from_secs(1),
    backoff_coefficient: 1.0,
    max_interval: Duration::from_secs(1),
    non_retryable_errors: Vec::new(),
    jitter: JitterPolicy::None,
})]
async fn pv_retried(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    let _ = ctx;
    Err("broken".to_owned())
}

/// A start that a two-second debounce holds.
#[workflow(debounce(key = "input.k", window = "2s"))]
async fn pv_debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// A runtime on a file, with its clock in epoch milliseconds.
struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
    clock: Arc<AtomicI64>,
    rt: SqliteRuntime,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p.db");
        let clock = Arc::new(AtomicI64::new(T0));
        let mut rt = SqliteRuntime::open(&path).unwrap();
        for info in [
            pv_waiter_info(),
            pv_tick_info(),
            pv_looper_info(),
            pv_parent_info(),
            pv_cart_info(),
            pv_retried_info(),
            pv_debounced_info(),
        ] {
            rt.register_workflow(&info);
        }
        let ticks = clock.clone();
        rt.set_clock(move || Timestamp::from_millisecond(ticks.load(Ordering::SeqCst)).unwrap());
        Self {
            _dir: dir,
            path,
            clock,
            rt,
        }
    }

    fn now(&self) -> Timestamp {
        Timestamp::from_millisecond(self.clock.load(Ordering::SeqCst)).unwrap()
    }

    fn advance(&self, ms: i64) {
        self.clock.fetch_add(ms, Ordering::SeqCst);
    }

    /// The stored `start_source` and `start_source_ref` of `exec`.
    fn source(&self, exec: ExecutionId) -> (Option<String>, Option<String>) {
        source_at(&self.path, exec)
    }

    /// The runs of `workflow_name`, oldest first.
    fn runs_of(&self, workflow_name: &str) -> Vec<ExecutionId> {
        let raw = rusqlite::Connection::open(&self.path).unwrap();
        let mut stmt = raw
            .prepare(
                "SELECT exec_id FROM harvest_executions WHERE workflow_name = ?1 \
                 ORDER BY rowid",
            )
            .unwrap();
        stmt.query_map([workflow_name], |row| row.get::<_, String>(0))
            .unwrap()
            .map(|id| id.unwrap().parse().unwrap())
            .collect()
    }
}

fn source_at(path: &Path, exec: ExecutionId) -> (Option<String>, Option<String>) {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT start_source, start_source_ref FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .unwrap()
}

fn pair(source: &str, reference: Option<&str>) -> (Option<String>, Option<String>) {
    (Some(source.to_owned()), reference.map(str::to_owned))
}

/// Twin of `api_start_records_api_source`. A caller that names the `api`
/// source records it, with no reference.
#[tokio::test]
async fn a_start_with_the_api_source_records_it() {
    let mut f = Fixture::new();
    let exec =
        f.rt.start_workflow_with_options(
            "pv_tick",
            json!(1),
            StartOptions::new().start_source(StartSource::Api),
        )
        .unwrap()
        .exec_id;
    assert_eq!(f.source(exec), pair("api", None));

    let bare =
        f.rt.start_workflow_with_options("pv_tick", json!(2), StartOptions::new())
            .unwrap()
            .exec_id;
    assert_eq!(f.source(bare), (None, None), "a bare start names no source");
}

/// Twin of `debounce_fire_restores_captured_source`. A held start keeps
/// the source of its admission, and its fire records it.
#[tokio::test]
async fn a_debounced_start_keeps_the_source_of_its_admission() {
    let mut f = Fixture::new();
    let admission =
        f.rt.admit_start(
            "pv_debounced",
            json!({ "k": "a" }),
            StartOptions::new().start_source(StartSource::Api),
        )
        .unwrap();
    assert!(
        matches!(admission, Admission::Debounced(_)),
        "{admission:?}"
    );
    f.advance(2_000);
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    let runs = f.runs_of("pv_debounced");
    assert_eq!(runs.len(), 1, "the window end starts one run");
    assert_eq!(f.source(runs[0]), pair("api", None));
}

/// Twin of `signal_with_start_records_signal_with_start_source`. The
/// reference is the idempotency key, or else the workflow id.
#[tokio::test]
async fn a_signal_with_start_records_its_source() {
    let mut f = Fixture::new();
    let request = |workflow_id, idempotency_key| SignalWithStart {
        workflow_name: "pv_waiter",
        workflow_id,
        input: json!(1),
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        signal_name: "go",
        signal_payload: json!(null),
        idempotency_key,
        tenant: None,
        queue: None,
        load_shed: false,
    };
    let plain = f.rt.signal_with_start(request("sws-1", None)).unwrap();
    assert!(plain.started_fresh);
    assert_eq!(
        f.source(plain.exec_id),
        pair("signal_with_start", Some("sws-1"))
    );
    let keyed =
        f.rt.signal_with_start(request("sws-2", Some("key-2")))
            .unwrap();
    assert!(keyed.started_fresh);
    assert_eq!(
        f.source(keyed.exec_id),
        pair("signal_with_start", Some("key-2"))
    );
}

/// Twin of `update_with_start_records_update_with_start_source`.
#[tokio::test]
async fn an_update_with_start_records_its_source() {
    let mut f = Fixture::new();
    let outcome =
        f.rt.update_with_start(UpdateWithStart {
            workflow_name: "pv_cart",
            workflow_id: "uws-1",
            input: json!(1),
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            update_name: "add",
            update_input: json!(2),
            update_id: UpdateId::new(),
            idempotency_key: None,
            tenant: None,
            queue: None,
            load_shed: false,
        })
        .await
        .unwrap();
    assert!(outcome.started_fresh);
    assert_eq!(
        f.source(outcome.exec_id),
        pair("update_with_start", Some("uws-1"))
    );
}

/// Twin of `schedule_tick_records_schedule_source_referencing_schedule_id`.
/// A tick and a manual trigger each record the `schedule` source and the
/// schedule id.
#[tokio::test]
async fn a_schedule_fire_records_the_schedule_source() {
    let mut f = Fixture::new();
    f.rt.upsert_schedule(&WorkflowSchedule::new(
        "pv_tick",
        Schedule::Interval(Duration::from_secs(60)),
    ))
    .unwrap();
    f.advance(61_000);
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    let schedule_id = autumn_harvest_sqlite::schedule_id("pv_tick").to_string();
    let runs = f.runs_of("pv_tick");
    assert_eq!(runs.len(), 1, "the tick starts one run");
    assert_eq!(f.source(runs[0]), pair("schedule", Some(&schedule_id)));

    let ScheduleTrigger::Fired { exec_id, .. } =
        f.rt.trigger_schedule("pv_tick", false, None).unwrap()
    else {
        panic!("the trigger fires");
    };
    assert_eq!(f.source(exec_id), pair("schedule", Some(&schedule_id)));
}

/// Twin of `worker_child_workflow_records_child_start_source_referencing_parent`.
#[tokio::test]
async fn a_child_records_the_child_source() {
    let mut f = Fixture::new();
    let parent = f.rt.start_workflow("pv_parent", json!(1)).unwrap();
    f.rt.run_until_idle().await.unwrap();
    let state = f.rt.run_until_blocked_as_of(parent, f.now()).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let children = f.runs_of("pv_tick");
    assert_eq!(children.len(), 1);
    assert_eq!(
        f.source(children[0]),
        pair("child", Some(&parent.to_string()))
    );
}

/// Twin of `worker_continue_as_new_records_own_start_source_referencing_predecessor`.
/// The successor has its own source. It does not keep the source of its
/// predecessor.
#[tokio::test]
async fn a_continue_as_new_successor_records_its_own_source() {
    let mut f = Fixture::new();
    let first =
        f.rt.start_workflow_with_options(
            "pv_looper",
            json!(0),
            StartOptions::new().start_source(StartSource::Api),
        )
        .unwrap()
        .exec_id;
    let state = f.rt.run_until_blocked_as_of(first, f.now()).await.unwrap();
    let RunState::ContinuedAsNew(successor) = state else {
        panic!("the run continues as new: {state:?}");
    };
    assert_eq!(
        f.source(successor),
        pair("continue_as_new", Some(&first.to_string()))
    );
}

/// Twin of `workflow_retry_inherits_predecessor_start_source`. A retry is
/// the same logical run, so it keeps the source and the reference.
#[tokio::test]
async fn a_retry_keeps_the_source_of_the_failed_run() {
    let mut f = Fixture::new();
    let outcome =
        f.rt.signal_with_start(SignalWithStart {
            workflow_name: "pv_retried",
            workflow_id: "retry-1",
            input: json!(1),
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            signal_name: "go",
            signal_payload: json!(null),
            idempotency_key: None,
            tenant: None,
            queue: None,
            load_shed: false,
        })
        .unwrap();
    let state =
        f.rt.run_until_blocked_as_of(outcome.exec_id, f.now())
            .await
            .unwrap();
    assert!(matches!(state, RunState::Failed(_)), "{state:?}");
    let runs = f.runs_of("pv_retried");
    assert_eq!(runs.len(), 2, "the failure schedules one retry");
    assert_eq!(
        f.source(runs[1]),
        pair("signal_with_start", Some("retry-1"))
    );
}
