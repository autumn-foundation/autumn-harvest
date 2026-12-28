//! The signal, update and query metrics that the `SQLite` runtime records.
//!
//! The Postgres worker records `harvest.signal.received` for each signal
//! that it delivers into a history. It records the `harvest.update.*`
//! counters and the `harvest.update.duration` histogram for each admitted
//! update and each update result. The query route records
//! `harvest.query.duration`, and a terminal run with an admitted update that
//! has no result records `harvest.workflow.unfinished_handlers`. This runtime
//! records the same calls on the recorder of `set_metrics`, with the same
//! labels.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest::{UpdateId, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{RunState, SqliteError, SqliteRuntime, UpdateWithStart};
use serde_json::{Value, json};

/// The id of the update that a test admits into the history of
/// `hm_pre_admitted` before its first drive.
const PRE_ADMITTED: &str = "06840000-0000-7001-8000-000000000001";

fn pre_admitted_id() -> UpdateId {
    PRE_ADMITTED.parse().unwrap()
}

/// Waits for `go`.
#[workflow]
async fn hm_waiter(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Registers three updates, then waits for `go`. The update `add` answers,
/// `boom` fails and the validator of `picky` refuses a negative input.
#[workflow]
async fn hm_cart(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.register_update_handler_no_validator("add", |input: Value| async move {
        Ok(json!({ "added": input }))
    });
    ctx.register_update_handler_no_validator("boom", |_: Value| async move {
        Err::<Value, String>("boom".to_owned())
    });
    ctx.register_update_handler(
        "picky",
        |input: &Value| {
            if input.as_i64().is_some_and(|v| v < 0) {
                Err("negative".to_owned())
            } else {
                Ok(())
            }
        },
        |input: Value| async move { Ok(input) },
    );
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Registers the query `stage`, which answers, and `broken`, which fails.
/// Then it waits for `go`.
#[workflow]
async fn hm_asker(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.register_query("stage", || json!("waiting"));
    ctx.register_query_handler("broken", |_: &Value| Err::<Value, String>("no".to_owned()));
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Runs the update that a test admitted before the first drive, then waits
/// for `done`. So the update result leaves on a suspending cycle.
#[workflow]
async fn hm_pre_admitted(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    ctx.register_update_handler_no_validator("set_val", |input: Value| async move {
        Ok(json!({ "applied": input }))
    });
    let _ = ctx
        .execute_admitted_update(pre_admitted_id(), "set_val", json!({ "v": 7 }))
        .await;
    ctx.wait_for_signal("done")
        .await
        .map_err(|e| e.to_string())?;
    Ok(1)
}

/// Completes at once.
#[workflow]
async fn hm_quick(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// One recorded call, in a form that a test compares.
#[derive(Debug, Clone, PartialEq)]
enum Call {
    Signal(String, String),
    Admitted(String, String),
    Rejected(String, String),
    Completed(String, String, String),
    Failed(String, String, String),
    UpdateDuration(String, String, String, String),
    Query(String, bool),
    Unfinished(String, String, u64),
}

/// Records each signal, update, query and unfinished-handler call.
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
}

impl MetricsRecorder for Spy {
    fn record_signal_received(&self, workflow_name: &str, queue: &str) {
        self.push(Call::Signal(workflow_name.to_owned(), queue.to_owned()));
    }

    fn record_update_admitted(&self, workflow_name: &str, queue: &str) {
        self.push(Call::Admitted(workflow_name.to_owned(), queue.to_owned()));
    }

    fn record_update_rejected(&self, workflow_name: &str, update_name: &str) {
        self.push(Call::Rejected(
            workflow_name.to_owned(),
            update_name.to_owned(),
        ));
    }

    fn record_update_completed(&self, workflow_name: &str, update_name: &str, queue: &str) {
        self.push(Call::Completed(
            workflow_name.to_owned(),
            update_name.to_owned(),
            queue.to_owned(),
        ));
    }

    fn record_update_failed(&self, workflow_name: &str, update_name: &str, queue: &str) {
        self.push(Call::Failed(
            workflow_name.to_owned(),
            update_name.to_owned(),
            queue.to_owned(),
        ));
    }

    fn record_update_duration(
        &self,
        workflow_name: &str,
        update_name: &str,
        queue: &str,
        outcome: &str,
        duration_secs: f64,
    ) {
        assert!(duration_secs >= 0.0, "a negative update duration");
        self.push(Call::UpdateDuration(
            workflow_name.to_owned(),
            update_name.to_owned(),
            queue.to_owned(),
            outcome.to_owned(),
        ));
    }

    fn record_query_completed(&self, query_name: &str, duration_secs: f64, success: bool) {
        assert!(duration_secs >= 0.0, "a negative query duration");
        self.push(Call::Query(query_name.to_owned(), success));
    }

    fn record_workflow_unfinished_handlers(&self, workflow_name: &str, kind: &str, count: u64) {
        self.push(Call::Unfinished(
            workflow_name.to_owned(),
            kind.to_owned(),
            count,
        ));
    }
}

/// A runtime on a file, so that a test can write a raw history row.
struct Fixture {
    _dir: tempfile::TempDir,
    path: PathBuf,
    spy: Arc<Spy>,
    rt: SqliteRuntime,
}

fn runtime_at(path: &Path, spy: &Arc<Spy>) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    for info in [
        hm_waiter_info(),
        hm_cart_info(),
        hm_asker_info(),
        hm_pre_admitted_info(),
        hm_quick_info(),
    ] {
        rt.register_workflow(&info);
    }
    rt.set_metrics(spy.clone());
    rt
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("h.db");
        let spy = Arc::new(Spy::default());
        let rt = runtime_at(&path, &spy);
        Self {
            _dir: dir,
            path,
            spy,
            rt,
        }
    }

    /// Close the runtime, then open the same file with a fresh recorder.
    fn reopen(&mut self) {
        // The file has one writer, so the old runtime closes first.
        self.rt = SqliteRuntime::open_in_memory().unwrap();
        self.spy = Arc::new(Spy::default());
        self.rt = runtime_at(&self.path, &self.spy);
    }

    /// Append `event` to the stored history of `exec`, as the Postgres test
    /// appends a pre-admitted update.
    fn append_raw(&self, exec: ExecutionId, event: &WorkflowEvent) {
        let raw = rusqlite::Connection::open(&self.path).unwrap();
        raw.execute(
            "INSERT INTO harvest_events (exec_id, seq, event_json) \
             SELECT ?1, COALESCE(MAX(seq), -1) + 1, ?2 FROM harvest_events WHERE exec_id = ?1",
            rusqlite::params![exec.to_string(), serde_json::to_string(event).unwrap()],
        )
        .unwrap();
    }
}

fn signal(name: &str) -> Call {
    Call::Signal(name.to_owned(), "default".to_owned())
}

fn admitted(name: &str) -> Call {
    Call::Admitted(name.to_owned(), "default".to_owned())
}

fn completed(workflow: &str, update: &str) -> Call {
    Call::Completed(workflow.to_owned(), update.to_owned(), "default".to_owned())
}

fn failed(workflow: &str, update: &str) -> Call {
    Call::Failed(workflow.to_owned(), update.to_owned(), "default".to_owned())
}

fn duration(workflow: &str, update: &str, outcome: &str) -> Call {
    Call::UpdateDuration(
        workflow.to_owned(),
        update.to_owned(),
        "default".to_owned(),
        outcome.to_owned(),
    )
}

fn update_admitted(update_id: UpdateId, name: &str) -> WorkflowEvent {
    WorkflowEvent::UpdateAdmitted {
        update_id,
        name: name.to_owned(),
        input: json!({ "v": 7 }),
        timestamp: jiff::Timestamp::now(),
    }
}

/// Each signal that a drive delivers into the history records
/// `harvest.signal.received` once, with the `workflow` and `queue` labels.
/// The signal name is no label, as on Postgres.
#[tokio::test]
async fn each_delivered_signal_records_signal_received_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("hm_waiter", json!(1)).unwrap();
    f.rt.send_signal(exec, "noise", json!(1)).unwrap();
    let blocked = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(!matches!(blocked, RunState::Completed(_)), "{blocked:?}");
    assert_eq!(f.spy.calls(), vec![signal("hm_waiter")]);

    // A drive with no staged signal delivers nothing.
    f.rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(f.spy.calls(), vec![signal("hm_waiter")]);

    f.rt.send_signal(exec, "noise", json!(2)).unwrap();
    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    let done = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");
    assert_eq!(f.spy.calls(), vec![signal("hm_waiter"); 3]);

    // A reopen of the file delivers nothing again.
    f.reopen();
    f.rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(f.spy.calls(), Vec::<Call>::new());
}

/// An update records `harvest.update.admitted`, then its completion and its
/// duration, after the commit of its admission. A handler that fails records
/// `harvest.update.failed` instead.
#[tokio::test]
async fn an_update_records_admitted_and_its_result() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("hm_cart", json!(1)).unwrap();
    f.rt.run_until_blocked(exec).await.unwrap();

    f.rt.update(exec, "add", json!(2)).await.unwrap();
    assert_eq!(
        f.spy.calls(),
        vec![
            admitted("hm_cart"),
            completed("hm_cart", "add"),
            duration("hm_cart", "add", "completed"),
        ]
    );
    f.spy.clear();

    let error = f.rt.update(exec, "boom", json!(3)).await.unwrap_err();
    assert!(
        matches!(error, SqliteError::UpdateFailed { .. }),
        "{error:?}"
    );
    assert_eq!(
        f.spy.calls(),
        vec![
            admitted("hm_cart"),
            failed("hm_cart", "boom"),
            duration("hm_cart", "boom", "failed"),
        ]
    );
}

/// A validator rejection records `harvest.update.rejected` with the
/// `workflow` and `name` labels, and admits nothing.
#[tokio::test]
async fn a_rejected_update_records_rejected_only() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("hm_cart", json!(1)).unwrap();
    f.rt.run_until_blocked(exec).await.unwrap();

    let error = f.rt.update(exec, "picky", json!(-1)).await.unwrap_err();
    assert!(
        matches!(error, SqliteError::UpdateRejected { .. }),
        "{error:?}"
    );
    assert_eq!(
        f.spy.calls(),
        vec![Call::Rejected("hm_cart".to_owned(), "picky".to_owned())]
    );
}

/// An update-with-start records its admission and result once. A keyed
/// retry replays the first admission and records nothing.
#[tokio::test]
async fn an_update_with_start_records_admitted_once() {
    let mut f = Fixture::new();
    let update_id = UpdateId::new();
    for _ in 0..2 {
        let outcome =
            f.rt.update_with_start(UpdateWithStart {
                workflow_name: "hm_cart",
                workflow_id: "cart-1",
                input: json!(1),
                reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
                update_name: "add",
                update_input: json!(2),
                update_id,
                idempotency_key: Some("key-1"),
                tenant: None,
                queue: None,
                load_shed: false,
            })
            .await
            .unwrap();
        assert_eq!(outcome.update_id, update_id);
    }
    assert_eq!(
        f.spy.calls(),
        vec![
            admitted("hm_cart"),
            completed("hm_cart", "add"),
            duration("hm_cart", "add", "completed"),
        ]
    );
}

/// An update-with-start that attaches to a live run records the update as
/// a plain update does.
#[tokio::test]
async fn an_update_with_start_attach_records_admitted_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow_with_id("hm_cart", "cart-2", json!(1));
    let exec = exec.unwrap();
    f.rt.run_until_blocked(exec).await.unwrap();
    let outcome =
        f.rt.update_with_start(UpdateWithStart {
            workflow_name: "hm_cart",
            workflow_id: "cart-2",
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
    assert!(!outcome.started_fresh);
    assert_eq!(
        f.spy.calls(),
        vec![
            admitted("hm_cart"),
            completed("hm_cart", "add"),
            duration("hm_cart", "add", "completed"),
        ]
    );
}

/// Twin of the Postgres `update_completed_metric_fires_on_the_suspend_path`.
///
/// The history admits an update before the first drive. The body runs it
/// and then suspends. So the update result leaves on a suspending cycle,
/// and `harvest.update.completed` and its duration record exactly once.
#[tokio::test]
async fn update_completed_metric_fires_on_the_suspend_path() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("hm_pre_admitted", json!(1)).unwrap();
    f.append_raw(exec, &update_admitted(pre_admitted_id(), "set_val"));

    let blocked = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(!matches!(blocked, RunState::Completed(_)), "{blocked:?}");
    let history = f.rt.load_history(exec).unwrap();
    assert!(
        history.iter().any(|e| matches!(
            e,
            WorkflowEvent::UpdateCompleted { update_id, .. } if *update_id == pre_admitted_id()
        )),
        "{history:?}"
    );
    // A later drive replays the recorded result and records nothing.
    f.rt.run_until_blocked(exec).await.unwrap();

    assert_eq!(
        f.spy.calls(),
        vec![
            completed("hm_pre_admitted", "set_val"),
            duration("hm_pre_admitted", "set_val", "completed"),
        ]
    );
}

/// A query records `harvest.query.duration` with its name and its status.
/// A query that no handler serves records nothing, as on Postgres.
#[tokio::test]
async fn a_query_records_query_completed() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("hm_asker", json!(1)).unwrap();
    f.rt.run_until_blocked(exec).await.unwrap();

    assert_eq!(
        f.rt.query(exec, "stage", Value::Null).await.unwrap(),
        json!("waiting")
    );
    f.rt.query(exec, "broken", Value::Null).await.unwrap_err();
    f.rt.query(exec, "nope", Value::Null).await.unwrap_err();

    assert_eq!(
        f.spy.calls(),
        vec![
            Call::Query("stage".to_owned(), true),
            Call::Query("broken".to_owned(), false),
        ]
    );
}

/// Twin of the Postgres
/// `workflow_completed_with_unfinished_updates_emits_metric`.
///
/// The history admits two updates that no handler resolves. The run then
/// completes, and records `harvest.workflow.unfinished_handlers` once, with
/// the kind `update` and the count of open updates.
#[tokio::test]
async fn workflow_completed_with_unfinished_updates_emits_metric() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("hm_quick", json!(1)).unwrap();
    f.append_raw(exec, &update_admitted(UpdateId::new(), "unfinished_probe"));
    f.append_raw(exec, &update_admitted(UpdateId::new(), "unfinished_probe"));

    let done = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");
    assert_eq!(
        f.spy.calls(),
        vec![Call::Unfinished(
            "hm_quick".to_owned(),
            "update".to_owned(),
            2
        )]
    );
}

/// A run whose updates each have a result records no unfinished handler.
#[tokio::test]
async fn a_run_with_resolved_updates_records_no_unfinished_handler() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("hm_cart", json!(1)).unwrap();
    f.rt.run_until_blocked(exec).await.unwrap();
    f.rt.update(exec, "add", json!(2)).await.unwrap();
    f.spy.clear();

    f.rt.send_signal(exec, "go", json!(null)).unwrap();
    let done = f.rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(done, RunState::Completed(_)), "{done:?}");
    assert_eq!(f.spy.calls(), vec![signal("hm_cart")]);
}
