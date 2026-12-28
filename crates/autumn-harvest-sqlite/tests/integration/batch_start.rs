//! Batch starts on the `SQLite` backend.
//!
//! Each test mirrors a Postgres test of the `POST /workflows/batch_start`
//! route. A best-effort batch reports one result for each item. An atomic
//! batch starts each item or none, and reports the items that stopped it.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use autumn_harvest::batch_start::{
    BatchStartItem, BatchStartItemResult, BatchStartItemStatus, DEFAULT_BATCH_START_MAX_ITEMS,
};
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    BatchStartReport, BatchStartRequest, ExecutionId, RunState, SqliteError, SqliteRuntime,
};
use serde_json::{Value, json};

// ── Fixtures ─────────────────────────────────────────────────────────────────

/// Returns its input.
#[workflow]
async fn echo(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// One start an hour, with a burst of one.
#[workflow(throttle(rate = "1/h", burst = 1))]
async fn hourly(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// A debounce on `input.k`.
#[workflow(debounce(key = "input.k", window = "1s"))]
async fn debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

/// A throttle and a debounce on the same key.
#[workflow(
    throttle(rate = "1/s", burst = 1, key = "input.k"),
    debounce(key = "input.k", window = "1s")
)]
async fn throttled_debounced(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let _ = ctx;
    Ok(input)
}

#[activity]
async fn batch_start_extract(_ctx: &ActivityContext) -> Result<Value, String> {
    Ok(json!(1))
}

#[dag]
fn batch_start_dag(dag: &mut DagBuilder) {
    let _extract = dag.activity(batch_start_extract);
}

fn temp_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.sqlite3");
    (dir, path)
}

fn runtime(path: &std::path::Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&echo_info());
    rt.register_workflow(&hourly_info());
    rt.register_workflow(&debounced_info());
    rt.register_workflow(&throttled_debounced_info());
    rt.register_activity(&batch_start_extract_info());
    rt.register_dag(&__autumn_dag_info_batch_start_dag());
    rt
}

fn item(workflow_name: &str, workflow_id: Option<&str>, input: Value) -> BatchStartItem {
    BatchStartItem {
        workflow_name: workflow_name.to_string(),
        workflow_id: workflow_id.map(str::to_string),
        input: Some(input),
        search_attributes: None,
        idempotency_key: None,
        context_headers: None,
        priority: None,
        fairness_key: None,
    }
}

const fn request(items: Vec<BatchStartItem>, atomic: bool) -> BatchStartRequest {
    BatchStartRequest { items, atomic }
}

fn results(report: BatchStartReport) -> Vec<BatchStartItemResult> {
    match report {
        BatchStartReport::Results(results) => results,
        other @ BatchStartReport::Rejected { .. } => {
            panic!("expected per-item results, got {other:?}")
        }
    }
}

fn rejected(report: BatchStartReport) -> (String, Vec<BatchStartItemResult>) {
    match report {
        BatchStartReport::Rejected {
            message, rejected, ..
        } => (message, rejected),
        other @ BatchStartReport::Results(_) => {
            panic!("expected an atomic rejection, got {other:?}")
        }
    }
}

fn run_rows(path: &std::path::Path) -> i64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row("SELECT COUNT(*) FROM harvest_executions", [], |r| r.get(0))
        .unwrap()
}

fn start_source(path: &std::path::Path, exec: &str) -> Option<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT start_source FROM harvest_executions WHERE exec_id = ?1",
        [exec],
        |r| r.get(0),
    )
    .unwrap()
}

fn workflow_id(path: &std::path::Path, exec: ExecutionId) -> String {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(
        "SELECT workflow_id FROM harvest_executions WHERE exec_id = ?1",
        [exec.to_string()],
        |r| r.get(0),
    )
    .unwrap()
}

/// Replays the history of `exec`. The function reads the store before it
/// returns the future, so the future holds no reference to the runtime.
fn assert_replays(
    rt: &SqliteRuntime,
    exec: ExecutionId,
) -> impl Future<Output = ()> + Send + use<> {
    let history = rt.load_history(exec).unwrap();
    async move {
        let report = WorkflowReplayer::new()
            .register_fn("echo", echo_info().handler)
            .replay_from_events(history)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }
}

fn debounce_fresh_start(workflow_id: &str) -> String {
    format!(
        "workflow 'debounced' (id '{workflow_id}') has a debounce policy; a fresh start \
         must go through debounce admission, not this endpoint"
    )
}

// ── Best effort ──────────────────────────────────────────────────────────────

// Mirrors `batch_start_results_include_workflow_id_for_every_outcome` and
// `batch_start_immediate_records_batch_source`. A duplicate is a rejection
// that names the run it found.
#[tokio::test]
async fn a_best_effort_batch_starts_each_item_and_reports_a_duplicate() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let existing = rt
        .start_workflow_with_id("echo", "x", json!("old"))
        .unwrap();

    let report = rt
        .batch_start(&request(
            vec![
                item("echo", Some("a"), json!(1)),
                item("echo", None, json!(2)),
                item("echo", Some("x"), json!(3)),
            ],
            false,
        ))
        .unwrap();
    let results = results(report);

    assert_eq!(results.len(), 3);
    assert_eq!(results[0].index, 0);
    assert_eq!(results[0].status, BatchStartItemStatus::Started);
    assert_eq!(results[0].workflow_id.as_deref(), Some("a"));
    assert!(results[0].error.is_none());
    let generated = results[1].workflow_id.as_deref().expect("a generated id");
    assert!(uuid::Uuid::parse_str(generated).is_ok(), "{generated}");
    assert_eq!(results[1].status, BatchStartItemStatus::Started);
    assert_eq!(results[2].status, BatchStartItemStatus::Rejected);
    assert_eq!(
        results[2].execution_id.as_deref(),
        Some(existing.to_string().as_str())
    );
    assert_eq!(
        results[2].error.as_deref(),
        Some("workflow_id 'x' already has an existing execution")
    );

    let started: Vec<ExecutionId> = results[..2]
        .iter()
        .map(|r| r.execution_id.as_deref().unwrap().parse().unwrap())
        .collect();
    for exec in &started {
        assert_eq!(
            start_source(&path, &exec.to_string()).as_deref(),
            Some("batch")
        );
    }
    assert_eq!(start_source(&path, &existing.to_string()), None);
    assert_eq!(workflow_id(&path, started[1]), generated);

    rt.run_until_idle().await.unwrap();
    for (exec, input) in started.iter().zip([json!(1), json!(2)]) {
        assert!(matches!(
            rt.run_until_blocked(*exec).await.unwrap(),
            RunState::Completed(ref v) if *v == input
        ));
        assert_replays(&rt, *exec).await;
    }
}

// Mirrors `batch_start_rejects_item_with_empty_workflow_id` and the other
// checks of the Postgres pre-validation. A bad item does not stop the rest.
#[tokio::test]
async fn pre_validation_rejects_each_bad_item_and_starts_the_rest() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let mut bad_key = item("echo", Some("p"), json!(0));
    bad_key.priority = Some(Priority::High);
    bad_key.fairness_key = Some(" padded".to_string());

    let report = rt
        .batch_start(&request(
            vec![
                item("nope", Some("n"), json!(0)),
                item("batch_start_dag", None, json!(0)),
                item("echo", Some(""), json!(0)),
                item("debounced", None, json!({"k": "a"})),
                bad_key,
                item("echo", Some("ok"), json!(0)),
            ],
            false,
        ))
        .unwrap();
    let results = results(report);

    let errors: Vec<Option<&str>> = results.iter().map(|r| r.error.as_deref()).collect();
    assert_eq!(
        errors,
        [
            Some("workflow 'nope' is not registered"),
            Some("workflow 'batch_start_dag' is a registered DAG; use POST /dags/{name}/trigger"),
            Some("workflow_id must not be empty"),
            Some(
                "workflow 'debounced' has a debounce policy and no workflow_id; a fresh \
                 debounced start must use POST /workflows/debounced/start"
            ),
            Some("invalid configuration: fairness key must not start or end with whitespace"),
            None,
        ]
    );
    assert_eq!(results[0].workflow_id.as_deref(), Some("n"));
    assert_eq!(
        results[1].workflow_id, None,
        "pre-validation resolves no id"
    );
    assert!(results[..5].iter().all(|r| r.execution_id.is_none()));
    assert_eq!(results[5].status, BatchStartItemStatus::Started);
    assert_eq!(run_rows(&path), 1);
}

// Mirrors `batch_start_rejects_item_with_conflicting_throttle_and_debounce_policies`.
#[tokio::test]
async fn a_throttled_and_debounced_item_is_rejected() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);

    let report = rt
        .batch_start(&request(
            vec![item("throttled_debounced", Some("t"), json!({"k": "a"}))],
            false,
        ))
        .unwrap();
    let results = results(report);

    assert_eq!(results[0].status, BatchStartItemStatus::Rejected);
    assert_eq!(results[0].workflow_id.as_deref(), Some("t"));
    assert_eq!(
        results[0].error.as_deref(),
        Some("start throttle is mutually exclusive with debounce")
    );
    assert_eq!(run_rows(&path), 0);
    assert_eq!(rt.pending_starts().unwrap().len(), 0);
}

// A throttle defers the item past its burst, as on Postgres. The deferred
// item has a workflow id and no execution id.
#[tokio::test]
async fn a_throttled_item_past_the_burst_is_deferred() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);

    let report = rt
        .batch_start(&request(
            vec![
                item("hourly", Some("h1"), json!(1)),
                item("hourly", Some("h2"), json!(2)),
            ],
            false,
        ))
        .unwrap();
    let results = results(report);

    assert_eq!(results[0].status, BatchStartItemStatus::Started);
    let first = results[0].execution_id.as_deref().unwrap();
    assert_eq!(start_source(&path, first).as_deref(), Some("batch"));
    assert_eq!(results[1].status, BatchStartItemStatus::Deferred);
    assert_eq!(results[1].workflow_id.as_deref(), Some("h2"));
    assert_eq!(results[1].execution_id, None);
    assert_eq!(results[1].error, None);
    assert_eq!(rt.pending_starts().unwrap().len(), 1);
}

// A deferred item keeps its batch source. The throttle fire marks the run
// that it starts, as the Postgres plugin stores the source with the held
// start.
#[tokio::test]
async fn a_deferred_item_keeps_its_batch_source_when_it_fires() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let report = rt
        .batch_start(&request(
            vec![
                item("hourly", Some("h1"), json!(1)),
                item("hourly", Some("h2"), json!(2)),
            ],
            false,
        ))
        .unwrap();
    assert_eq!(results(report)[1].status, BatchStartItemStatus::Deferred);

    rt.set_clock(|| jiff::Timestamp::now() + jiff::SignedDuration::from_hours(2));
    rt.run_until_idle().await.unwrap();

    let exec = rt.newest_run_of_key("hourly", "h2").unwrap().unwrap();
    assert_eq!(
        start_source(&path, &exec.to_string()).as_deref(),
        Some("batch")
    );
}

// A debounced item with an id may attach to its run. A fresh start must go
// through the debounce, so the batch rejects it with the Postgres text.
#[tokio::test]
async fn a_fresh_debounced_start_with_an_id_is_rejected() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);

    let report = rt
        .batch_start(&request(
            vec![item("debounced", Some("d"), json!({"k": "a"}))],
            false,
        ))
        .unwrap();
    let results = results(report);

    assert_eq!(results[0].status, BatchStartItemStatus::Rejected);
    assert_eq!(results[0].workflow_id.as_deref(), Some("d"));
    assert_eq!(
        results[0].error.as_deref(),
        Some(debounce_fresh_start("d").as_str())
    );
    assert_eq!(run_rows(&path), 0);
}

// An oversized input is a rejection of its item only.
#[tokio::test]
async fn an_oversized_input_rejects_its_item_only() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);

    let report = rt
        .batch_start(&request(
            vec![
                item("echo", Some("big"), json!("x".repeat(2 * 1024 * 1024))),
                item("echo", Some("small"), json!(1)),
            ],
            false,
        ))
        .unwrap();
    let results = results(report);

    assert_eq!(results[0].status, BatchStartItemStatus::Rejected);
    let error = results[0].error.as_deref().unwrap();
    assert!(
        error.starts_with("payload too large: workflow_input"),
        "{error}"
    );
    assert_eq!(results[1].status, BatchStartItemStatus::Started);
    assert_eq!(run_rows(&path), 1);
}

// ── Atomic ───────────────────────────────────────────────────────────────────

// An atomic batch of valid items starts each of them.
#[tokio::test]
async fn an_atomic_batch_starts_every_item() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);

    let report = rt
        .batch_start(&request(
            vec![
                item("echo", Some("a"), json!(1)),
                item("echo", Some("b"), json!(2)),
            ],
            true,
        ))
        .unwrap();
    let results = results(report);

    assert!(
        results
            .iter()
            .all(|r| r.status == BatchStartItemStatus::Started)
    );
    assert_eq!(run_rows(&path), 2);
    rt.run_until_idle().await.unwrap();
    for result in &results {
        assert_replays(
            &rt,
            result.execution_id.as_deref().unwrap().parse().unwrap(),
        )
        .await;
    }
}

// The Postgres pre-validation of an atomic batch rejects the whole batch.
#[tokio::test]
async fn an_atomic_batch_with_an_invalid_item_starts_nothing() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);

    let report = rt
        .batch_start(&request(
            vec![
                item("echo", Some("a"), json!(1)),
                item("nope", Some("n"), json!(0)),
            ],
            true,
        ))
        .unwrap();
    let (message, rejected) = rejected(report);

    assert_eq!(
        message,
        "1 of 2 items failed validation; no executions inserted (atomic=true)"
    );
    assert_eq!(rejected.len(), 1);
    assert_eq!(rejected[0].index, 1);
    assert_eq!(run_rows(&path), 0);
}

// Postgres refuses each throttled item of an atomic batch, since a deferral
// is neither a start nor a rejection.
#[tokio::test]
async fn an_atomic_batch_refuses_a_throttled_workflow() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);

    let report = rt
        .batch_start(&request(vec![item("hourly", Some("h"), json!(1))], true))
        .unwrap();
    let (message, rejected) = rejected(report);

    assert_eq!(
        message,
        "1 of 1 items failed validation; no executions inserted (atomic=true)"
    );
    assert_eq!(
        rejected[0].error.as_deref(),
        Some(
            "workflow 'hourly' has a start-throttle policy; a throttled start cannot be \
             expressed atomically (it may durably defer rather than start or fail) \u{2014} use \
             POST /workflows/hourly/start or a non-atomic batch (atomic=false) instead"
        )
    );
    assert_eq!(run_rows(&path), 0);
}

// A duplicate stops an atomic batch, with the Postgres message. The single
// writer rolls back each earlier item, so the batch starts nothing.
#[tokio::test]
async fn an_atomic_batch_aborts_on_a_duplicate_and_starts_nothing() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let existing = rt
        .start_workflow_with_id("echo", "x", json!("old"))
        .unwrap();

    let report = rt
        .batch_start(&request(
            vec![
                item("echo", Some("a"), json!(1)),
                item("echo", Some("x"), json!(2)),
            ],
            true,
        ))
        .unwrap();
    let (message, rejected) = rejected(report);

    assert_eq!(
        message,
        "atomic batch aborted: item 1 has an existing execution for workflow_id 'x'"
    );
    assert_eq!(rejected.len(), 1);
    assert_eq!(rejected[0].index, 1);
    assert_eq!(
        rejected[0].execution_id.as_deref(),
        Some(existing.to_string().as_str())
    );
    assert_eq!(run_rows(&path), 1, "the first item is rolled back");
}

// A fresh debounced start stops an atomic batch, and the batch starts
// nothing.
#[tokio::test]
async fn an_atomic_batch_aborts_on_a_fresh_debounced_start() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);

    let report = rt
        .batch_start(&request(
            vec![
                item("echo", Some("a"), json!(1)),
                item("debounced", Some("d"), json!({"k": "a"})),
            ],
            true,
        ))
        .unwrap();
    let (message, rejected) = rejected(report);

    assert_eq!(
        message,
        format!(
            "atomic batch aborted: item 1 failed: {}",
            debounce_fresh_start("d")
        )
    );
    assert_eq!(rejected[0].index, 1);
    assert_eq!(run_rows(&path), 0);
}

// ── Caps ─────────────────────────────────────────────────────────────────────

// Mirrors the `max_items_per_batch` cap of the Postgres route.
#[tokio::test]
async fn a_batch_over_the_item_cap_is_refused() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let items = vec![item("echo", None, json!(0)); DEFAULT_BATCH_START_MAX_ITEMS + 1];

    let error = rt.batch_start(&request(items, false)).unwrap_err();

    match error {
        SqliteError::BatchTooLarge(message) => assert_eq!(
            message,
            format!(
                "batch contains {} items; max_items_per_batch is {DEFAULT_BATCH_START_MAX_ITEMS}",
                DEFAULT_BATCH_START_MAX_ITEMS + 1
            )
        ),
        other => panic!("expected a batch that is too large, got {other:?}"),
    }
    assert_eq!(run_rows(&path), 0);
}

// The request has the wire shape of the Postgres route body.
#[test]
fn the_request_reads_the_route_body() {
    let request: BatchStartRequest = serde_json::from_value(json!({
        "items": [{"workflow_name": "echo", "workflow_id": "a", "input": 1}],
        "atomic": true,
    }))
    .unwrap();
    assert!(request.atomic);
    assert_eq!(request.items[0].workflow_name, "echo");
}

// Mirrors the Postgres batch item fields `priority` and `fairness_key`. Each
// started run stores them. A key on a throttled item is refused, as the
// Postgres route refuses it.
#[tokio::test]
async fn an_item_priority_and_fairness_key_reach_its_run() {
    let (_dir, path) = temp_db();
    let mut rt = runtime(&path);
    let mut keyed = item("echo", Some("k"), json!(0));
    keyed.priority = Some(Priority::Critical);
    keyed.fairness_key = Some("tenant-a".to_string());
    let mut throttled = item("hourly", Some("h"), json!(0));
    throttled.fairness_key = Some("tenant-a".to_string());

    let report = rt
        .batch_start(&request(vec![keyed, throttled], false))
        .unwrap();
    let results = results(report);

    assert_eq!(results[0].status, BatchStartItemStatus::Started);
    let exec = results[0].execution_id.as_deref().unwrap();
    let raw = rusqlite::Connection::open(&path).unwrap();
    let (priority, key): (i64, Option<String>) = raw
        .query_row(
            "SELECT priority, fairness_key FROM harvest_executions WHERE exec_id = ?1",
            [exec],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(priority, i64::from(Priority::Critical.as_i32()));
    assert_eq!(key.as_deref(), Some("tenant-a"));
    assert_eq!(results[1].status, BatchStartItemStatus::Rejected);
    assert_eq!(
        results[1].error.as_deref(),
        Some("fairness_key cannot be combined with a throttled start")
    );
}
