//! The summary tier of a retention purge on the `SQLite` backend.
//!
//! Each test mirrors a Postgres test of `retention_summary_tests.rs`. A purge
//! with a summary policy demotes each removed run into a row of
//! `harvest_execution_summaries`. The same transaction writes the row and
//! removes the run. A summary GC removes the rows past the summary age. Each
//! history here replays on the core `WorkflowReplayer` before its purge.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]
// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::ExecutionId;
use autumn_harvest::prelude::*;
use autumn_harvest::retention::{SummaryPolicy, SummaryQuery};
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest_sqlite::{
    PurgePolicy, RunState, SqliteError, SqliteReader, SqliteRuntime, StartOptions,
};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

use super::dispatch_support::assert_replays;

/// Fails with `boom`.
#[workflow]
async fn orders(_ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    Err("boom".to_owned())
}

/// Returns its input.
#[workflow]
async fn echo(_ctx: &WorkflowContext, value: Value) -> Result<Value, String> {
    Ok(value)
}

/// Runs an `echo` child with its input and returns the child result.
#[workflow]
async fn elder(ctx: &WorkflowContext, value: Value) -> Result<Value, String> {
    ctx.spawn_child_workflow_raw("echo", value)
        .await
        .map_err(|e| e.to_string())
}

const DAY: Duration = Duration::from_hours(24);

/// Records each `record_summary_deleted` call.
#[derive(Default)]
struct Spy {
    summary_deleted: Mutex<Vec<(String, u64)>>,
}

impl Spy {
    fn summary_deleted(&self) -> Vec<(String, u64)> {
        self.summary_deleted.lock().unwrap().clone()
    }
}

impl MetricsRecorder for Spy {
    fn record_summary_deleted(&self, workflow: &str, count: u64) {
        self.summary_deleted
            .lock()
            .unwrap()
            .push((workflow.to_owned(), count));
    }
}

fn runtime(path: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&orders_info());
    rt.register_workflow(&echo_info());
    rt.register_workflow(&elder_info());
    rt
}

/// Two days from now, so a run closed now is two days old.
fn two_days_on() -> Timestamp {
    Timestamp::now() + SignedDuration::from_hours(48)
}

/// Start `workflow` with `input`, `id` and `attrs`, drive it to its end and
/// check that its history replays.
async fn finish(
    rt: &mut SqliteRuntime,
    workflow: &str,
    id: &str,
    input: Value,
    attrs: Option<Value>,
) -> ExecutionId {
    let mut options = StartOptions::new().workflow_id(id);
    if let Some(Value::Object(attrs)) = attrs {
        for (key, value) in attrs {
            options = options.search_attribute(key, value);
        }
    }
    let exec = rt
        .start_workflow_with_options(workflow, input, options)
        .unwrap()
        .exec_id;
    let end = rt.run_until_blocked(exec).await.unwrap();
    assert!(
        matches!(end, RunState::Completed(_) | RunState::Failed(_)),
        "{end:?}"
    );
    let handler = match workflow {
        "orders" => orders_info().handler,
        "elder" => elder_info().handler,
        _ => echo_info().handler,
    };
    assert_replays(workflow, handler, rt.load_history(exec).unwrap()).await;
    exec
}

fn raw(path: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(path).unwrap()
}

fn count(path: &Path, table: &str) -> i64 {
    raw(path)
        .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
            row.get(0)
        })
        .unwrap()
}

/// One stored summary row, read with no runtime code.
#[derive(Debug)]
struct Row {
    workflow_name: String,
    workflow_id: String,
    state: String,
    started_at: i64,
    completed_at: i64,
    duration_ms: Option<i64>,
    search_attrs: Option<Value>,
    result: Option<Value>,
    error: Option<String>,
    summarized_at: i64,
}

fn summary(path: &Path, exec: ExecutionId) -> Option<Row> {
    let json = |text: Option<String>| text.map(|t| serde_json::from_str::<Value>(&t).unwrap());
    raw(path)
        .query_row(
            "SELECT workflow_name, workflow_id, state, started_at, completed_at, duration_ms, \
             search_attrs, result, error, summarized_at \
             FROM harvest_execution_summaries WHERE exec_id = ?1",
            [exec.to_string()],
            |row| {
                Ok(Row {
                    workflow_name: row.get(0)?,
                    workflow_id: row.get(1)?,
                    state: row.get(2)?,
                    started_at: row.get(3)?,
                    completed_at: row.get(4)?,
                    duration_ms: row.get(5)?,
                    search_attrs: json(row.get(6)?),
                    result: json(row.get(7)?),
                    error: row.get(8)?,
                    summarized_at: row.get(9)?,
                })
            },
        )
        .ok()
}

/// The start and close times of the run row of `exec`, in microseconds.
fn run_times(path: &Path, exec: ExecutionId) -> (i64, i64) {
    raw(path)
        .query_row(
            "SELECT started_at, closed_at FROM harvest_executions WHERE exec_id = ?1",
            [exec.to_string()],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap()
}

/// Insert a summary row that completed at `completed_at`.
fn insert_summary(path: &Path, workflow: &str, id: &str, completed_at: Timestamp) -> String {
    let exec = ExecutionId::new().to_string();
    let completed = completed_at.as_microsecond();
    raw(path)
        .execute(
            "INSERT INTO harvest_execution_summaries (exec_id, workflow_name, workflow_id, \
             state, started_at, completed_at, duration_ms, summarized_at) \
             VALUES (?1, ?2, ?3, 'COMPLETED', ?4, ?5, 5000, ?5)",
            rusqlite::params![exec, workflow, id, completed - 5_000_000, completed],
        )
        .unwrap();
    exec
}

fn gone(rt: &SqliteRuntime, exec: ExecutionId) -> bool {
    matches!(rt.describe(exec), Err(SqliteError::ExecutionNotFound(_)))
}

/// With no summary policy, a purge removes the run and writes no summary.
#[tokio::test]
async fn summary_disabled_deletes_and_writes_no_summary() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("off.db");
    let mut rt = runtime(&path);
    let exec = finish(&mut rt, "echo", "w1", json!(1), None).await;

    let report = rt
        .purge_with_as_of(two_days_on(), &PurgePolicy::new().max_age(DAY))
        .unwrap();

    assert_eq!(report.removed, 1);
    assert_eq!(report.summarized, 0, "no summary without a policy");
    assert!(gone(&rt, exec));
    assert_eq!(count(&path, "harvest_execution_summaries"), 0);
}

/// A purge with a summary policy writes one summary row per removed run. It
/// keeps the identity, the timing and the search attributes. With no payload
/// capture, the result and the error stay NULL.
#[tokio::test]
async fn delete_demotes_into_a_summary_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("demote.db");
    let mut rt = runtime(&path);
    let exec = finish(
        &mut rt,
        "orders",
        "o1",
        json!(1),
        Some(json!({"tenant": "acme"})),
    )
    .await;
    let (started, closed) = run_times(&path, exec);

    let policy = PurgePolicy::new()
        .max_age(DAY)
        .summary(SummaryPolicy::for_days(30));
    let now = two_days_on();
    let report = rt.purge_with_as_of(now, &policy).unwrap();

    assert_eq!(report.removed, 1);
    assert_eq!(report.summarized, 1, "one summary demoted");
    assert!(gone(&rt, exec), "the run goes");
    assert_eq!(count(&path, "harvest_events"), 0, "its history goes");

    let row = summary(&path, exec).expect("a summary row");
    assert_eq!(row.workflow_name, "orders");
    assert_eq!(row.workflow_id, "o1");
    assert_eq!(row.state, "FAILED");
    assert_eq!(row.started_at, started);
    assert_eq!(row.completed_at, closed);
    assert_eq!(row.duration_ms, Some(((closed - started) / 1000).max(0)));
    assert_eq!(row.search_attrs, Some(json!({"tenant": "acme"})));
    assert_eq!(row.summarized_at, now.as_microsecond());
    assert!(
        row.result.is_none(),
        "no result captured when capture is off"
    );
    assert!(row.error.is_none(), "no error captured when capture is off");
}

/// A dry run counts the runs and writes no summary.
#[tokio::test]
async fn a_dry_run_writes_no_summary() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dry.db");
    let mut rt = runtime(&path);
    let exec = finish(&mut rt, "echo", "d1", json!(1), None).await;

    let policy = PurgePolicy::new()
        .max_age(DAY)
        .dry_run(true)
        .summary(SummaryPolicy::for_days(30));
    let report = rt.purge_with_as_of(two_days_on(), &policy).unwrap();

    assert_eq!(report.removed, 1, "the dry run counts the run");
    assert_eq!(report.summarized, 0);
    assert!(!gone(&rt, exec), "the dry run removes nothing");
    assert_eq!(count(&path, "harvest_execution_summaries"), 0);
}

/// Payload capture stores a small result and error verbatim. A result over
/// the cap becomes a typed `too_large` marker.
#[tokio::test]
async fn payload_capture_stores_verbatim_and_marks_oversized() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("capture.db");
    let mut rt = runtime(&path);
    let small_output = json!({"ok": true, "n": 7});
    let small = finish(&mut rt, "echo", "s1", small_output.clone(), None).await;
    let big = finish(
        &mut rt,
        "echo",
        "b1",
        json!({"blob": "x".repeat(500)}),
        None,
    )
    .await;
    let failed = finish(&mut rt, "orders", "f1", json!(1), None).await;

    let policy = PurgePolicy::new().max_age(DAY).summary(
        SummaryPolicy::for_days(30)
            .with_payload_capture()
            .with_max_payload_bytes(64),
    );
    let report = rt.purge_with_as_of(two_days_on(), &policy).unwrap();
    assert_eq!(report.summarized, 3);

    let small = summary(&path, small).expect("small summary");
    assert_eq!(small.result, Some(small_output), "stored verbatim");
    let failed = summary(&path, failed).expect("failed summary");
    assert_eq!(failed.error.as_deref(), Some("boom"));

    let big = summary(&path, big).expect("big summary");
    let marker = big.result.expect("a result marker");
    assert_eq!(marker["_harvest_omitted"], true);
    assert_eq!(marker["reason"], "too_large");
    assert!(
        marker["bytes"].as_u64().unwrap() > 64,
        "the marker reports the size of the omitted payload"
    );
}

/// An offloaded output becomes an `offloaded` marker. The blob reference
/// never goes into the summary.
#[tokio::test]
async fn offloaded_payload_is_marked_not_stored() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("offload.db");
    let mut rt = runtime(&path);
    let exec = finish(&mut rt, "echo", "of1", json!(1), None).await;
    let envelope = json!({
        "_harvest_offload_envelope": 1,
        "store_id": "s3",
        "key": "blob/abc123",
        "len": 2_000_000,
        "checksum": "deadbeef",
    });
    raw(&path)
        .execute(
            "UPDATE harvest_executions SET output_json = ?1 WHERE exec_id = ?2",
            rusqlite::params![envelope.to_string(), exec.to_string()],
        )
        .unwrap();

    let policy = PurgePolicy::new()
        .max_age(DAY)
        .summary(SummaryPolicy::for_days(30).with_payload_capture());
    rt.purge_with_as_of(two_days_on(), &policy).unwrap();

    let marker = summary(&path, exec).unwrap().result.expect("a marker");
    assert_eq!(marker["_harvest_omitted"], true);
    assert_eq!(marker["reason"], "offloaded");
    assert!(marker.get("key").is_none(), "no blob reference leaks");
}

/// The summary GC removes the rows past the summary age and records the
/// count of each workflow type. A young row stays.
#[tokio::test]
async fn summary_gc_deletes_expired_and_emits_metric() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gc.db");
    let mut rt = runtime(&path);
    let spy = Arc::new(Spy::default());
    rt.set_metrics(spy.clone());

    let now = Timestamp::now();
    insert_summary(&path, "gc_wf", "g1", now - SignedDuration::from_hours(48));
    insert_summary(&path, "gc_wf", "g2", now - SignedDuration::from_hours(72));
    let young = insert_summary(&path, "gc_wf", "g3", now - SignedDuration::from_mins(5));

    let policy = SummaryPolicy::for_duration(Duration::from_secs(3_600));
    let dry = rt
        .purge_expired_summaries_as_of(now, &policy, true)
        .unwrap();
    assert_eq!(dry.get("gc_wf"), Some(&2), "a dry run counts");
    assert_eq!(count(&path, "harvest_execution_summaries"), 3);
    assert!(
        spy.summary_deleted().is_empty(),
        "a dry run records nothing"
    );

    let deleted = rt
        .purge_expired_summaries_as_of(now, &policy, false)
        .unwrap();
    assert_eq!(deleted.get("gc_wf"), Some(&2));
    assert_eq!(
        count(&path, "harvest_execution_summaries"),
        1,
        "only the young summary survives"
    );
    let left: String = raw(&path)
        .query_row(
            "SELECT exec_id FROM harvest_execution_summaries",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(left, young);
    assert_eq!(
        spy.summary_deleted(),
        vec![("gc_wf".to_owned(), 2)],
        "the GC records the count of each workflow type"
    );
}

/// The number of times the runtime ran a statement that holds `needle`.
fn runs_of(rt: &mut SqliteRuntime, needle: &'static str) -> Arc<Mutex<u32>> {
    let seen = Arc::new(Mutex::new(0_u32));
    let sink = Arc::clone(&seen);
    rt.observe_statements(move |trace| {
        if trace.sql.contains(needle) {
            *sink.lock().unwrap() += 1;
        }
    })
    .unwrap();
    seen
}

/// The summary GC deletes at most the configured batch size in one write
/// transaction, as the Postgres GC does with `RetentionConfig::batch_size`.
#[tokio::test]
async fn summary_gc_honours_the_configured_batch_size() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("batch.db");
    let mut rt = runtime(&path);
    let now = Timestamp::now();
    for n in 0..5 {
        insert_summary(
            &path,
            "gc_wf",
            &format!("b{n}"),
            now - SignedDuration::from_hours(48 + n),
        );
    }
    let batches = runs_of(&mut rt, "DELETE FROM harvest_execution_summaries");

    let policy = SummaryPolicy::for_duration(Duration::from_secs(3_600));
    let deleted = rt
        .purge_expired_summaries_in_batches_as_of(now, &policy, false, 2)
        .unwrap();
    rt.stop_observing_statements().unwrap();

    assert_eq!(deleted.get("gc_wf"), Some(&5));
    assert_eq!(count(&path, "harvest_execution_summaries"), 0);
    assert_eq!(
        *batches.lock().unwrap(),
        3,
        "five rows in batches of two take three deletes"
    );
}

/// An unbounded summary age never removes a summary.
#[tokio::test]
async fn unbounded_summary_retention_never_gcs() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unbounded.db");
    let mut rt = runtime(&path);
    let spy = Arc::new(Spy::default());
    rt.set_metrics(spy.clone());

    let now = Timestamp::now();
    insert_summary(
        &path,
        "keep",
        "k1",
        now - SignedDuration::from_hours(87_600),
    );
    insert_summary(
        &path,
        "keep",
        "k2",
        now - SignedDuration::from_hours(24_000),
    );

    let deleted = rt
        .purge_expired_summaries_as_of(now, &SummaryPolicy::unbounded(), false)
        .unwrap();
    assert!(deleted.is_empty());
    assert_eq!(count(&path, "harvest_execution_summaries"), 2);
    assert_eq!(spy.summary_deleted(), [], "no GC under an unbounded age");
}

/// The reader lists the summaries newest first, with the Postgres filters,
/// order and keyset cursor.
#[tokio::test]
async fn the_reader_lists_summaries_with_filters_and_a_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("list.db");
    let mut rt = runtime(&path);
    let acme = finish(
        &mut rt,
        "echo",
        "b-1",
        json!(1),
        Some(json!({"tenant": "acme"})),
    )
    .await;
    let globex = finish(
        &mut rt,
        "orders",
        "o-1",
        json!(1),
        Some(json!({"tenant": "globex"})),
    )
    .await;
    let policy = PurgePolicy::new()
        .max_age(DAY)
        .summary(SummaryPolicy::unbounded());
    rt.purge_with_as_of(two_days_on(), &policy).unwrap();

    let reader = SqliteReader::open(&path).unwrap();
    let all = reader.list_summaries(&SummaryQuery::default(), 10).unwrap();
    let ids: Vec<&str> = all.iter().map(|row| row.exec_id.as_str()).collect();
    assert_eq!(ids, [globex.to_string(), acme.to_string()], "newest first");
    assert_eq!(all[0].state, "FAILED");
    assert_eq!(all[0].search_attrs, Some(json!({"tenant": "globex"})));

    let filtered = |query: SummaryQuery| {
        reader
            .list_summaries(&query, 10)
            .unwrap()
            .into_iter()
            .map(|row| row.workflow_id)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        filtered(SummaryQuery {
            states: vec!["FAILED".to_owned()],
            ..SummaryQuery::default()
        }),
        ["o-1"]
    );
    assert_eq!(
        filtered(SummaryQuery {
            workflow_name: Some("echo".to_owned()),
            ..SummaryQuery::default()
        }),
        ["b-1"]
    );
    assert_eq!(
        filtered(SummaryQuery {
            search_attrs: vec![json!({"tenant": "acme"})],
            ..SummaryQuery::default()
        }),
        ["b-1"]
    );
    assert_eq!(
        filtered(SummaryQuery {
            ascending: true,
            ..SummaryQuery::default()
        }),
        ["b-1", "o-1"]
    );
    let first = &all[0];
    let cursor = (first.completed_at, first.exec_id.parse().unwrap());
    assert_eq!(
        filtered(SummaryQuery {
            cursor: Some(cursor),
            ..SummaryQuery::default()
        }),
        ["b-1"],
        "the cursor walks past the first row"
    );
}

/// The erasure tombstone of a payload field.
fn erased() -> Value {
    json!({"_harvest_erased": true})
}

/// The only child run of `parent`.
fn only_child(path: &Path, parent: ExecutionId) -> ExecutionId {
    raw(path)
        .query_row(
            "SELECT exec_id FROM harvest_executions WHERE parent_exec_id = ?1",
            [parent.to_string()],
            |row| row.get::<_, String>(0),
        )
        .unwrap()
        .parse()
        .unwrap()
}

/// An erasure of a run that only a summary keeps succeeds. It tombstones the
/// result and the search attributes of the summary, and keeps the error, as
/// on Postgres.
#[tokio::test]
async fn erase_scrubs_a_summary_only_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("erase.db");
    let mut rt = runtime(&path);
    let secret = finish(
        &mut rt,
        "echo",
        "e-1",
        json!({"pii": "secret-result"}),
        Some(json!({"pii": "secret-attr"})),
    )
    .await;
    let failed = finish(&mut rt, "orders", "e-2", json!(1), None).await;
    let policy = PurgePolicy::new()
        .max_age(DAY)
        .summary(SummaryPolicy::for_days(30).with_payload_capture());
    rt.purge_with_as_of(two_days_on(), &policy).unwrap();
    assert!(gone(&rt, secret));

    let outcome = rt.erase_workflow_payloads(secret, "dsr").unwrap();
    assert!(outcome.summary_scrubbed, "{outcome:?}");
    assert!(!outcome.execution_row_scrubbed, "{outcome:?}");
    assert_eq!(outcome.execution_id, secret.to_string());
    let row = summary(&path, secret).unwrap();
    assert_eq!(row.result, Some(erased()));
    assert_eq!(row.search_attrs, Some(erased()));
    assert_eq!(row.workflow_id, "e-1", "the identity stays");

    let outcome = rt.erase_workflow_payloads(failed, "dsr").unwrap();
    assert!(outcome.summary_scrubbed);
    let row = summary(&path, failed).unwrap();
    assert_eq!(row.error.as_deref(), Some("boom"), "the error text stays");

    assert!(
        matches!(
            rt.erase_workflow_payloads(ExecutionId::new(), "dsr"),
            Err(SqliteError::ExecutionNotFound(_))
        ),
        "an id with no run and no summary is unknown"
    );
}

/// The cascade of an erasure reaches a child that only a summary keeps,
/// whether the parent is a summary too or still a run.
#[tokio::test]
async fn erase_cascades_into_a_summarized_child() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cascade.db");
    let mut rt = runtime(&path);
    let live_parent = finish(&mut rt, "elder", "p-1", json!({"pii": "kid-1"}), None).await;
    let live_kid = only_child(&path, live_parent);
    assert_replays(
        "echo",
        echo_info().handler,
        rt.load_history(live_kid).unwrap(),
    )
    .await;

    // Only the children go, so the first parent stays a run.
    let kids_only = PurgePolicy::new()
        .override_age("echo", DAY)
        .summary(SummaryPolicy::for_days(30).with_payload_capture());
    rt.purge_with_as_of(two_days_on(), &kids_only).unwrap();
    assert!(gone(&rt, live_kid) && !gone(&rt, live_parent));

    let outcome = rt.erase_workflow_payloads(live_parent, "dsr").unwrap();
    assert!(outcome.execution_row_scrubbed);
    assert_eq!(outcome.children.len(), 1, "{outcome:?}");
    assert_eq!(outcome.children[0].execution_id, live_kid.to_string());
    assert!(outcome.children[0].summary_scrubbed);
    assert_eq!(summary(&path, live_kid).unwrap().result, Some(erased()));

    // Now both levels are summaries.
    let parent = finish(&mut rt, "elder", "p-2", json!({"pii": "kid-2"}), None).await;
    let kid = only_child(&path, parent);
    let everything = PurgePolicy::new()
        .max_age(DAY)
        .summary(SummaryPolicy::for_days(30).with_payload_capture());
    rt.purge_with_as_of(two_days_on(), &everything).unwrap();
    assert!(gone(&rt, parent) && gone(&rt, kid));

    let outcome = rt.erase_workflow_payloads(parent, "dsr").unwrap();
    assert!(outcome.summary_scrubbed);
    assert_eq!(outcome.children.len(), 1, "{outcome:?}");
    assert_eq!(outcome.children[0].execution_id, kid.to_string());
    assert!(outcome.children[0].summary_scrubbed);
    assert_eq!(summary(&path, parent).unwrap().result, Some(erased()));
    assert_eq!(summary(&path, kid).unwrap().result, Some(erased()));
}
