//! The completion trigger fire GC of the summary tier on the `SQLite`
//! backend.
//!
//! Each test mirrors a Postgres test of `retention_summary_tests.rs`. A fire
//! row expires with the summary of its target, at the summary age. A fire
//! stays while its outbox row waits for the relay. It also stays while its
//! source run row exists, because it stops a second fire of that run.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]

use std::path::Path;
use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest::retention::SummaryPolicy;
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};
use uuid::Uuid;

/// Returns its input.
#[workflow]
async fn source(_ctx: &WorkflowContext, value: Value) -> Result<Value, String> {
    Ok(value)
}

fn runtime(path: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&source_info());
    rt
}

fn raw(path: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(path).unwrap()
}

/// The summary age of the tests: one hour.
const fn hourly() -> SummaryPolicy {
    SummaryPolicy::for_duration(Duration::from_secs(3_600))
}

/// Two days before `now`, past the summary age.
fn old(now: Timestamp) -> Timestamp {
    now - SignedDuration::from_hours(48)
}

/// Insert a fire of the run `source` at `fired_at`, with `outcome`. Returns
/// the trigger id.
fn insert_fire(path: &Path, source: &str, fired_at: Timestamp, outcome: Option<&str>) -> String {
    let trigger = Uuid::new_v4().to_string();
    raw(path)
        .execute(
            "INSERT INTO harvest_completion_trigger_fires \
               (source_exec_id, trigger_id, fired_at_us, outcome) VALUES (?1, ?2, ?3, ?4)",
            rusqlite::params![source, trigger, fired_at.as_microsecond(), outcome],
        )
        .unwrap();
    trigger
}

/// Insert a fire of a run that no row holds. Returns the source id.
fn insert_orphan_fire(path: &Path, fired_at: Timestamp) -> String {
    let source = Uuid::new_v4().to_string();
    insert_fire(path, &source, fired_at, None);
    source
}

/// Insert an outbox row for the fire `(source, trigger)`. The relay has not
/// delivered it.
fn insert_outbox(path: &Path, source: &str, trigger: &str) {
    raw(path)
        .execute(
            "INSERT INTO harvest_completion_trigger_outbox \
               (id, source_exec_id, trigger_id, target_shard, target_workflow_name, \
                target_workflow_id, target_input, priority, max_workflow_input_bytes, \
                created_at_us) \
             VALUES (?1, ?2, ?3, 0, 't', 'tid', '{}', '\"Normal\"', 1024, 0)",
            rusqlite::params![Uuid::new_v4().to_string(), source, trigger],
        )
        .unwrap();
}

/// The source ids of the stored fires, in id order.
fn fire_sources(path: &Path) -> Vec<String> {
    let conn = raw(path);
    let mut stmt = conn
        .prepare("SELECT source_exec_id FROM harvest_completion_trigger_fires ORDER BY 1")
        .unwrap();
    stmt.query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// Run the summary GC at `now` under `policy`.
fn collect(rt: &mut SqliteRuntime, now: Timestamp, policy: &SummaryPolicy, dry_run: bool) {
    rt.purge_expired_summaries_as_of(now, policy, dry_run)
        .unwrap();
}

/// A delivered fire past the summary age goes. A young fire stays.
#[tokio::test]
async fn summary_gc_prunes_a_delivered_fire_past_the_horizon() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("prune.db");
    let mut rt = runtime(&path);
    let now = Timestamp::now();
    insert_orphan_fire(&path, old(now));
    let young = insert_orphan_fire(&path, now - SignedDuration::from_mins(5));

    collect(&mut rt, now, &hourly(), false);

    assert_eq!(fire_sources(&path), [young], "only the young fire stays");
}

/// A fire with an outbox row waits for the relay. It stays at any age.
#[tokio::test]
async fn summary_gc_keeps_a_fire_that_still_has_an_outbox_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("outbox.db");
    let mut rt = runtime(&path);
    let now = Timestamp::now();
    let pending = Uuid::new_v4().to_string();
    let trigger = insert_fire(&path, &pending, old(now), None);
    insert_outbox(&path, &pending, &trigger);

    collect(&mut rt, now, &hourly(), false);

    assert_eq!(fire_sources(&path), [pending], "a pending relay is kept");
}

/// The fire row stops a second fire of its source run. It stays while that
/// run has a row.
#[tokio::test]
async fn summary_gc_keeps_a_fire_whose_source_execution_still_exists() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("live.db");
    let mut rt = runtime(&path);
    let exec = rt.start_workflow("source", json!(1)).unwrap();
    let end = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(end, RunState::Completed(_)), "{end:?}");
    let now = Timestamp::now();
    insert_fire(&path, &exec.to_string(), old(now), None);

    collect(&mut rt, now, &hourly(), false);

    assert_eq!(
        fire_sources(&path),
        [exec.to_string()],
        "a live source keeps its fire"
    );
}

/// With no summary age, each fire stays. The summary age is the only signal
/// that the GC follows.
#[tokio::test]
async fn fire_gc_is_off_without_a_summary_horizon() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unbounded.db");
    let mut rt = runtime(&path);
    let now = Timestamp::now();
    let kept = insert_orphan_fire(&path, now - SignedDuration::from_hours(720));

    collect(&mut rt, now, &SummaryPolicy::unbounded(), false);

    assert_eq!(fire_sources(&path), [kept]);
}

/// More expired fires than one batch all go in one GC call. The count ends
/// on a short batch, one past two full batches.
#[tokio::test]
async fn fire_gc_drains_several_batches() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("batches.db");
    let mut rt = runtime(&path);
    let now = Timestamp::now();
    let conn = raw(&path);
    conn.execute_batch(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 513) \
         INSERT INTO harvest_completion_trigger_fires (source_exec_id, trigger_id, fired_at_us) \
         SELECT 'gone-' || i, 'trigger-' || i, 0 FROM n",
    )
    .unwrap();
    drop(conn);

    collect(&mut rt, now, &hourly(), false);

    assert_eq!(fire_sources(&path).len(), 0, "each expired fire goes");
}

/// A resolved skip has no target and no outbox row. It expires as a fire
/// does. Only the fire that waits for the relay stays.
#[tokio::test]
async fn fire_gc_deletes_resolved_fires_and_keeps_only_pinned_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("resolved.db");
    let mut rt = runtime(&path);
    let now = Timestamp::now();
    for outcome in ["admission_blocked", "payload_too_large"] {
        insert_fire(&path, &Uuid::new_v4().to_string(), old(now), Some(outcome));
    }
    insert_orphan_fire(&path, old(now));
    let pinned = Uuid::new_v4().to_string();
    let trigger = insert_fire(
        &path,
        &pinned,
        old(now) - SignedDuration::from_hours(24),
        None,
    );
    insert_outbox(&path, &pinned, &trigger);

    collect(&mut rt, now, &hourly(), false);

    assert_eq!(fire_sources(&path), [pinned], "only the pinned fire stays");
}

/// A dry run deletes no fire.
#[tokio::test]
async fn fire_gc_does_nothing_in_dry_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dry.db");
    let mut rt = runtime(&path);
    let now = Timestamp::now();
    let kept = insert_orphan_fire(&path, old(now));

    collect(&mut rt, now, &hourly(), true);

    assert_eq!(fire_sources(&path), [kept]);
}

/// The fire GC reads at most the configured batch size in one write
/// transaction, as the Postgres GC does with `RetentionConfig::batch_size`.
#[tokio::test]
async fn fire_gc_honours_the_configured_batch_size() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("batch.db");
    let mut rt = runtime(&path);
    let now = Timestamp::now();
    for _ in 0..5 {
        insert_orphan_fire(&path, old(now));
    }
    let seen = std::sync::Arc::new(std::sync::Mutex::new(0_u32));
    let sink = std::sync::Arc::clone(&seen);
    rt.observe_statements(move |trace| {
        if trace
            .sql
            .contains("FROM harvest_completion_trigger_fires f")
        {
            *sink.lock().unwrap() += 1;
        }
    })
    .unwrap();

    rt.purge_expired_summaries_in_batches_as_of(now, &hourly(), false, 2)
        .unwrap();
    rt.stop_observing_statements().unwrap();

    assert!(fire_sources(&path).is_empty(), "each expired fire goes");
    assert_eq!(
        *seen.lock().unwrap(),
        3,
        "five fires in batches of two take three reads"
    );
}
