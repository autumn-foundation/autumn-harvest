#![cfg(feature = "db")]
//! Per-workflow-type history retention override behavioral tests — issue #737.
//!
//! Drives the real retention janitor end-to-end (`RetentionRuntime::spawn` +
//! `run_now`) against a Postgres instance and asserts:
//!
//! - AC3: a type whose override is *longer* than the global default is NOT
//!   deleted at the global age — it survives until its own age.
//! - AC4: a type whose override is *shorter* than the global default is
//!   deleted at its own (earlier) age.
//! - AC7: `dry_run` reports per-type would-delete counts and deletes nothing.
//! - AC8: the `record_retention_deleted` metric carries a per-workflow label
//!   for real deletes only.
//! - AC9: with no overrides, behavior is identical to the single-`max_age`
//!   deployment.
//!
//! Execution: set `HARVEST_TEST_DATABASE_URL` to a migrated Postgres to run
//! against it directly (single-threaded, each test scrubs the executions table
//! first). Otherwise a fresh testcontainers Postgres boots with the full
//! migration bundle (`autumn_harvest::test_init_sql()`).

use jiff_diesel::ToDiesel;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::WorkflowEvent;
use autumn_harvest::history_export::HistoryExportDocument;
use autumn_harvest::retention::{
    ArchiverFuture, HistoryArchiver, RetentionConfig, RetentionRuntime,
};
use autumn_harvest::shard::ShardedDbPool;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest::types::ExecutionId;
use autumn_harvest::worker::DbPool;
use diesel::sql_types::{Nullable, Text, Timestamptz};
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use jiff::Timestamp;
use testcontainers::ContainerAsync;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

fn init_sql() -> Vec<u8> {
    autumn_harvest::test_init_sql().as_bytes().to_vec()
}

/// Capturing metrics recorder — records `(workflow, count)` from
/// `record_retention_deleted` (issue #737, AC8). All other methods no-op via
/// trait defaults.
#[derive(Default)]
struct CapturingMetrics {
    deleted: Mutex<Vec<(String, u64)>>,
}

impl CapturingMetrics {
    fn deleted(&self) -> Vec<(String, u64)> {
        self.deleted.lock().unwrap().clone()
    }
}

impl MetricsRecorder for CapturingMetrics {
    fn record_retention_deleted(&self, workflow: &str, count: u64) {
        self.deleted
            .lock()
            .unwrap()
            .push((workflow.to_string(), count));
    }
}

/// Returns a live URL to a migrated Postgres, keeping the container (if any)
/// alive for the test's duration.
async fn setup_db() -> (String, Option<ContainerAsync<Postgres>>) {
    if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        return (url, None);
    }
    let container = Postgres::default()
        .with_init_sql(init_sql())
        .with_tag("16")
        .start()
        .await
        .expect("failed to start Postgres container");
    let host = container.get_host().await.expect("host");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
    (url, Some(container))
}

fn build_pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(8)
        .build()
        .expect("pool build failed")
}

/// Scrubs all workflow executions (cascades to events/tasks/etc.) plus the
/// tables retention touches, so a shared migrated DB stays isolated per test.
async fn scrub(conn: &mut AsyncPgConnection) {
    for stmt in [
        "DELETE FROM harvest_completion_deliveries",
        "DELETE FROM harvest_dead_letters",
        "DELETE FROM harvest_workflow_executions",
    ] {
        diesel::sql_query(stmt).execute(conn).await.expect(stmt);
    }
}

/// Inserts a terminal (COMPLETED) execution with a distinct name/id and the
/// given completion timestamp, plus one trivial event so history exists.
async fn insert_completed(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    completed_at: Timestamp,
) -> uuid::Uuid {
    let id: uuid::Uuid = diesel::sql_query(
        "INSERT INTO harvest_workflow_executions
            (workflow_name, workflow_id, shard_id, state, input, started_at, completed_at)
         VALUES ($1, $2, 0, 'COMPLETED', '{}'::jsonb, $3, $3)
         RETURNING id",
    )
    .bind::<Text, _>(workflow_name)
    .bind::<Text, _>(workflow_id)
    .bind::<Timestamptz, _>(completed_at.to_diesel())
    .get_result::<IdRow>(conn)
    .await
    .expect("insert execution")
    .id;

    diesel::sql_query(
        "INSERT INTO harvest_events (workflow_exec_id, event_id, event_type, event_data)
         VALUES ($1, 0, 'WorkflowStarted', '{\"type\":\"WorkflowStarted\",\"data\":{}}'::jsonb)",
    )
    .bind::<diesel::sql_types::Uuid, _>(id)
    .execute(conn)
    .await
    .expect("insert event");
    id
}

#[derive(diesel::QueryableByName)]
struct IdRow {
    #[diesel(sql_type = diesel::sql_types::Uuid)]
    id: uuid::Uuid,
}

#[derive(diesel::QueryableByName)]
struct ExistsRow {
    #[diesel(sql_type = Nullable<Text>)]
    workflow_name: Option<String>,
}

/// Returns the sorted set of surviving execution `workflow_name`s.
async fn surviving_names(conn: &mut AsyncPgConnection) -> Vec<String> {
    let rows = diesel::sql_query(
        "SELECT workflow_name FROM harvest_workflow_executions ORDER BY workflow_name",
    )
    .load::<ExistsRow>(conn)
    .await
    .expect("load survivors");
    rows.into_iter().filter_map(|r| r.workflow_name).collect()
}

/// Drives a single retention tick to completion and returns the shard-0 result.
async fn run_one_tick(
    pool: DbPool,
    config: RetentionConfig,
    metrics: Arc<CapturingMetrics>,
) -> autumn_harvest::retention::RetentionTickResult {
    let pools = ShardedDbPool::single(pool);
    let runtime = RetentionRuntime::spawn(pools, config, metrics, None, None)
        .expect("retention runtime should spawn when enabled");
    runtime.run_now();

    // Poll until the shard-0 tick reports a run (ran_at set), then shut down.
    let mut result = None;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let snap = runtime.monitor().snapshot();
        if let Some(r) = snap.per_shard.iter().find(|r| r.shard == 0)
            && r.ran_at.is_some()
        {
            result = Some(r.clone());
            break;
        }
    }
    runtime.shutdown();
    result.expect("retention tick did not report a result in time")
}

/// A config with only workflow-history retention active (audit/schedule purges
/// off) so the tick's observable effect is deterministic.
fn history_only(max_age: Option<Duration>) -> RetentionConfig {
    RetentionConfig {
        max_age_secs: max_age.map(|d| d.as_secs()),
        audit_retention_days: 0,
        schedule_decision_retention_days: 0,
        ..RetentionConfig::default()
    }
}

// AC3 + AC4 + AC8: a longer override survives the global age. A shorter
// override is deleted at its own earlier age. The metric labels the deleted
// type.
//
// The distinguishing AC4 case is a shorter override that deletes a row the
// global would have KEPT. The `short_wf`/`control_wf` rows completed ~2 HOURS
// ago cover it: 2h > the 1-hour override but < the 1-day global.
// This catches a `max(override, global)` mutation of `effective_max_age`.
// Under that mutation `short_wf@2h` resolves to the 1-day global and survives,
// so the survivor assertion fails.
// Comfortable 2h-vs-1h/1day margins avoid `Timestamp::now()` boundary flakiness.
#[tokio::test]
async fn override_longer_survives_shorter_deleted() {
    let (url, _container) = setup_db().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    scrub(&mut conn).await;

    let now = Timestamp::now();
    let two_days_ago = now - autumn_harvest::time::days(2);
    let two_hours_ago = now - jiff::SignedDuration::from_hours(2);
    // "long_wf": override 30 days (longer than the 1-day global) -> survives.
    insert_completed(&mut conn, "long_wf", "l1", two_days_ago).await;
    // "short_wf": override 1 hour (shorter than the 1-day global). Both the
    // 2-days-ago and the 2-hours-ago rows exceed the 1h override -> deleted.
    insert_completed(&mut conn, "short_wf", "s1", two_days_ago).await;
    // AC4 crux: 2h exceeds the 1h override but is under the 1-day global.
    // This row is deleted ONLY because the shorter override fires early.
    insert_completed(&mut conn, "short_wf", "s2", two_hours_ago).await;
    // "default_wf": no override, uses the 1-day global -> deleted (2d > 1d).
    insert_completed(&mut conn, "default_wf", "d1", two_days_ago).await;
    // Same-age no-override control: 2h < 1-day global -> SURVIVES. Proves that
    // without the override, a 2-hour-old row is not old enough to delete.
    insert_completed(&mut conn, "control_wf", "c1", two_hours_ago).await;

    let config = history_only(Some(Duration::from_hours(24))) // global 1 day
        .with_workflow_override("long_wf", Duration::from_hours(720))
        .with_workflow_override("short_wf", Duration::from_secs(3_600));

    let metrics = Arc::new(CapturingMetrics::default());
    let result = run_one_tick(pool, config, Arc::clone(&metrics)).await;

    let survivors = surviving_names(&mut conn).await;
    assert_eq!(
        survivors,
        vec!["control_wf".to_string(), "long_wf".to_string()],
        "long_wf (30-day override) and control_wf (2h < 1-day global) survive; \
         short_wf@2h is deleted only because its 1h override fires before the global"
    );
    assert_eq!(
        result.deleted_count, 3,
        "short_wf@2d + short_wf@2h + default_wf@2d deleted"
    );

    // AC8: metric labeled per workflow, real deletes only.
    let mut deleted = metrics.deleted();
    deleted.sort();
    assert_eq!(
        deleted,
        vec![("default_wf".to_string(), 1), ("short_wf".to_string(), 2)],
        "per-type deletion metric must name exactly the deleted types with counts"
    );
    // Per-type reporting on the tick result (AC7 reporting surface).
    assert_eq!(result.deleted_by_workflow.get("short_wf"), Some(&2));
    assert_eq!(result.deleted_by_workflow.get("default_wf"), Some(&1));
    assert!(!result.deleted_by_workflow.contains_key("long_wf"));
    assert!(!result.deleted_by_workflow.contains_key("control_wf"));
}

// AC7: dry_run reports per-type would-delete counts and deletes nothing.
#[tokio::test]
async fn dry_run_reports_per_type_counts_without_deleting() {
    let (url, _container) = setup_db().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    scrub(&mut conn).await;

    let old = Timestamp::now() - autumn_harvest::time::days(2);
    insert_completed(&mut conn, "dry_a", "a1", old).await;
    insert_completed(&mut conn, "dry_a", "a2", old).await;
    insert_completed(&mut conn, "dry_b", "b1", old).await;

    let mut config = history_only(Some(Duration::from_hours(24)));
    config.dry_run = true;

    let metrics = Arc::new(CapturingMetrics::default());
    let result = run_one_tick(pool, config, Arc::clone(&metrics)).await;

    // Nothing actually deleted.
    let mut survivors = surviving_names(&mut conn).await;
    survivors.sort();
    assert_eq!(
        survivors,
        vec![
            "dry_a".to_string(),
            "dry_a".to_string(),
            "dry_b".to_string()
        ],
        "dry_run must not delete any rows"
    );
    // But per-type would-delete counts are reported.
    assert_eq!(result.deleted_by_workflow.get("dry_a"), Some(&2));
    assert_eq!(result.deleted_by_workflow.get("dry_b"), Some(&1));
    // AC8: metric is NOT emitted for dry-run would-deletes.
    assert!(
        metrics.deleted().is_empty(),
        "dry_run must not emit the real-delete metric"
    );
}

// AC9: with no overrides, behavior is identical to a single-max_age deployment
// (everything past the global age is deleted; nothing younger is).
#[tokio::test]
async fn no_overrides_behaves_like_global_only() {
    let (url, _container) = setup_db().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    scrub(&mut conn).await;

    let now = Timestamp::now();
    insert_completed(
        &mut conn,
        "compat_old",
        "o1",
        now - autumn_harvest::time::days(2),
    )
    .await;
    insert_completed(
        &mut conn,
        "compat_young",
        "y1",
        now - jiff::SignedDuration::from_mins(5),
    )
    .await;

    // Global 1-day, no overrides.
    let config = history_only(Some(Duration::from_hours(24)));
    assert!(config.workflow_overrides().is_empty());

    let metrics = Arc::new(CapturingMetrics::default());
    let result = run_one_tick(pool, config, Arc::clone(&metrics)).await;

    let survivors = surviving_names(&mut conn).await;
    assert_eq!(
        survivors,
        vec!["compat_young".to_string()],
        "only the old row is deleted under the global age"
    );
    assert_eq!(result.deleted_count, 1);
    assert_eq!(metrics.deleted(), vec![("compat_old".to_string(), 1)]);
}

// AC2: overrides-only config (no global max_age) deletes exactly the overridden
// types past their own age and never touches types without an override.
#[tokio::test]
async fn overrides_only_never_deletes_types_without_override() {
    let (url, _container) = setup_db().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    scrub(&mut conn).await;

    let old = Timestamp::now() - autumn_harvest::time::days(2);
    insert_completed(&mut conn, "keep_forever", "k1", old).await;
    insert_completed(&mut conn, "purge_me", "p1", old).await;

    // No global max_age; only "purge_me" has an override (1 hour).
    let config = history_only(None).with_workflow_override("purge_me", Duration::from_secs(3_600));
    assert!(config.enabled(), "overrides-only config must be enabled");

    let metrics = Arc::new(CapturingMetrics::default());
    let result = run_one_tick(pool, config, Arc::clone(&metrics)).await;

    let survivors = surviving_names(&mut conn).await;
    assert_eq!(
        survivors,
        vec!["keep_forever".to_string()],
        "a type with no override and no global age is never deleted"
    );
    assert_eq!(result.deleted_count, 1);
    assert_eq!(metrics.deleted(), vec![("purge_me".to_string(), 1)]);
    // Issue #737: in overrides-only mode the SQL pre-filter is bounded to the
    // overridden type(s). The never-delete "keep_forever" row is never SELECTed
    // as a candidate. Only "purge_me" is scanned. Before the
    // `workflow_name = ANY(...)` filter, candidate_count was 2 (one skipped).
    assert_eq!(
        result.candidate_count, 1,
        "overrides-only pre-filter must not scan never-delete types"
    );
}

// Mixed-policy fairness (issue #737, PR #990): a global default plus a
// LONGER per-workflow override. This is the canonical compliance config (short
// default, long financial-record retention).
// The long-retained type's rows are OLDER (smaller `completed_at`). The old
// single-loose-cutoff SELECT (`ORDER BY completed_at ASC`) returned them FIRST.
// It claimed them into the batch and skipped them as not-yet-eligible.
// That consumed the batch budget and starved newer expired rows of the shorter
// policy. The fix pushes each row's exact per-type cutoff into the predicate.
// So only genuinely-eligible rows are selected.
//
// Falsifiable: take `batch_size = 2` and a 3-row not-yet-eligible `archive_wf`
// backlog OLDER than the one eligible `global_wf` row. The old code loads 2
// archive_wf rows (oldest first), skips both, and exhausts `remaining`.
// It never reaches `global_wf`, deletes nothing and reports
// `candidate_count = 2`. The fix selects only the eligible row.
#[tokio::test]
async fn not_yet_eligible_backlog_does_not_starve_eligible_deletion() {
    let (url, _container) = setup_db().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    scrub(&mut conn).await;

    let now = Timestamp::now();
    // A backlog of `archive_wf` rows, all OLDER than the eligible global_wf row
    // but NONE eligible under the 365-day override. These would sort FIRST under
    // `ORDER BY completed_at ASC` and consume the batch under the old behavior.
    insert_completed(
        &mut conn,
        "archive_wf",
        "a60",
        now - autumn_harvest::time::days(60),
    )
    .await;
    insert_completed(
        &mut conn,
        "archive_wf",
        "a45",
        now - autumn_harvest::time::days(45),
    )
    .await;
    insert_completed(
        &mut conn,
        "archive_wf",
        "a30",
        now - autumn_harvest::time::days(30),
    )
    .await;
    // One eligible short-policy row: 2 days > the 1-day global default.
    insert_completed(
        &mut conn,
        "global_wf",
        "g1",
        now - autumn_harvest::time::days(2),
    )
    .await;

    // Global 1 day; archive_wf retained 365 days. Small batch so the backlog
    // would exhaust it before reaching global_wf under the old loose cutoff.
    let mut config = history_only(Some(Duration::from_hours(24)))
        .with_workflow_override("archive_wf", Duration::from_hours(8760));
    config.batch_size = 2;

    let metrics = Arc::new(CapturingMetrics::default());
    let result = run_one_tick(pool, config, Arc::clone(&metrics)).await;

    // The eligible short-policy row is deleted; the entire not-yet-eligible
    // backlog survives — it never starved the eligible deletion.
    let mut survivors = surviving_names(&mut conn).await;
    survivors.sort();
    assert_eq!(
        survivors,
        vec![
            "archive_wf".to_string(),
            "archive_wf".to_string(),
            "archive_wf".to_string(),
        ],
        "every not-yet-eligible archive_wf row survives; only the eligible \
         global_wf row is deleted despite the small batch"
    );
    assert_eq!(
        result.deleted_count, 1,
        "exactly the eligible global_wf row"
    );

    // Only the eligible row is ever SELECTed — the not-yet-eligible backlog is
    // filtered out in SQL and never consumes candidate/batch budget. Under the
    // old loose-cutoff behavior this would have been 2 (both oldest archive_wf
    // rows loaded and skipped).
    assert_eq!(
        result.candidate_count, 1,
        "per-type SQL cutoff must not select not-yet-eligible rows"
    );

    // Per-type reporting and metric name exactly the deleted type.
    assert_eq!(result.deleted_by_workflow.get("global_wf"), Some(&1));
    assert!(!result.deleted_by_workflow.contains_key("archive_wf"));
    assert_eq!(metrics.deleted(), vec![("global_wf".to_string(), 1)]);
}

// Issue #772: the retention archive writes the LAST cold-storage copy before
// an execution row is permanently deleted. A completed / continued run can
// carry a recorded `SideEffectRecorded{Now}` deadline probe before its next
// command or terminal event. So the archived `HistoryExportDocument` MUST carry
// `execution_timeout`/`deadline_at`. A replay with no deadline leaves that probe
// unconsumed and false-reports non-determinism. After deletion, no row is left
// from which an operator could recover the missing values.
//
// Falsifiable: before the fix the retention `HistoryExportRequest` hardcoded
// `execution_timeout: None, deadline_at: None`, so the captured archive doc's
// deadline metadata was absent even though the deleted row carried it.
#[tokio::test]
async fn retention_archive_carries_deadline_metadata() {
    let (url, _container) = setup_db().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    scrub(&mut conn).await;

    let now = Timestamp::now();
    let two_days_ago = now - autumn_harvest::time::days(2);
    // The live effective deadline the timeout scanner enforced for this run.
    // Whole-second so it round-trips through Postgres `timestamptz` (microsecond
    // precision) with an exact equality check against the archived document.
    let deadline_at =
        Timestamp::from_second(two_days_ago.as_second() + 30).expect("valid deadline");
    let exec_id = insert_completed_with_deadline(
        &mut conn,
        "deadline_wf",
        "dw1",
        two_days_ago,
        30,
        deadline_at,
    )
    .await;

    // Global 1-day age -> the 2-day-old row is eligible for deletion+archival.
    let config = history_only(Some(Duration::from_hours(24)));
    let metrics = Arc::new(CapturingMetrics::default());
    let archiver = Arc::new(CapturingArchiver::default());

    let result = run_one_tick_with_archiver(
        pool,
        config,
        Arc::clone(&metrics),
        Arc::clone(&archiver) as Arc<dyn HistoryArchiver>,
    )
    .await;

    assert_eq!(
        result.deleted_count, 1,
        "the eligible row is archived+deleted"
    );
    assert!(
        surviving_names(&mut conn).await.is_empty(),
        "the archived row is deleted from the primary store"
    );

    let docs = archiver.docs();
    assert_eq!(docs.len(), 1, "exactly one execution was archived");
    let doc = &docs[0];
    assert_eq!(doc.execution_id, exec_id);
    // The archive — the last surviving copy — must carry the deadline budget.
    assert_eq!(
        doc.execution_timeout.map(|d| d.as_secs()),
        Some(30),
        "archived doc must carry execution_timeout (issue #772 Finding A)"
    );
    assert_eq!(
        doc.deadline_at,
        Some(deadline_at),
        "archived doc must carry the live deadline_at (issue #772 Finding A)"
    );
    // The archived history genuinely contains the deadline probe the missing
    // metadata would strand unconsumed on a later replay.
    assert_eq!(
        doc.events.len(),
        2,
        "WorkflowStarted + deadline probe archived"
    );
    assert_eq!(doc.events[1]["type"], "SideEffectRecorded");
    assert_eq!(
        doc.events[1]["data"]["name"],
        autumn_harvest::DEADLINE_PROBE_SIDE_EFFECT_NAME
    );
}

// Issue #698: the pre-deletion archive is the last surviving copy of a
// workflow's history. It must carry the spawning `parent_execution_id`, sourced
// from the row's `parent_id` column (present in no `WorkflowEvent`). Then a
// parent-aware child archived to cold storage replays cleanly. It does not
// false-report non-determinism on `ctx.info().parent_execution_id`.
//
// Falsifiable: before the fix the retention `HistoryExportRequest` had no
// parent field. So the archived document deserialised parent = None, though
// the deleted row carried it.
#[tokio::test]
async fn retention_archive_carries_parent_execution_id() {
    let (url, _container) = setup_db().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    scrub(&mut conn).await;

    let two_days_ago = Timestamp::now() - autumn_harvest::time::days(2);
    // A phantom spawning parent (no FK on `parent_id`, so no parent row is
    // needed). The child is then the SOLE retention candidate. The
    // deleted-parent orphan-nulling path never touches its `parent_id`, so the
    // test isolates the candidate.parent_id -> doc.parent_execution_id thread.
    let parent = ExecutionId::new();

    // A completed CHILD row whose `parent_id` points at the phantom parent.
    let child_id: uuid::Uuid = diesel::sql_query(
        "INSERT INTO harvest_workflow_executions
            (workflow_name, workflow_id, shard_id, state, input, started_at, completed_at, parent_id)
         VALUES ($1, $2, 0, 'COMPLETED', '{}'::jsonb, $3, $3, $4)
         RETURNING id",
    )
    .bind::<Text, _>("child_wf")
    .bind::<Text, _>("cw1")
    .bind::<Timestamptz, _>(two_days_ago.to_diesel())
    .bind::<diesel::sql_types::Uuid, _>(parent.as_uuid())
    .get_result::<IdRow>(&mut conn)
    .await
    .expect("insert child execution")
    .id;
    // Append a well-formed history via the store (the archiver path loads it via
    // `load_history`; a malformed raw event would be skipped, not archived).
    autumn_harvest::store::append_events(
        &mut conn,
        ExecutionId::from_uuid(child_id),
        &[WorkflowEvent::WorkflowStarted {
            input: serde_json::json!({}),
            timestamp: two_days_ago,
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("append child history");

    // Global 1-day age -> the 2-day-old child is eligible for deletion+archival.
    let config = history_only(Some(Duration::from_hours(24)));
    let metrics = Arc::new(CapturingMetrics::default());
    let archiver = Arc::new(CapturingArchiver::default());

    let result = run_one_tick_with_archiver(
        pool,
        config,
        Arc::clone(&metrics),
        Arc::clone(&archiver) as Arc<dyn HistoryArchiver>,
    )
    .await;
    assert_eq!(
        result.deleted_count, 1,
        "the eligible child is archived+deleted"
    );

    let docs = archiver.docs();
    assert_eq!(docs.len(), 1, "exactly one execution was archived");
    let child_doc = &docs[0];
    assert_eq!(child_doc.execution_id, ExecutionId::from_uuid(child_id));
    assert_eq!(
        child_doc.parent_execution_id,
        Some(parent),
        "archived child doc must carry parent_execution_id sourced from parent_id (issue #698)"
    );
}

/// Inserts a terminal run of `tenant` with a history that loads, so the
/// archive of retention can read it.
async fn insert_archivable_for_tenant(
    conn: &mut AsyncPgConnection,
    workflow_id: &str,
    tenant: Option<&str>,
    completed_at: Timestamp,
) -> uuid::Uuid {
    let id: uuid::Uuid = diesel::sql_query(
        "INSERT INTO harvest_workflow_executions
            (workflow_name, workflow_id, shard_id, state, input, started_at, completed_at, tenant)
         VALUES ('plain_wf', $1, 0, 'COMPLETED', '{}'::jsonb, $2, $2, $3)
         RETURNING id",
    )
    .bind::<Text, _>(workflow_id)
    .bind::<Timestamptz, _>(completed_at.to_diesel())
    .bind::<Nullable<Text>, _>(tenant)
    .get_result::<IdRow>(conn)
    .await
    .expect("insert execution")
    .id;
    autumn_harvest::store::append_events(
        conn,
        ExecutionId::from_uuid(id),
        &[WorkflowEvent::WorkflowStarted {
            input: serde_json::json!({}),
            timestamp: completed_at,
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
        0,
    )
    .await
    .expect("append history");
    id
}

// The archive keeps the tenant of the run. The archived-history route then
// serves a tenant-bound caller only the archives of its own tenant. A run
// with no tenant gets an archive with no tenant.
#[tokio::test]
async fn retention_archive_carries_the_run_tenant() {
    let (url, _container) = setup_db().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    scrub(&mut conn).await;

    let two_days_ago = Timestamp::now() - autumn_harvest::time::days(2);
    let acme =
        insert_archivable_for_tenant(&mut conn, "acme-old", Some("acme"), two_days_ago).await;
    let plain = insert_archivable_for_tenant(&mut conn, "none-old", None, two_days_ago).await;
    let archiver = Arc::new(CapturingArchiver::default());
    let result = run_one_tick_with_archiver(
        pool,
        history_only(Some(Duration::from_hours(24))),
        Arc::new(CapturingMetrics::default()),
        Arc::clone(&archiver) as Arc<dyn HistoryArchiver>,
    )
    .await;
    assert_eq!(
        result.deleted_count, 2,
        "both runs are archived and deleted"
    );

    let docs = archiver.docs();
    let tenant_of = |id: uuid::Uuid| {
        docs.iter()
            .find(|doc| doc.execution_id == ExecutionId::from_uuid(id))
            .map(|doc| doc.tenant.clone())
            .expect("archived")
    };
    assert_eq!(tenant_of(acme).as_deref(), Some("acme"));
    assert_eq!(tenant_of(plain), None);
}

/// Archiver that records each `HistoryExportDocument` the retention janitor
/// hands it. A test asserts what the last cold-storage copy carried (#772).
#[derive(Default)]
struct CapturingArchiver {
    docs: Mutex<Vec<HistoryExportDocument>>,
}

impl CapturingArchiver {
    fn docs(&self) -> Vec<HistoryExportDocument> {
        self.docs.lock().unwrap().clone()
    }
}

impl HistoryArchiver for CapturingArchiver {
    fn archive(&self, doc: &HistoryExportDocument) -> ArchiverFuture<'_> {
        self.docs.lock().unwrap().push(doc.clone());
        Box::pin(async { Ok(()) })
    }
}

/// Drives a single retention tick with a registered archiver and returns the
/// shard-0 result.
async fn run_one_tick_with_archiver(
    pool: DbPool,
    config: RetentionConfig,
    metrics: Arc<CapturingMetrics>,
    archiver: Arc<dyn HistoryArchiver>,
) -> autumn_harvest::retention::RetentionTickResult {
    let pools = ShardedDbPool::single(pool);
    let runtime = RetentionRuntime::spawn(pools, config, metrics, Some(archiver), None)
        .expect("retention runtime should spawn when enabled");
    runtime.run_now();

    let mut result = None;
    for _ in 0..200 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let snap = runtime.monitor().snapshot();
        if let Some(r) = snap.per_shard.iter().find(|r| r.shard == 0)
            && r.ran_at.is_some()
        {
            result = Some(r.clone());
            break;
        }
    }
    runtime.shutdown();
    result.expect("retention tick did not report a result in time")
}

/// Inserts a terminal (COMPLETED) execution carrying an `execution_timeout` +
/// live `deadline_at` and a deadline-probe-bearing history (issue #772).
async fn insert_completed_with_deadline(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    completed_at: Timestamp,
    execution_timeout_secs: i32,
    deadline_at: Timestamp,
) -> ExecutionId {
    let id: uuid::Uuid = diesel::sql_query(
        "INSERT INTO harvest_workflow_executions
            (workflow_name, workflow_id, shard_id, state, input, started_at, completed_at,
             execution_timeout, deadline_at)
         VALUES ($1, $2, 0, 'COMPLETED', '{}'::jsonb, $3, $3,
             make_interval(secs => $4), $5)
         RETURNING id",
    )
    .bind::<Text, _>(workflow_name)
    .bind::<Text, _>(workflow_id)
    .bind::<Timestamptz, _>(completed_at.to_diesel())
    .bind::<diesel::sql_types::Double, _>(f64::from(execution_timeout_secs))
    .bind::<Timestamptz, _>(deadline_at.to_diesel())
    .get_result::<IdRow>(conn)
    .await
    .expect("insert execution")
    .id;

    let exec_id = ExecutionId::from_uuid(id);
    let recorded_now = completed_at;
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: serde_json::json!({}),
            timestamp: completed_at,
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SideEffectRecorded {
            kind: autumn_harvest::SideEffectKind::Now,
            name: Some(autumn_harvest::DEADLINE_PROBE_SIDE_EFFECT_NAME.to_string()),
            value: serde_json::json!(recorded_now.as_millisecond()),
        },
    ];
    autumn_harvest::store::append_events(conn, exec_id, &events, 0)
        .await
        .expect("append probe history");
    exec_id
}

// The worker writes its own id to `sticky_worker_id` when it seals a run.
// Retention also uses that column as its lease. The candidate scan once
// required the column to be NULL, so no worker-sealed run was ever deleted.
// Only a live retention lease may exclude a row.
#[tokio::test]
async fn a_worker_sealed_run_is_a_retention_candidate() {
    let (url, _container) = setup_db().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    scrub(&mut conn).await;

    let two_days_ago = Timestamp::now() - autumn_harvest::time::days(2);
    let sealed = insert_completed(&mut conn, "sealed_wf", "w1", two_days_ago).await;
    let leased = insert_completed(&mut conn, "leased_wf", "w2", two_days_ago).await;
    for (id, holder) in [
        (sealed, "worker-7f3a"),
        (
            leased,
            "retention-lease-4b1e2c9a-0000-0000-0000-000000000000",
        ),
    ] {
        diesel::sql_query(
            "UPDATE harvest_workflow_executions SET sticky_worker_id = $2 WHERE id = $1",
        )
        .bind::<diesel::sql_types::Uuid, _>(id)
        .bind::<Text, _>(holder)
        .execute(&mut conn)
        .await
        .expect("stamp sticky_worker_id");
    }

    let metrics = Arc::new(CapturingMetrics::default());
    let result = run_one_tick(
        pool,
        history_only(Some(Duration::from_hours(24))),
        Arc::clone(&metrics),
    )
    .await;

    assert_eq!(
        surviving_names(&mut conn).await,
        vec!["leased_wf".to_string()],
        "the worker-sealed run is deleted; a row under another janitor's live lease is not"
    );
    assert_eq!(result.deleted_count, 1);
}

/// Inserts a terminal execution stamped with `tenant` (issue #1977).
async fn insert_completed_for_tenant(
    conn: &mut AsyncPgConnection,
    workflow_name: &str,
    workflow_id: &str,
    tenant: Option<&str>,
    completed_at: Timestamp,
) -> uuid::Uuid {
    let id = insert_completed(conn, workflow_name, workflow_id, completed_at).await;
    diesel::sql_query("UPDATE harvest_workflow_executions SET tenant = $2 WHERE id = $1")
        .bind::<diesel::sql_types::Uuid, _>(id)
        .bind::<Nullable<Text>, _>(tenant)
        .execute(conn)
        .await
        .expect("stamp tenant");
    id
}

/// The `workflow_id`s that survive, sorted.
async fn surviving_ids(conn: &mut AsyncPgConnection) -> Vec<String> {
    #[derive(diesel::QueryableByName)]
    struct IdText {
        #[diesel(sql_type = Text)]
        workflow_id: String,
    }
    diesel::sql_query("SELECT workflow_id FROM harvest_workflow_executions ORDER BY workflow_id")
        .load::<IdText>(conn)
        .await
        .expect("load survivors")
        .into_iter()
        .map(|r| r.workflow_id)
        .collect()
}

// Issue #1977: a tenant override applies to every run of that tenant. It wins
// over the type override and the global age. Runs of other tenants, and runs
// with no tenant, keep the type and global ages.
//
// The rows are two hours old. The tenant override is one hour. The global age
// is one day, and the type override for `long_wf` is thirty days.
#[tokio::test]
async fn tenant_override_deletes_only_that_tenants_runs() {
    let (url, _container) = setup_db().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    scrub(&mut conn).await;

    let two_hours_ago = Timestamp::now() - jiff::SignedDuration::from_hours(2);
    insert_completed_for_tenant(
        &mut conn,
        "plain_wf",
        "acme-plain",
        Some("acme"),
        two_hours_ago,
    )
    .await;
    insert_completed_for_tenant(
        &mut conn,
        "long_wf",
        "acme-long",
        Some("acme"),
        two_hours_ago,
    )
    .await;
    insert_completed_for_tenant(
        &mut conn,
        "plain_wf",
        "globex-plain",
        Some("globex"),
        two_hours_ago,
    )
    .await;
    insert_completed_for_tenant(&mut conn, "plain_wf", "none-plain", None, two_hours_ago).await;

    let config = history_only(Some(Duration::from_hours(24)))
        .with_workflow_override("long_wf", Duration::from_hours(720))
        .with_tenant_override("acme", Duration::from_secs(3_600));

    let metrics = Arc::new(CapturingMetrics::default());
    let result = run_one_tick(pool, config, Arc::clone(&metrics)).await;

    assert_eq!(
        surviving_ids(&mut conn).await,
        vec!["globex-plain".to_string(), "none-plain".to_string()],
        "both acme runs expire under the tenant override; the others keep the global age"
    );
    assert_eq!(result.deleted_count, 2);
}

// Issue #1977: a tenant override alone turns on history retention. A run of
// another tenant is never deleted, because no global age is set.
#[tokio::test]
async fn tenant_override_only_config_keeps_other_tenants() {
    let (url, _container) = setup_db().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    scrub(&mut conn).await;

    let old = Timestamp::now() - autumn_harvest::time::days(2);
    insert_completed_for_tenant(&mut conn, "plain_wf", "acme-old", Some("acme"), old).await;
    insert_completed_for_tenant(&mut conn, "plain_wf", "globex-old", Some("globex"), old).await;
    insert_completed_for_tenant(&mut conn, "plain_wf", "none-old", None, old).await;

    let config = history_only(None).with_tenant_override("acme", Duration::from_hours(24));
    let metrics = Arc::new(CapturingMetrics::default());
    let result = run_one_tick(pool, config, Arc::clone(&metrics)).await;

    assert_eq!(
        surviving_ids(&mut conn).await,
        vec!["globex-old".to_string(), "none-old".to_string()]
    );
    assert_eq!(result.deleted_count, 1);
}

// Issue #1977: a tenant override LONGER than the global age keeps the run.
// This guards the precedence against a `min()` of the ages. A dry run reports
// the tenant's would-be deletes and deletes nothing.
#[tokio::test]
async fn longer_tenant_override_keeps_runs_and_dry_run_deletes_nothing() {
    let (url, _container) = setup_db().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    scrub(&mut conn).await;

    let two_days_ago = Timestamp::now() - autumn_harvest::time::days(2);
    insert_completed_for_tenant(
        &mut conn,
        "plain_wf",
        "acme-old",
        Some("acme"),
        two_days_ago,
    )
    .await;
    insert_completed_for_tenant(&mut conn, "plain_wf", "none-old", None, two_days_ago).await;

    let config = history_only(Some(Duration::from_hours(24)))
        .with_tenant_override("acme", Duration::from_hours(720));
    let metrics = Arc::new(CapturingMetrics::default());
    let result = run_one_tick(pool.clone(), config, Arc::clone(&metrics)).await;
    assert_eq!(
        surviving_ids(&mut conn).await,
        vec!["acme-old".to_string()],
        "the 30-day tenant override keeps the acme run past the 1-day global"
    );
    assert_eq!(result.deleted_count, 1);

    let mut dry = history_only(None).with_tenant_override("acme", Duration::from_secs(3_600));
    dry.dry_run = true;
    let result = run_one_tick(pool, dry, Arc::clone(&metrics)).await;
    assert_eq!(surviving_ids(&mut conn).await, vec!["acme-old".to_string()]);
    assert_eq!(result.deleted_by_workflow.get("plain_wf"), Some(&1));
}

/// Drives `ticks` retention ticks on one runtime and returns the shard-0
/// result of each. The runtime keeps its scan cursor between ticks.
async fn run_ticks(
    pool: DbPool,
    config: RetentionConfig,
    ticks: usize,
) -> Vec<autumn_harvest::retention::RetentionTickResult> {
    let pools = ShardedDbPool::single(pool);
    let metrics = Arc::new(CapturingMetrics::default());
    let runtime = RetentionRuntime::spawn(pools, config, metrics, None, None)
        .expect("retention runtime should spawn when enabled");
    let mut results: Vec<autumn_harvest::retention::RetentionTickResult> = Vec::new();
    for _ in 0..ticks {
        let last = results.last().and_then(|r| r.ran_at);
        runtime.run_now();
        let mut result = None;
        for _ in 0..200 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let snap = runtime.monitor().snapshot();
            if let Some(r) = snap.per_shard.iter().find(|r| r.shard == 0)
                && r.ran_at.is_some()
                && r.ran_at != last
            {
                result = Some(r.clone());
                break;
            }
        }
        results.push(result.expect("retention tick did not report a result in time"));
    }
    runtime.shutdown();
    results
}

// Twin of the SQLite `retention_policy::a_batch_limit_resumes_inside_the_tenant_pass`.
// A batch stops a tick among the runs of a tenant override. The next tick
// resumes there and deletes the rest. The global age still keeps the run
// with no tenant.
#[tokio::test]
async fn a_batch_limit_resumes_inside_the_tenant_pass() {
    // A retention tick reads every run of the database, so this test uses
    // its own database. A worker of an earlier test in this process can pin
    // the generation of the shared database. The guard clears that pin.
    let _fence_serial = crate::cross_region_dr_tests::registry_guard().await;
    autumn_harvest::replication::FenceRegistry::clear();
    let (url, _container) = crate::fresh_db::fresh_database().await;
    let pool = build_pool(&url);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");

    let batch = 4_usize;
    let two_hours_ago = Timestamp::now() - jiff::SignedDuration::from_hours(2);
    for n in 0..batch + 3 {
        insert_completed_for_tenant(
            &mut conn,
            "short",
            &format!("acme-{n}"),
            Some("acme"),
            two_hours_ago,
        )
        .await;
    }
    insert_completed_for_tenant(&mut conn, "short", "plain", None, two_hours_ago).await;

    let mut config = history_only(Some(Duration::from_hours(3)))
        .with_tenant_override("acme", Duration::from_hours(1));
    config.batch_size = batch;
    let results = run_ticks(pool, config, 2).await;

    assert_eq!(results[0].deleted_count, batch, "the batch stops the tick");
    assert_eq!(
        results[1].deleted_count, 3,
        "the next tick resumes among the tenant runs"
    );
    assert_eq!(
        surviving_ids(&mut conn).await,
        vec!["plain".to_string()],
        "the global age keeps the run with no tenant"
    );
}
