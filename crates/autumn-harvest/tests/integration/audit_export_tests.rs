#![cfg(feature = "db")]
// Test-code style lints (consistent with the other integration suites here).
#![allow(
    clippy::doc_markdown,
    clippy::items_after_statements,
    clippy::missing_const_for_fn,
    clippy::too_many_lines,
    clippy::significant_drop_tightening
)]
//! Audit-record export to an external SIEM sink — issue #953.
//!
//! Verifies the claim/deliver/acknowledge pipeline against a real Postgres
//! container. The invariants under test are the compliance ones:
//!
//! - `unconfigured_export_never_touches_anything` — AC8's read-path
//!   guarantee: byte-identical column, cursor table, and scanner return
//!   value when no sink is registered. The insert-path index cost is
//!   separate (issue #1272).
//! - `every_record_is_exported_with_a_dense_monotonic_sequence` — AC4.
//! - `a_failing_sink_never_advances_the_cursor` and
//!   `the_same_batch_is_retried_after_a_failure` — AC2's "never advances past
//!   the failure".
//! - `records_committed_after_a_batch_are_never_skipped` — the property that
//!   rules out a `BIGSERIAL`. A row visible only after an export tick gets a
//!   LATER sequence and is still delivered.
//! - `a_crash_between_delivery_and_acknowledgement_redelivers` — AC9's restart
//!   survival: at-least-once, and the cursor never skipped.
//! - `a_stale_claim_cannot_acknowledge_over_a_fresher_one` — the claim-epoch
//!   guard.
//! - `redrive_re_exports_byte_identical_records`,
//!   `redrive_refuses_to_move_the_cursor_forward`,
//!   `redrive_by_timestamp_re_exports_from_that_instant` — AC6.
//! - `an_in_flight_acknowledgement_cannot_undo_a_redrive`.
//! - `export_status_reports_cursor_lag_and_state` — AC7.
//! - `retention_never_purges_an_unexported_record` and its
//!   unconfigured counterpart — the silent-loss hole a naive retention sweep
//!   would open.
//! - `retention_protects_unexported_audit_when_configured_with_no_cursor_and_no_local_sink`
//!   — the split-deployment bootstrap window (issue #1266): no cursor row,
//!   no local sink, closed only by `protect_unexported_audit`.
//! - `retention_decommission_alone_does_not_resume_purging_while_the_flag_is_true`
//!   and `retention_protects_a_shard_being_re_enabled_after_decommission`.
//!   The flag shares `is_configured`'s "both steps required" trade. It also
//!   protects a shard coming back from decommission. That holds until the
//!   worker's first new tick (issue #1266).
//! - `retention_protects_a_stamped_row_when_its_cursor_row_is_gone` — a
//!   stamped row with no cursor row to check must count as pending. This
//!   matches `ensure_cursor_row`'s own rebuild semantics (issue #1266).
//! - `retention_still_purges_acknowledged_rows_when_protect_unexported_audit_is_true`
//!   — the flag widens only the liveness signal, never the per-row pending
//!   check.
//! - `every_batch_is_hmac_signed_and_carries_its_shard_and_seq_range` — AC1/AC4.
//! - `a_shard_the_scanner_cannot_acquire_a_connection_for_is_marked_unobserved`
//!   and `a_shard_whose_database_is_unreachable_is_marked_unobserved` — issue
//!   #1268: `harvest.audit.export_observed` reports an unreachable shard, so
//!   the lag gauge is never the only signal.
//! - `enforce_timeouts_once_no_longer_exports_audit_records`,
//!   `spawn_audit_export_checker_for_shard_exports_independently`, and
//!   `a_dedicated_export_task_still_exports_on_a_size_one_pool_shared_with_the_timeout_checker`
//!   — issue #1269. Export runs on its own task now, decoupled from the
//!   timeout checker's cadence and connection. A shard pool sized for one
//!   connection can still export.

use jiff_diesel::ToDiesel;
use std::sync::{Arc, Mutex};

use autumn_harvest::audit::{
    self, OP_WORKFLOW_CANCEL, STATUS_SUCCEEDED, TARGET_WORKFLOW, purge_old_audit_records,
};
use autumn_harvest::audit_export::{
    AuditBatch, AuditExportRecord, AuditExportRuntimeConfig, AuditSink, DecommissionOutcome,
    ExportBackoff, ExportOutcome, GLOBAL_AUDIT_EXPORT_CONFIG, ReactivateOutcome, RewindOutcome,
    RewindRequest, SinkAttempt, SinkFuture, apply_outcome, claim_shard, classify_export_outcome,
    ensure_cursor_row, export_status, fire_due_audit_exports, rewind_cursor, serialize_batch,
};
use autumn_harvest::completion_callback::CallbackSecret;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::schema::harvest_audit_log;
use autumn_harvest::shard::ShardedDbPool;
use autumn_harvest::telemetry::{MetricsRecorder, NoOpMetrics};
use autumn_harvest::time::sql::SqlTimestamp;
use autumn_harvest::types::ShardId;
use autumn_harvest::worker::DbPool;

use diesel::ExpressionMethods;
use diesel::QueryDsl;
use diesel_async::AsyncConnection;
use diesel_async::AsyncPgConnection;
use diesel_async::RunQueryDsl;
use diesel_async::SimpleAsyncConnection;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use testcontainers::ImageExt;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

// `GLOBAL_AUDIT_EXPORT_CONFIG` is a process-wide static by design. It mirrors
// `GLOBAL_CALLBACK_CONFIG`'s "set once at startup" contract in production. So
// every test that installs one must serialize against the others.
static TEST_SERIAL: std::sync::LazyLock<tokio::sync::Mutex<()>> =
    std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

// ── harness ──────────────────────────────────────────────────────────────────

async fn make_conn() -> (
    diesel_async::AsyncPgConnection,
    testcontainers::ContainerAsync<Postgres>,
) {
    let container = Postgres::default()
        .with_tag("16")
        .start()
        .await
        .expect("postgres start");
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres");
    let mut conn = diesel_async::AsyncPgConnection::establish(&url)
        .await
        .expect("connect");
    conn.batch_execute(autumn_harvest::full_migrations_sql())
        .await
        .expect("migration");
    (conn, container)
}

/// A pool for the same database that can hand out exactly **one** connection.
///
/// The shape that matters for the scoped scanner: with the scanner already
/// holding the only connection, any second checkout is unsatisfiable.
async fn single_connection_pool(
    container: &testcontainers::ContainerAsync<Postgres>,
) -> autumn_harvest::worker::DbPool {
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres");
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(url);
    autumn_harvest::worker::DbPool::builder(manager)
        .max_size(1)
        .build()
        .expect("single-connection pool")
}

/// One captured delivery: what the sink was handed.
#[derive(Debug, Clone)]
struct CapturedBatch {
    shard: i32,
    first_seq: i64,
    last_seq: i64,
    body: Vec<u8>,
    headers: Vec<(&'static str, String)>,
    seqs: Vec<i64>,
    ids: Vec<uuid::Uuid>,
}

/// Test sink: records every batch and answers with a scripted status.
struct RecordingSink {
    batches: Mutex<Vec<CapturedBatch>>,
    status: Mutex<u16>,
}

impl RecordingSink {
    fn new(status: u16) -> Self {
        Self {
            batches: Mutex::new(Vec::new()),
            status: Mutex::new(status),
        }
    }

    fn set_status(&self, status: u16) {
        *self.status.lock().expect("status lock") = status;
    }

    fn captured(&self) -> Vec<CapturedBatch> {
        self.batches.lock().expect("batch lock").clone()
    }

    /// Every sequence the sink has ever been handed, in delivery order.
    fn all_seqs(&self) -> Vec<i64> {
        self.captured().into_iter().flat_map(|b| b.seqs).collect()
    }
}

impl AuditSink for RecordingSink {
    fn deliver<'a>(&'a self, batch: &'a AuditBatch<'a>) -> SinkFuture<'a> {
        let captured = CapturedBatch {
            shard: batch.shard,
            first_seq: batch.first_seq,
            last_seq: batch.last_seq,
            body: batch.body.to_vec(),
            headers: batch.headers.to_vec(),
            seqs: batch.records.iter().map(|r| r.seq).collect(),
            ids: batch.records.iter().map(|r| r.id).collect(),
        };
        self.batches.lock().expect("batch lock").push(captured);
        let status = *self.status.lock().expect("status lock");
        Box::pin(async move { SinkAttempt::success(status) })
    }
}

/// Records `harvest.audit.export_lag` / `harvest.audit.export_observed` /
/// `harvest.audit.exported` samples, plus `harvest.scanner.tick` labels.
#[derive(Default)]
struct RecordingMetrics {
    lag: Mutex<Vec<(u16, f64)>>,
    observed: Mutex<Vec<(u16, bool)>>,
    exported: Mutex<Vec<(u16, u64)>>,
    ticks: Mutex<Vec<String>>,
}

impl MetricsRecorder for RecordingMetrics {
    fn record_audit_export_lag(&self, shard: u16, seconds: f64) {
        self.lag.lock().expect("lag lock").push((shard, seconds));
    }
    fn record_audit_export_observed(&self, shard: u16, observed: bool) {
        self.observed
            .lock()
            .expect("observed lock")
            .push((shard, observed));
    }
    fn record_audit_exported(&self, shard: u16, count: u64) {
        self.exported
            .lock()
            .expect("exported lock")
            .push((shard, count));
    }
    fn record_scanner_tick(&self, scanner: &str, shard: &str) {
        let _ = shard;
        self.ticks
            .lock()
            .expect("ticks lock")
            .push(scanner.to_owned());
    }
}

/// A sink that blocks until released. A test can hold a delivery open for as
/// long as it needs, to observe what happens while it is in flight.
struct SlowSink {
    release: Arc<tokio::sync::Notify>,
    status: u16,
}

impl AuditSink for SlowSink {
    fn deliver<'a>(&'a self, _batch: &'a AuditBatch<'a>) -> SinkFuture<'a> {
        Box::pin(async move {
            self.release.notified().await;
            SinkAttempt::success(self.status)
        })
    }
}

/// Install a runtime config and return the sink for assertions.
fn install(sink: Arc<RecordingSink>, batch_size: i64) -> Arc<RecordingSink> {
    install_with_lease(sink, batch_size, std::time::Duration::from_secs(60))
}

fn install_with_lease(
    sink: Arc<RecordingSink>,
    batch_size: i64,
    lease: std::time::Duration,
) -> Arc<RecordingSink> {
    let mut lock = GLOBAL_AUDIT_EXPORT_CONFIG
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *lock = Some(Arc::new(AuditExportRuntimeConfig {
        sink: sink.clone(),
        secret: CallbackSecret::new(b"test-secret".to_vec()),
        batch_size,
        backoff: ExportBackoff::default(),
        lease,
        chain_key: None,
    }));
    sink
}

fn uninstall() {
    let mut lock = GLOBAL_AUDIT_EXPORT_CONFIG
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    *lock = None;
}

async fn insert_audit_rows(conn: &mut diesel_async::AsyncPgConnection, count: usize) {
    for i in 0..count {
        let target = format!("exec-{i}");
        let record = NewAuditRecord {
            actor: "alice",
            operation: OP_WORKFLOW_CANCEL,
            target_type: TARGET_WORKFLOW,
            target_id: Some(target.as_str()),
            route_or_command: "POST /workflows/{id}/cancel",
            request_id: None,
            idempotency_key: None,
            status: STATUS_SUCCEEDED,
            error_summary: None,
            shard_id: Some(0),
            source: "api",
        };
        audit::insert_audit(conn, &record)
            .await
            .expect("audit insert");
    }
}

async fn export_seqs(conn: &mut diesel_async::AsyncPgConnection) -> Vec<Option<i64>> {
    harvest_audit_log::table
        .select(harvest_audit_log::export_seq)
        .order(harvest_audit_log::occurred_at.asc())
        .load::<Option<i64>>(conn)
        .await
        .expect("load export_seq")
}

async fn cursor_acked(conn: &mut diesel_async::AsyncPgConnection, shard: i32) -> i64 {
    use autumn_harvest::schema::harvest_audit_export_cursor::dsl as cur;
    cur::harvest_audit_export_cursor
        .find(shard)
        .select(cur::last_acked_seq)
        .first::<i64>(conn)
        .await
        .expect("cursor row")
}

// ── AC8: opt-in, query behavior unchanged when unconfigured (issue #1272: ───
// the partial index is not free — see the module doc in audit_export/mod.rs) ─

#[tokio::test]
async fn unconfigured_export_never_touches_anything() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;

    let metrics = RecordingMetrics::default();
    let processed = fire_due_audit_exports(&mut conn, &None, &[], &metrics)
        .await
        .expect("scanner runs");
    assert_eq!(
        processed, 0,
        "no sink configured means the scanner does no work"
    );

    assert!(
        export_seqs(&mut conn).await.iter().all(Option::is_none),
        "no sequence may be assigned when no sink is configured"
    );
    assert_eq!(
        export_status(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("status query"),
        None,
        "no cursor row is created when no sink is configured"
    );
    assert!(
        metrics.lag.lock().expect("lag").is_empty(),
        "the lag gauge must not be touched when no sink is configured"
    );
    assert!(
        metrics.observed.lock().expect("observed").is_empty(),
        "harvest.audit.export_observed is part of the same AC8 contract: an \
         embedder who never configures a sink must see zero metrics, not \
         just zero database writes"
    );
}

/// Clears the disabled mark and the config on drop, even after a panic.
struct DisableMarkGuard;

impl Drop for DisableMarkGuard {
    fn drop(&mut self) {
        autumn_harvest::audit_export::set_global_audit_export_config(Some(Arc::new(
            AuditExportRuntimeConfig {
                sink: Arc::new(RecordingSink::new(200)),
                secret: CallbackSecret::new(b"test-secret".to_vec()),
                batch_size: 10,
                backoff: ExportBackoff::default(),
                lease: std::time::Duration::from_secs(60),
                chain_key: None,
            },
        )));
        uninstall();
    }
}

/// Issue #1506: disabling a live export must not leave `export_observed` at 1.
#[tokio::test]
async fn disabling_a_live_export_marks_the_default_shard_unobserved() {
    let _guard = TEST_SERIAL.lock().await;
    let _mark = DisableMarkGuard;
    let (mut conn, _c) = make_conn().await;
    let metrics = RecordingMetrics::default();

    autumn_harvest::audit_export::set_global_audit_export_config(Some(Arc::new(
        AuditExportRuntimeConfig {
            sink: Arc::new(RecordingSink::new(200)),
            secret: CallbackSecret::new(b"test-secret".to_vec()),
            batch_size: 10,
            backoff: ExportBackoff::default(),
            lease: std::time::Duration::from_secs(60),
            chain_key: None,
        },
    )));
    autumn_harvest::audit_export::set_global_audit_export_config(None);
    fire_due_audit_exports(&mut conn, &None, &[], &metrics)
        .await
        .expect("scanner runs");

    assert_eq!(
        *metrics.observed.lock().expect("observed"),
        vec![(0, false)],
        "a disabled export must report the shard unobserved"
    );
    assert!(
        metrics.lag.lock().expect("lag").is_empty(),
        "the lag gauge stays untouched"
    );
}

// ── Issue #1838: the scanner stamps the chain with the configured key ────────

#[tokio::test]
async fn the_scanner_stamps_the_audit_chain_with_the_configured_key() {
    let _guard = TEST_SERIAL.lock().await;
    let (mut conn, _url, _c) = make_conn_any().await;
    let key = CallbackSecret::new(vec![3_u8; autumn_harvest::audit_chain::MIN_CHAIN_KEY_BYTES]);
    let sink = Arc::new(RecordingSink::new(200));
    autumn_harvest::audit_export::set_global_audit_export_config(Some(Arc::new(
        AuditExportRuntimeConfig {
            sink: sink.clone(),
            secret: CallbackSecret::new(b"test-secret".to_vec()),
            batch_size: 100,
            backoff: ExportBackoff::default(),
            lease: std::time::Duration::from_secs(60),
            chain_key: Some(
                autumn_harvest::audit_chain::AuditChainKey::new(key.as_bytes().to_vec())
                    .expect("a full-length key"),
            ),
        },
    )));
    insert_audit_rows(&mut conn, 3).await;

    let processed = fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics).await;
    uninstall();
    assert_eq!(processed.expect("scanner runs"), 3);

    let bodies: Vec<String> = sink
        .captured()
        .into_iter()
        .map(|batch| String::from_utf8(batch.body).expect("utf8"))
        .collect();
    assert_eq!(bodies.len(), 1);
    assert_eq!(bodies[0].matches("\"chain_hash\":\"").count(), 3);

    let report = autumn_harvest::audit_chain::verify_shard_chain(&mut conn, 0, &key)
        .await
        .expect("verify");
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 3);
}

#[tokio::test]
async fn the_dedicated_export_task_stamps_the_audit_chain() {
    let _guard = TEST_SERIAL.lock().await;
    let key = CallbackSecret::new(vec![4_u8; autumn_harvest::audit_chain::MIN_CHAIN_KEY_BYTES]);
    let sink = Arc::new(RecordingSink::new(200));
    autumn_harvest::audit_export::set_global_audit_export_config(Some(Arc::new(
        AuditExportRuntimeConfig {
            sink: sink.clone(),
            secret: CallbackSecret::new(b"test-secret".to_vec()),
            batch_size: 100,
            backoff: ExportBackoff::default(),
            lease: std::time::Duration::from_secs(60),
            chain_key: Some(
                autumn_harvest::audit_chain::AuditChainKey::new(key.as_bytes().to_vec())
                    .expect("a full-length key"),
            ),
        },
    )));
    let (mut conn, url, _c) = make_conn_any().await;
    insert_audit_rows(&mut conn, 3).await;

    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    let pool: DbPool = deadpool::managed::Pool::builder(manager)
        .max_size(2)
        .build()
        .expect("pool");
    let cancel = tokio_util::sync::CancellationToken::new();
    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(20),
        Arc::new(autumn_harvest::telemetry::TelemetryConfig::default()),
        Some(ShardId::new(0)),
        None,
        None,
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while sink.all_seqs().len() < 3 {
        assert!(
            std::time::Instant::now() < deadline,
            "{:?}",
            sink.all_seqs()
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    cancel.cancel();
    let _ = handle.await;
    uninstall();

    let report = autumn_harvest::audit_chain::verify_shard_chain(&mut conn, 0, &key)
        .await
        .expect("verify");
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 3);
}

// ── AC4: dense, strictly monotonic per-shard sequences ───────────────────────

#[tokio::test]
async fn every_record_is_exported_with_a_dense_monotonic_sequence() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 7).await;

    let processed = fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("scanner runs");
    uninstall();

    assert_eq!(processed, 7);
    assert_eq!(
        sink.all_seqs(),
        (1..=7).collect::<Vec<i64>>(),
        "sequences must be dense and start at 1, so a receiver can check \
         contiguity and not merely detect gaps"
    );
    assert_eq!(cursor_acked(&mut conn, 0).await, 7);

    let batches = sink.captured();
    assert_eq!(batches.len(), 1, "one batch under the batch-size cap");
    assert_eq!(batches[0].shard, 0);
    assert_eq!((batches[0].first_seq, batches[0].last_seq), (1, 7));
}

#[tokio::test]
async fn every_batch_is_hmac_signed_and_carries_its_shard_and_seq_range() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("scanner runs");
    uninstall();

    let batch = sink.captured().pop().expect("one batch");
    let header = |name: &str| {
        batch.headers.iter().find(|(n, _)| *n == name).map_or_else(
            || panic!("{name} header present"),
            |(_, value)| value.clone(),
        )
    };
    assert_eq!(
        header(autumn_harvest::audit_export::SIGNATURE_HEADER),
        autumn_harvest::completion_callback::sign(
            &CallbackSecret::new(b"test-secret".to_vec()),
            &batch.body
        ),
        "the signature must cover the exact bytes delivered"
    );
    assert_eq!(header(autumn_harvest::audit_export::SHARD_HEADER), "0");
    assert_eq!(header(autumn_harvest::audit_export::FIRST_SEQ_HEADER), "1");
    assert_eq!(header(autumn_harvest::audit_export::LAST_SEQ_HEADER), "3");

    // JSON lines: one record per line, newline-terminated.
    let text = String::from_utf8(batch.body.clone()).expect("utf8 body");
    assert_eq!(text.lines().count(), 3);
    for line in text.lines() {
        let value: serde_json::Value = serde_json::from_str(line).expect("each line is JSON");
        assert_eq!(value["shard"], serde_json::json!(0));
        assert!(value["seq"].is_i64());
    }
}

// ── AC2: never advance past a failure ────────────────────────────────────────

#[tokio::test]
async fn a_failing_sink_never_advances_the_cursor() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(500)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 4).await;

    let processed = fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("scanner runs");
    uninstall();

    assert_eq!(processed, 0, "a 500 delivers nothing");
    assert_eq!(
        cursor_acked(&mut conn, 0).await,
        0,
        "the cursor must not move past a failed delivery"
    );
    assert_eq!(
        sink.all_seqs(),
        vec![1, 2, 3, 4],
        "the batch was attempted; it simply was not acknowledged"
    );

    let status = export_status(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("status")
        .expect("cursor exists");
    assert_eq!(status.consecutive_failures, 1);
    assert_eq!(status.last_status, Some(500));
    assert_eq!(status.pending_records, 4, "nothing was acknowledged");
}

#[tokio::test]
async fn the_same_batch_is_retried_after_a_failure() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(503)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;

    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("first tick");

    // The failure scheduled a backoff. Clear it (a test stands in for waiting
    // out the capped exponential delay) and let the now-healthy sink retry.
    {
        use autumn_harvest::schema::harvest_audit_export_cursor::dsl as cur;
        diesel::update(cur::harvest_audit_export_cursor.find(0))
            .set(cur::next_attempt_at.eq(jiff::Timestamp::now().to_diesel()))
            .execute(&mut conn)
            .await
            .expect("clear backoff");
    }
    sink.set_status(200);
    let processed = fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("second tick");
    uninstall();

    assert_eq!(processed, 3);
    assert_eq!(cursor_acked(&mut conn, 0).await, 3);
    let batches = sink.captured();
    assert_eq!(batches.len(), 2, "the failed batch was retried");
    assert_eq!(
        batches[0].seqs, batches[1].seqs,
        "the retry re-sends exactly the same records"
    );
    assert_eq!(
        batches[0].body, batches[1].body,
        "and byte-identical bytes, so the receiver's (shard, seq) dedup sees \
         the same payload it already stored"
    );
}

// ── The property that rules out a BIGSERIAL ──────────────────────────────────

#[tokio::test]
async fn records_committed_after_a_batch_are_never_skipped() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("first tick");

    // A record that becomes visible only AFTER the first export tick. A
    // pre-commit BIGSERIAL could give it a sequence below the cursor, and it
    // would be skipped forever. With exporter-assigned sequences it is still
    // NULL and gets a later one.
    insert_audit_rows(&mut conn, 2).await;
    let processed = fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("second tick");
    uninstall();

    assert_eq!(processed, 2);
    assert_eq!(
        sink.all_seqs(),
        vec![1, 2, 3, 4, 5],
        "the late records get LATER sequences and are delivered, never skipped"
    );
    assert_eq!(cursor_acked(&mut conn, 0).await, 5);
    let seqs = export_seqs(&mut conn).await;
    assert_eq!(
        seqs,
        vec![Some(1), Some(2), Some(3), Some(4), Some(5)],
        "every row carries exactly one sequence"
    );
}

// ── AC9: restart survival ────────────────────────────────────────────────────

#[tokio::test]
async fn a_crash_between_delivery_and_acknowledgement_redelivers() {
    let _guard = TEST_SERIAL.lock().await;
    // A zero-length lease stands in for "the process died holding this claim
    // and the lease has since expired" without needing to kill a real process.
    let sink = install_with_lease(
        Arc::new(RecordingSink::new(200)),
        100,
        std::time::Duration::from_secs(0),
    );
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 4).await;

    // Phase 1: claim and deliver by hand, then simply never acknowledge —
    // exactly what a `kill -9` between the POST and the cursor write leaves
    // behind.
    ensure_cursor_row(&mut conn, 0).await.expect("cursor row");
    let claim = claim_shard(
        &mut conn,
        0,
        100,
        std::time::Duration::from_secs(0),
        jiff::Timestamp::now(),
    )
    .await
    .expect("claim")
    .expect("something to claim");
    let body = serialize_batch(&claim.records).expect("serialize");
    let headers = autumn_harvest::audit_export::export_headers(
        &CallbackSecret::new(b"test-secret".to_vec()),
        &body,
        0,
        claim.records[0].seq,
        claim.records[claim.records.len() - 1].seq,
        jiff::Timestamp::now(),
    );
    let batch = AuditBatch {
        shard: 0,
        first_seq: claim.records[0].seq,
        last_seq: claim.records[claim.records.len() - 1].seq,
        records: &claim.records,
        body: &body,
        headers: &headers,
    };
    let attempt = sink.deliver(&batch).await;
    assert!(attempt.is_success(), "the sink DID accept this batch");
    // ...and then the process dies. No `apply_outcome` call.

    assert_eq!(
        cursor_acked(&mut conn, 0).await,
        0,
        "the cursor never advanced, so nothing is marked delivered that was \
         not durably recorded as delivered"
    );

    // Phase 2: restart. The expired lease lets a fresh claim take the shard.
    let processed = fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("post-restart tick");
    uninstall();

    assert_eq!(processed, 4);
    assert_eq!(cursor_acked(&mut conn, 0).await, 4);

    // At-least-once: every record reached the sink at least once, and the
    // pre-crash batch was simply re-sent with the same sequences.
    let seqs = sink.all_seqs();
    for expected in 1..=4_i64 {
        assert!(
            seqs.contains(&expected),
            "seq {expected} must be delivered at least once; got {seqs:?}"
        );
    }
    let batches = sink.captured();
    assert_eq!(batches.len(), 2, "the pre-crash batch was redelivered");
    assert_eq!(batches[0].seqs, batches[1].seqs);
    assert_eq!(batches[0].ids, batches[1].ids);
    assert_eq!(
        batches[0].body, batches[1].body,
        "redelivery is byte-identical, so the receiver dedupes on (shard, seq)"
    );
}

#[tokio::test]
async fn a_stale_claim_cannot_acknowledge_over_a_fresher_one() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 2).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor row");

    let stale = claim_shard(
        &mut conn,
        0,
        100,
        std::time::Duration::from_secs(0),
        jiff::Timestamp::now(),
    )
    .await
    .expect("first claim")
    .expect("something to claim");

    // The lease has already expired, so a second exporter claims the shard.
    let fresh = claim_shard(
        &mut conn,
        0,
        100,
        std::time::Duration::from_secs(60),
        jiff::Timestamp::now(),
    )
    .await
    .expect("second claim")
    .expect("still claimable");
    assert!(fresh.claim_epoch > stale.claim_epoch);

    // The stale attempt's HTTP call finally returns. Its acknowledgement must
    // be refused outright — not merged, not partially applied.
    let applied = apply_outcome(
        &mut conn,
        0,
        stale.claim_epoch,
        &ExportOutcome::Advance {
            through_seq: 2,
            status: 200,
        },
        jiff::Timestamp::now(),
    )
    .await
    .expect("apply");
    assert!(!applied, "a superseded claim may not write the cursor");
    assert_eq!(cursor_acked(&mut conn, 0).await, 0);

    // The fresh claim's acknowledgement applies normally.
    let applied = apply_outcome(
        &mut conn,
        0,
        fresh.claim_epoch,
        &ExportOutcome::Advance {
            through_seq: 2,
            status: 200,
        },
        jiff::Timestamp::now(),
    )
    .await
    .expect("apply");
    assert!(applied);
    assert_eq!(cursor_acked(&mut conn, 0).await, 2);
}

// ── AC6: redrive ─────────────────────────────────────────────────────────────

#[tokio::test]
async fn redrive_re_exports_byte_identical_records() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("first tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 5);

    // The SIEM lost everything after seq 2.
    let outcome = rewind_cursor(&mut conn, 0, RewindRequest::Seq(2), jiff::Timestamp::now())
        .await
        .expect("rewind");
    assert_eq!(outcome, RewindOutcome::Rewound { from: 5, to: 2 });

    let processed = fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("re-export tick");
    uninstall();

    assert_eq!(processed, 3);
    let batches = sink.captured();
    assert_eq!(batches.len(), 2);
    assert_eq!(
        batches[1].seqs,
        vec![3, 4, 5],
        "only the lost tail re-exports"
    );

    // Byte-identity: the re-exported lines are exactly the lines originally
    // sent for those sequences.
    let original = String::from_utf8(batches[0].body.clone()).expect("utf8");
    let replayed = String::from_utf8(batches[1].body.clone()).expect("utf8");
    let original_tail: Vec<&str> = original.lines().skip(2).collect();
    assert_eq!(
        original_tail,
        replayed.lines().collect::<Vec<&str>>(),
        "a re-exported record must be byte-identical to its first delivery"
    );
    assert_eq!(cursor_acked(&mut conn, 0).await, 5);
}

#[tokio::test]
async fn redrive_refuses_to_move_the_cursor_forward() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 4).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    let _ = &sink;

    let outcome = rewind_cursor(&mut conn, 0, RewindRequest::Seq(99), jiff::Timestamp::now())
        .await
        .expect("rewind");
    uninstall();
    assert_eq!(
        outcome,
        RewindOutcome::NoOp {
            cursor: 4,
            requested: 99
        },
        "advancing the cursor would mark records delivered that never were"
    );
    assert_eq!(cursor_acked(&mut conn, 0).await, 4, "cursor unchanged");
}

#[tokio::test]
async fn redrive_of_a_shard_that_never_exported_is_reported_not_configured() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    let outcome = rewind_cursor(&mut conn, 7, RewindRequest::Seq(0), jiff::Timestamp::now())
        .await
        .expect("rewind");
    assert_eq!(outcome, RewindOutcome::NotConfigured);
}

#[tokio::test]
async fn redrive_by_timestamp_re_exports_from_that_instant() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    // A clock boundary between the first three records and the next three.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let boundary = jiff::Timestamp::now();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    insert_audit_rows(&mut conn, 3).await;

    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 6);

    let outcome = rewind_cursor(
        &mut conn,
        0,
        RewindRequest::Before(boundary),
        jiff::Timestamp::now(),
    )
    .await
    .expect("rewind");
    assert_eq!(
        outcome,
        RewindOutcome::Rewound { from: 6, to: 3 },
        "rewinding to an instant re-exports everything at or after it"
    );

    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("re-export");
    uninstall();
    let batches = sink.captured();
    assert_eq!(batches[batches.len() - 1].seqs, vec![4, 5, 6]);
}

#[tokio::test]
async fn an_in_flight_acknowledgement_cannot_undo_a_redrive() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor row");

    // A delivery is claimed and in flight...
    let claim = claim_shard(
        &mut conn,
        0,
        100,
        std::time::Duration::from_secs(60),
        jiff::Timestamp::now(),
    )
    .await
    .expect("claim")
    .expect("claimable");
    apply_outcome(
        &mut conn,
        0,
        claim.claim_epoch,
        &ExportOutcome::Advance {
            through_seq: 5,
            status: 200,
        },
        jiff::Timestamp::now(),
    )
    .await
    .expect("first ack");
    assert_eq!(cursor_acked(&mut conn, 0).await, 5);

    // ...an operator redrives...
    let redrive = rewind_cursor(&mut conn, 0, RewindRequest::Seq(1), jiff::Timestamp::now())
        .await
        .expect("rewind");
    assert_eq!(redrive, RewindOutcome::Rewound { from: 5, to: 1 });

    // ...and a straggler from the pre-redrive claim finally acknowledges. It
    // must not silently re-raise the cursor and undo the operator's redrive.
    let applied = apply_outcome(
        &mut conn,
        0,
        claim.claim_epoch,
        &ExportOutcome::Advance {
            through_seq: 5,
            status: 200,
        },
        jiff::Timestamp::now(),
    )
    .await
    .expect("stale ack");
    assert!(
        !applied,
        "the redrive bumped the epoch, refusing the stale ack"
    );
    assert_eq!(cursor_acked(&mut conn, 0).await, 1, "the redrive stands");
}

// ── issue #1267: a redrive must report what it can actually deliver ─────────

#[tokio::test]
async fn redrive_recoverable_count_matches_the_full_window_when_nothing_was_purged() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    uninstall();

    let outcome = rewind_cursor(&mut conn, 0, RewindRequest::Seq(0), jiff::Timestamp::now())
        .await
        .expect("rewind");
    assert_eq!(outcome, RewindOutcome::Rewound { from: 5, to: 0 });

    // Drive the exact function the handler calls, on the outcome it actually
    // got back, rather than re-typing `(from, to)` by hand.
    let (recoverable, already_purged) =
        autumn_harvest::audit_export::redrive_recovery_counts(&mut conn, outcome)
            .await
            .expect("counts");
    assert_eq!(
        recoverable, 5,
        "every record in the redrive window still exists, so all 5 recover"
    );
    assert_eq!(already_purged, 0, "nothing raced this redrive");
}

// `redrive_recovery_counts` must not treat a refused rewind as a window to
// measure. `NoOp` and `NotConfigured` moved nothing, so both counts are `0`,
// and neither touches `harvest_audit_log`.
#[tokio::test]
async fn redrive_recovery_counts_is_zero_for_a_refused_rewind() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;

    let noop = RewindOutcome::NoOp {
        cursor: 5,
        requested: 5,
    };
    assert_eq!(
        autumn_harvest::audit_export::redrive_recovery_counts(&mut conn, noop)
            .await
            .expect("counts"),
        (0, 0)
    );

    assert_eq!(
        autumn_harvest::audit_export::redrive_recovery_counts(
            &mut conn,
            RewindOutcome::NotConfigured
        )
        .await
        .expect("counts"),
        (0, 0)
    );
}

// A retention sweep does not take the cursor row's lock. It can act on the
// stale, pre-rewind cursor and purge part of the window a redrive is about
// to promise back (issue #1267).
//
// Reproduce the race's end state directly. Records old enough and already
// acknowledged are exactly what the purge removes, regardless of which
// cursor value it read. Purging BEFORE the redrive therefore lands the
// database in the same state a true interleaving would.
#[tokio::test]
async fn redrive_recoverable_count_falls_short_when_a_purge_already_removed_part_of_the_window() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 5);

    // Records 1-3 are old enough to purge; 4-5 are not.
    diesel::update(harvest_audit_log::table.filter(harvest_audit_log::export_seq.le(3)))
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows 1-3");
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(deleted, 3, "retention purges the aged, acknowledged rows");
    uninstall();

    // An operator, unaware of the purge, redrives everything back to the start.
    let outcome = rewind_cursor(&mut conn, 0, RewindRequest::Seq(0), jiff::Timestamp::now())
        .await
        .expect("rewind");
    assert_eq!(
        outcome,
        RewindOutcome::Rewound { from: 5, to: 0 },
        "the cursor still moves -- refusing the rewind would strand records 4-5, \
         which really are recoverable"
    );

    let (recoverable, already_purged) =
        autumn_harvest::audit_export::redrive_recovery_counts(&mut conn, outcome)
            .await
            .expect("counts");
    assert_eq!(
        recoverable, 2,
        "only records 4-5 survive; the redrive must report 2, not the 5 it was asked for"
    );
    assert_eq!(
        already_purged, 3,
        "the 3 records retention already removed must be named, not silently dropped"
    );
}

// ── issue #1508: a `before` redrive must flag a prefix retention already cut ─

/// Export `count` records, so the cursor acknowledges all of them.
async fn export_all(conn: &mut diesel_async::AsyncPgConnection, count: usize) {
    let _sink = install(Arc::new(RecordingSink::new(200)), 100);
    insert_audit_rows(conn, count).await;
    fire_due_audit_exports(conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    uninstall();
}

/// Move the `occurred_at` of records with `lo < export_seq <= hi` to `days` ago.
async fn age_rows(conn: &mut diesel_async::AsyncPgConnection, lo: i64, hi: i64, days: i64) {
    diesel::update(
        harvest_audit_log::table
            .filter(harvest_audit_log::export_seq.gt(lo))
            .filter(harvest_audit_log::export_seq.le(hi)),
    )
    .set(
        harvest_audit_log::occurred_at
            .eq((jiff::Timestamp::now() - autumn_harvest::time::days(days)).to_diesel()),
    )
    .execute(conn)
    .await
    .expect("age rows");
}

async fn window_truncated(
    conn: &mut diesel_async::AsyncPgConnection,
    request: RewindRequest,
    outcome: RewindOutcome,
) -> bool {
    autumn_harvest::audit_export::redrive_window_truncated(conn, request, outcome)
        .await
        .expect("truncation check")
}

#[tokio::test]
async fn before_redrive_flags_a_prefix_retention_already_purged() {
    let _guard = TEST_SERIAL.lock().await;
    let (mut conn, _c) = make_conn().await;
    export_all(&mut conn, 5).await;
    age_rows(&mut conn, 0, 3, 365).await;
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge");
    assert_eq!(deleted, 3, "records 1-3 are aged and acknowledged");

    // The instant names all five records. Three are gone.
    let request = RewindRequest::Before(jiff::Timestamp::now() - autumn_harvest::time::days(400));
    let outcome = rewind_cursor(&mut conn, 0, request, jiff::Timestamp::now())
        .await
        .expect("rewind");
    assert_eq!(outcome, RewindOutcome::Rewound { from: 5, to: 3 });
    assert!(
        window_truncated(&mut conn, request, outcome).await,
        "retention purged records at or after the instant"
    );
}

#[tokio::test]
async fn before_redrive_flags_a_refusal_when_every_matching_record_was_purged() {
    let _guard = TEST_SERIAL.lock().await;
    let (mut conn, _c) = make_conn().await;
    export_all(&mut conn, 3).await;
    age_rows(&mut conn, 0, 3, 365).await;
    purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge");

    let request = RewindRequest::Before(jiff::Timestamp::now() - autumn_harvest::time::days(400));
    let outcome = rewind_cursor(&mut conn, 0, request, jiff::Timestamp::now())
        .await
        .expect("rewind");
    assert!(matches!(outcome, RewindOutcome::NoOp { .. }));
    assert!(
        window_truncated(&mut conn, request, outcome).await,
        "a refusal must still name the loss"
    );
}

#[tokio::test]
async fn before_redrive_is_not_flagged_when_nothing_was_purged() {
    let _guard = TEST_SERIAL.lock().await;
    let (mut conn, _c) = make_conn().await;
    export_all(&mut conn, 5).await;

    let request = RewindRequest::Before(jiff::Timestamp::now() - autumn_harvest::time::days(400));
    let outcome = rewind_cursor(&mut conn, 0, request, jiff::Timestamp::now())
        .await
        .expect("rewind");
    assert_eq!(outcome, RewindOutcome::Rewound { from: 5, to: 0 });
    assert!(!window_truncated(&mut conn, request, outcome).await);
}

#[tokio::test]
async fn before_redrive_is_not_flagged_when_the_instant_is_after_every_purged_record() {
    let _guard = TEST_SERIAL.lock().await;
    let (mut conn, _c) = make_conn().await;
    export_all(&mut conn, 5).await;
    age_rows(&mut conn, 0, 3, 365).await;
    purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge");

    // Records 4-5 are recent. The purged records predate this instant.
    let request = RewindRequest::Before(jiff::Timestamp::now() - autumn_harvest::time::days(30));
    let outcome = rewind_cursor(&mut conn, 0, request, jiff::Timestamp::now())
        .await
        .expect("rewind");
    assert_eq!(outcome, RewindOutcome::Rewound { from: 5, to: 3 });
    assert!(!window_truncated(&mut conn, request, outcome).await);
}

#[tokio::test]
async fn seq_redrive_is_never_flagged() {
    let _guard = TEST_SERIAL.lock().await;
    let (mut conn, _c) = make_conn().await;
    export_all(&mut conn, 5).await;
    age_rows(&mut conn, 0, 3, 365).await;
    purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge");

    let request = RewindRequest::Seq(0);
    let outcome = rewind_cursor(&mut conn, 0, request, jiff::Timestamp::now())
        .await
        .expect("rewind");
    assert!(
        !window_truncated(&mut conn, request, outcome).await,
        "`already_purged_records` is exact for a sequence request"
    );
}

#[tokio::test]
async fn the_purge_watermark_never_moves_backwards() {
    let _guard = TEST_SERIAL.lock().await;
    let (mut conn, _c) = make_conn().await;
    export_all(&mut conn, 4).await;
    age_rows(&mut conn, 0, 2, 100).await;
    purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("first purge");
    // A later sweep removes OLDER records. The watermark must keep the newer.
    age_rows(&mut conn, 2, 3, 200).await;
    purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("second purge");

    let request = RewindRequest::Before(jiff::Timestamp::now() - autumn_harvest::time::days(150));
    let outcome = RewindOutcome::Rewound { from: 4, to: 3 };
    assert!(window_truncated(&mut conn, request, outcome).await);
}

#[tokio::test]
async fn purging_unsequenced_records_leaves_no_watermark() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[], &[])
        .await
        .expect("purge");
    assert_eq!(deleted, 3, "export never ran, so nothing protects the rows");

    // A `before` request never sees an unsequenced record, so none can be lost.
    let request = RewindRequest::Before(jiff::Timestamp::now() - autumn_harvest::time::days(400));
    let outcome = RewindOutcome::Rewound { from: 1, to: 0 };
    assert!(!window_truncated(&mut conn, request, outcome).await);
}

async fn watermark_row(conn: &mut diesel_async::AsyncPgConnection) -> Vec<(jiff::Timestamp, i64)> {
    use autumn_harvest::schema::harvest_audit_purge_watermark::dsl as mark;
    mark::harvest_audit_purge_watermark
        .select((mark::max_purged_occurred_at, mark::purged_records))
        .load::<(SqlTimestamp, i64)>(conn)
        .await
        .expect("watermark rows")
        .into_iter()
        .map(|(at, records)| (at.to_jiff(), records))
        .collect()
}

#[tokio::test]
async fn one_purge_records_the_latest_occurred_at_it_removed() {
    let _guard = TEST_SERIAL.lock().await;
    let (mut conn, _c) = make_conn().await;
    export_all(&mut conn, 3).await;
    age_rows(&mut conn, 0, 1, 400).await;
    age_rows(&mut conn, 1, 2, 100).await;
    purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge");

    let rows = watermark_row(&mut conn).await;
    assert_eq!(rows.len(), 1, "the table holds one row");
    let expected = jiff::Timestamp::now() - autumn_harvest::time::days(100);
    assert!(
        (rows[0].0 - expected).as_secs().abs() < 60,
        "the watermark is the LATEST purged instant, not the earliest"
    );
    assert_eq!(rows[0].1, 2);
}

#[tokio::test]
async fn purged_records_accumulate_in_the_single_watermark_row() {
    let _guard = TEST_SERIAL.lock().await;
    let (mut conn, _c) = make_conn().await;
    export_all(&mut conn, 4).await;
    age_rows(&mut conn, 0, 2, 100).await;
    purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("first purge");
    age_rows(&mut conn, 2, 3, 200).await;
    purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("second purge");
    assert_eq!(watermark_row(&mut conn).await[..].len(), 1);
    assert_eq!(watermark_row(&mut conn).await[0].1, 3);
}

#[tokio::test]
async fn a_purge_with_nothing_eligible_returns_zero_and_writes_no_watermark() {
    let _guard = TEST_SERIAL.lock().await;
    let (mut conn, _c) = make_conn().await;
    export_all(&mut conn, 2).await;
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge");
    assert_eq!(deleted, 0);
    assert_eq!(
        watermark_row(&mut conn).await,
        [] as [(jiff::Timestamp, i64); 0]
    );
}

#[tokio::test]
async fn the_flag_includes_the_exact_watermark_instant() {
    let _guard = TEST_SERIAL.lock().await;
    let (mut conn, _c) = make_conn().await;
    export_all(&mut conn, 2).await;
    let t = jiff::Timestamp::now() - autumn_harvest::time::days(365);
    let t = jiff::Timestamp::from_microsecond(t.as_microsecond()).expect("instant");
    diesel::update(harvest_audit_log::table.filter(harvest_audit_log::export_seq.eq(1)))
        .set(harvest_audit_log::occurred_at.eq(t.to_diesel()))
        .execute(&mut conn)
        .await
        .expect("age row");
    purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge");

    let outcome = RewindOutcome::Rewound { from: 2, to: 1 };
    assert!(window_truncated(&mut conn, RewindRequest::Before(t), outcome).await);
    let later = t + jiff::SignedDuration::from_micros(1);
    assert!(!window_truncated(&mut conn, RewindRequest::Before(later), outcome).await);
}

#[tokio::test]
async fn a_record_the_purge_spares_never_moves_the_watermark() {
    let _guard = TEST_SERIAL.lock().await;
    let (mut conn, _c) = make_conn().await;
    export_all(&mut conn, 2).await;
    // Record 1 is a lifecycle record, which retention never purges.
    diesel::update(harvest_audit_log::table.filter(harvest_audit_log::export_seq.eq(1)))
        .set((
            harvest_audit_log::operation.eq(audit::OP_AUDIT_EXPORT_DECOMMISSION),
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(300)).to_diesel()),
        ))
        .execute(&mut conn)
        .await
        .expect("mark lifecycle row");
    age_rows(&mut conn, 1, 2, 365).await;
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge");
    assert_eq!(deleted, 1, "only record 2 goes");

    // Record 1 sits at 300 days. The purged record 2 sits at 365 days.
    let request = RewindRequest::Before(jiff::Timestamp::now() - autumn_harvest::time::days(330));
    let outcome = RewindOutcome::Rewound { from: 2, to: 0 };
    assert!(!window_truncated(&mut conn, request, outcome).await);
}

#[tokio::test]
async fn an_unconfigured_shard_is_never_flagged() {
    let _guard = TEST_SERIAL.lock().await;
    let (mut conn, _c) = make_conn().await;
    export_all(&mut conn, 2).await;
    age_rows(&mut conn, 0, 2, 365).await;
    purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge");
    let request = RewindRequest::Before(jiff::Timestamp::now() - autumn_harvest::time::days(400));
    assert!(!window_truncated(&mut conn, request, RewindOutcome::NotConfigured).await);
}

// ── AC5/AC7: metrics and status ──────────────────────────────────────────────

#[tokio::test]
async fn export_status_reports_cursor_lag_and_state() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 2);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;

    let metrics = RecordingMetrics::default();
    fire_due_audit_exports(&mut conn, &None, &[], &metrics)
        .await
        .expect("tick");

    // A batch size of 2 leaves a backlog after one tick.
    let status = export_status(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("status")
        .expect("cursor");
    assert_eq!(status.shard, 0);
    assert_eq!(status.cursor_seq, 2, "one batch acknowledged");
    assert_eq!(status.pending_records, 3);
    assert!(status.lag_seconds >= 0.0);
    assert_eq!(status.delivery_state, "IDLE");
    assert_eq!(status.consecutive_failures, 0);
    assert_eq!(status.last_status, Some(200));

    // The lag gauge is emitted on every tick, and the exported counter only
    // for the acknowledged batch.
    assert!(
        !metrics.lag.lock().expect("lag").is_empty(),
        "harvest.audit.export_lag must be emitted every tick"
    );
    assert_eq!(
        *metrics.observed.lock().expect("observed"),
        vec![(0_u16, true)],
        "a successful tick reports the shard as observed"
    );
    assert_eq!(
        *metrics.exported.lock().expect("exported"),
        vec![(0_u16, 2)]
    );

    // Drain the rest and confirm the lag returns to zero.
    while fire_due_audit_exports(&mut conn, &None, &[], &metrics)
        .await
        .expect("tick")
        > 0
    {}
    uninstall();
    let status = export_status(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("status")
        .expect("cursor");
    assert_eq!(status.pending_records, 0);
    assert!(
        (status.lag_seconds - 0.0).abs() < f64::EPSILON,
        "lag is 0 when nothing is pending, got {}",
        status.lag_seconds
    );
    assert_eq!(sink.all_seqs(), vec![1, 2, 3, 4, 5]);
}

// ── Retention must never silently drop an unexported record ──────────────────

#[tokio::test]
async fn retention_never_purges_an_unexported_record() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 2);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;

    // Export only the first two, then age every row past the retention window.
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 2);
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 2,
        "only the acknowledged records may be purged; the three the sink has \
         never seen must survive, or they would be gone from the database AND \
         absent from the SIEM with nothing anywhere to show it"
    );

    let remaining: i64 = harvest_audit_log::table
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(remaining, 3);

    // And they still export afterwards.
    while fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick")
        > 0
    {}
    uninstall();
    assert_eq!(sink.all_seqs(), vec![1, 2, 3, 4, 5]);
}

#[tokio::test]
async fn retention_is_unchanged_when_export_is_unconfigured() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 5,
        "with no export cursor the guard finds nothing and the purge is \
         byte-identical to its pre-#953 behaviour"
    );
}

// ── Backoff decision is applied, not merely computed ─────────────────────────

#[tokio::test]
async fn a_failure_schedules_a_future_retry_without_moving_the_cursor() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 1).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor");
    let claim = claim_shard(
        &mut conn,
        0,
        10,
        std::time::Duration::from_secs(60),
        jiff::Timestamp::now(),
    )
    .await
    .expect("claim")
    .expect("claimable");

    let now = jiff::Timestamp::now();
    let outcome = classify_export_outcome(
        &SinkAttempt::transport_error("connection refused".to_string()),
        1,
        claim.consecutive_failures,
        &ExportBackoff::default(),
        now,
    );
    assert!(
        apply_outcome(&mut conn, 0, claim.claim_epoch, &outcome, now)
            .await
            .expect("apply")
    );

    let status = export_status(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("status")
        .expect("cursor");
    assert_eq!(status.cursor_seq, 0);
    assert_eq!(status.consecutive_failures, 1);
    assert_eq!(status.last_error.as_deref(), Some("connection refused"));
    assert!(status.next_attempt_at > now);
    assert_eq!(status.delivery_state, "BACKOFF");

    // While backing off, a tick claims nothing rather than hammering the sink.
    let claimed = claim_shard(
        &mut conn,
        0,
        10,
        std::time::Duration::from_secs(60),
        jiff::Timestamp::now(),
    )
    .await
    .expect("claim");
    assert!(claimed.is_none(), "a shard in backoff is not re-claimed");
}

// ── The lag gauge measures the OLDEST unacknowledged record ─────────────────

// The feature's central SLO signal. Suppose it measured the *newest*
// unexported record instead. A stuck exporter always has a brand-new
// unexported record. So the gauge would read ~0 under sustained load, during
// exactly the outage an operator needs to see.
#[tokio::test]
async fn lag_is_the_age_of_the_oldest_unacknowledged_record_not_the_newest() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 2).await;

    // Backdate exactly one row by two minutes and leave the other at "now".
    let oldest_id: uuid::Uuid = harvest_audit_log::table
        .select(harvest_audit_log::id)
        .order(harvest_audit_log::occurred_at.asc())
        .first(&mut conn)
        .await
        .expect("first row");
    diesel::update(harvest_audit_log::table.filter(harvest_audit_log::id.eq(oldest_id)))
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - jiff::SignedDuration::from_secs(120)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("backdate");

    let lag =
        autumn_harvest::audit_export::export_lag_seconds(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("lag query");
    assert!(
        lag > 100.0,
        "lag must track the OLDEST unacknowledged record (~120s); a \
         newest-based definition would report ~0 here, which is exactly the \
         reading that would hide a stalled exporter under load. got {lag}"
    );

    // The admin view's O(backlog) variant must agree with the cheap one.
    let (pending, admin_lag) =
        autumn_harvest::audit_export::pending_and_lag(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("admin lag");
    assert_eq!(pending, 2);
    assert!(
        (admin_lag - lag).abs() < 5.0,
        "the per-tick gauge and the admin view must not disagree: {lag} vs {admin_lag}"
    );
}

#[tokio::test]
async fn lag_covers_records_that_are_sequenced_but_not_yet_acknowledged() {
    let _guard = TEST_SERIAL.lock().await;
    // Batch of 1 against 2 records: the second is sequenced on the first tick
    // but left unacknowledged, so it must still count toward lag.
    let _sink = install(Arc::new(RecordingSink::new(200)), 1);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 2).await;
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - jiff::SignedDuration::from_secs(90)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    let acked = cursor_acked(&mut conn, 0).await;
    assert_eq!(acked, 1);
    uninstall();

    let lag =
        autumn_harvest::audit_export::export_lag_seconds(&mut conn, acked, jiff::Timestamp::now())
            .await
            .expect("lag");
    assert!(
        lag > 60.0,
        "a sequenced-but-unacknowledged record is undelivered and must count \
         toward lag; got {lag}"
    );
}

// `occurred_at` is transaction START time. A long transaction can commit,
// and so become visible to the exporter, AFTER a shorter one that started
// later. The long transaction then gets a HIGHER `export_seq` while it
// carries an OLDER `occurred_at` (issue #1271). A lookup keyed on the
// single lowest pending sequence finds the short transaction and reports
// its age instead of the true oldest pending record.
#[tokio::test]
async fn lag_is_not_fooled_by_a_late_committing_row_with_a_lower_sequence() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 2).await;

    let old_row: uuid::Uuid = harvest_audit_log::table
        .filter(harvest_audit_log::target_id.eq("exec-0"))
        .select(harvest_audit_log::id)
        .first(&mut conn)
        .await
        .expect("row 0");
    let new_row: uuid::Uuid = harvest_audit_log::table
        .filter(harvest_audit_log::target_id.eq("exec-1"))
        .select(harvest_audit_log::id)
        .first(&mut conn)
        .await
        .expect("row 1");

    // The long transaction: old `occurred_at`, but the HIGHER sequence,
    // because it became visible to the exporter later.
    diesel::update(harvest_audit_log::table.filter(harvest_audit_log::id.eq(old_row)))
        .set((
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - jiff::SignedDuration::from_secs(200)).to_diesel()),
            harvest_audit_log::export_seq.eq(2),
        ))
        .execute(&mut conn)
        .await
        .expect("backdate and sequence the long transaction");

    // The short transaction: recent `occurred_at`, LOWER sequence.
    diesel::update(harvest_audit_log::table.filter(harvest_audit_log::id.eq(new_row)))
        .set((
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - jiff::SignedDuration::from_secs(5)).to_diesel()),
            harvest_audit_log::export_seq.eq(1),
        ))
        .execute(&mut conn)
        .await
        .expect("sequence the short transaction");

    let lag =
        autumn_harvest::audit_export::export_lag_seconds(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("lag query");
    assert!(
        lag > 150.0,
        "the oldest pending record is ~200s old even though it holds the \
         HIGHER sequence; a lookup keyed on the lowest sequence alone reports \
         ~5s and hides the true lag. got {lag}"
    );

    // The admin view's O(backlog) variant must agree with the bounded one.
    let (pending, admin_lag) =
        autumn_harvest::audit_export::pending_and_lag(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("admin lag");
    assert_eq!(pending, 2);
    assert!(
        (admin_lag - lag).abs() < 5.0,
        "the bounded gauge and the exact admin view must not disagree: \
         {lag} vs {admin_lag}"
    );
}

// The window `EXPORT_LAG_LOOKBACK_ROWS` scans is a fixed size, not the whole
// backlog. These two tests pin its edge directly. A skewed row inside the
// window is still found. One placed just beyond it is not, by construction.
// Bulk SQL, not a loop of ORM inserts, keeps 1000+ rows cheap.
#[tokio::test]
async fn lag_window_still_catches_skew_at_its_last_covered_position() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;

    let window = autumn_harvest::audit_export::EXPORT_LAG_LOOKBACK_ROWS;

    // Filler: recent, sequenced 1..window-1 -- every position but the last.
    diesel::sql_query(
        "INSERT INTO harvest_audit_log \
             (actor, operation, target_type, target_id, route_or_command, \
              status, source, occurred_at, export_seq) \
         SELECT 'alice', 'workflow.cancel', 'workflow', 'exec-' || g, \
                'POST /workflows/{id}/cancel', 'succeeded', 'api', NOW(), g \
         FROM generate_series(1, $1) AS g",
    )
    .bind::<diesel::sql_types::BigInt, _>(window - 1)
    .execute(&mut conn)
    .await
    .expect("bulk insert filler");

    // The long transaction: old `occurred_at`, at the WINDOW'S LAST position.
    diesel::sql_query(
        "INSERT INTO harvest_audit_log \
             (actor, operation, target_type, target_id, route_or_command, \
              status, source, occurred_at, export_seq) \
         VALUES ('alice', 'workflow.cancel', 'workflow', 'exec-old', \
                 'POST /workflows/{id}/cancel', 'succeeded', 'api', \
                 NOW() - INTERVAL '500 seconds', $1)",
    )
    .bind::<diesel::sql_types::BigInt, _>(window)
    .execute(&mut conn)
    .await
    .expect("insert the skewed row");

    let lag =
        autumn_harvest::audit_export::export_lag_seconds(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("lag query");
    assert!(
        lag > 400.0,
        "the skewed row sits at the last position the window covers and \
         must still be found; got {lag}"
    );
}

#[tokio::test]
async fn lag_window_does_not_reach_skew_just_beyond_it() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;

    let window = autumn_harvest::audit_export::EXPORT_LAG_LOOKBACK_ROWS;

    // Filler: recent, sequenced 1..window -- every position the window covers.
    diesel::sql_query(
        "INSERT INTO harvest_audit_log \
             (actor, operation, target_type, target_id, route_or_command, \
              status, source, occurred_at, export_seq) \
         SELECT 'alice', 'workflow.cancel', 'workflow', 'exec-' || g, \
                'POST /workflows/{id}/cancel', 'succeeded', 'api', NOW(), g \
         FROM generate_series(1, $1) AS g",
    )
    .bind::<diesel::sql_types::BigInt, _>(window)
    .execute(&mut conn)
    .await
    .expect("bulk insert filler");

    // The long transaction: old `occurred_at`, ONE PAST the window.
    diesel::sql_query(
        "INSERT INTO harvest_audit_log \
             (actor, operation, target_type, target_id, route_or_command, \
              status, source, occurred_at, export_seq) \
         VALUES ('alice', 'workflow.cancel', 'workflow', 'exec-old', \
                 'POST /workflows/{id}/cancel', 'succeeded', 'api', \
                 NOW() - INTERVAL '500 seconds', $1)",
    )
    .bind::<diesel::sql_types::BigInt, _>(window + 1)
    .execute(&mut conn)
    .await
    .expect("insert the skewed row");

    let lag =
        autumn_harvest::audit_export::export_lag_seconds(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("lag query");
    assert!(
        lag < 30.0,
        "the skewed row sits one position past the window and is not, by \
         this documented bound, found; a regression here would mean the \
         window silently grew or shrank. got {lag}"
    );
}

// ── The lease is what stops two exporters delivering a shard concurrently ───

#[tokio::test]
async fn a_live_lease_blocks_a_second_claim_until_it_expires() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor row");

    let now = jiff::Timestamp::now();
    let lease = std::time::Duration::from_secs(60);
    let first = claim_shard(&mut conn, 0, 100, lease, now)
        .await
        .expect("first claim")
        .expect("claimable");

    // Same instant: the lease is live, so a second exporter must get nothing
    // rather than delivering the same batch concurrently.
    assert!(
        claim_shard(&mut conn, 0, 100, lease, now)
            .await
            .expect("second claim")
            .is_none(),
        "a live lease must block a concurrent claim"
    );

    // A moment before expiry: still blocked.
    assert!(
        claim_shard(
            &mut conn,
            0,
            100,
            lease,
            now + jiff::SignedDuration::from_secs(59)
        )
        .await
        .expect("claim")
        .is_none()
    );

    // After expiry: reclaimable, with a fresh epoch, so a crashed exporter's
    // shard self-heals.
    let second = claim_shard(
        &mut conn,
        0,
        100,
        lease,
        now + jiff::SignedDuration::from_secs(61),
    )
    .await
    .expect("claim")
    .expect("reclaimable once the lease expires");
    assert!(second.claim_epoch > first.claim_epoch);
    assert_eq!(
        second.records.iter().map(|r| r.seq).collect::<Vec<_>>(),
        first.records.iter().map(|r| r.seq).collect::<Vec<_>>(),
        "the reclaim re-delivers the same batch (at-least-once), it does not \
         skip past it"
    );
}

// ── Multi-shard fan-out ─────────────────────────────────────────────────────

#[tokio::test]
async fn a_non_default_shard_labels_its_own_records_and_keeps_its_own_cursor() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (conn, container) = make_conn().await;
    drop(conn);
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres");
    let pool = DbPool::builder(AsyncDieselConnectionManager::<AsyncPgConnection>::new(&url))
        .build()
        .expect("pool");
    let mut conn = pool.get().await.expect("conn");
    insert_audit_rows(&mut conn, 3).await;

    // Shard 3 is the only assigned shard, and it is not the hardcoded 0.
    let sharded = Some(ShardedDbPool::from_map(
        std::collections::BTreeMap::from([(ShardId::new(3), pool.clone())]),
        ShardId::new(3),
    ));
    let processed = fire_due_audit_exports(
        &mut conn,
        &sharded,
        &[ShardId::new(3), ShardId::new(9)],
        &NoOpMetrics,
    )
    .await
    .expect("sharded tick");
    uninstall();

    assert_eq!(
        processed, 3,
        "shard 9 has no pool in this process and must be skipped without \
         stopping shard 3's export"
    );
    let batch = sink.captured().pop().expect("one batch");
    assert_eq!(
        batch.shard, 3,
        "records must carry the shard they came from"
    );
    let text = String::from_utf8(batch.body.clone()).expect("utf8");
    for line in text.lines() {
        let value: serde_json::Value = serde_json::from_str(line).expect("json");
        assert_eq!(value["shard"], serde_json::json!(3));
    }
    let header = batch
        .headers
        .iter()
        .find(|(n, _)| *n == autumn_harvest::audit_export::SHARD_HEADER)
        .map(|(_, v)| v.clone())
        .expect("shard header");
    assert_eq!(header, "3");
    assert_eq!(cursor_acked(&mut conn, 3).await, 3);
    assert_eq!(
        export_status(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("status"),
        None,
        "no cursor row may be created for a shard this exporter never scanned"
    );
}

// ── The exported record carries the audit row's own shard_id ────────────────

#[tokio::test]
async fn the_exported_record_carries_both_the_source_shard_and_the_rows_own_shard_id() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    // A control-plane mutation records the shard it acted on. Its audit row
    // lands on the default shard. The two differ, and a receiver correlating
    // them must see both.
    let record = NewAuditRecord {
        actor: "alice",
        operation: "audit_export.redrive",
        target_type: "audit_export",
        target_id: Some("shard=5;to_seq=1"),
        route_or_command: "POST /admin/audit-export/redrive",
        request_id: None,
        idempotency_key: None,
        status: STATUS_SUCCEEDED,
        error_summary: None,
        shard_id: Some(5),
        source: "api",
    };
    audit::insert_audit(&mut conn, &record)
        .await
        .expect("audit insert");

    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    uninstall();

    let batch = sink.captured().pop().expect("one batch");
    let text = String::from_utf8(batch.body).expect("utf8");
    let value: serde_json::Value = serde_json::from_str(text.trim_end_matches('\n')).expect("json");
    assert_eq!(
        value["shard"],
        serde_json::json!(0),
        "`shard` is the database the record was read from -- the dedup dimension"
    );
    assert_eq!(
        value["shard_id"],
        serde_json::json!(5),
        "`shard_id` is the shard the operation itself named, and must not be \
         silently replaced by the source shard"
    );
}

// ── Retention must fail safe before the exporter has reached a shard ────────

#[tokio::test]
async fn retention_purges_nothing_when_export_is_configured_but_has_not_run_yet() {
    let _guard = TEST_SERIAL.lock().await;
    // A sink is installed but no tick has happened, so no cursor row exists.
    // A cursor-only guard would be vacuous here and delete everything.
    let _sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    uninstall();
    assert_eq!(
        deleted, 0,
        "with export configured and no cursor yet, every record is unexported; \
         purging any of them would be the silent loss the guard exists to \
         prevent"
    );
    let remaining: i64 = harvest_audit_log::table
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(remaining, 5);
}

#[tokio::test]
async fn removing_the_sink_alone_does_not_resume_retention() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");

    // The operator removes the sink from THIS process and stops there. That is
    // deliberately not enough. The guard keys on the shard's live cursor row,
    // not on process-local configuration. So a worker outage cannot let a web
    // process delete the records that outage stranded. Retiring the cursor is
    // the second, explicit step -- see
    // `retention_resumes_only_after_the_cursor_is_decommissioned` and the
    // escalation section of `docs/runbooks/harvest-alerts.md`.
    uninstall();
    insert_audit_rows(&mut conn, 2).await;
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 3,
        "only the three the sink acknowledged may go. The two later records \
         are still unexported, and dropping the sink locally is not a \
         statement that nobody owes them -- an operator who wants the disk \
         back must retire the cursor explicitly"
    );

    let remaining: i64 = harvest_audit_log::table
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(remaining, 2);
}

// A retired shard's status must not keep reporting a growing backlog. No
// exporter owes those records. No action could clear an alert on
// `pending_records` there.
#[tokio::test]
async fn a_retired_shard_reports_no_backlog() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    uninstall();

    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");

    // Audited operations keep happening after the retirement.
    insert_audit_rows(&mut conn, 4).await;

    let status = autumn_harvest::audit_export::export_status(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("status")
        .expect("a retired cursor is still reported");

    assert_eq!(status.delivery_state, "RETIRED");
    assert_eq!(
        status.pending_records, 0,
        "four unsequenced records exist, but no exporter owes them -- \
         reporting them as pending delivery would raise a backlog alert that \
         no action could clear"
    );
    assert!((status.lag_seconds - 0.0).abs() < f64::EPSILON);
    assert_eq!(
        status.last_assigned_seq, 3,
        "the high-water mark is still reported: it is why the row is kept"
    );
}

// Retiring a cursor must invalidate a delivery already in flight. `apply_outcome`
// is guarded on (shard, claim_epoch) alone. Without an epoch bump, an attempt
// claimed before the retirement lands after it. It moves a cursor that the
// status route reports as a frozen RETIRED snapshot. It also races retention,
// which may purge the shard the moment it is retired.
#[tokio::test]
async fn retiring_a_cursor_invalidates_a_delivery_already_in_flight() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor");

    // An exporter claims the shard and is mid-delivery.
    let claim = claim_shard(
        &mut conn,
        0,
        100,
        std::time::Duration::from_secs(60),
        jiff::Timestamp::now(),
    )
    .await
    .expect("claim")
    .expect("claimable");
    assert_eq!(claim.records.len(), 3);

    // The operator retires the cursor while that delivery is outstanding.
    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");

    // The in-flight attempt now reports success against its stale epoch.
    apply_outcome(
        &mut conn,
        0,
        claim.claim_epoch,
        &ExportOutcome::Advance {
            through_seq: 3,
            status: 200,
        },
        jiff::Timestamp::now(),
    )
    .await
    .expect("apply is not an error, it simply matches nothing");

    assert_eq!(
        cursor_acked(&mut conn, 0).await,
        0,
        "a delivery claimed before the retirement must not move the cursor \
         afterwards: the shard is reported as a frozen RETIRED snapshot and \
         retention may already have purged those records"
    );

    let status = autumn_harvest::audit_export::export_status(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("status")
        .expect("row");
    assert_eq!(status.delivery_state, "RETIRED");
    assert_eq!(
        status.consecutive_failures, 0,
        "nor may it write failure or backoff state onto a retired row"
    );
}

// The other half of the epoch bump. A retirement may commit between
// `ensure_cursor_row` and the claim's locked read. It must stop the scanner
// taking a NEW claim, not merely invalidate the old one. Retention may purge
// the shard's records the moment it is retired.
#[tokio::test]
async fn a_retired_cursor_cannot_be_claimed() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor");

    // Claimable while live.
    let claim = claim_shard(
        &mut conn,
        0,
        100,
        std::time::Duration::from_secs(60),
        jiff::Timestamp::now(),
    )
    .await
    .expect("claim")
    .expect("a live cursor is claimable");
    apply_outcome(
        &mut conn,
        0,
        claim.claim_epoch,
        &ExportOutcome::Advance {
            through_seq: 3,
            status: 200,
        },
        jiff::Timestamp::now(),
    )
    .await
    .expect("ack");

    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");
    insert_audit_rows(&mut conn, 2).await;

    // Two new records exist and the lease is clear, so only the retired check
    // stands between the scanner and another delivery.
    let claim = claim_shard(
        &mut conn,
        0,
        100,
        std::time::Duration::from_secs(60),
        jiff::Timestamp::now(),
    )
    .await
    .expect("claim query succeeds");
    assert!(
        claim.is_none(),
        "a retired cursor must not be claimable: delivering after retirement \
         moves a row reported as a frozen RETIRED snapshot, for records \
         retention is already free to purge"
    );

    // And nothing was stamped by the refused claim.
    let unsequenced: i64 = harvest_audit_log::table
        .filter(harvest_audit_log::export_seq.is_null())
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(unsequenced, 2, "a refused claim must assign no sequences");
}

// The sibling invariant has its guard in
// `autumn_harvest::timeout::tests::audit_export_runs_before_the_first_fallible_resident`.
// A resident of `enforce_timeouts_once` that fails on every tick must not stop
// audit export. An export failure must not stop timeout enforcement.
//
// It is a source-order assertion there, not a DB test here, because the
// scenario cannot be seeded. `harvest_task_queue.workflow_exec_id` is a
// foreign key, so the schema rejects a task naming a nonexistent execution.
// An unregistered payload codec decodes to the `undecodable_marker` instead of
// erroring (issue #608). No supported insert produces a
// deterministically-failing resident.

// ── Redrive edge cases ──────────────────────────────────────────────────────

#[tokio::test]
async fn redrive_before_an_instant_predating_every_record_re_exports_everything() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");

    // An operator who lost their whole SIEM over-rewinds deliberately.
    let outcome = rewind_cursor(
        &mut conn,
        0,
        RewindRequest::Before(jiff::Timestamp::now() - autumn_harvest::time::days(365)),
        jiff::Timestamp::now(),
    )
    .await
    .expect("rewind");
    assert_eq!(outcome, RewindOutcome::Rewound { from: 3, to: 0 });

    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("re-export");
    uninstall();
    assert_eq!(sink.captured().pop().expect("batch").seqs, vec![1, 2, 3]);
}

#[tokio::test]
async fn redrive_before_a_future_instant_is_refused_rather_than_skipping_records() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    uninstall();

    let outcome = rewind_cursor(
        &mut conn,
        0,
        RewindRequest::Before(jiff::Timestamp::now() + autumn_harvest::time::days(1)),
        jiff::Timestamp::now(),
    )
    .await
    .expect("rewind");
    assert_eq!(
        outcome,
        RewindOutcome::NoOp {
            cursor: 3,
            requested: 3
        },
        "no sequenced record at or after a future instant means there is \
         nothing to re-export from there; the cursor must stay put rather \
         than move in either direction"
    );
    assert_eq!(cursor_acked(&mut conn, 0).await, 3);
}

// ── The exported counter tracks acknowledgements, not attempts ──────────────

#[tokio::test]
async fn the_exported_counter_is_not_bumped_when_delivery_fails() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(500)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 4).await;

    let metrics = RecordingMetrics::default();
    fire_due_audit_exports(&mut conn, &None, &[], &metrics)
        .await
        .expect("tick");
    uninstall();

    assert!(
        metrics.exported.lock().expect("exported").is_empty(),
        "harvest.audit.exported counts acknowledged records, so a failed \
         delivery must not increment it -- otherwise it is an attempt rate \
         wearing a delivery rate's name"
    );
    assert!(
        !metrics.lag.lock().expect("lag").is_empty(),
        "the lag gauge must still be emitted on a tick that delivered nothing"
    );
    assert_eq!(
        *metrics.observed.lock().expect("observed"),
        vec![(0_u16, true)],
        "a sink rejecting the batch is not the same as the exporter being \
         unable to observe the shard: the cursor and lag were read fine"
    );
}

#[tokio::test]
async fn an_idle_tick_never_calls_the_sink_but_still_emits_lag() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    // A sink is configured and there is nothing at all to export.
    let metrics = RecordingMetrics::default();
    let processed = fire_due_audit_exports(&mut conn, &None, &[], &metrics)
        .await
        .expect("idle tick");
    uninstall();

    assert_eq!(processed, 0);
    assert!(
        sink.captured().is_empty(),
        "an empty batch must never be POSTed; a signed empty body on every \
         scanner tick is pure noise at the receiver"
    );
    assert_eq!(
        *metrics.lag.lock().expect("lag"),
        vec![(0_u16, 0.0)],
        "the gauge is emitted with 0 rather than going stale"
    );
    assert_eq!(
        *metrics.observed.lock().expect("observed"),
        vec![(0_u16, true)],
        "an idle tick still observed the shard fine, so the availability \
         gauge reports true alongside the lag gauge"
    );
}

// Issue #1268: a shard the scanner cannot acquire a connection for must not
// leave `harvest.audit.export_lag` as the only signal. Before this fix, the
// sharded loop `continue`d past an unreachable shard without touching either
// gauge. The lag gauge then kept serving a stale, commonly caught-up value
// forever, and no alert could tell "healthy" apart from "unobservable".
#[tokio::test]
async fn a_shard_the_scanner_cannot_acquire_a_connection_for_is_marked_unobserved() {
    let _guard = TEST_SERIAL.lock().await;
    let _installed = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, container) = make_conn().await;

    // The sharded pool only maps shard 0; shard 7 is assigned but has no
    // pool, the shape `sp.exact_pool_for` reports for an unreachable shard.
    let pool = single_connection_pool(&container).await;
    let sharded = autumn_harvest::shard::ShardedDbPool::single(pool);

    let metrics = RecordingMetrics::default();
    let _ = fire_due_audit_exports(
        &mut conn,
        &Some(sharded),
        &[autumn_harvest::types::ShardId::new(7)],
        &metrics,
    )
    .await;
    uninstall();

    assert_eq!(
        *metrics.observed.lock().expect("observed"),
        vec![(7_u16, false)],
        "an unreachable shard must be reported unobserved, loudly, rather \
         than silently skipped"
    );
    assert!(
        metrics.lag.lock().expect("lag").is_empty(),
        "the lag gauge must not be given a fabricated reading for a shard \
         that was never actually queried"
    );
}

// The sibling of the test above. That one covers a shard with no pool at
// all. This one covers a shard that IS mapped to a pool, but whose database
// has gone away. Both must be marked unobserved, through the two different
// arms of the connection-acquire match. Stopping the container gives an
// immediate connection refusal, so this exercises the `Ok(Err(e))` arm
// without waiting out `SHARD_ACQUIRE_BOUND`'s five-second timeout.
#[tokio::test]
async fn a_shard_whose_database_is_unreachable_is_marked_unobserved() {
    let _guard = TEST_SERIAL.lock().await;
    let _installed = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, container) = make_conn().await;

    let pool = single_connection_pool(&container).await;
    container
        .stop_with_timeout(Some(0))
        .await
        .expect("stop container");

    let sharded = autumn_harvest::shard::ShardedDbPool::single(pool);
    let metrics = RecordingMetrics::default();
    let _ = fire_due_audit_exports(
        &mut conn,
        &Some(sharded),
        &[autumn_harvest::types::ShardId::new(0)],
        &metrics,
    )
    .await;
    uninstall();

    assert_eq!(
        *metrics.observed.lock().expect("observed"),
        vec![(0_u16, false)],
        "a connection error acquiring a mapped shard's pool must be \
         reported unobserved, exactly like a shard with no pool at all"
    );
    assert!(
        metrics.lag.lock().expect("lag").is_empty(),
        "the lag gauge must not be given a fabricated reading for a shard \
         the exporter could never connect to"
    );
}

// Issue #1269: audit export moved off the timeout checker's shared loop onto
// its own dedicated task. `spawn_audit_export_checker_for_shard` must mark
// ITS OWN shard unobserved when it cannot acquire a connection -- the
// timeout checker's connection health is no longer coupled to export's.
#[tokio::test]
async fn a_dedicated_export_tasks_own_connection_failure_marks_its_shard_unobserved() {
    let _guard = TEST_SERIAL.lock().await;
    let _installed = install(Arc::new(RecordingSink::new(200)), 100);

    let (_conn, container) = make_conn().await;
    let pool = single_connection_pool(&container).await;
    container
        .stop_with_timeout(Some(0))
        .await
        .expect("stop container");

    let metrics = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(autumn_harvest::telemetry::TelemetryConfig {
        metrics: metrics.clone(),
        ..Default::default()
    });
    let cancel = tokio_util::sync::CancellationToken::new();

    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(50),
        telemetry,
        Some(autumn_harvest::types::ShardId::new(7)),
        None,
        None,
    );

    // Poll (bounded) rather than sleeping a fixed span: fast when the fix
    // works, a clear timeout rather than a flake when it does not.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if metrics
            .observed
            .lock()
            .expect("observed")
            .contains(&(7_u16, false))
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the export task must mark its own shard unobserved when it \
             cannot even acquire its own connection; got {:?}",
            metrics.observed.lock().expect("observed")
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(
        metrics.lag.lock().expect("lag").is_empty(),
        "the lag gauge must not be given a fabricated reading for a shard \
         whose export task could never acquire a connection"
    );

    cancel.cancel();
    let _ = handle.await;
    uninstall();
}

// The unsharded-fallback sibling: `shard: None` must resolve the reported
// shard from `sharded_pool`'s own default, never a hardcoded label, mirroring
// `fire_due_audit_exports`'s unsharded arm.
#[tokio::test]
async fn a_dedicated_export_tasks_unsharded_fallback_labels_the_pools_default_shard() {
    let _guard = TEST_SERIAL.lock().await;
    let _installed = install(Arc::new(RecordingSink::new(200)), 100);

    let (_conn, container) = make_conn().await;
    let pool = single_connection_pool(&container).await;
    // `ShardedDbPool::single` always defaults to shard 0. Built before the
    // container stops: `get_host_port_ipv4` needs the live mapping.
    let sharded =
        autumn_harvest::shard::ShardedDbPool::single(single_connection_pool(&container).await);
    container
        .stop_with_timeout(Some(0))
        .await
        .expect("stop container");

    let metrics = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(autumn_harvest::telemetry::TelemetryConfig {
        metrics: metrics.clone(),
        ..Default::default()
    });
    let cancel = tokio_util::sync::CancellationToken::new();

    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(50),
        telemetry,
        None,
        Some(&sharded),
        None,
    );

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if metrics
            .observed
            .lock()
            .expect("observed")
            .contains(&(0_u16, false))
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the unsharded fallback must label the pool's own default shard \
             (0); got {:?}",
            metrics.observed.lock().expect("observed")
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }

    cancel.cancel();
    let _ = handle.await;
    uninstall();
}

// A mismatched (conn, shard_assignments) pair must never stamp rows in the
// connection's own database under the assigned shard's key.
//
// `enforce_timeouts_once` is a `pub` primitive an embedder may drive by hand,
// and nothing inside it can verify which database `conn` points at. An earlier
// revision inferred from `shard_assignments.len() == 1` that `conn` belonged
// to that shard and exported through it directly. This pins the reason that
// inference is gone. A wrong guess silently corrupts, across shards, the
// `(shard, seq)` identity the whole feature rests on. Acquiring the exact pool
// can at worst skip a shard, loudly.
#[tokio::test]
async fn a_mismatched_connection_never_stamps_another_shards_rows() {
    let _guard = TEST_SERIAL.lock().await;
    let _installed = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, container) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;

    // The sharded pool maps shard 0 to this same database. The test passes an
    // assignment of shard 7, a shape a hand-driving embedder can produce.
    let pool = single_connection_pool(&container).await;
    let sharded = autumn_harvest::shard::ShardedDbPool::single(pool);

    let _ = fire_due_audit_exports(
        &mut conn,
        &Some(sharded),
        &[autumn_harvest::types::ShardId::new(7)],
        &NoOpMetrics,
    )
    .await;
    uninstall();

    // Whatever happened, nothing in THIS database may carry shard 7's key.
    let stamped: i64 = harvest_audit_log::table
        .filter(harvest_audit_log::export_seq.is_not_null())
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(
        stamped, 0,
        "rows in this database must not be sequenced on behalf of shard 7: \
         the exporter cannot know that `conn` points here, so it must acquire \
         shard 7's own pool rather than assume"
    );

    use autumn_harvest::schema::harvest_audit_export_cursor::dsl as cur;
    let cursors: i64 = cur::harvest_audit_export_cursor
        .filter(cur::shard_id.eq(7))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(
        cursors, 0,
        "nor may a cursor for shard 7 be provisioned in this database"
    );
}

// ── Retention must not depend on the local process's sink registration ─────
//
// Split web/worker deployment: only the worker configures the sink, and the
// web app runs the retention sweep. The sweeping process therefore answers
// "is export configured?" with `false`. So the guard comes from durable,
// shared state: the exporter's heartbeat on the cursor row.
#[tokio::test]
async fn retention_respects_a_live_exporter_heartbeat_from_another_process() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 2);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;

    // The "worker process" exports two records and heartbeats the cursor.
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 2);
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    // Now the "retention process": no sink registered here at all.
    uninstall();
    assert!(
        !autumn_harvest::audit_export::is_configured(),
        "this stands in for the process that runs retention"
    );

    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 2,
        "the live heartbeat must protect the three unexported records even \
         though THIS process has no sink configured; only the acknowledged \
         two may be purged"
    );
}

// The other half of the same knob. Retiring export is an EXPLICIT operator
// action, never an inferred one. An earlier revision expired the guard 24h
// after the last heartbeat. A worker outage longer than a day then deleted
// the very records the outage had stranded.
#[tokio::test]
async fn retention_resumes_only_after_the_cursor_is_decommissioned() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 2);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    uninstall();

    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    // A very old heartbeat is NOT consent to delete: the exporter may simply
    // have been down. The three unexported records must survive.
    {
        use autumn_harvest::schema::harvest_audit_export_cursor::dsl as cur;
        diesel::update(cur::harvest_audit_export_cursor.find(0))
            .set(
                cur::updated_at
                    .eq((jiff::Timestamp::now() - autumn_harvest::time::days(400)).to_diesel()),
            )
            .execute(&mut conn)
            .await
            .expect("age heartbeat");
    }
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 2,
        "a long exporter outage must never license deleting the records it \
         stranded; only the two acknowledged rows may go"
    );

    // Only an explicit decommission lifts the guard.
    assert_eq!(
        autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("decommission"),
        autumn_harvest::audit_export::DecommissionOutcome::Retired,
        "the cursor row existed, so it must report as retired"
    );
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 3,
        "once an operator retires the cursor, retention resumes over the \
         remaining aged rows"
    );
}

// The bootstrap-window gap (issue #1266). In a split web/worker deployment,
// the web process runs retention and never configures a sink. So it can
// never see signal 2 locally. Signal 1 needs a live cursor row. That row
// does not exist until the worker's first successful tick. A newly added
// shard the worker cannot reach may never get one. Neither signal fires
// then. An operator must be able to say "protect audit rows here" without
// relying on either signal.
#[tokio::test]
async fn retention_protects_unexported_audit_when_configured_with_no_cursor_and_no_local_sink() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    // No sink in this process, no cursor row anywhere -- exactly the window
    // between enabling export and the worker's first successful tick.
    assert!(!autumn_harvest::audit_export::is_configured());

    let deleted = purge_old_audit_records(&mut conn, 90, true, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 0,
        "an operator who declares protect_unexported_audit must not lose \
         records to a sweep that starts before the worker's first tick"
    );

    let remaining: i64 = harvest_audit_log::table
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(remaining, 5);
}

// The flag shares `is_configured`'s exact "both steps required" trade
// (issue #1266). An earlier draft let a retired
// cursor override the flag, so decommissioning alone always resumed
// purging. That reopened the re-enablement window below. A shard coming
// back from decommission has a retired cursor until the worker's first new
// tick. That state is indistinguishable from one meant to stay
// decommissioned. The flag must protect through that window, so
// decommissioning alone cannot be enough while the flag stays `true`.
#[tokio::test]
async fn retention_decommission_alone_does_not_resume_purging_while_the_flag_is_true() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 2);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 2);
    uninstall();

    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    // The flag is still `true`, so the three unacknowledged rows stay
    // protected even though the cursor is retired.
    let deleted = purge_old_audit_records(&mut conn, 90, true, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 2,
        "decommissioning is not enough on its own; only unsetting the flag \
         too resumes purging, exactly like stopping the sink for \
         is_configured"
    );

    // Unsetting the flag (as an operator must, per docs/audit-export.md) is
    // what finally resumes purging on this decommissioned shard.
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 3,
        "with the flag also unset, retention resumes over the remaining \
         aged rows"
    );
}

// A decommissioned shard's own `retired_at` must be authoritative over the
// process-wide `is_configured()` signal (issue #1273). The test above always
// ran with the sink uninstalled, so it could not catch a guard that OR'd the
// two signals together. A process commonly runs many shards' pools, so
// export can stay configured there even after one shard retires. An OR'd
// guard would keep protecting that shard's own unexported backlog forever.
// That contradicts `decommission_cursor_locked`'s own documented promise
// that retiring "is what lets retention purge them".
#[tokio::test]
async fn decommission_releases_its_shards_backlog_even_while_export_stays_configured_elsewhere() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 2);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 2);

    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");

    // Unlike `retention_resumes_only_after_the_cursor_is_decommissioned`, the
    // sink stays installed: `is_configured()` reads `true` at purge time,
    // standing in for a process still exporting other shards in the fleet.
    assert!(
        autumn_harvest::audit_export::is_configured(),
        "this stands in for the rest of the fleet still exporting"
    );

    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    uninstall();
    assert_eq!(
        deleted, 5,
        "the shard's own retirement must release its backlog regardless of \
         whether a sink is configured for the rest of the fleet -- an \
         operator who retired this shard is owed that purge"
    );
}

// The re-enablement window a PR review's finding protects (issue #1266).
// A shard coming back from decommission has a retired cursor until
// the worker's first new tick. Before that tick, is_configured() may be
// false in the sweeping process too. That is exactly the original
// bootstrap window. It is just triggered by re-enabling rather than first
// enabling.
#[tokio::test]
async fn retention_protects_a_shard_being_re_enabled_after_decommission() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 2);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 2).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");
    uninstall();

    // The operator re-enables export, but the worker has not ticked this
    // shard since: the cursor is still retired. New audit activity keeps
    // happening regardless.
    insert_audit_rows(&mut conn, 3).await;
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    let deleted = purge_old_audit_records(&mut conn, 90, true, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 2,
        "the two rows the exporter already acknowledged before \
         decommission may still go; only the three new, unclaimed rows \
         are protect_unexported_audit's concern here"
    );

    let remaining: i64 = harvest_audit_log::table
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(
        remaining, 3,
        "the three rows written during re-enablement must survive: \
         protect_unexported_audit must protect them even while the \
         shard's cursor is still retired from before, or re-enabling \
         export would silently reopen the bootstrap window"
    );
}

// `is_configured()` alone, with no explicit `protect_unexported_audit`, is
// NOT enough to protect a re-enabling shard's own rows while its cursor
// stays retired (issue #1273). An earlier fix had the per-row pending
// check's retired-cursor override trust `is_configured()` the same way it
// trusts the explicit flag. Issue #1273's authoritative-cursor rule reverts
// that. `is_configured()` is process-wide. It cannot tell two cases
// apart. One case: this shard's export was just re-enabled. The other
// case: some other colocated shard's sink happens to be configured while
// this one stays retired for good. So it must not override retirement
// outside the zero-cursor bootstrap case. An operator re-enabling a
// specific shard sets `protect_unexported_audit` (see
// `retention_protects_a_shard_being_re_enabled_after_decommission` above)
// or calls `reactivate_cursor`, rather than relying on this signal.
#[tokio::test]
async fn is_configured_alone_does_not_protect_a_re_enabling_shards_retired_cursor() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 2);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 2).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");

    // The operator reinstalls a sink in THIS process, but never calls
    // `reactivate_cursor` and never sets `protect_unexported_audit`: the
    // cursor stays retired. New audit activity keeps happening regardless.
    insert_audit_rows(&mut conn, 3).await;
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    assert!(autumn_harvest::audit_export::is_configured());
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    uninstall();
    assert_eq!(
        deleted, 5,
        "a retired cursor releases its backlog regardless of \
         is_configured(): the shard was never told to protect through this \
         transition, only that a sink exists somewhere in this process"
    );
}

// PR #1504. The outer "export may be live" gate's
// zero-cursor arm checked whether the whole `harvest_audit_export_cursor`
// table was empty, not whether an *expected* shard lacked a row. A
// retired shard's own leftover cursor row made that check false for
// every other colocated shard sharing the physical database. This held
// even for one that has never ticked. `is_configured()` could then
// never stand in for that shard's missing cursor. Its rows lost
// protection during exactly the bootstrap window this whole function
// exists to close.
#[tokio::test]
async fn retention_protects_a_bootstrapping_colocated_shard_despite_another_shards_retired_cursor()
{
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 2);
    let (mut conn, _c) = make_conn().await;

    // Shard 0 has already ticked, acknowledged its rows, and been
    // decommissioned: its cursor row exists and is retired.
    insert_audit_rows(&mut conn, 2).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");

    // Shard 1 is newly enabled and colocated in this same physical
    // database. Its worker has never reached it, though: no cursor row
    // for it exists at all.
    insert_audit_rows(&mut conn, 3).await;
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    assert!(autumn_harvest::audit_export::is_configured());
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0, 1], &[])
        .await
        .expect("purge runs");
    uninstall();
    assert_eq!(
        deleted, 0,
        "shard 1 is still in its own bootstrap window -- no cursor row of \
         its own exists yet -- regardless of shard 0's unrelated, already-\
         retired cursor sharing this database; the three new rows must \
         stay protected"
    );

    let remaining: i64 = harvest_audit_log::table
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(remaining, 5);
}

// PR #1504. A split deployment has two processes, each
// with its own partial view of which shards share a physical database.
// This call's own `colocated_shard_ids` can therefore omit a shard
// whose cursor genuinely lives in this same database. The pending
// check's acknowledgment disjunct must still see that shard's live
// cursor, not only the shards this call happens to name.
#[tokio::test]
async fn retention_protects_a_row_a_live_unlisted_shards_cursor_has_not_acknowledged() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 5);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 5);
    uninstall();

    // Shard 1 shares this physical database but is unknown to this
    // call: it never appears in `colocated_shard_ids` below. Its
    // cursor is live and has acknowledged nothing.
    ensure_cursor_row(&mut conn, 1).await.expect("cursor row");

    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    // Only shard 0 is named. Shard 1's live cursor is invisible to
    // this call's own colocated/exempted lists.
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 0,
        "shard 1's live cursor has acknowledged nothing, and must block \
         the delete regardless of whether this call's own \
         colocated_shard_ids happens to name it"
    );

    let remaining: i64 = harvest_audit_log::table
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(remaining, 5);
}

// Issue #1266. A stamped row must count as
// pending when its shard has no cursor row at all. This holds even though
// its `export_seq` is already assigned. `ensure_cursor_row` rebuilds a
// missing cursor at `last_acked_seq = 0`. That treats every already-stamped
// row as unacknowledged again. The pending check must agree.
#[tokio::test]
async fn retention_protects_a_stamped_row_when_its_cursor_row_is_gone() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(
        export_seqs(&mut conn).await,
        vec![Some(1), Some(2), Some(3)]
    );
    uninstall();

    // Simulate the cursor row genuinely going missing (a manual DELETE, or
    // a partial restore) while the stamped rows themselves survive.
    diesel::delete(autumn_harvest::schema::harvest_audit_export_cursor::table)
        .execute(&mut conn)
        .await
        .expect("delete cursor");
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    let deleted = purge_old_audit_records(&mut conn, 90, true, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 0,
        "a stamped row with no cursor row to check against must be treated \
         as pending, matching ensure_cursor_row's own last_acked_seq = 0 \
         rebuild"
    );
}

// The flag widens only the "export may be live" signal. It must never touch
// the per-row pending check, or a deployment that sets it permanently would
// stop purging records the exporter already shipped and acknowledged.
#[tokio::test]
async fn retention_still_purges_acknowledged_rows_when_protect_unexported_audit_is_true() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 2);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 2);
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    let deleted = purge_old_audit_records(&mut conn, 90, true, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 2,
        "the flag must not protect rows the exporter already acknowledged, \
         only the three still pending"
    );

    let remaining: i64 = harvest_audit_log::table
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(remaining, 3);
}

// A physical pool can be shared by more than one logical shard (issue
// #1266). Each colocated shard keeps its own cursor row once it ticks.
// `purge_old_audit_records` must know which shard ids to expect a
// cursor row from. A row already acknowledged by the one shard that has
// ticked must still stay pending while another shard sharing the pool
// has not.
#[tokio::test]
async fn retention_protects_rows_until_every_colocated_shard_has_a_cursor() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 2);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 2);
    uninstall();
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    // A second logical shard shares this physical pool but has not
    // ticked yet, so it has no cursor row at all. Told to expect two
    // shards, nothing may be deleted -- not even the two rows shard 0
    // already acknowledged, since shard 1 has acknowledged nothing.
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0, 1], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 0,
        "a colocated shard with no cursor row yet must protect every \
         stamped row, even ones another shard already acknowledged"
    );

    // Told the pool holds only shard 0, the same two rows purge exactly
    // as they would with no colocated shard at all.
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 2,
        "with only one shard expected, the previously-acknowledged rows \
         resume purging"
    );
}

// A decommissioned shard's cursor row is retired, never deleted (issue
// #1266). Its lingering presence must never make an unrelated colocated
// shard's still-missing cursor look covered, just because the row count
// happens to match.
#[tokio::test]
async fn retention_ignores_an_unrelated_shards_lingering_cursor_row() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 2);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 2);
    uninstall();

    // Shard 2 was removed from the fleet entirely. Decommissioning
    // retires its cursor row rather than deleting it.
    ensure_cursor_row(&mut conn, 2).await.expect("cursor row");
    autumn_harvest::audit_export::decommission_cursor(&mut conn, 2, jiff::Timestamp::now())
        .await
        .expect("decommission");

    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    // Two cursor rows exist now (shard 0 and the retired shard 2),
    // matching the size of the colocated set [0, 1] by coincidence. A
    // count-based check would read that as complete. Matching identities
    // still finds shard 1 missing and protects every stamped row.
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0, 1], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 0,
        "an unrelated shard's lingering, retired cursor row must never \
         stand in for the actually colocated shard 1's missing one"
    );
}

// An excluded shard's stale, frozen acknowledgment must not block
// purging rows a still-relevant colocated shard has genuinely
// acknowledged (issue #1266). The acknowledgment check, not only the
// missing-cursor check, must scope to shards that still count.
#[tokio::test]
async fn retention_ignores_an_excluded_shards_stale_acknowledgment() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 5);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 5);
    uninstall();

    // Shard 1 shares this physical pool but was decommissioned early,
    // with a stale cursor that only ever acknowledged the first row.
    ensure_cursor_row(&mut conn, 1).await.expect("cursor row");
    {
        use autumn_harvest::schema::harvest_audit_export_cursor::dsl as cur;
        diesel::update(cur::harvest_audit_export_cursor.find(1))
            .set(cur::last_acked_seq.eq(1))
            .execute(&mut conn)
            .await
            .expect("stamp stale ack");
    }
    autumn_harvest::audit_export::decommission_cursor(&mut conn, 1, jiff::Timestamp::now())
        .await
        .expect("decommission");

    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    // Shard 1 is excluded, so only shard 0 is in the expected-cursor
    // list. Shard 0 has acknowledged all 5 rows; shard 1's stale,
    // decommissioned cursor (stuck at seq 1) must not block the rest.
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 5,
        "shard 1's stale, excluded cursor must not keep protecting rows \
         shard 0 has already fully acknowledged"
    );
}

// An exempted shard's own unacknowledged rows must stay protected while
// its cursor is still live (issue #1266).
// `excluding_shard_from_protect_unexported_audit`'s own doc
// comment says to call it "for a shard being decommissioned", but the
// config change and the `decommission_cursor` call need not land
// atomically. Unlike the test above, this shard's cursor is never
// decommissioned at all: only the exemption fires.
#[tokio::test]
async fn retention_still_protects_an_exempted_shards_own_unacknowledged_rows_before_decommission() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 2);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 2);
    uninstall();

    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    // Shard 0 is exempted from protect_unexported_audit -- an operator
    // preparing to decommission it -- but decommission_cursor has not run
    // yet. Its cursor stays live, not retired, still genuinely mid-export.
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[], &[0])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 2,
        "shard 0's own two acknowledged rows may still go, but its cursor \
         being merely exempted -- not yet decommissioned -- must not also \
         purge the three rows it has not acknowledged"
    );

    let remaining: i64 = harvest_audit_log::table
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(
        remaining, 3,
        "the three unacknowledged rows must survive until \
         decommission_cursor actually retires shard 0's cursor"
    );
}

// A `decommission_cursor` (or `reactivate_cursor`) audit row must never be
// purged, on ANY shard, live or retired (issue #1273). In
// a single-shard deployment the shard an operator decommissions is the only
// shard there is. Its own exporter is exactly what the call just stopped,
// so its audit record can never reach the SIEM. Per the retention fix
// above, nothing else protects it from this same purge sweep. Without this
// exemption, the one record documenting who authorised the retirement would
// itself be silently deleted. That is exactly the compliance gap issue
// #1273 finding 2 exists to close.
#[tokio::test]
async fn a_decommission_audit_record_survives_purge_even_on_its_own_now_retired_shard() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 2).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor");

    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");

    // Stands in for the atomic write the admin route makes in the same
    // transaction as the retirement. It lands on the shard being retired,
    // since that is the only connection available to keep the two atomic.
    let decommission_record = NewAuditRecord {
        actor: "alice",
        operation: autumn_harvest::audit::OP_AUDIT_EXPORT_DECOMMISSION,
        target_type: autumn_harvest::audit::TARGET_AUDIT_EXPORT,
        target_id: Some("shard=0"),
        route_or_command: "POST /admin/audit-export/decommission",
        request_id: None,
        idempotency_key: None,
        status: STATUS_SUCCEEDED,
        error_summary: None,
        shard_id: Some(0),
        source: "api",
    };
    audit::insert_audit(&mut conn, &decommission_record)
        .await
        .expect("audit insert");

    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    // The sink stays configured. This stands in equally for "another
    // shard in the fleet still exports" and for the single-shard case
    // with no other shard at all. The exemption must hold either way.
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge runs");
    uninstall();

    assert_eq!(
        deleted, 2,
        "the two ordinary records must still be purged normally: retiring \
         this shard releases its backlog, exactly as the sibling test above \
         asserts"
    );
    let survivors: i64 = harvest_audit_log::table
        .filter(
            harvest_audit_log::operation.eq(autumn_harvest::audit::OP_AUDIT_EXPORT_DECOMMISSION),
        )
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(
        survivors, 1,
        "the decommission's own audit record must survive the same purge \
         that just freed its shard's ordinary backlog -- it is the one \
         durable proof of who authorised giving up that shard's export window"
    );
}

// A decommissioned colocated shard's retired cursor must not block
// purging forever under the default policy (issue #1266). Unlike the
// test above, shard 1 is never explicitly exempted here. It stays in
// `colocated_shard_ids`, exactly as `group_shards_by_pool` leaves it
// when `protect_unexported_audit` is never configured at all.
// `decommission_cursor`'s own doc comment says retiring a cursor "is
// precisely what lets retention purge" that shard's rows. Without
// this fix, decommissioning would never actually resume purging on
// this physical pool.
#[tokio::test]
async fn retention_resumes_purging_once_a_colocated_shard_is_decommissioned_under_the_default_policy()
 {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 5);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 5);
    uninstall();

    // Shard 1 shares this physical pool but is permanently
    // decommissioned, with a stale cursor frozen at the first row.
    ensure_cursor_row(&mut conn, 1).await.expect("cursor row");
    {
        use autumn_harvest::schema::harvest_audit_export_cursor::dsl as cur;
        diesel::update(cur::harvest_audit_export_cursor.find(1))
            .set(cur::last_acked_seq.eq(1))
            .execute(&mut conn)
            .await
            .expect("stamp stale ack");
    }
    autumn_harvest::audit_export::decommission_cursor(&mut conn, 1, jiff::Timestamp::now())
        .await
        .expect("decommission");

    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    // Shard 1 is still named in colocated_shard_ids; the default
    // policy never excludes it. protect_unexported_audit is false,
    // matching what group_shards_by_pool computes when the flag is
    // never configured for either shard.
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0, 1], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 5,
        "shard 1's retired, stale cursor must not keep protecting rows \
         shard 0 has already fully acknowledged, once decommissioning \
         is the only signal in play"
    );
}

// The fix above must not reopen the re-enablement race issue #1266
// closed earlier. While `protect_unexported_audit` is actively
// protecting this pool group, a decommissioned shard's retired cursor
// must keep blocking, exactly as before. The operator may be keeping
// it protected through a decommission-then-resume transition, and the
// shard has not yet ticked to un-retire it.
#[tokio::test]
async fn retention_still_waits_on_a_decommissioned_shards_ack_while_the_flag_protects_the_group() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 5);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(cursor_acked(&mut conn, 0).await, 5);
    uninstall();

    // Left at its fresh-INSERT default of `last_acked_seq = 0` (never
    // ticked), rather than stamped to some specific stale value. The
    // pending check below compares every colocated cursor's
    // `last_acked_seq` against a row's raw `export_seq`. It is not
    // scoped to the row's own shard. A stamped value sharing a row's
    // exact `export_seq` would let that one row alone slip through, an
    // off-by-one artifact of that comparison. Zero has no such edge:
    // every positive `export_seq` compares strictly greater than it.
    ensure_cursor_row(&mut conn, 1).await.expect("cursor row");
    autumn_harvest::audit_export::decommission_cursor(&mut conn, 1, jiff::Timestamp::now())
        .await
        .expect("decommission");

    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");

    let deleted = purge_old_audit_records(&mut conn, 90, true, &[0, 1], &[])
        .await
        .expect("purge runs");
    assert_eq!(
        deleted, 0,
        "an operator explicitly protecting this pool group must still \
         see shard 1's retired, never-ticked cursor block purging, since \
         shard 1 may be mid-re-enablement and has not yet ticked to \
         un-retire it"
    );
}

#[tokio::test]
async fn every_tick_refreshes_the_exporter_heartbeat() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    // No audit rows at all: an idle tick must still heartbeat, or an idle but
    // perfectly healthy exporter would look dead to the retention sweep.
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("idle tick");

    use autumn_harvest::schema::harvest_audit_export_cursor::dsl as cur;
    let stale = jiff::Timestamp::now() - autumn_harvest::time::days(3);
    diesel::update(cur::harvest_audit_export_cursor.find(0))
        .set(cur::updated_at.eq(stale.to_diesel()))
        .execute(&mut conn)
        .await
        .expect("age heartbeat");

    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("second idle tick");
    uninstall();

    let refreshed = cur::harvest_audit_export_cursor
        .find(0)
        .select(cur::updated_at)
        .first::<SqlTimestamp>(&mut conn)
        .await
        .expect("cursor row")
        .to_jiff();
    assert!(
        refreshed > stale,
        "a tick that claims nothing must still refresh the heartbeat: an idle \
         exporter is alive, and `GET /admin/audit-export` reports this as \
         liveness. Retention no longer reads it -- see \
         `retention_resumes_only_after_the_cursor_is_decommissioned`"
    );
}

// Decommissioning must be reversible without corrupting the sequence. A
// recreated cursor that restarted at 0 would give the next records
// `(shard, seq)` pairs that already name DIFFERENT records. A receiver that
// dedupes on that pair, as this feature instructs, would discard the new ones.
#[tokio::test]
async fn a_recreated_cursor_continues_the_sequence_it_left_off_at() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = Arc::new(RecordingSink::new(200));
    let _installed = install(sink.clone(), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 4).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(sink.all_seqs(), vec![1, 2, 3, 4]);
    uninstall();

    // The operator retires export; the four stamped rows stay in the table.
    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");

    // Later, an operator explicitly reactivates the shard. Issue #1273: this
    // no longer happens as a side effect of the next scanner tick. New
    // audited operations arrive after that.
    autumn_harvest::audit_export::reactivate_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("reactivate");
    let sink2 = Arc::new(RecordingSink::new(200));
    let _reinstalled = install(sink2.clone(), 100);
    insert_audit_rows(&mut conn, 2).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick after re-enable");
    uninstall();

    let seqs = sink2.all_seqs();
    let fresh: Vec<i64> = seqs.iter().copied().filter(|s| *s > 4).collect();
    assert_eq!(
        fresh,
        vec![5, 6],
        "the two new records must continue from 5, not restart at 1 and \
         collide with the sequences already assigned to different records; \
         got {seqs:?}"
    );

    // Every stamped row still has a distinct sequence -- the invariant a
    // restarted counter would break.
    let stamped: Vec<Option<i64>> = harvest_audit_log::table
        .filter(harvest_audit_log::export_seq.is_not_null())
        .select(harvest_audit_log::export_seq)
        .order(harvest_audit_log::export_seq.asc())
        .load(&mut conn)
        .await
        .expect("load sequences");
    let stamped: Vec<i64> = stamped.into_iter().flatten().collect();
    assert_eq!(stamped, vec![1, 2, 3, 4, 5, 6]);
}

// The high-water mark must survive retention deleting every stamped row.
// Decommissioning is what PERMITS that purge, so a counter derived from the
// surviving rows is a counter that decommissioning can destroy.
#[tokio::test]
async fn the_sequence_survives_a_decommission_that_purges_every_stamped_row() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = Arc::new(RecordingSink::new(200));
    let _installed = install(sink.clone(), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(sink.all_seqs(), vec![1, 2, 3]);
    uninstall();

    // Operator retires export to relieve disk pressure, exactly as the runbook
    // describes, and retention then purges the whole aged window.
    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");
    diesel::update(harvest_audit_log::table)
        .set(
            harvest_audit_log::occurred_at
                .eq((jiff::Timestamp::now() - autumn_harvest::time::days(365)).to_diesel()),
        )
        .execute(&mut conn)
        .await
        .expect("age rows");
    let deleted = purge_old_audit_records(&mut conn, 90, false, &[0], &[])
        .await
        .expect("purge");
    assert_eq!(deleted, 3, "retiring the cursor must permit the purge");

    let remaining: i64 = harvest_audit_log::table
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(
        remaining, 0,
        "no stamped row survives to derive a counter from"
    );

    // Export is re-enabled later, by an explicit operator reactivation
    // (issue #1273). The SIEM still holds records at seq 1-3.
    autumn_harvest::audit_export::reactivate_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("reactivate");
    let sink2 = Arc::new(RecordingSink::new(200));
    let _reinstalled = install(sink2.clone(), 100);
    insert_audit_rows(&mut conn, 2).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick after re-enable");
    uninstall();

    assert_eq!(
        sink2.all_seqs(),
        vec![4, 5],
        "the new records must continue from 4. Restarting at 1 would re-issue \
         sequences the SIEM already holds against different records, and a \
         receiver deduping on (shard, seq) -- as this feature instructs -- \
         would silently discard these genuine new audit events"
    );
}

// Retiring the cursor keeps the row (for its sequence high-water mark), so the
// redrive must check `retired_at` explicitly. Otherwise it answers 200
// "rewound" for a shard that retention may purge and no exporter serves. The
// system cannot keep that promise.
#[tokio::test]
async fn a_retired_shard_cannot_be_redriven() {
    let _guard = TEST_SERIAL.lock().await;
    let _installed = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    uninstall();

    // While live, a rewind is honoured.
    assert_eq!(
        autumn_harvest::audit_export::rewind_cursor_locked(
            &mut conn,
            0,
            RewindRequest::Seq(1),
            jiff::Timestamp::now(),
        )
        .await
        .expect("rewind"),
        RewindOutcome::Rewound { from: 3, to: 1 },
    );

    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");

    // Retired: refused, exactly as an unconfigured shard was before the row
    // began to outlive a decommission.
    assert_eq!(
        autumn_harvest::audit_export::rewind_cursor_locked(
            &mut conn,
            0,
            RewindRequest::Seq(0),
            jiff::Timestamp::now(),
        )
        .await
        .expect("rewind"),
        RewindOutcome::NotConfigured,
        "a retired shard must not report a successful rewind: retention may \
         purge the records it names and no exporter will ship them"
    );

    // And the refusal did not move the cursor.
    assert_eq!(cursor_acked(&mut conn, 0).await, 1);
}

// ── The redrive's audit row commits with the rewind, on one connection ─────

#[tokio::test]
async fn a_redrive_and_its_audit_record_land_together_on_the_target_shard() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 4).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    uninstall();

    // The management handler runs the rewind and the audit insert in ONE
    // transaction on the target shard's connection. Reproduce that shape here
    // (the handler itself is exercised by the auth-boundary and contract
    // suites) and assert the pairing.
    use diesel_async::AsyncConnection as _;
    let outcome = Box::pin(
        conn.transaction::<RewindOutcome, autumn_harvest::error::HarvestError, _>(async |conn| {
            let outcome = autumn_harvest::audit_export::rewind_cursor_locked(
                conn,
                0,
                RewindRequest::Seq(1),
                jiff::Timestamp::now(),
            )
            .await?;
            let record = NewAuditRecord {
                actor: "alice",
                operation: autumn_harvest::audit::OP_AUDIT_EXPORT_REDRIVE,
                target_type: autumn_harvest::audit::TARGET_AUDIT_EXPORT,
                target_id: Some("shard=0;to_seq=1"),
                route_or_command: "POST /admin/audit-export/redrive",
                request_id: None,
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: Some("cursor rewound from 4 to 1"),
                shard_id: Some(0),
                source: "api",
            };
            audit::insert_audit(conn, &record).await?;
            Ok(outcome)
        }),
    )
    .await
    .expect("transaction commits");

    assert_eq!(outcome, RewindOutcome::Rewound { from: 4, to: 1 });
    assert_eq!(cursor_acked(&mut conn, 0).await, 1);

    // The audit row landed on the SAME shard as the cursor it describes. So
    // that shard's own exporter picks it up like any other audit record.
    let redrive_rows: i64 = harvest_audit_log::table
        .filter(harvest_audit_log::operation.eq(autumn_harvest::audit::OP_AUDIT_EXPORT_REDRIVE))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(redrive_rows, 1);
}

// A rewind whose audit insert fails must leave the cursor untouched: an
// applied-but-unaudited privileged mutation is the thing the single
// transaction exists to make unrepresentable.
#[tokio::test]
async fn a_failed_audit_write_rolls_the_rewind_back() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor");
    let claim = claim_shard(
        &mut conn,
        0,
        100,
        std::time::Duration::from_secs(60),
        jiff::Timestamp::now(),
    )
    .await
    .expect("claim")
    .expect("claimable");
    apply_outcome(
        &mut conn,
        0,
        claim.claim_epoch,
        &ExportOutcome::Advance {
            through_seq: 3,
            status: 200,
        },
        jiff::Timestamp::now(),
    )
    .await
    .expect("ack");
    assert_eq!(cursor_acked(&mut conn, 0).await, 3);

    // Rewind, then fail the audit insert inside the same transaction. A NULL
    // `operation` violates the table's NOT NULL, standing in for any reason
    // the audit write could fail.
    use diesel_async::AsyncConnection as _;
    let result = Box::pin(
        conn.transaction::<(), autumn_harvest::error::HarvestError, _>(async |conn| {
            autumn_harvest::audit_export::rewind_cursor_locked(
                conn,
                0,
                RewindRequest::Seq(0),
                jiff::Timestamp::now(),
            )
            .await?;
            diesel::sql_query(
                "INSERT INTO harvest_audit_log (actor, operation, target_type, \
                 route_or_command, status, source) \
                 VALUES ('alice', NULL, 'audit_export', 'POST /x', 'succeeded', 'api')",
            )
            .execute(conn)
            .await
            .map_err(autumn_harvest::error::database_error)?;
            Ok(())
        }),
    )
    .await;

    assert!(
        result.is_err(),
        "the audit insert must fail this transaction"
    );
    assert_eq!(
        cursor_acked(&mut conn, 0).await,
        3,
        "the rewind must roll back with its audit write: a cursor moved with \
         no trail is exactly what the single transaction prevents"
    );
}

// ── Issue #1273, finding 1: a racing scanner pass must not revive a retired
//    cursor ───────────────────────────────────────────────────────────────
//
// `ensure_cursor_row`'s ON CONFLICT arm used to clear `retired_at`
// unconditionally, so any scanner tick reaching it after a decommission
// silently undid the decommission. The two tests below pin the fix at both
// the unit level (a bare `ensure_cursor_row` call) and the integration
// level (a full scanner tick). That way, a regression in only one of the
// two call shapes is still caught.

#[tokio::test]
async fn ensure_cursor_row_never_revives_a_retired_cursor() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 2).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor");

    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");

    // A scanner tick reaches `ensure_cursor_row` on every shard on every
    // tick, whether or not that shard was just retired. It must be a no-op
    // here, not a revival.
    ensure_cursor_row(&mut conn, 0)
        .await
        .expect("ensure_cursor_row on a retired shard must not error");

    let status = export_status(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("status")
        .expect("row");
    assert_eq!(
        status.delivery_state, "RETIRED",
        "ensure_cursor_row must never un-retire a cursor; reactivation is an \
         explicit operator action (reactivate_cursor), not a side effect of \
         the exporter noticing new work"
    );
}

#[tokio::test]
async fn a_scanner_tick_after_decommission_does_not_revive_the_cursor() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = Arc::new(RecordingSink::new(200));
    let _installed = install(sink.clone(), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 2).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    assert_eq!(sink.all_seqs(), vec![1, 2]);

    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");

    // Reproduces the race named in issue #1273: a scanner tick that runs
    // AFTER the decommission commits. This is exactly like a tick already
    // in flight when the operator retired the shard. It must not export
    // anything and must not un-retire the row.
    insert_audit_rows(&mut conn, 3).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick after decommission");
    uninstall();

    assert_eq!(
        sink.all_seqs(),
        vec![1, 2],
        "a tick after decommission must not deliver the new records: the \
         shard is retired and no exporter owes it anything"
    );
    let status = export_status(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("status")
        .expect("row");
    assert_eq!(status.delivery_state, "RETIRED");
}

// ── Issue #1273, finding 2: decommission and reactivate are audited ────────
//
// Mirrors `a_redrive_and_its_audit_record_land_together_on_the_target_shard`:
// the handler runs the mutation and the audit insert in ONE transaction on
// the target shard's connection. The auth-boundary and contract suites
// exercise that end to end; these tests reproduce the shape and assert the
// pairing for the two new operations.

#[tokio::test]
async fn a_decommission_and_its_audit_record_land_together_on_the_target_shard() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 2).await;
    fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
        .await
        .expect("tick");
    uninstall();

    use diesel_async::AsyncConnection as _;
    let outcome = Box::pin(
        conn.transaction::<DecommissionOutcome, autumn_harvest::error::HarvestError, _>(
            async |conn| {
                let outcome = autumn_harvest::audit_export::decommission_cursor_locked(
                    conn,
                    0,
                    jiff::Timestamp::now(),
                )
                .await?;
                let record = NewAuditRecord {
                    actor: "alice",
                    operation: autumn_harvest::audit::OP_AUDIT_EXPORT_DECOMMISSION,
                    target_type: autumn_harvest::audit::TARGET_AUDIT_EXPORT,
                    target_id: Some("shard=0"),
                    route_or_command: "POST /admin/audit-export/decommission",
                    request_id: None,
                    idempotency_key: None,
                    status: STATUS_SUCCEEDED,
                    error_summary: None,
                    shard_id: Some(0),
                    source: "api",
                };
                audit::insert_audit(conn, &record).await?;
                Ok(outcome)
            },
        ),
    )
    .await
    .expect("transaction commits");

    assert_eq!(outcome, DecommissionOutcome::Retired);

    let rows: i64 = harvest_audit_log::table
        .filter(
            harvest_audit_log::operation.eq(autumn_harvest::audit::OP_AUDIT_EXPORT_DECOMMISSION),
        )
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(
        rows, 1,
        "a decommission must leave exactly one audit_export.decommission row: \
         issue #1273 finding 2 is that this operation had no trail at all"
    );
}

#[tokio::test]
async fn a_reactivate_and_its_audit_record_land_together_on_the_target_shard() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 2).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor");
    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");

    use diesel_async::AsyncConnection as _;
    let outcome = Box::pin(
        conn.transaction::<ReactivateOutcome, autumn_harvest::error::HarvestError, _>(
            async |conn| {
                let outcome = autumn_harvest::audit_export::reactivate_cursor_locked(
                    conn,
                    0,
                    jiff::Timestamp::now(),
                )
                .await?;
                let record = NewAuditRecord {
                    actor: "alice",
                    operation: autumn_harvest::audit::OP_AUDIT_EXPORT_REACTIVATE,
                    target_type: autumn_harvest::audit::TARGET_AUDIT_EXPORT,
                    target_id: Some("shard=0"),
                    route_or_command: "POST /admin/audit-export/reactivate",
                    request_id: None,
                    idempotency_key: None,
                    status: STATUS_SUCCEEDED,
                    error_summary: None,
                    shard_id: Some(0),
                    source: "api",
                };
                audit::insert_audit(conn, &record).await?;
                Ok(outcome)
            },
        ),
    )
    .await
    .expect("transaction commits");

    assert_eq!(outcome, ReactivateOutcome::Reactivated);

    let status = export_status(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("status")
        .expect("row");
    assert_ne!(
        status.delivery_state, "RETIRED",
        "reactivate must clear retired_at"
    );

    let rows: i64 = harvest_audit_log::table
        .filter(harvest_audit_log::operation.eq(autumn_harvest::audit::OP_AUDIT_EXPORT_REACTIVATE))
        .count()
        .get_result(&mut conn)
        .await
        .expect("count");
    assert_eq!(rows, 1, "a reactivate must leave exactly one audit row");
}

// A decommission (or reactivate) whose audit insert fails must leave the
// cursor untouched. This mirrors `a_failed_audit_write_rolls_the_rewind_back`:
// an applied-but-unaudited privileged mutation is exactly what the single
// transaction exists to make unrepresentable.

#[tokio::test]
async fn a_failed_audit_write_rolls_the_decommission_back() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 1).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor");

    use diesel_async::AsyncConnection as _;
    let result = Box::pin(
        conn.transaction::<(), autumn_harvest::error::HarvestError, _>(async |conn| {
            autumn_harvest::audit_export::decommission_cursor_locked(
                conn,
                0,
                jiff::Timestamp::now(),
            )
            .await?;
            // A NULL `operation` violates the table's NOT NULL, standing in
            // for any reason the audit write could fail.
            diesel::sql_query(
                "INSERT INTO harvest_audit_log (actor, operation, target_type, \
                 route_or_command, status, source) \
                 VALUES ('alice', NULL, 'audit_export', 'POST /x', 'succeeded', 'api')",
            )
            .execute(conn)
            .await
            .map_err(autumn_harvest::error::database_error)?;
            Ok(())
        }),
    )
    .await;

    assert!(
        result.is_err(),
        "the audit insert must fail this transaction"
    );
    let status = export_status(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("status")
        .expect("row");
    assert_ne!(
        status.delivery_state, "RETIRED",
        "the decommission must roll back with its audit write: a cursor \
         retired with no trail is exactly what the single transaction \
         prevents"
    );
}

#[tokio::test]
async fn a_failed_audit_write_rolls_the_reactivate_back() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 1).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor");
    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");

    use diesel_async::AsyncConnection as _;
    let result = Box::pin(
        conn.transaction::<(), autumn_harvest::error::HarvestError, _>(async |conn| {
            autumn_harvest::audit_export::reactivate_cursor_locked(conn, 0, jiff::Timestamp::now())
                .await?;
            diesel::sql_query(
                "INSERT INTO harvest_audit_log (actor, operation, target_type, \
                 route_or_command, status, source) \
                 VALUES ('alice', NULL, 'audit_export', 'POST /x', 'succeeded', 'api')",
            )
            .execute(conn)
            .await
            .map_err(autumn_harvest::error::database_error)?;
            Ok(())
        }),
    )
    .await;

    assert!(
        result.is_err(),
        "the audit insert must fail this transaction"
    );
    let status = export_status(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("status")
        .expect("row");
    assert_eq!(
        status.delivery_state, "RETIRED",
        "the reactivate must roll back with its audit write: a cursor \
         reactivated with no trail is exactly what the single transaction \
         prevents"
    );
}

#[tokio::test]
async fn decommissioning_a_shard_that_never_exported_reports_not_configured() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    assert_eq!(
        autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("decommission"),
        DecommissionOutcome::NotConfigured
    );
}

#[tokio::test]
async fn decommissioning_an_already_retired_shard_is_reported_idempotently() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 1).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor");
    assert_eq!(
        autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("decommission"),
        DecommissionOutcome::Retired
    );
    assert_eq!(
        autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("decommission"),
        DecommissionOutcome::AlreadyRetired,
        "a second decommission must not error or re-bump the epoch silently \
         -- it reports the no-op so the caller can still audit the request"
    );
}

#[tokio::test]
async fn reactivating_an_active_shard_is_reported_idempotently() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 1).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor");
    assert_eq!(
        autumn_harvest::audit_export::reactivate_cursor(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("reactivate"),
        ReactivateOutcome::AlreadyActive
    );
}

#[tokio::test]
async fn reactivating_a_shard_that_never_exported_reports_not_configured() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    assert_eq!(
        autumn_harvest::audit_export::reactivate_cursor(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("reactivate"),
        ReactivateOutcome::NotConfigured
    );
}

// `reactivate_cursor_locked` bumps `claim_epoch`, same as decommission does.
// No claim can be outstanding on a retired row today. So this is a defensive
// bump for a future change, not a live hazard.
//
// But a delivery claimed BEFORE the decommission is exactly such an
// outstanding claim. This test pins that its stale epoch is still fenced
// out after a decommission-then-reactivate cycle, not just after the
// decommission alone (which
// `retiring_a_cursor_invalidates_a_delivery_already_in_flight` covers).
#[tokio::test]
async fn a_reactivate_does_not_reopen_a_claim_fenced_by_the_prior_decommission() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor");

    // An exporter claims the shard and is mid-delivery.
    let claim = claim_shard(
        &mut conn,
        0,
        100,
        std::time::Duration::from_secs(60),
        jiff::Timestamp::now(),
    )
    .await
    .expect("claim")
    .expect("claimable");
    assert_eq!(claim.records.len(), 3);

    // The operator retires the cursor while that delivery is outstanding,
    // then reactivates it -- both bump the epoch.
    autumn_harvest::audit_export::decommission_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("decommission");
    autumn_harvest::audit_export::reactivate_cursor(&mut conn, 0, jiff::Timestamp::now())
        .await
        .expect("reactivate");

    // The stale in-flight attempt now reports success against its epoch from
    // before either transition.
    apply_outcome(
        &mut conn,
        0,
        claim.claim_epoch,
        &ExportOutcome::Advance {
            through_seq: 3,
            status: 200,
        },
        jiff::Timestamp::now(),
    )
    .await
    .expect("apply is not an error, it simply matches nothing");

    assert_eq!(
        cursor_acked(&mut conn, 0).await,
        0,
        "a delivery claimed before the decommission must not move the \
         cursor after a reactivate either: reactivating does not reopen a \
         claim two lifecycle transitions have already fenced out"
    );
}

// ── The issue's success metric, at CI-affordable scale ─────────────────────
//
// The issue asks for receiver-side `(shard, seq)` accounting over >= 100k
// records. It adds a forced restart mid-stream and a 10-minute sink outage,
// and expects 0 lost records and 0 gaps. That volume and duration do not fit
// a CI test. This test encodes the same *shape* at 5,000 records. It injects
// the restart and the outage deterministically rather than waiting them out.
// It proves exactly what the metric asks. Every sequence arrives at least
// once, and the set has no hole. The cursor never moved past a record the
// sink had not acknowledged.
//
// Run the full-scale version against a real sink before claiming the metric;
// this is the regression guard that keeps the mechanism honest between runs.
#[tokio::test]
async fn receiver_side_accounting_survives_a_restart_and_a_sink_outage() {
    const RECORDS: i64 = 5_000;
    const BATCH: i64 = 500;

    let _guard = TEST_SERIAL.lock().await;
    // A short lease so the injected "crash" is reclaimable on the next tick
    // without waiting out a real 60s lease.
    let sink = install_with_lease(
        Arc::new(RecordingSink::new(200)),
        BATCH,
        std::time::Duration::from_secs(0),
    );
    let (mut conn, _c) = make_conn().await;

    // Bulk-insert; every column but the defaults is uniform, so the shape of
    // the record is irrelevant to what this test measures.
    diesel::sql_query(
        "INSERT INTO harvest_audit_log \
             (actor, operation, target_type, target_id, route_or_command, status, source) \
         SELECT 'alice', 'workflow.cancel', 'workflow', 'exec-' || g, \
                'POST /workflows/{id}/cancel', 'succeeded', 'api' \
         FROM generate_series(1, $1) AS g",
    )
    .bind::<diesel::sql_types::BigInt, _>(RECORDS)
    .execute(&mut conn)
    .await
    .expect("bulk insert");

    // ── Phase 1: export a few batches normally ──────────────────────────────
    for _ in 0..3 {
        fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
            .await
            .expect("tick");
    }
    let after_normal = cursor_acked(&mut conn, 0).await;
    assert!(after_normal > 0, "some progress before the failures");

    // ── Phase 2: a process death between the POST and the cursor write ──────
    // Claim and deliver by hand, then never acknowledge.
    ensure_cursor_row(&mut conn, 0).await.expect("cursor");
    let claim = claim_shard(
        &mut conn,
        0,
        BATCH,
        std::time::Duration::from_secs(0),
        jiff::Timestamp::now(),
    )
    .await
    .expect("claim")
    .expect("claimable");
    let body = serialize_batch(&claim.records).expect("serialize");
    let headers = autumn_harvest::audit_export::export_headers(
        &CallbackSecret::new(b"test-secret".to_vec()),
        &body,
        0,
        claim.records[0].seq,
        claim.records[claim.records.len() - 1].seq,
        jiff::Timestamp::now(),
    );
    let crashed_batch = AuditBatch {
        shard: 0,
        first_seq: claim.records[0].seq,
        last_seq: claim.records[claim.records.len() - 1].seq,
        records: &claim.records,
        body: &body,
        headers: &headers,
    };
    assert!(
        sink.deliver(&crashed_batch).await.is_success(),
        "the sink DID accept the pre-crash batch"
    );
    assert_eq!(
        cursor_acked(&mut conn, 0).await,
        after_normal,
        "the cursor must not have moved for a batch that was never acknowledged"
    );

    // ── Phase 3: a sink outage ──────────────────────────────────────────────
    // Ten minutes of 503s, compressed: three failing ticks, with the backoff
    // deadline cleared between them. A long outage looks like that to the cursor.
    sink.set_status(503);
    for _ in 0..3 {
        fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
            .await
            .expect("tick during outage");
        clear_backoff(&mut conn).await;
    }
    let after_outage = cursor_acked(&mut conn, 0).await;
    assert_eq!(
        after_outage, after_normal,
        "an outage must not advance the cursor by a single sequence"
    );

    // ── Phase 4: the sink returns; drain to completion ──────────────────────
    sink.set_status(200);
    let mut ticks = 0;
    loop {
        clear_backoff(&mut conn).await;
        let n = fire_due_audit_exports(&mut conn, &None, &[], &NoOpMetrics)
            .await
            .expect("recovery tick");
        ticks += 1;
        if cursor_acked(&mut conn, 0).await >= RECORDS {
            break;
        }
        assert!(
            ticks < 200,
            "the exporter must drain the backlog; stalled after {ticks} ticks \
             with {n} delivered on the last one"
        );
    }
    uninstall();

    // ── Receiver-side accounting ────────────────────────────────────────────
    let delivered = sink.all_seqs();
    let seen: std::collections::BTreeSet<i64> = delivered.iter().copied().collect();

    // 0 lost records: every sequence arrived at least once.
    assert_eq!(
        i64::try_from(seen.len()).expect("count fits"),
        RECORDS,
        "every record must reach the sink at least once"
    );
    // 0 gaps: the set is contiguous from 1, so a receiver checking contiguity
    // sees no hole (which is stronger than mere gap detection).
    assert_eq!(*seen.iter().next().expect("first"), 1);
    assert_eq!(*seen.iter().next_back().expect("last"), RECORDS);
    for (expected, seq) in (1_i64..).zip(seen.iter()) {
        assert_eq!(*seq, expected, "sequence {expected} is missing");
    }
    // The duplicates are the at-least-once contract, not a defect: the
    // pre-crash batch and the outage's re-attempts are re-sent, and the
    // receiver dedupes on `(shard, seq)`.
    assert!(
        delivered.len() > seen.len(),
        "this scenario must actually exercise redelivery, or it is not testing \
         at-least-once at all"
    );
    // The cursor never skipped: every sequence at or below it was delivered.
    assert_eq!(cursor_acked(&mut conn, 0).await, RECORDS);
    // And nothing is left pending.
    let (pending, _) =
        autumn_harvest::audit_export::pending_and_lag(&mut conn, RECORDS, jiff::Timestamp::now())
            .await
            .expect("pending");
    assert_eq!(pending, 0);
}

/// Clear a shard's backoff deadline. Stands in for waiting out the capped
/// exponential delay, which is wall-clock time a test must not spend.
async fn clear_backoff(conn: &mut diesel_async::AsyncPgConnection) {
    use autumn_harvest::schema::harvest_audit_export_cursor::dsl as cur;
    diesel::update(cur::harvest_audit_export_cursor.find(0))
        .set(cur::next_attempt_at.eq(jiff::Timestamp::now().to_diesel()))
        .execute(conn)
        .await
        .expect("clear backoff");
}

/// Compile-time proof that an embedder can supply a sink with no HTTP client.
/// AC1: the trait lives in core with no `reqwest` dependency.
#[test]
fn an_embedder_sink_needs_no_http_client() {
    struct FileSink;
    impl AuditSink for FileSink {
        fn deliver<'a>(&'a self, batch: &'a AuditBatch<'a>) -> SinkFuture<'a> {
            // A real implementation would append `batch.body` to a file, hand
            // `batch.records` to an OTLP-logs exporter, or PutRecords to
            // Kinesis. Nothing here needs HTTP.
            let count = batch.records.len();
            Box::pin(async move {
                if count == 0 {
                    SinkAttempt::transport_error("empty".to_string())
                } else {
                    SinkAttempt::success(200)
                }
            })
        }
    }
    let _: Arc<dyn AuditSink> = Arc::new(FileSink);
    // And the record type is plain data an embedder can map freely.
    fn assert_serde<T: serde::Serialize + serde::de::DeserializeOwned>() {}
    assert_serde::<AuditExportRecord>();
}

// ── Issue #1269: audit export runs on its own dedicated task ────────────────

/// Before this fix, `enforce_timeouts_once` drove `fire_due_audit_exports`
/// inline. A due audit record was exported as a side effect of a single
/// timeout-enforcement pass. This pins the decoupling: calling
/// `enforce_timeouts_once` directly must export nothing at all, on any
/// shard, ever -- export happens only through
/// `spawn_audit_export_checker_for_shard`'s own task now.
#[tokio::test]
async fn enforce_timeouts_once_no_longer_exports_audit_records() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, _c) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;

    autumn_harvest::timeout::enforce_timeouts_once(
        &mut conn,
        &autumn_harvest::telemetry::NoOpMetrics,
        std::time::Duration::from_secs(60),
        &None,
        &[],
        None,
        None,
        60,
        &autumn_harvest::payload_codec::PayloadCodecs::default(),
        0,
    )
    .await
    .expect("enforce_timeouts_once");
    uninstall();

    assert!(
        sink.captured().is_empty(),
        "enforce_timeouts_once must no longer drive audit export at all"
    );
    assert!(
        export_seqs(&mut conn).await.iter().all(Option::is_none),
        "no sequence may be assigned by enforce_timeouts_once; only the \
         dedicated export task claims and stamps audit rows now"
    );
    assert_eq!(
        export_status(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("status query"),
        None,
        "enforce_timeouts_once must not create a cursor row either"
    );
}

/// The dedicated task exports on its own, with no `enforce_timeouts_once`
/// tick anywhere in the picture.
#[tokio::test]
async fn spawn_audit_export_checker_for_shard_exports_independently() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, container) = make_conn().await;
    insert_audit_rows(&mut conn, 5).await;

    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres");
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(url);
    let pool = autumn_harvest::worker::DbPool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool");

    let cancel = tokio_util::sync::CancellationToken::new();
    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(20),
        std::sync::Arc::new(autumn_harvest::telemetry::TelemetryConfig::default()),
        Some(autumn_harvest::types::ShardId::new(0)),
        None,
        None,
    );

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while sink.all_seqs().len() < 5 {
        assert!(
            std::time::Instant::now() < deadline,
            "the dedicated task must export the due records on its own \
             cadence; got {:?}",
            sink.all_seqs()
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(sink.all_seqs(), (1..=5).collect::<Vec<i64>>());

    cancel.cancel();
    let _ = handle.await;
    uninstall();
}

/// AC8 on the dedicated task: with no sink configured, the task must never
/// even attempt a connection checkout, not merely fail gracefully if it
/// did. Proven here by pointing the task at an unreachable database: if it
/// ever called `pool.get()`, that call would fail and mark the shard
/// unobserved. Across several tick intervals with no sink installed,
/// nothing is ever marked unobserved. That is only possible if the
/// connection checkout was skipped every single tick.
#[tokio::test]
async fn an_unconfigured_dedicated_task_never_attempts_a_connection_checkout() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();

    let (_conn, container) = make_conn().await;
    let pool = single_connection_pool(&container).await;
    container
        .stop_with_timeout(Some(0))
        .await
        .expect("stop container");

    let metrics = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(autumn_harvest::telemetry::TelemetryConfig {
        metrics: metrics.clone(),
        ..Default::default()
    });
    let cancel = tokio_util::sync::CancellationToken::new();

    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(20),
        telemetry,
        Some(autumn_harvest::types::ShardId::new(0)),
        None,
        None,
    );

    // Several tick intervals' worth of real time, not just one: a single
    // lucky tick proves nothing about every subsequent one.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    assert!(
        metrics.observed.lock().expect("observed").is_empty(),
        "an unconfigured task must never mark a shard unobserved -- that can \
         only happen after a connection checkout was attempted, which AC8 \
         forbids; got {:?}",
        metrics.observed.lock().expect("observed")
    );

    cancel.cancel();
    let _ = handle.await;
}

/// The registered staleness threshold must track the CURRENTLY configured
/// export lease. It must not just track the one in effect at spawn time
/// (PR #1520).
///
/// A later runtime can publish a longer lease at any point
/// (`fence_against_sink_swap`'s doc comment documents that this is
/// supported). The already-running task must pick it up without needing a
/// restart.
#[tokio::test]
async fn audit_export_checker_re_registers_when_the_configured_lease_grows() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let shard = ShardId::new(9001);
    let telemetry = Arc::new(autumn_harvest::telemetry::TelemetryConfig::default());
    let cancel = tokio_util::sync::CancellationToken::new();
    let poll_interval = std::time::Duration::from_millis(20);

    let (_conn, container) = make_conn().await;
    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres");
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(url);
    let pool = autumn_harvest::worker::DbPool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool");

    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        poll_interval,
        telemetry,
        Some(shard),
        None,
        None,
    );

    let find_status = || {
        autumn_harvest::scanner_health::global_scanner_liveness()
            .snapshot()
            .into_iter()
            .find(|s| {
                s.scanner == autumn_harvest::scanner_health::Scanner::AuditExport
                    && s.shard == Some(shard)
            })
    };

    // Unconfigured: the registered interval is the bare poll interval.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if find_status().is_some_and(|s| s.poll_interval == poll_interval) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the task must register itself with the bare poll interval when \
             unconfigured; last saw {:?}",
            find_status()
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    // A second runtime publishes a sink with a long lease.
    let long_lease = std::time::Duration::from_secs(120);
    let _installed = install_with_lease(Arc::new(RecordingSink::new(200)), 100, long_lease);

    // The registered interval must grow to match, without restarting the
    // task. It sums the poll interval, the checkout bound, and the lease,
    // not their max (PR #1520). See `audit_export_liveness_interval`.
    let expected_interval =
        poll_interval + autumn_harvest::audit_export::SHARD_ACQUIRE_BOUND + long_lease;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if find_status().is_some_and(|s| s.poll_interval == expected_interval) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the task must re-register with the new, longer lease once it \
             observes the config change; last saw {:?}",
            find_status()
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    cancel.cancel();
    let _ = handle.await;
    uninstall();
}

/// The property this issue's fix rests on. PR #1261 named the specific old
/// hazard. The multi-shard fan-out arm of `fire_due_audit_exports` ran
/// inline while the timeout checker's own connection from the same pool was
/// still held. It tried to acquire a SECOND connection from a `max_size(1)`
/// pool and could never succeed.
///
/// This test does not re-drive that exact inline call site -- it is gone,
/// and `enforce_timeouts_once_no_longer_exports_audit_records` above pins
/// that directly. It instead checks the fix's replacement property. A
/// shard pool sized for one connection, shared by the timeout checker AND
/// the export task as two independent tasks, still exports. Neither task
/// ever holds the connection while asking for a second one. They simply
/// take turns.
#[tokio::test]
async fn a_dedicated_export_task_still_exports_on_a_size_one_pool_shared_with_the_timeout_checker()
{
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, container) = make_conn().await;
    insert_audit_rows(&mut conn, 3).await;

    let pool = single_connection_pool(&container).await;
    let telemetry = std::sync::Arc::new(autumn_harvest::telemetry::TelemetryConfig::default());
    let cancel = tokio_util::sync::CancellationToken::new();

    // The timeout checker: same pool, same shard, ticking concurrently. It
    // finds nothing to enforce every tick, but it periodically holds the
    // pool's one connection exactly like it did before this fix.
    let checker_handle = autumn_harvest::timeout::spawn_timeout_checker_for_shard(
        pool.clone(),
        cancel.clone(),
        std::time::Duration::from_millis(15),
        telemetry.clone(),
        std::time::Duration::from_secs(5),
        None,
        vec![],
        Arc::new(autumn_harvest::circuit_breaker::CircuitBreakerRegistry::default()),
        None,
        60,
        Some(autumn_harvest::types::ShardId::new(0)),
        autumn_harvest::payload_codec::PayloadCodecs::default(),
        0,
    );
    let export_handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(20),
        telemetry,
        Some(autumn_harvest::types::ShardId::new(0)),
        None,
        None,
    );

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while sink.all_seqs().len() < 3 {
        assert!(
            std::time::Instant::now() < deadline,
            "a one-connection shard pool must still export once the timeout \
             checker and the export task are independent tasks; got {:?}",
            sink.all_seqs()
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(sink.all_seqs(), vec![1, 2, 3]);

    cancel.cancel();
    let _ = checker_handle.await;
    let _ = export_handle.await;
    uninstall();
}

/// The exact hazard PR #1520's own review raised on this issue's fix. A
/// slow, still-in-flight delivery must never occupy a `max_size(1)` shard
/// pool's only connection. If it did, the timeout checker sharing that pool
/// could not tick even once until the delivery finished.
///
/// Proven with a sink that blocks until released. While it is blocked, the
/// export task must hold NO connection at all. The checker keeps ticking on
/// the pool's one connection the whole time.
#[tokio::test]
async fn an_in_flight_slow_delivery_never_blocks_the_timeout_checker_on_a_size_one_pool() {
    let _guard = TEST_SERIAL.lock().await;
    let release = Arc::new(tokio::sync::Notify::new());
    let sink: Arc<dyn AuditSink> = Arc::new(SlowSink {
        release: Arc::clone(&release),
        status: 200,
    });
    {
        // A long lease: this test holds the delivery open on purpose, and
        // the lease must not classify that as a timeout while we do.
        let mut lock = GLOBAL_AUDIT_EXPORT_CONFIG
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *lock = Some(Arc::new(AuditExportRuntimeConfig {
            sink,
            secret: CallbackSecret::new(b"test-secret".to_vec()),
            batch_size: 100,
            backoff: ExportBackoff::default(),
            lease: std::time::Duration::from_secs(300),
            chain_key: None,
        }));
    }
    let (mut conn, container) = make_conn().await;
    insert_audit_rows(&mut conn, 1).await;

    let pool = single_connection_pool(&container).await;
    let metrics = Arc::new(RecordingMetrics::default());
    let telemetry = Arc::new(autumn_harvest::telemetry::TelemetryConfig {
        metrics: metrics.clone(),
        ..Default::default()
    });
    let cancel = tokio_util::sync::CancellationToken::new();

    let checker_handle = autumn_harvest::timeout::spawn_timeout_checker_for_shard(
        pool.clone(),
        cancel.clone(),
        std::time::Duration::from_millis(15),
        telemetry.clone(),
        std::time::Duration::from_secs(5),
        None,
        vec![],
        Arc::new(autumn_harvest::circuit_breaker::CircuitBreakerRegistry::default()),
        None,
        60,
        Some(autumn_harvest::types::ShardId::new(0)),
        autumn_harvest::payload_codec::PayloadCodecs::default(),
        0,
    );
    let export_handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(20),
        telemetry,
        Some(autumn_harvest::types::ShardId::new(0)),
        None,
        None,
    );

    // Give the export task time to claim the row and enter its delivery
    // call, which is now blocked on `release`.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    // While the delivery is still blocked, the checker must keep ticking --
    // proof it can still acquire the pool's one connection.
    let before = metrics
        .ticks
        .lock()
        .expect("ticks")
        .iter()
        .filter(|t| *t == "timeout")
        .count();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let after = metrics
        .ticks
        .lock()
        .expect("ticks")
        .iter()
        .filter(|t| *t == "timeout")
        .count();
    assert!(
        after > before,
        "the timeout checker must keep ticking while a slow delivery is in \
         flight on a size-one pool, proving the export task released the \
         connection before the network call; got before={before} after={after}"
    );

    release.notify_one();
    cancel.cancel();
    let _ = checker_handle.await;
    let _ = export_handle.await;
    uninstall();
}

/// Graceful shutdown must not wait for an in-flight delivery (PR #1520).
/// Both worker shutdown paths join every export task's `JoinHandle`.
/// Without a fix, a slow or blackholed sink would hold up shutdown for as
/// long as the claim lease allows.
#[tokio::test]
async fn graceful_shutdown_does_not_wait_for_an_in_flight_delivery() {
    let _guard = TEST_SERIAL.lock().await;
    let release = Arc::new(tokio::sync::Notify::new());
    let sink: Arc<dyn AuditSink> = Arc::new(SlowSink {
        release: Arc::clone(&release),
        status: 200,
    });
    {
        // A long lease: without the fix, shutdown would block for this
        // whole duration once a delivery is in flight.
        let mut lock = GLOBAL_AUDIT_EXPORT_CONFIG
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *lock = Some(Arc::new(AuditExportRuntimeConfig {
            sink,
            secret: CallbackSecret::new(b"test-secret".to_vec()),
            batch_size: 100,
            backoff: ExportBackoff::default(),
            lease: std::time::Duration::from_secs(300),
            chain_key: None,
        }));
    }
    let (mut conn, container) = make_conn().await;
    insert_audit_rows(&mut conn, 1).await;

    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres");
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(url);
    let pool = autumn_harvest::worker::DbPool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool");

    let cancel = tokio_util::sync::CancellationToken::new();
    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(20),
        Arc::new(autumn_harvest::telemetry::TelemetryConfig::default()),
        Some(autumn_harvest::types::ShardId::new(0)),
        None,
        None,
    );

    // Give the task time to claim the row and enter the blocked delivery.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    cancel.cancel();
    let shutdown_bound = std::time::Duration::from_secs(5);
    let result = tokio::time::timeout(shutdown_bound, handle).await;
    assert!(
        result.is_ok(),
        "graceful shutdown must not wait for an in-flight delivery; the \
         task did not exit within {shutdown_bound:?} of a still-blocked sink \
         with a 300s lease"
    );

    // Nothing is awaiting the sink anymore -- harmless, but tidy.
    release.notify_one();
    uninstall();
}

/// The exact hazard a later review pass on PR #1520 raised. A successful
/// delivery finishing right at `lease_until` must not be left with zero
/// time to reacquire a connection and run the acknowledgement query.
///
/// The delivery deadline reserves `SHARD_ACQUIRE_BOUND` plus
/// `ACK_QUERY_BOUND` off the lease. A still-blocked sink must therefore
/// fail well before the raw lease elapses. A backoff is recorded then, not
/// only once the raw lease itself runs out.
#[tokio::test]
async fn the_delivery_deadline_reserves_time_for_the_acknowledgement() {
    let _guard = TEST_SERIAL.lock().await;
    let release = Arc::new(tokio::sync::Notify::new());
    let sink: Arc<dyn AuditSink> = Arc::new(SlowSink {
        release: Arc::clone(&release),
        status: 200,
    });
    // SHARD_ACQUIRE_BOUND is 5s and ACK_QUERY_BOUND is 2s, a 7s reserve. A
    // 12s lease leaves ~5s of delivery budget once that is reserved. That
    // is comfortably inside this test's 8s deadline, and comfortably short
    // of the raw 12s lease.
    let lease = std::time::Duration::from_secs(12);
    {
        let mut lock = GLOBAL_AUDIT_EXPORT_CONFIG
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *lock = Some(Arc::new(AuditExportRuntimeConfig {
            sink,
            secret: CallbackSecret::new(b"test-secret".to_vec()),
            batch_size: 100,
            backoff: ExportBackoff::default(),
            lease,
            chain_key: None,
        }));
    }
    let (mut conn, container) = make_conn().await;
    insert_audit_rows(&mut conn, 1).await;

    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres");
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(url);
    let pool = autumn_harvest::worker::DbPool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool");

    let cancel = tokio_util::sync::CancellationToken::new();
    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(20),
        Arc::new(autumn_harvest::telemetry::TelemetryConfig::default()),
        Some(autumn_harvest::types::ShardId::new(0)),
        None,
        None,
    );

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(8);
    loop {
        let status = export_status(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("status query");
        if status.is_some_and(|s| s.consecutive_failures >= 1) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "a delivery blocked well past the reserved delivery deadline must \
             be classified as a failure long before the raw {lease:?} lease \
             elapses; the reserve was not applied"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    cancel.cancel();
    release.notify_one();
    let _ = handle.await;
    uninstall();
}

/// The exact hazard a later review pass on PR #1520 raised. The reserve,
/// `SHARD_ACQUIRE_BOUND` plus `ACK_QUERY_BOUND`, is longer than some
/// supported leases. The builder allows a lease as short as one second.
///
/// Subtracting the reserve unconditionally would place `delivery_deadline`
/// at or before the claim itself. Every batch would then time out
/// immediately, regardless of how fast the sink actually is.
///
/// A four-second lease is well under the seven-second reserve. Without the
/// cap, this instant sink would still be classified as a timeout. With the
/// cap, the delivery, checkout, and acknowledgement windows all shrink,
/// but stay positive, and the batch is delivered and acknowledged.
#[tokio::test]
async fn a_short_lease_still_keeps_a_positive_delivery_window() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install_with_lease(
        Arc::new(RecordingSink::new(200)),
        100,
        std::time::Duration::from_secs(4),
    );
    let (mut conn, container) = make_conn().await;
    insert_audit_rows(&mut conn, 1).await;

    let port = container.get_host_port_ipv4(5432).await.expect("port");
    let url = format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres");
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(url);
    let pool = autumn_harvest::worker::DbPool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool");

    let cancel = tokio_util::sync::CancellationToken::new();
    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(20),
        Arc::new(autumn_harvest::telemetry::TelemetryConfig::default()),
        Some(autumn_harvest::types::ShardId::new(0)),
        None,
        None,
    );

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let status = export_status(&mut conn, 0, jiff::Timestamp::now())
            .await
            .expect("status query");
        if status.is_some_and(|s| s.cursor_seq >= 1) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "a short, builder-supported lease must still leave a positive \
             delivery window; the cursor never advanced, so the reserve \
             consumed the entire lease"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(sink.all_seqs(), vec![1]);

    cancel.cancel();
    let _ = handle.await;
    uninstall();
}

// ── Lazy claim-scan index (issue #1667) ──────────────────────────────────────

const UNEXPORTED_IDX: &str = "harvest_audit_log_unexported_idx";
const LAZY_IDX_MIGRATION: &str =
    include_str!("../../migrations/20261001190405_harvest_audit_unexported_idx_lazy/up.sql");

/// A fresh migrated database. Uses `HARVEST_TEST_DATABASE_URL` when set.
async fn make_conn_any() -> (
    diesel_async::AsyncPgConnection,
    String,
    Option<testcontainers::ContainerAsync<Postgres>>,
) {
    let Ok(admin_url) = std::env::var("HARVEST_TEST_DATABASE_URL") else {
        let (conn, container) = make_conn().await;
        let port = container.get_host_port_ipv4(5432).await.expect("port");
        let url = format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres");
        return (conn, url, Some(container));
    };
    let mut admin = diesel_async::AsyncPgConnection::establish(&admin_url)
        .await
        .expect("admin connect");
    // One fixed name per test: a rerun replaces the database, so none pile up.
    let test = std::thread::current().name().unwrap_or("t").to_owned();
    let name: String = format!("lazy_idx_{test}")
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .take(60)
        .collect();
    admin
        .batch_execute(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"))
        .await
        .expect("drop database");
    admin
        .batch_execute(&format!("CREATE DATABASE {name}"))
        .await
        .expect("create database");
    let (base, _) = admin_url.rsplit_once('/').expect("url has a database");
    let url = format!("{base}/{name}");
    let mut conn = diesel_async::AsyncPgConnection::establish(&url)
        .await
        .expect("connect");
    conn.batch_execute(autumn_harvest::full_migrations_sql())
        .await
        .expect("migration");
    (conn, url, None)
}

#[derive(diesel::QueryableByName)]
struct IndexState {
    #[diesel(sql_type = diesel::sql_types::Bool)]
    valid: bool,
}

/// `None` when the index does not exist, else whether it is valid.
async fn unexported_idx_state(conn: &mut diesel_async::AsyncPgConnection) -> Option<bool> {
    let rows: Vec<IndexState> = diesel::sql_query(format!(
        "SELECT indisvalid AS valid FROM pg_index WHERE indexrelid = to_regclass('{UNEXPORTED_IDX}')"
    ))
    .load(conn)
    .await
    .expect("index state");
    rows.into_iter().next().map(|r| r.valid)
}

async fn create_unexported_idx(conn: &mut diesel_async::AsyncPgConnection) {
    conn.batch_execute(&format!(
        "CREATE INDEX {UNEXPORTED_IDX} ON harvest_audit_log (occurred_at, id) \
         WHERE export_seq IS NULL"
    ))
    .await
    .expect("create index");
}

#[tokio::test]
async fn a_fresh_database_has_no_claim_scan_index() {
    let (mut conn, _url, _c) = make_conn_any().await;
    assert_eq!(unexported_idx_state(&mut conn).await, None);
}

#[tokio::test]
async fn the_lazy_migration_drops_the_index_when_export_never_ran() {
    let (mut conn, _url, _c) = make_conn_any().await;
    create_unexported_idx(&mut conn).await;
    conn.batch_execute(LAZY_IDX_MIGRATION)
        .await
        .expect("migration");
    assert_eq!(unexported_idx_state(&mut conn).await, None);
}

#[tokio::test]
async fn the_lazy_migration_keeps_the_index_when_a_cursor_row_exists() {
    let (mut conn, _url, _c) = make_conn_any().await;
    create_unexported_idx(&mut conn).await;
    ensure_cursor_row(&mut conn, 0).await.expect("cursor row");
    conn.batch_execute(LAZY_IDX_MIGRATION)
        .await
        .expect("migration");
    assert_eq!(unexported_idx_state(&mut conn).await, Some(true));
}

/// The embedder-driven primitive runs on a connection its caller owns. It
/// never builds the index there: the build would hold that connection for
/// minutes. Export still works. The dedicated task builds the index; see
/// `the_dedicated_task_builds_the_index_in_the_background`.
#[tokio::test]
async fn the_direct_path_exports_without_building_the_index() {
    let _guard = TEST_SERIAL.lock().await;
    let (mut conn, _url, _c) = make_conn_any().await;
    insert_audit_rows(&mut conn, 3).await;
    let sink = install(Arc::new(RecordingSink::new(200)), 10);
    let metrics = RecordingMetrics::default();
    fire_due_audit_exports(&mut conn, &None, &[], &metrics)
        .await
        .expect("scanner runs");
    uninstall();
    assert_eq!(sink.all_seqs(), vec![1, 2, 3]);
    assert_eq!(unexported_idx_state(&mut conn).await, None);
}

#[tokio::test]
async fn an_unconfigured_tick_never_builds_the_index() {
    let _guard = TEST_SERIAL.lock().await;
    uninstall();
    let (mut conn, _url, _c) = make_conn_any().await;
    let metrics = RecordingMetrics::default();
    fire_due_audit_exports(&mut conn, &None, &[], &metrics)
        .await
        .expect("scanner runs");
    assert_eq!(unexported_idx_state(&mut conn).await, None);
}

#[tokio::test]
async fn ensuring_the_index_twice_is_a_no_op() {
    let (mut conn, _url, _c) = make_conn_any().await;
    autumn_harvest::audit_export::ensure_unexported_index(&mut conn)
        .await
        .expect("first ensure");
    autumn_harvest::audit_export::ensure_unexported_index(&mut conn)
        .await
        .expect("second ensure");
    assert_eq!(unexported_idx_state(&mut conn).await, Some(true));
}

#[tokio::test]
async fn an_invalid_index_is_rebuilt() {
    let (mut conn, _url, _c) = make_conn_any().await;
    create_unexported_idx(&mut conn).await;
    conn.batch_execute(&format!(
        "UPDATE pg_index SET indisvalid = false WHERE indexrelid = '{UNEXPORTED_IDX}'::regclass"
    ))
    .await
    .expect("mark invalid");
    autumn_harvest::audit_export::ensure_unexported_index(&mut conn)
        .await
        .expect("ensure");
    assert_eq!(unexported_idx_state(&mut conn).await, Some(true));
}

#[tokio::test]
async fn a_concurrent_builder_makes_ensure_report_lock_busy() {
    let (mut conn, url, _c) = make_conn_any().await;
    // A second session stands in for another exporter mid-build.
    let key = table_lock_args();
    #[derive(diesel::QueryableByName)]
    struct Locked {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        got: bool,
    }
    let got: Vec<Locked> = diesel::sql_query(format!("SELECT pg_try_advisory_lock({key}) AS got"))
        .load(&mut conn)
        .await
        .expect("lock");
    assert!(got[0].got);
    // `conn` holds the lock. A second session must skip, not block.
    let mut other = diesel_async::AsyncPgConnection::establish(&url)
        .await
        .expect("second session");
    let outcome = autumn_harvest::audit_export::ensure_unexported_index(&mut other)
        .await
        .expect("ensure skips");
    assert_eq!(
        outcome,
        autumn_harvest::audit_export::UnexportedIndexOutcome::LockBusy
    );
    assert_eq!(unexported_idx_state(&mut conn).await, None);
}

/// An older open transaction makes the build wait for its snapshot. A session
/// timeout shorter than that wait must not fail the build.
#[tokio::test]
async fn a_short_session_statement_timeout_does_not_break_the_build() {
    let (mut conn, url, _c) = make_conn_any().await;
    let mut old_txn = diesel_async::AsyncPgConnection::establish(&url)
        .await
        .expect("second session");
    old_txn
        .batch_execute(
            "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM harvest_audit_log;",
        )
        .await
        .expect("open transaction");
    conn.batch_execute("SET statement_timeout = '100ms'")
        .await
        .expect("set timeout");
    let release = async {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        old_txn.batch_execute("COMMIT").await.expect("commit");
    };
    let (built, ()) = tokio::join!(
        autumn_harvest::audit_export::ensure_unexported_index(&mut conn),
        release
    );
    built.expect("ensure");
    conn.batch_execute("RESET statement_timeout")
        .await
        .expect("reset timeout");
    assert_eq!(unexported_idx_state(&mut conn).await, Some(true));
}

/// The dedicated task builds the index off the tick, and still exports.
#[tokio::test]
async fn the_dedicated_task_builds_the_index_in_the_background() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, url, _c) = make_conn_any().await;
    insert_audit_rows(&mut conn, 3).await;
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(url.clone());
    let pool = autumn_harvest::worker::DbPool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool");
    let cancel = tokio_util::sync::CancellationToken::new();
    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(20),
        Arc::new(autumn_harvest::telemetry::TelemetryConfig::default()),
        Some(ShardId::new(0)),
        None,
        Some(url),
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while unexported_idx_state(&mut conn).await != Some(true) || sink.all_seqs().len() < 3 {
        assert!(
            std::time::Instant::now() < deadline,
            "the index must exist and the records must export"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    cancel.cancel();
    let _ = handle.await;
    uninstall();
}

#[tokio::test]
async fn the_lazy_migration_keeps_audit_rows_when_it_drops_the_index() {
    let (mut conn, _url, _c) = make_conn_any().await;
    insert_audit_rows(&mut conn, 3).await;
    create_unexported_idx(&mut conn).await;
    conn.batch_execute(LAZY_IDX_MIGRATION)
        .await
        .expect("migration");
    assert_eq!(unexported_idx_state(&mut conn).await, None);
    assert_eq!(export_seqs(&mut conn).await.len(), 3);
}

#[tokio::test]
async fn ensure_releases_the_build_lock() {
    let (mut conn, url, _c) = make_conn_any().await;
    autumn_harvest::audit_export::ensure_unexported_index(&mut conn)
        .await
        .expect("ensure");
    #[derive(diesel::QueryableByName)]
    struct Locked {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        got: bool,
    }
    let mut other = diesel_async::AsyncPgConnection::establish(&url)
        .await
        .expect("second session");
    let key = table_lock_args();
    let got: Vec<Locked> = diesel::sql_query(format!("SELECT pg_try_advisory_lock({key}) AS got"))
        .load(&mut other)
        .await
        .expect("lock");
    assert!(got.into_iter().next().is_some_and(|row| row.got));
}

#[derive(diesel::QueryableByName)]
struct Setting {
    #[diesel(sql_type = diesel::sql_types::Text)]
    value: String,
}

async fn setting(conn: &mut diesel_async::AsyncPgConnection, name: &str) -> String {
    let rows: Vec<Setting> =
        diesel::sql_query(format!("SELECT current_setting('{name}') AS value"))
            .load(conn)
            .await
            .expect("setting");
    rows.into_iter().next().expect("one row").value
}

#[tokio::test]
async fn the_build_restores_the_sessions_statement_timeout() {
    let (mut conn, _url, _c) = make_conn_any().await;
    conn.batch_execute("SET statement_timeout = '7s'")
        .await
        .expect("set timeout");
    assert_eq!(
        autumn_harvest::audit_export::ensure_unexported_index(&mut conn)
            .await
            .expect("ensure"),
        autumn_harvest::audit_export::UnexportedIndexOutcome::Ready
    );
    assert_eq!(setting(&mut conn, "statement_timeout").await, "7s");
}

/// A held table lock must fail the migration fast, not queue traffic behind it.
#[tokio::test]
async fn the_lazy_migration_gives_up_on_a_held_table_lock() {
    let (mut conn, url, _c) = make_conn_any().await;
    create_unexported_idx(&mut conn).await;
    let mut holder = diesel_async::AsyncPgConnection::establish(&url)
        .await
        .expect("second session");
    holder
        .batch_execute("BEGIN; LOCK TABLE harvest_audit_log IN ACCESS SHARE MODE;")
        .await
        .expect("hold lock");
    let started = std::time::Instant::now();
    let result = conn.batch_execute(LAZY_IDX_MIGRATION).await;
    assert!(result.is_err(), "the migration must fail on lock timeout");
    assert!(started.elapsed() < std::time::Duration::from_secs(15));
    holder.batch_execute("ROLLBACK").await.expect("rollback");
    assert_eq!(unexported_idx_state(&mut conn).await, Some(true));
}

/// With a pool of four, a slow build must not hold up delivery.
#[tokio::test]
async fn export_delivers_while_the_background_build_waits() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, url, _c) = make_conn_any().await;
    insert_audit_rows(&mut conn, 3).await;
    // An older open transaction makes the build wait for its snapshot.
    let mut old_txn = diesel_async::AsyncPgConnection::establish(&url)
        .await
        .expect("second session");
    old_txn
        .batch_execute(
            "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM harvest_audit_log;",
        )
        .await
        .expect("open transaction");
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(url.clone());
    let pool = autumn_harvest::worker::DbPool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool");
    let cancel = tokio_util::sync::CancellationToken::new();
    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(20),
        Arc::new(autumn_harvest::telemetry::TelemetryConfig::default()),
        Some(ShardId::new(0)),
        None,
        Some(url),
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while sink.all_seqs().len() < 3 {
        assert!(
            std::time::Instant::now() < deadline,
            "delivery must not wait for the index build"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    // The build may not have started yet. It cannot be valid while the snapshot is open.
    assert_ne!(unexported_idx_state(&mut conn).await, Some(true));
    old_txn.batch_execute("COMMIT").await.expect("commit");
    // Let the build finish, so it clears its process-wide retry gate.
    while unexported_idx_state(&mut conn).await != Some(true) {
        assert!(
            std::time::Instant::now() < deadline,
            "the build must finish"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    cancel.cancel();
    let _ = handle.await;
    uninstall();
}

/// A one-connection pool builds the index on a dedicated connection. The pool's
/// only connection keeps serving the export during the build.
#[tokio::test]
async fn a_one_connection_pool_builds_the_index_on_a_dedicated_connection() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, url, _c) = make_conn_any().await;
    insert_audit_rows(&mut conn, 3).await;
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(url.clone());
    let pool = autumn_harvest::worker::DbPool::builder(manager)
        .max_size(1)
        .build()
        .expect("pool");
    let cancel = tokio_util::sync::CancellationToken::new();
    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(20),
        Arc::new(autumn_harvest::telemetry::TelemetryConfig::default()),
        Some(ShardId::new(0)),
        None,
        Some(url),
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while sink.all_seqs().len() < 3 || unexported_idx_state(&mut conn).await != Some(true) {
        assert!(
            std::time::Instant::now() < deadline,
            "records must export and the index must exist"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    cancel.cancel();
    let _ = handle.await;
    uninstall();
}

/// Without a database URL for a dedicated connection, the task never builds.
/// Export still works.
#[tokio::test]
async fn an_export_task_without_a_build_url_never_builds_the_index() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, url, _c) = make_conn_any().await;
    insert_audit_rows(&mut conn, 3).await;
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(url);
    let pool = autumn_harvest::worker::DbPool::builder(manager)
        .max_size(4)
        .build()
        .expect("pool");
    let cancel = tokio_util::sync::CancellationToken::new();
    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(20),
        Arc::new(autumn_harvest::telemetry::TelemetryConfig::default()),
        Some(ShardId::new(0)),
        None,
        None,
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while sink.all_seqs().len() < 3 {
        assert!(std::time::Instant::now() < deadline, "records must export");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    // Several more ticks run. None of them builds.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    cancel.cancel();
    let _ = handle.await;
    uninstall();
    assert_eq!(unexported_idx_state(&mut conn).await, None);
}

/// A worker role that does not own the table cannot build the index. The
/// error is classified so the exporter backs off for an hour, and the session
/// releases the advisory lock when it closes.
#[tokio::test]
async fn a_role_without_table_ownership_gets_a_refused_build() {
    let (mut conn, url, _c) = make_conn_any().await;
    conn.batch_execute(
        "DO $$ BEGIN \
           IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'lazy_idx_tenant') THEN \
             CREATE ROLE lazy_idx_tenant LOGIN PASSWORD 'lazy_idx_tenant'; \
           END IF; \
         END $$; \
         GRANT SELECT, INSERT, UPDATE ON harvest_audit_log TO lazy_idx_tenant;",
    )
    .await
    .expect("tenant role");
    let (_, host_and_db) = url.rsplit_once('@').expect("url has credentials");
    let tenant_url = format!("postgresql://lazy_idx_tenant:lazy_idx_tenant@{host_and_db}");
    let mut tenant = diesel_async::AsyncPgConnection::establish(&tenant_url)
        .await
        .expect("tenant connect");
    let error = autumn_harvest::audit_export::ensure_unexported_index(&mut tenant)
        .await
        .expect_err("a non-owner cannot build");
    assert!(
        autumn_harvest::audit_export::index_build_needs_owner(&error),
        "the error must be classified as a privilege failure: {error}"
    );
    assert_eq!(unexported_idx_state(&mut conn).await, None);
    drop(tenant);
    // The owner can still build at once: the failed session holds no lock.
    assert_eq!(
        autumn_harvest::audit_export::ensure_unexported_index(&mut conn)
            .await
            .expect("owner builds"),
        autumn_harvest::audit_export::UnexportedIndexOutcome::Ready
    );
}

/// The logged remedy must also repair an invalid index. An operator runs the
/// two statements in turn and ends with a valid index.
#[tokio::test]
async fn the_operator_remedy_replaces_an_invalid_index() {
    let (mut conn, _url, _c) = make_conn_any().await;
    create_unexported_idx(&mut conn).await;
    conn.batch_execute(&format!(
        "UPDATE pg_index SET indisvalid = false WHERE indexrelid = '{UNEXPORTED_IDX}'::regclass"
    ))
    .await
    .expect("mark invalid");
    // `IF NOT EXISTS` alone would leave the invalid index in place.
    conn.batch_execute(autumn_harvest::audit_export::UNEXPORTED_INDEX_DROP_DDL)
        .await
        .expect("drop");
    conn.batch_execute(autumn_harvest::audit_export::UNEXPORTED_INDEX_DDL)
        .await
        .expect("create");
    assert_eq!(unexported_idx_state(&mut conn).await, Some(true));
}

/// The build connection must reproduce the pool's `search_path`. A tenant
/// schema in the same database must get its own index, not `public`'s.
#[tokio::test]
async fn the_build_follows_the_pools_search_path() {
    let _guard = TEST_SERIAL.lock().await;
    let sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, url, _c) = make_conn_any().await;
    conn.batch_execute(&format!(
        "CREATE SCHEMA tenant; SET search_path = tenant; {} RESET search_path;",
        autumn_harvest::full_migrations_sql()
    ))
    .await
    .expect("tenant schema");
    conn.batch_execute("SET search_path = tenant")
        .await
        .expect("search path");
    insert_audit_rows(&mut conn, 3).await;
    conn.batch_execute("RESET search_path")
        .await
        .expect("reset");
    // The pool selects the tenant schema. The build URL does not.
    let sep = if url.contains('?') { '&' } else { '?' };
    let pool_url = format!("{url}{sep}options=-c%20search_path%3Dtenant");
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(pool_url);
    let pool = autumn_harvest::worker::DbPool::builder(manager)
        .max_size(2)
        .build()
        .expect("pool");
    let cancel = tokio_util::sync::CancellationToken::new();
    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(20),
        Arc::new(autumn_harvest::telemetry::TelemetryConfig::default()),
        Some(ShardId::new(0)),
        None,
        Some(url),
    );
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let rows: Vec<Count> = diesel::sql_query(
            "SELECT count(*) AS n FROM pg_indexes \
             WHERE schemaname = 'tenant' AND indexname = 'harvest_audit_log_unexported_idx'",
        )
        .load(&mut conn)
        .await
        .expect("count");
        if rows.into_iter().next().is_some_and(|r| r.n == 1) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the tenant schema must get the index"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let _ = sink;
    cancel.cancel();
    let _ = handle.await;
    uninstall();
    assert_eq!(
        unexported_idx_state(&mut conn).await,
        None,
        "public stays untouched"
    );
}

/// A short session timeout must also cover the drop of an invalid index. The
/// concurrent drop waits for older snapshots like the build does.
#[tokio::test]
async fn a_short_session_timeout_does_not_break_the_invalid_index_repair() {
    let (mut conn, url, _c) = make_conn_any().await;
    create_unexported_idx(&mut conn).await;
    conn.batch_execute(&format!(
        "UPDATE pg_index SET indisvalid = false WHERE indexrelid = '{UNEXPORTED_IDX}'::regclass"
    ))
    .await
    .expect("mark invalid");
    let mut old_txn = diesel_async::AsyncPgConnection::establish(&url)
        .await
        .expect("second session");
    old_txn
        .batch_execute(
            "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM harvest_audit_log;",
        )
        .await
        .expect("open transaction");
    conn.batch_execute("SET statement_timeout = '100ms'")
        .await
        .expect("set timeout");
    let release = async {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        old_txn.batch_execute("COMMIT").await.expect("commit");
    };
    let (built, ()) = tokio::join!(
        autumn_harvest::audit_export::ensure_unexported_index(&mut conn),
        release
    );
    built.expect("ensure");
    conn.batch_execute("RESET statement_timeout")
        .await
        .expect("reset timeout");
    assert_eq!(unexported_idx_state(&mut conn).await, Some(true));
}

/// The pool's default `search_path` is `"$user", public`. The build role can
/// differ from the pool role, so the token must not be copied unresolved.
#[tokio::test]
async fn the_build_resolves_a_user_schema_for_the_pool_role() {
    let _guard = TEST_SERIAL.lock().await;
    let _sink = install(Arc::new(RecordingSink::new(200)), 100);
    let (mut conn, url, _c) = make_conn_any().await;
    // Roles are cluster-wide, so the name is unique per run.
    let role = format!("tu_{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
    conn.batch_execute(&format!(
        "CREATE ROLE {role} LOGIN PASSWORD 'postgres'; \
         CREATE SCHEMA {role} AUTHORIZATION {role}; \
         SET search_path = {role}; {} RESET search_path; \
         GRANT ALL ON ALL TABLES IN SCHEMA {role} TO {role};",
        autumn_harvest::full_migrations_sql()
    ))
    .await
    .expect("role schema");
    // `$user` is the new role for the pool. It is `postgres` for the build.
    let pool_url = url.replacen("//postgres", &format!("//{role}"), 1);
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(pool_url);
    let pool = autumn_harvest::worker::DbPool::builder(manager)
        .max_size(2)
        .build()
        .expect("pool");
    let cancel = tokio_util::sync::CancellationToken::new();
    let handle = autumn_harvest::audit_export::spawn_audit_export_checker_for_shard(
        pool,
        cancel.clone(),
        std::time::Duration::from_millis(20),
        Arc::new(autumn_harvest::telemetry::TelemetryConfig::default()),
        Some(ShardId::new(0)),
        None,
        Some(url),
    );
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let rows: Vec<Count> = diesel::sql_query(format!(
            "SELECT count(*) AS n FROM pg_indexes \
             WHERE schemaname = '{role}' AND indexname = 'harvest_audit_log_unexported_idx'"
        ))
        .load(&mut conn)
        .await
        .expect("count");
        if rows.into_iter().next().is_some_and(|r| r.n == 1) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the pool role's schema must get the index"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    cancel.cancel();
    let _ = handle.await;
    uninstall();
    assert_eq!(
        unexported_idx_state(&mut conn).await,
        None,
        "public stays untouched"
    );
}

/// With `search_path = tenant, public`, a valid `public` index must not hide a
/// missing index on the tenant table that the session actually resolves.
#[tokio::test]
async fn a_valid_index_in_another_schema_does_not_hide_a_missing_one() {
    let (mut conn, _url, _c) = make_conn_any().await;
    conn.batch_execute(&format!(
        "CREATE SCHEMA tenant; SET search_path = tenant; {} RESET search_path;",
        autumn_harvest::full_migrations_sql()
    ))
    .await
    .expect("tenant schema");
    create_unexported_idx(&mut conn).await;
    conn.batch_execute("SET search_path = tenant, public")
        .await
        .expect("search path");
    autumn_harvest::audit_export::ensure_unexported_index(&mut conn)
        .await
        .expect("ensure");
    conn.batch_execute("RESET search_path")
        .await
        .expect("reset");
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let rows: Vec<Count> = diesel::sql_query(
        "SELECT count(*) AS n FROM pg_indexes \
         WHERE schemaname = 'tenant' AND indexname = 'harvest_audit_log_unexported_idx'",
    )
    .load(&mut conn)
    .await
    .expect("count");
    assert_eq!(rows.into_iter().next().map(|r| r.n), Some(1));
}

/// A short session `lock_timeout` must not break the build while a conflicting
/// table lock is held for a moment. The old value comes back afterwards.
#[tokio::test]
async fn a_short_session_lock_timeout_does_not_break_the_build() {
    let (mut conn, url, _c) = make_conn_any().await;
    let mut holder = diesel_async::AsyncPgConnection::establish(&url)
        .await
        .expect("second session");
    holder
        .batch_execute("BEGIN; LOCK TABLE harvest_audit_log IN SHARE ROW EXCLUSIVE MODE;")
        .await
        .expect("hold lock");
    conn.batch_execute("SET lock_timeout = '100ms'")
        .await
        .expect("set timeout");
    let release = async {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        holder.batch_execute("COMMIT").await.expect("commit");
    };
    let (built, ()) = tokio::join!(
        autumn_harvest::audit_export::ensure_unexported_index(&mut conn),
        release
    );
    built.expect("ensure");
    assert_eq!(setting(&mut conn, "lock_timeout").await, "100ms");
    assert_eq!(unexported_idx_state(&mut conn).await, Some(true));
}

/// The arguments of the table-scoped advisory lock, as the exporter takes it.
fn table_lock_args() -> String {
    format!(
        "{}, {}",
        autumn_harvest::audit_export::UNEXPORTED_INDEX_LOCK_CLASS,
        autumn_harvest::audit_export::UNEXPORTED_INDEX_LOCK_OBJECT_SQL
    )
}

/// The lock is per audit table. A build that holds the lock for one tenant
/// schema must not make a build in another tenant schema report lock-busy.
#[tokio::test]
async fn a_build_in_one_tenant_schema_does_not_block_another() {
    let (mut conn, url, _c) = make_conn_any().await;
    conn.batch_execute(&format!(
        "CREATE SCHEMA tenant_a; SET search_path = tenant_a; {m} \
         CREATE SCHEMA tenant_b; SET search_path = tenant_b; {m} RESET search_path;",
        m = autumn_harvest::full_migrations_sql()
    ))
    .await
    .expect("tenant schemas");
    // Session A stands in for a long build on tenant_a.
    let mut holder = diesel_async::AsyncPgConnection::establish(&url)
        .await
        .expect("second session");
    holder
        .batch_execute("SET search_path = tenant_a")
        .await
        .expect("search path");
    #[derive(diesel::QueryableByName)]
    struct Locked {
        #[diesel(sql_type = diesel::sql_types::Bool)]
        got: bool,
    }
    let key = table_lock_args();
    let got: Vec<Locked> = diesel::sql_query(format!("SELECT pg_try_advisory_lock({key}) AS got"))
        .load(&mut holder)
        .await
        .expect("lock");
    assert!(got.into_iter().next().is_some_and(|row| row.got));
    // Session B builds for tenant_b while tenant_a's lock is held.
    conn.batch_execute("SET search_path = tenant_b")
        .await
        .expect("search path");
    let outcome = autumn_harvest::audit_export::ensure_unexported_index(&mut conn)
        .await
        .expect("ensure");
    assert_eq!(
        outcome,
        autumn_harvest::audit_export::UnexportedIndexOutcome::Ready
    );
    conn.batch_execute("RESET search_path")
        .await
        .expect("reset");
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let rows: Vec<Count> = diesel::sql_query(
        "SELECT count(*) AS n FROM pg_indexes \
         WHERE schemaname = 'tenant_b' AND indexname = 'harvest_audit_log_unexported_idx'",
    )
    .load(&mut conn)
    .await
    .expect("count");
    assert_eq!(rows.into_iter().next().map(|r| r.n), Some(1));
}

/// With `search_path = tenant, public`, the migration must act on the schema
/// that holds the session's audit table. A valid index in `public` is another
/// table's index, and its cursor table is not the one the migration checked.
#[tokio::test]
async fn the_lazy_migration_leaves_another_schemas_index_alone() {
    let (mut conn, _url, _c) = make_conn_any().await;
    conn.batch_execute(&format!(
        "CREATE SCHEMA tenant; SET search_path = tenant; {} RESET search_path;",
        autumn_harvest::full_migrations_sql()
    ))
    .await
    .expect("tenant schema");
    // `public` has an index that its own export cursor justifies.
    create_unexported_idx(&mut conn).await;
    conn.batch_execute("SET search_path = tenant, public")
        .await
        .expect("search path");
    conn.batch_execute(LAZY_IDX_MIGRATION)
        .await
        .expect("migration");
    conn.batch_execute("RESET search_path")
        .await
        .expect("reset");
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        n: i64,
    }
    let rows: Vec<Count> = diesel::sql_query(
        "SELECT count(*) AS n FROM pg_indexes \
         WHERE schemaname = 'public' AND indexname = 'harvest_audit_log_unexported_idx'",
    )
    .load(&mut conn)
    .await
    .expect("count");
    assert_eq!(
        rows.into_iter().next().map(|r| r.n),
        Some(1),
        "the migration must not drop the index of another schema"
    );
}
