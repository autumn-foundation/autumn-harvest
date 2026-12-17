//! The audit export on `SQLite` (issue #953).
//!
//! It is the twin of the Postgres suites `audit_export_tests.rs` and
//! `audit_chain_tests.rs`. Each case keeps the Postgres name where one
//! exists. One file is one shard, so each case exports shard 0.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::audit_chain::{AuditChainKey, link};
use autumn_harvest::audit_export::{
    AuditBatch, AuditExportRecord, AuditExportRuntimeConfig, AuditSink, ClaimedBatch,
    DecommissionOutcome, ExportBackoff, ExportOutcome, ReactivateOutcome, RewindOutcome,
    RewindRequest, SinkAttempt, SinkFuture,
};
use autumn_harvest::audit_export::{OP_AUDIT_EXPORT_DECOMMISSION, OP_AUDIT_EXPORT_REACTIVATE};
use autumn_harvest::completion_callback::CallbackSecret;
use autumn_harvest_sqlite::audit_export::{
    self, FILE_SHARD, decommission_cursor_locked, reactivate_cursor_locked,
    redrive_recovery_counts, redrive_window_truncated, rewind_cursor_locked,
};
use autumn_harvest_sqlite::{NewAuditRow, SqliteAuthStore};
use jiff::{SignedDuration, Timestamp};
use rusqlite::Connection;

/// A sink that keeps each batch body it receives.
#[derive(Default)]
struct Keep(Mutex<Vec<Vec<AuditExportRecord>>>);

impl AuditSink for Keep {
    fn deliver<'a>(&'a self, batch: &'a AuditBatch<'a>) -> SinkFuture<'a> {
        self.0.lock().expect("lock").push(batch.records.to_vec());
        Box::pin(async { SinkAttempt::success(200) })
    }
}

/// An export config with `batch_size`, a 60 s lease and no chain.
fn config(batch_size: i64) -> AuditExportRuntimeConfig {
    AuditExportRuntimeConfig {
        sink: Arc::new(Keep::default()),
        secret: CallbackSecret::new(b"audit".to_vec()),
        batch_size,
        backoff: ExportBackoff::default(),
        lease: Duration::from_secs(60),
        chain_key: None,
    }
}

/// A store on a file in a temp directory, and the path of the file.
fn store() -> (tempfile::TempDir, std::path::PathBuf, SqliteAuthStore) {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("harvest.sqlite3");
    let store = SqliteAuthStore::open(&path).expect("open");
    (dir, path, store)
}

/// A base time with microsecond precision.
fn base() -> Timestamp {
    "2026-12-01T10:00:00.123456Z".parse().expect("a time")
}

/// The time `seconds` after [`base`].
fn at(seconds: i64) -> Timestamp {
    base() + SignedDuration::from_secs(seconds)
}

/// One audit row of `operation` at `occurred_at`.
const fn row(operation: &str, occurred_at: Timestamp) -> NewAuditRow<'_> {
    NewAuditRow {
        occurred_at,
        actor: "ops@example.com",
        operation,
        target_type: "workflow",
        target_id: Some("wf-1"),
        route_or_command: "POST /workflows/{id}/cancel",
        request_id: Some("req-1"),
        idempotency_key: None,
        status: "succeeded",
        error_summary: None,
        shard_id: Some(0),
        source: "api",
    }
}

/// Insert `count` rows, one second apart from `at(0)`.
fn insert_rows(store: &SqliteAuthStore, count: i64) {
    for n in 0..count {
        store
            .insert_audit(&row("workflow.cancel", at(n)))
            .expect("insert");
    }
}

/// The `export_seq` of each row, oldest first.
fn export_seqs(path: &std::path::Path) -> Vec<Option<i64>> {
    let conn = Connection::open(path).expect("connect");
    let mut stmt = conn
        .prepare("SELECT export_seq FROM harvest_audit_log ORDER BY occurred_at_us, id")
        .expect("prepare");
    stmt.query_map([], |r| r.get(0))
        .expect("query")
        .collect::<Result<_, _>>()
        .expect("rows")
}

/// The seqs of a claim.
fn seqs(claim: &ClaimedBatch) -> Vec<i64> {
    claim.records.iter().map(|r| r.seq).collect()
}

/// Claim at `now`, and expect a batch.
fn claim(store: &SqliteAuthStore, cfg: &AuditExportRuntimeConfig, now: Timestamp) -> ClaimedBatch {
    store
        .claim_audit_export(FILE_SHARD, cfg, now)
        .expect("claim")
        .expect("a batch")
}

/// Acknowledge `claim` at `now`.
fn ack(store: &SqliteAuthStore, claim: &ClaimedBatch, now: Timestamp) -> bool {
    let through_seq = claim.records.last().map_or(0, |r| r.seq);
    store
        .apply_audit_export(
            claim,
            &ExportOutcome::Advance {
                through_seq,
                status: 200,
            },
            now,
        )
        .expect("apply")
}

/// Export every row, one batch of `count`, acknowledged at `now`.
fn export_all(store: &SqliteAuthStore, count: i64, now: Timestamp) {
    let cfg = config(count);
    let claim = claim(store, &cfg, now);
    assert!(ack(store, &claim, now));
}

/// With no exporter, no row gets a seq and no cursor exists.
#[test]
fn unconfigured_export_never_touches_anything() {
    let (_dir, path, store) = store();
    insert_rows(&store, 3);
    assert_eq!(export_seqs(&path), vec![None, None, None]);
    assert_eq!(
        store
            .audit_export_status(FILE_SHARD, at(10))
            .expect("status"),
        None
    );
    let (pending, lag) = store.audit_pending_and_lag(0, at(10)).expect("lag");
    assert_eq!(pending, 3);
    assert!((lag - 10.0).abs() < 0.001, "lag {lag}");
}

/// Each claim stamps the next dense seqs, oldest row first.
#[test]
fn every_record_is_exported_with_a_dense_monotonic_sequence() {
    let (_dir, path, store) = store();
    insert_rows(&store, 5);
    let cfg = config(2);
    let mut seen = Vec::new();
    let now = at(100);
    while let Some(batch) = store
        .claim_audit_export(FILE_SHARD, &cfg, now)
        .expect("claim")
    {
        assert_eq!(batch.shard, FILE_SHARD);
        seen.extend(seqs(&batch));
        assert!(ack(&store, &batch, now));
    }
    assert_eq!(seen, vec![1, 2, 3, 4, 5]);
    assert_eq!(
        export_seqs(&path),
        vec![Some(1), Some(2), Some(3), Some(4), Some(5)]
    );
}

/// The record carries the shard it was read from and the row's own shard.
#[test]
fn the_exported_record_carries_both_the_source_shard_and_the_rows_own_shard_id() {
    let (_dir, _path, store) = store();
    store
        .insert_audit(&NewAuditRow {
            shard_id: Some(7),
            ..row("workflow.cancel", at(0))
        })
        .expect("insert");
    let batch = claim(&store, &config(10), at(1));
    let record = &batch.records[0];
    assert_eq!(record.shard, FILE_SHARD);
    assert_eq!(record.shard_id, Some(7));
    assert_eq!(record.occurred_at, at(0));
    assert_eq!(record.actor, "ops@example.com");
    assert_eq!(record.target_id.as_deref(), Some("wf-1"));
    assert_eq!(record.chain_hash, None);
}

/// A failed delivery holds the cursor, and the next claim sends the same
/// batch after the backoff.
#[test]
fn a_failing_sink_never_advances_the_cursor() {
    let (_dir, _path, store) = store();
    insert_rows(&store, 2);
    let cfg = config(10);
    let first = claim(&store, &cfg, at(10));
    let retry_at = at(20);
    let applied = store
        .apply_audit_export(
            &first,
            &ExportOutcome::Backoff {
                next_attempt_at: retry_at,
                last_status: Some(503),
                last_error: None,
                consecutive_failures: 1,
            },
            at(11),
        )
        .expect("apply");
    assert!(applied);
    let status = store
        .audit_export_status(FILE_SHARD, at(12))
        .expect("status")
        .expect("a cursor");
    assert_eq!(status.cursor_seq, 0);
    assert_eq!(status.delivery_state, "BACKOFF");
    assert_eq!(status.consecutive_failures, 1);
    assert_eq!(status.last_status, Some(503));
    assert!(
        store
            .claim_audit_export(FILE_SHARD, &cfg, at(15))
            .expect("claim")
            .is_none(),
        "a shard in backoff is not due"
    );
    let again = claim(&store, &cfg, retry_at);
    assert_eq!(again.records, first.records);
    assert_eq!(again.consecutive_failures, 1);
}

/// A live lease blocks a second claim until it ends.
#[test]
fn a_live_lease_blocks_a_second_claim_until_it_expires() {
    let (_dir, _path, store) = store();
    insert_rows(&store, 1);
    let cfg = config(10);
    let first = claim(&store, &cfg, at(10));
    assert_eq!(first.lease_until, at(70));
    assert!(
        store
            .claim_audit_export(FILE_SHARD, &cfg, at(30))
            .expect("claim")
            .is_none()
    );
    let second = claim(&store, &cfg, at(71));
    assert_eq!(second.claim_epoch, first.claim_epoch + 1);
    assert_eq!(second.records, first.records);
}

/// A claim whose lease ran out cannot acknowledge over a newer claim.
#[test]
fn a_stale_claim_cannot_acknowledge_over_a_fresher_one() {
    let (_dir, _path, store) = store();
    insert_rows(&store, 1);
    let cfg = config(10);
    let stale = claim(&store, &cfg, at(10));
    let fresh = claim(&store, &cfg, at(71));
    assert!(!ack(&store, &stale, at(72)));
    assert!(ack(&store, &fresh, at(72)));
}

/// A row written after a claim takes a later seq on the next claim.
#[test]
fn records_committed_after_a_batch_are_never_skipped() {
    let (_dir, _path, store) = store();
    insert_rows(&store, 2);
    let cfg = config(10);
    let first = claim(&store, &cfg, at(10));
    assert_eq!(seqs(&first), vec![1, 2]);
    assert!(ack(&store, &first, at(10)));
    // An older time, written later: it still gets the next seq.
    store
        .insert_audit(&row("workflow.terminate", at(-50)))
        .expect("insert");
    let second = claim(&store, &cfg, at(11));
    assert_eq!(seqs(&second), vec![3]);
    assert_eq!(second.records[0].operation, "workflow.terminate");
}

/// A redrive sends the same bytes again.
#[test]
fn redrive_re_exports_byte_identical_records() {
    let (_dir, _path, store) = store();
    insert_rows(&store, 3);
    let cfg = config(10);
    let first = claim(&store, &cfg, at(10));
    assert!(ack(&store, &first, at(10)));
    let outcome = store
        .write_tx(|conn| rewind_cursor_locked(conn, FILE_SHARD, RewindRequest::Seq(0), at(11)))
        .expect("rewind");
    assert_eq!(outcome, RewindOutcome::Rewound { from: 3, to: 0 });
    let again = claim(&store, &cfg, at(12));
    assert_eq!(again.records, first.records);
    assert_eq!(
        autumn_harvest::audit_export::serialize_batch(&again.records).expect("body"),
        autumn_harvest::audit_export::serialize_batch(&first.records).expect("body"),
    );
}

/// A cursor never moves forward, and a shard with no cursor is refused.
#[test]
fn redrive_refuses_to_move_the_cursor_forward() {
    let (_dir, _path, store) = store();
    let none = store
        .write_tx(|conn| rewind_cursor_locked(conn, FILE_SHARD, RewindRequest::Seq(0), at(1)))
        .expect("rewind");
    assert_eq!(none, RewindOutcome::NotConfigured);
    insert_rows(&store, 3);
    export_all(&store, 3, at(10));
    let forward = store
        .write_tx(|conn| rewind_cursor_locked(conn, FILE_SHARD, RewindRequest::Seq(5), at(11)))
        .expect("rewind");
    assert_eq!(
        forward,
        RewindOutcome::NoOp {
            cursor: 3,
            requested: 5
        }
    );
}

/// A `before` redrive rewinds to the lowest seq at or after the instant.
#[test]
fn redrive_by_timestamp_re_exports_from_that_instant() {
    let (_dir, _path, store) = store();
    insert_rows(&store, 4);
    export_all(&store, 4, at(10));
    let outcome = store
        .write_tx(|conn| {
            rewind_cursor_locked(conn, FILE_SHARD, RewindRequest::Before(at(2)), at(11))
        })
        .expect("rewind");
    assert_eq!(outcome, RewindOutcome::Rewound { from: 4, to: 2 });
    let again = claim(&store, &config(10), at(12));
    assert_eq!(seqs(&again), vec![3, 4]);
    let future = store
        .write_tx(|conn| {
            rewind_cursor_locked(conn, FILE_SHARD, RewindRequest::Before(at(500)), at(13))
        })
        .expect("rewind");
    assert!(matches!(future, RewindOutcome::NoOp { .. }), "{future:?}");
}

/// A rewind bumps the epoch, so an acknowledgement in flight cannot undo it.
#[test]
fn an_in_flight_acknowledgement_cannot_undo_a_redrive() {
    let (_dir, _path, store) = store();
    insert_rows(&store, 2);
    export_all(&store, 2, at(10));
    insert_rows(&store, 1);
    let in_flight = claim(&store, &config(10), at(20));
    let outcome = store
        .write_tx(|conn| rewind_cursor_locked(conn, FILE_SHARD, RewindRequest::Seq(0), at(21)))
        .expect("rewind");
    assert_eq!(outcome, RewindOutcome::Rewound { from: 2, to: 0 });
    assert!(!ack(&store, &in_flight, at(22)));
    let status = store
        .audit_export_status(FILE_SHARD, at(23))
        .expect("status")
        .expect("a cursor");
    assert_eq!(status.cursor_seq, 0);
}

/// The recovery counts measure what a purge left of the window, and a
/// `before` window that lost a prefix is flagged.
#[test]
fn redrive_recoverable_count_falls_short_when_a_purge_already_removed_part_of_the_window() {
    let (_dir, _path, store) = store();
    insert_rows(&store, 4);
    export_all(&store, 4, at(10));
    // Rows 1 and 2 are older than the cutoff and acknowledged.
    assert_eq!(store.purge_audit_before(at(2)).expect("purge"), 2);
    let (outcome, counts) = store
        .write_tx(|conn| {
            let outcome = rewind_cursor_locked(conn, FILE_SHARD, RewindRequest::Seq(0), at(11))?;
            Ok((outcome, redrive_recovery_counts(conn, outcome)?))
        })
        .expect("rewind");
    assert_eq!(outcome, RewindOutcome::Rewound { from: 4, to: 0 });
    assert_eq!(counts, (2, 2));
    let refused = RewindOutcome::NoOp {
        cursor: 0,
        requested: 0,
    };
    let flags = store
        .write_tx(|conn| {
            Ok((
                redrive_recovery_counts(conn, refused)?,
                redrive_window_truncated(conn, RewindRequest::Before(at(1)), refused)?,
                redrive_window_truncated(conn, RewindRequest::Before(at(2)), refused)?,
                redrive_window_truncated(conn, RewindRequest::Seq(0), refused)?,
                redrive_window_truncated(
                    conn,
                    RewindRequest::Before(at(0)),
                    RewindOutcome::NotConfigured,
                )?,
            ))
        })
        .expect("flags");
    assert_eq!(flags, ((0, 0), true, false, false, false));
}

/// The purge keeps one watermark row, and it never moves back.
#[test]
fn the_purge_watermark_never_moves_backwards() {
    let (_dir, path, store) = store();
    insert_rows(&store, 4);
    export_all(&store, 4, at(10));
    assert_eq!(store.purge_audit_before(at(3)).expect("purge"), 3);
    assert_eq!(store.purge_audit_before(at(1)).expect("purge"), 0);
    let conn = Connection::open(&path).expect("connect");
    let mark: (i64, i64) = conn
        .query_row(
            "SELECT max_purged_occurred_at_us, purged_records FROM harvest_audit_purge_watermark",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .expect("one watermark row");
    assert_eq!(mark, (at(2).as_microsecond(), 3));
}

/// A purge of rows with no seq records no watermark.
#[test]
fn purging_unsequenced_records_leaves_no_watermark() {
    let (_dir, path, store) = store();
    insert_rows(&store, 2);
    assert_eq!(store.purge_audit_before(at(5)).expect("purge"), 2);
    let conn = Connection::open(&path).expect("connect");
    let rows: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM harvest_audit_purge_watermark",
            [],
            |r| r.get(0),
        )
        .expect("count");
    assert_eq!(rows, 0);
}

/// The status reports the cursor, the backlog, the lag and the state.
#[test]
fn export_status_reports_cursor_lag_and_state() {
    let (_dir, _path, store) = store();
    insert_rows(&store, 3);
    let first = claim(&store, &config(2), at(10));
    let delivering = store
        .audit_export_status(FILE_SHARD, at(11))
        .expect("status")
        .expect("a cursor");
    assert_eq!(delivering.delivery_state, "DELIVERING");
    assert_eq!(delivering.last_assigned_seq, 2);
    assert_eq!(delivering.pending_records, 3);
    assert!((delivering.lag_seconds - 11.0).abs() < 0.001);
    assert!(ack(&store, &first, at(12)));
    let idle = store
        .audit_export_status(FILE_SHARD, at(13))
        .expect("status")
        .expect("a cursor");
    assert_eq!(idle.delivery_state, "IDLE");
    assert_eq!(idle.cursor_seq, 2);
    assert_eq!(idle.pending_records, 1);
    assert!((idle.lag_seconds - 11.0).abs() < 0.001);
    assert_eq!(idle.last_status, Some(200));
    assert_eq!(idle.last_delivered_at, Some(at(12)));
}

/// Retention keeps each row that an export still owes.
#[test]
fn retention_never_purges_an_unexported_record() {
    let (_dir, path) = {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("harvest.sqlite3");
        (dir, path)
    };
    let store = SqliteAuthStore::open(&path)
        .expect("open")
        .with_audit_export_configured(true);
    insert_rows(&store, 4);
    // Configured, with no cursor yet: nothing goes.
    assert_eq!(store.purge_audit_before(at(10)).expect("purge"), 0);
    let first = claim(&store, &config(2), at(10));
    assert!(ack(&store, &first, at(10)));
    // Rows 1 and 2 are acknowledged. Rows 3 and 4 have no seq yet.
    assert_eq!(store.purge_audit_before(at(10)).expect("purge"), 2);
    assert_eq!(export_seqs(&path), vec![None, None]);
}

/// The exporter updates the export gate on each turn. A cleared config then
/// ends the protection of a file with no cursor, as `is_configured` does on
/// Postgres. A config that comes back turns it on again.
#[test]
fn retention_follows_the_live_export_gate() {
    let (_dir, _path, store) = store();
    let store = store.with_audit_export_configured(true);
    insert_rows(&store, 4);
    assert_eq!(store.purge_audit_before(at(1)).expect("purge"), 0);
    store.set_audit_export_configured(false);
    assert_eq!(store.purge_audit_before(at(1)).expect("purge"), 1);
    store.set_audit_export_configured(true);
    assert_eq!(store.purge_audit_before(at(3)).expect("purge"), 0);
}

/// With no export, retention purges as before.
#[test]
fn retention_is_unchanged_when_export_is_unconfigured() {
    let (_dir, _path, store) = store();
    insert_rows(&store, 3);
    assert_eq!(store.purge_audit_before(at(2)).expect("purge"), 2);
}

/// A decommission row and a reactivate row survive every purge.
#[test]
fn a_decommission_audit_record_survives_purge_even_on_its_own_now_retired_shard() {
    let (_dir, path, store) = store();
    store
        .insert_audit(&row(OP_AUDIT_EXPORT_DECOMMISSION, at(0)))
        .expect("insert");
    store
        .insert_audit(&row(OP_AUDIT_EXPORT_REACTIVATE, at(1)))
        .expect("insert");
    insert_rows(&store, 1);
    assert_eq!(store.purge_audit_before(at(100)).expect("purge"), 1);
    assert_eq!(export_seqs(&path).len(), 2);
}

/// Decommission and reactivate move the cursor between its two states,
/// and each answers its no-op.
#[test]
fn decommission_and_reactivate_report_each_outcome() {
    let (_dir, _path, store) = store();
    let decommission =
        |now| store.write_tx(|conn| decommission_cursor_locked(conn, FILE_SHARD, now));
    let reactivate = |now| store.write_tx(|conn| reactivate_cursor_locked(conn, FILE_SHARD, now));
    assert_eq!(
        decommission(at(0)).expect("decommission"),
        DecommissionOutcome::NotConfigured
    );
    assert_eq!(
        reactivate(at(0)).expect("reactivate"),
        ReactivateOutcome::NotConfigured
    );
    insert_rows(&store, 1);
    export_all(&store, 1, at(1));
    assert_eq!(
        reactivate(at(2)).expect("reactivate"),
        ReactivateOutcome::AlreadyActive
    );
    assert_eq!(
        decommission(at(3)).expect("decommission"),
        DecommissionOutcome::Retired
    );
    assert_eq!(
        decommission(at(4)).expect("decommission"),
        DecommissionOutcome::AlreadyRetired
    );
    let retired = store
        .audit_export_status(FILE_SHARD, at(5))
        .expect("status")
        .expect("a cursor");
    assert_eq!(retired.delivery_state, "RETIRED");
    assert_eq!(retired.pending_records, 0);
    assert_eq!(
        reactivate(at(6)).expect("reactivate"),
        ReactivateOutcome::Reactivated
    );
}

/// A retired cursor claims nothing, the next tick does not revive it, and
/// a redrive reports it as not configured.
#[test]
fn a_retired_cursor_cannot_be_claimed() {
    let (_dir, _path, store) = store();
    insert_rows(&store, 1);
    export_all(&store, 1, at(1));
    store
        .write_tx(|conn| decommission_cursor_locked(conn, FILE_SHARD, at(2)))
        .expect("decommission");
    insert_rows(&store, 1);
    assert!(
        store
            .claim_audit_export(FILE_SHARD, &config(10), at(3))
            .expect("claim")
            .is_none()
    );
    let status = store
        .audit_export_status(FILE_SHARD, at(4))
        .expect("status")
        .expect("a cursor");
    assert_eq!(status.delivery_state, "RETIRED");
    let redrive = store
        .write_tx(|conn| rewind_cursor_locked(conn, FILE_SHARD, RewindRequest::Seq(0), at(5)))
        .expect("rewind");
    assert_eq!(redrive, RewindOutcome::NotConfigured);
}

/// A decommission bumps the epoch, so a delivery in flight cannot land.
#[test]
fn retiring_a_cursor_invalidates_a_delivery_already_in_flight() {
    let (_dir, _path, store) = store();
    insert_rows(&store, 1);
    let in_flight = claim(&store, &config(10), at(1));
    store
        .write_tx(|conn| decommission_cursor_locked(conn, FILE_SHARD, at(2)))
        .expect("decommission");
    assert!(!ack(&store, &in_flight, at(3)));
}

/// A reactivated cursor continues its seq.
#[test]
fn a_reactivated_cursor_continues_the_sequence_it_left_off_at() {
    let (_dir, _path, store) = store();
    insert_rows(&store, 2);
    export_all(&store, 2, at(1));
    store
        .write_tx(|conn| decommission_cursor_locked(conn, FILE_SHARD, at(2)))
        .expect("decommission");
    assert_eq!(store.purge_audit_before(at(100)).expect("purge"), 2);
    store
        .write_tx(|conn| reactivate_cursor_locked(conn, FILE_SHARD, at(3)))
        .expect("reactivate");
    store
        .insert_audit(&row("workflow.cancel", at(4)))
        .expect("insert");
    let next = claim(&store, &config(10), at(5));
    assert_eq!(seqs(&next), vec![3]);
}

/// A cursor rebuilt after a loss seeds from the highest stamped seq.
#[test]
fn a_recreated_cursor_continues_the_sequence_it_left_off_at() {
    let (_dir, path, store) = store();
    insert_rows(&store, 2);
    export_all(&store, 2, at(1));
    Connection::open(&path)
        .expect("connect")
        .execute("DELETE FROM harvest_audit_export_cursor", [])
        .expect("delete");
    store
        .insert_audit(&row("workflow.cancel", at(4)))
        .expect("insert");
    // The rebuilt cursor sends the stamped rows again, then the new one.
    let next = claim(&store, &config(10), at(5));
    assert_eq!(seqs(&next), vec![1, 2, 3]);
}

/// The guard lets a row take one stamp, and refuses each other change.
#[test]
fn the_audit_row_guard_allows_one_stamp_only() {
    let (_dir, path, store) = store();
    insert_rows(&store, 1);
    export_all(&store, 1, at(1));
    let conn = Connection::open(&path).expect("connect");
    let restamp = conn.execute("UPDATE harvest_audit_log SET export_seq = 9", []);
    assert!(restamp.is_err(), "a second stamp is refused");
    let forge = conn.execute("UPDATE harvest_audit_log SET actor = 'forged'", []);
    assert!(forge.is_err(), "a changed column is refused");
}

/// A file from before the export gains its columns and tables on open.
#[test]
fn a_file_from_before_the_export_gains_its_columns_on_open() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("old.sqlite3");
    {
        let conn = Connection::open(&path).expect("connect");
        conn.execute_batch(
            "CREATE TABLE harvest_audit_log (
                id TEXT PRIMARY KEY, occurred_at_us INTEGER NOT NULL, actor TEXT NOT NULL,
                operation TEXT NOT NULL, target_type TEXT NOT NULL, target_id TEXT,
                route_or_command TEXT NOT NULL, request_id TEXT, idempotency_key TEXT,
                status TEXT NOT NULL CHECK (status IN ('succeeded', 'failed')),
                error_summary TEXT, shard_id INTEGER,
                source TEXT NOT NULL CHECK (source IN ('api', 'cli', 'ui')));
             CREATE TRIGGER harvest_audit_log_immutable_upd
                BEFORE UPDATE ON harvest_audit_log
             BEGIN SELECT RAISE(ABORT, 'harvest_audit_log rows do not change'); END;
             INSERT INTO harvest_audit_log VALUES ('018f0000-0000-7000-8000-000000000001',
                1, 'ops', 'workflow.cancel', 'workflow', NULL, 'r', NULL, NULL,
                'succeeded', NULL, NULL, 'api');",
        )
        .expect("an old file");
    }
    let store = SqliteAuthStore::open(&path).expect("open");
    let batch = claim(&store, &config(10), at(1));
    assert_eq!(seqs(&batch), vec![1]);
}

/// Hex of 32 bytes back into the bytes.
fn unhex(text: &str) -> [u8; 32] {
    let mut out = [0_u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[i * 2..i * 2 + 2], 16).expect("hex");
    }
    out
}

/// With a chain key, each record links to the one before it.
#[test]
fn the_scanner_stamps_the_audit_chain_with_the_configured_key() {
    let (_dir, _path, store) = store();
    let key = AuditChainKey::new(vec![3_u8; 32]).expect("a key");
    let cfg = AuditExportRuntimeConfig {
        chain_key: Some(key.clone()),
        ..config(2)
    };
    insert_rows(&store, 3);
    let mut records = Vec::new();
    while let Some(batch) = store
        .claim_audit_export(FILE_SHARD, &cfg, at(10))
        .expect("claim")
    {
        records.extend(batch.records.clone());
        assert!(ack(&store, &batch, at(10)));
    }
    assert_eq!(records.len(), 3);
    let mut prev = [0_u8; 32];
    let mut newest = None;
    for record in &records {
        let stored_prev = unhex(record.chain_prev.as_deref().expect("a prev"));
        assert_eq!(stored_prev, prev, "seq {}", record.seq);
        assert_eq!(record.chain_newest_before, newest);
        let bare = AuditExportRecord {
            chain_prev: None,
            chain_newest_before: None,
            chain_hash: None,
            ..record.clone()
        };
        let hash = link(key.secret(), &prev, newest, &bare);
        assert_eq!(
            unhex(record.chain_hash.as_deref().expect("a hash")),
            hash,
            "seq {}",
            record.seq
        );
        prev = hash;
        newest = Some(newest.map_or(record.occurred_at, |n: Timestamp| n.max(record.occurred_at)));
    }
}

/// A checkpoint that the key does not accept stops the chain, and a
/// re-anchor starts a new one after the stamped rows.
#[test]
fn a_tampered_checkpoint_stops_the_chain_until_a_reanchor() {
    let (_dir, path, store) = store();
    let key = AuditChainKey::new(vec![3_u8; 32]).expect("a key");
    let cfg = AuditExportRuntimeConfig {
        chain_key: Some(key.clone()),
        ..config(10)
    };
    insert_rows(&store, 1);
    let first = claim(&store, &cfg, at(1));
    assert!(first.records[0].chain_hash.is_some());
    assert!(ack(&store, &first, at(1)));
    Connection::open(&path)
        .expect("connect")
        .execute(
            "UPDATE harvest_audit_export_cursor SET chain_mac = zeroblob(32)",
            [],
        )
        .expect("tamper");
    insert_rows(&store, 1);
    let second = claim(&store, &cfg, at(2));
    assert_eq!(second.records[0].chain_hash, None, "the chain stops");
    assert!(ack(&store, &second, at(2)));
    let checkpoint = store
        .write_tx(|conn| audit_export::reanchor_shard_chain(conn, FILE_SHARD, &key))
        .expect("reanchor")
        .expect("a cursor");
    assert_eq!(checkpoint.start_seq, 3);
    insert_rows(&store, 1);
    let third = claim(&store, &cfg, at(3));
    assert_eq!(seqs(&third), vec![3]);
    assert!(third.records[0].chain_hash.is_some(), "a new chain starts");
}

/// The shared delivery sends the claim to the sink of the installed
/// config, and the apply moves the cursor.
#[tokio::test]
async fn the_shared_delivery_sends_a_signed_batch() {
    let (_dir, _path, store) = store();
    insert_rows(&store, 2);
    let keep = Arc::new(Keep::default());
    let cfg = Arc::new(AuditExportRuntimeConfig {
        sink: keep.clone(),
        ..config(10)
    });
    autumn_harvest::audit_export::set_global_audit_export_config(Some(Arc::clone(&cfg)));
    let now = Timestamp::now();
    let batch = claim(&store, &cfg, now);
    let outcome =
        autumn_harvest::audit_export::deliver_claim(&cfg, &batch, Duration::from_secs(1)).await;
    autumn_harvest::audit_export::set_global_audit_export_config(None);
    assert!(
        matches!(outcome, ExportOutcome::Advance { through_seq: 2, .. }),
        "{outcome:?}"
    );
    assert!(
        store
            .apply_audit_export(&batch, &outcome, Timestamp::now())
            .expect("apply")
    );
    let sent = keep.0.lock().expect("lock").clone();
    assert_eq!(sent, vec![batch.records]);
}

/// Many processes open the store of one new file at once. Each open
/// succeeds, so the column upgrade of one open never fails another.
///
/// The runtime opens a file before its store does, and sets the WAL mode.
/// The test does the same first.
#[test]
fn concurrent_opens_of_a_new_file_all_succeed() {
    const OPENS: usize = 12;
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("control.harvest.db");
    Connection::open(&path)
        .expect("open")
        .execute_batch("PRAGMA journal_mode = WAL;")
        .expect("set the WAL mode");
    let barrier = Arc::new(std::sync::Barrier::new(OPENS));
    let handles: Vec<_> = (0..OPENS)
        .map(|_| {
            let path = path.clone();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                SqliteAuthStore::open(&path).map(drop)
            })
        })
        .collect();
    for handle in handles {
        handle
            .join()
            .expect("join")
            .expect("each concurrent open succeeds");
    }
}
