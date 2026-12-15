//! Destruction of the write ledger digest key on `SQLite` (issue #3075).
//!
//! This is the twin of the Postgres suite
//! `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests/erasure.rs`.
//! [`SqliteRuntime::erase_workflow_payloads`] destroys the key of each run
//! that it erases. [`SqliteRuntime::destroy_write_ledger_key`] gives the same
//! step on its own. Each ledger row stays as it is, so the keyed chain still
//! verifies, and nobody can recompute an old digest (R29).

use std::sync::{Arc, Mutex};

use autumn_harvest::audit_chain::{AuditChainKey, GENESIS};
use autumn_harvest::audit_export::{SinkAttempt, SinkFuture};
use autumn_harvest::completion_callback::CallbackSecret;
use autumn_harvest::ledger_digest::{DigestRole, LedgerKey, LedgerRoot, SealedLedgerKey};
use autumn_harvest::retention::SummaryPolicy;
use autumn_harvest::time::Timestamp;
use autumn_harvest::types::ExecutionId;
use autumn_harvest::write_ledger::{
    LedgerCode, LedgerKeyPlan, LedgerPosition, NoDigest, ROLE_TOOL_ARGS, ROLE_TOOL_RESULT,
    StoredLedgerKey, WriteLedgerBatch, WriteLedgerExport, WriteLedgerRecord, WriteLedgerSink,
    ledger_link, plan_key,
};
use autumn_harvest_sqlite::write_ledger::{entries_of, insert_key, load_key};
use autumn_harvest_sqlite::{PurgePolicy, SqliteRuntime};
use rusqlite::Connection;
use serde_json::json;

use super::writer::{CALL_RESULT, ROOT, config, key_rows, run, runtime};

/// The workflow of each test: two digested calls.
const WORKFLOW: &str = "wl_two_calls";

/// A sink that keeps each record it gets.
#[derive(Default)]
struct Keep(Mutex<Vec<WriteLedgerRecord>>);

impl WriteLedgerSink for Keep {
    fn deliver<'a>(&'a self, batch: &'a WriteLedgerBatch<'a>) -> SinkFuture<'a> {
        self.0
            .lock()
            .expect("lock")
            .extend_from_slice(batch.records);
        Box::pin(async { SinkAttempt::success(204) })
    }
}

fn chain_key() -> AuditChainKey {
    AuditChainKey::new(vec![9_u8; 32]).expect("a chain key")
}

/// An export to `sink` under [`chain_key`].
fn export(sink: &Arc<Keep>) -> WriteLedgerExport {
    WriteLedgerExport::new(
        Arc::clone(sink) as Arc<dyn WriteLedgerSink>,
        CallbackSecret::new(b"ledger-signing-secret".to_vec()),
        chain_key(),
    )
    .expect("an export")
}

/// The count of key rows that still hold key material.
fn sealed_keys(conn: &Connection) -> i64 {
    conn.query_row(
        "SELECT count(*) FROM harvest_write_ledger_keys WHERE sealed_key IS NOT NULL",
        [],
        |row| row.get(0),
    )
    .expect("count the sealed keys")
}

/// Destroy the key of `exec` through the runtime of `path`.
fn destroy(path: &std::path::Path, exec: ExecutionId) -> bool {
    let rt = SqliteRuntime::open(path).expect("open");
    rt.destroy_write_ledger_key(exec).expect("destroy the key")
}

/// The acceptance case of issue #3075 on this backend. The key-destroy
/// operation deletes the key of the run. It leaves a marker with no key
/// material, and no ledger row changes.
#[tokio::test]
async fn erasure_destroys_the_digest_key() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("wl.sqlite3");
    let (exec, _) = run(&path, WORKFLOW, Some(config())).await;
    let conn = Connection::open(&path).expect("connect");
    let before = entries_of(&conn, exec).expect("read");
    assert_eq!(before.len(), 2, "{before:?}");
    assert_eq!(sealed_keys(&conn), 1);

    assert!(destroy(&path, exec), "a live key is deleted");
    assert_eq!(
        load_key(&conn, exec).expect("load"),
        Some(StoredLedgerKey::Destroyed),
        "the key is destroyed"
    );
    assert_eq!(sealed_keys(&conn), 0, "no key material stays");
    assert_eq!(key_rows(&conn), 1, "the marker stays");
    assert_eq!(
        entries_of(&conn, exec).expect("read"),
        before,
        "the destroy changes no ledger row"
    );

    // The marker refuses a fresh key, and a second destroy is a no-op.
    let root = LedgerRoot::from_bytes(&ROOT).expect("a root");
    let sealed = LedgerKey::generate().seal(&root, exec);
    let root_id = LedgerCode::new("root-1").expect("a code");
    assert!(
        !insert_key(&conn, exec, &root_id, &sealed).expect("insert"),
        "a destroyed key is never recreated"
    );
    assert!(!destroy(&path, exec), "a second destroy finds no key");
    assert_eq!(
        load_key(&conn, exec).expect("load"),
        Some(StoredLedgerKey::Destroyed)
    );
    assert_eq!(entries_of(&conn, exec).expect("read"), before);
}

/// The chain covers ledger rows only, and the destroy changes none. So the
/// chain verifies after it, and the stream goes on with no gap.
#[tokio::test]
async fn the_keyed_chain_verifies_after_erasure() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("wl.sqlite3");
    let sink = Arc::new(Keep::default());
    let (erased, _) = run(&path, WORKFLOW, Some(config())).await;
    let mut rt = runtime(&path, Some(config().with_export(export(&sink))));
    assert_eq!(rt.export_write_ledger_once().await.expect("export"), 2);
    let conn = Connection::open(&path).expect("connect");
    let stamped = entries_of(&conn, erased).expect("read");

    assert!(rt.destroy_write_ledger_key(erased).expect("destroy"));
    assert_eq!(
        entries_of(&conn, erased).expect("read"),
        stamped,
        "the destroy changes no stamped row"
    );
    let keys = [chain_key().secret().clone()];
    let report = rt.verify_write_ledger_chain(&keys, None).expect("verify");
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 2);
    drop(rt);

    // A later run streams on from the same chain.
    let (later, _) = run(&path, WORKFLOW, Some(config())).await;
    assert_ne!(later, erased);
    let mut rt = runtime(&path, Some(config().with_export(export(&sink))));
    assert_eq!(rt.export_write_ledger_once().await.expect("export"), 2);
    let report = rt.verify_write_ledger_chain(&keys, None).expect("verify");
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 4);

    // A receiver recomputes each link from the delivered records alone.
    let records = sink.0.lock().expect("lock").clone();
    assert_eq!(records.len(), 4);
    let mut prev = GENESIS;
    for record in &records {
        record.check().expect("a valid record");
        let stamp = record.stamp();
        assert_eq!(stamp.chain_prev, prev);
        let position = LedgerPosition {
            stream_id: &stamp.stream_id,
            shard: stamp.shard,
            seq: stamp.seq,
        };
        let link =
            ledger_link(chain_key().secret(), &prev, position, record.entry()).expect("a link");
        assert_eq!(link, stamp.chain_hash);
        prev = stamp.chain_hash;
    }
}

/// After the destroy no key can reproduce an old digest. The sealed key is
/// gone, so the root alone unseals nothing. A later attempt of the run gets
/// no key, so it records no digest.
#[tokio::test]
async fn old_digests_match_no_recomputation_after_erasure() {
    use sha2::Digest as _;

    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("wl.sqlite3");
    let (exec, _) = run(&path, WORKFLOW, Some(config())).await;
    let conn = Connection::open(&path).expect("connect");
    let rows = entries_of(&conn, exec).expect("read");
    let args = json!({"to": "alice"}).to_string();
    let input = rows[0].entry.input_digest.expect("an input digest");
    let output = rows[0].entry.output_digest.expect("an output digest");
    let args_role = DigestRole::new(ROLE_TOOL_ARGS).expect("a role");
    let result_role = DigestRole::new(ROLE_TOOL_RESULT).expect("a role");
    let root = LedgerRoot::from_bytes(&ROOT).expect("a root");
    let Some(StoredLedgerKey::Live { sealed, .. }) = load_key(&conn, exec).expect("load") else {
        panic!("a run that digests a value has a live key");
    };
    let before = sealed.unseal(&root, exec);
    assert!(
        before.matches(args_role, args.as_bytes(), &input),
        "the live key tests a guess before the destroy"
    );

    assert!(destroy(&path, exec));
    drop(before);

    let stored = load_key(&conn, exec).expect("load");
    assert_eq!(stored, Some(StoredLedgerKey::Destroyed));
    assert!(
        matches!(
            plan_key(&config(), exec, stored),
            LedgerKeyPlan::NoDigest(NoDigest::Destroyed)
        ),
        "a later attempt of the run records no digest"
    );

    // The root with any guessed sealed bytes, or a fresh key, matches no
    // old digest. A plain SHA-256 of the value is not the digest either.
    let guesses = [
        SealedLedgerKey::from_bytes(&[0_u8; 32])
            .expect("32 bytes")
            .unseal(&root, exec),
        LedgerKey::generate(),
    ];
    for guess in &guesses {
        assert!(!guess.matches(args_role, args.as_bytes(), &input));
        assert!(!guess.matches(result_role, CALL_RESULT.as_bytes(), &output));
    }
    let plain = sha2::Sha256::digest(args.as_bytes());
    assert_ne!(input.as_bytes().as_slice(), plain.as_slice());
    assert_eq!(sealed_keys(&conn), 0);
}

/// A run with no key gets the marker too, so a late insert cannot add one.
#[test]
fn the_destroy_marks_a_run_with_no_key() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("wl.sqlite3");
    let unkeyed = ExecutionId::new();
    assert!(!destroy(&path, unkeyed));
    let conn = Connection::open(&path).expect("connect");
    assert_eq!(
        load_key(&conn, unkeyed).expect("load"),
        Some(StoredLedgerKey::Destroyed)
    );
}

/// A retention purge deletes the key with the run, as on Postgres. Each
/// ledger row stays as it is.
#[tokio::test]
async fn retention_deletes_the_write_ledger_key_with_the_run() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("wl.sqlite3");
    let (exec, _) = run(&path, WORKFLOW, Some(config())).await;
    let conn = Connection::open(&path).expect("connect");
    assert_eq!(key_rows(&conn), 1);

    let mut rt = SqliteRuntime::open(&path).expect("open");
    let later = Timestamp::now() + autumn_harvest::time::days(2);
    let removed = rt
        .purge_terminal_as_of(later, std::time::Duration::from_secs(3_600))
        .expect("purge");
    assert_eq!(removed, 1);
    assert_eq!(load_key(&conn, exec).expect("load"), None, "the key goes");
    assert_eq!(key_rows(&conn), 0);
    assert_eq!(
        entries_of(&conn, exec).expect("read").len(),
        2,
        "retention changes no ledger row"
    );
}

/// An erasure destroys the digest key of the run and leaves a marker, as
/// the Postgres erasure does. No ledger row changes.
#[tokio::test]
async fn an_erasure_destroys_the_digest_key_of_the_run() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("wl.sqlite3");
    let (exec, _) = run(&path, WORKFLOW, Some(config())).await;
    let conn = Connection::open(&path).expect("connect");
    let before = entries_of(&conn, exec).expect("read");
    assert_eq!(sealed_keys(&conn), 1);

    let mut rt = runtime(&path, Some(config()));
    rt.erase_workflow_payloads(exec, "dsr").expect("erase");
    assert_eq!(
        load_key(&conn, exec).expect("load"),
        Some(StoredLedgerKey::Destroyed),
        "the erasure destroys the key"
    );
    assert_eq!(sealed_keys(&conn), 0, "no key material stays");
    assert_eq!(key_rows(&conn), 1, "the marker stays");
    assert_eq!(
        entries_of(&conn, exec).expect("read"),
        before,
        "the erasure changes no ledger row"
    );
    rt.erase_workflow_payloads(exec, "dsr")
        .expect("erase again");
    assert_eq!(key_rows(&conn), 1, "a second erasure adds no row");
}

/// A key that outlives the purge of its run is data to erase. The run row
/// is gone, so no attempt can add a key, and the erasure leaves no marker.
#[tokio::test]
async fn a_summary_erasure_deletes_a_stray_key_and_leaves_no_marker() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("wl.sqlite3");
    let (exec, _) = run(&path, WORKFLOW, Some(config())).await;
    let mut rt = runtime(&path, Some(config()));
    let policy = PurgePolicy::new()
        .max_age(std::time::Duration::from_hours(24))
        .summary(SummaryPolicy::for_days(30));
    let later = Timestamp::now() + jiff::SignedDuration::from_hours(48);
    let report = rt.purge_with_as_of(later, &policy).expect("purge");
    assert_eq!(report.summarized, 1, "the purge keeps a summary");
    let conn = Connection::open(&path).expect("connect");
    assert_eq!(key_rows(&conn), 0, "the purge deletes the key");

    let root = LedgerRoot::from_bytes(&ROOT).expect("a root");
    let sealed = LedgerKey::generate().seal(&root, exec);
    let root_id = LedgerCode::new("root-1").expect("a code");
    assert!(insert_key(&conn, exec, &root_id, &sealed).expect("insert"));

    let outcome = rt.erase_workflow_payloads(exec, "dsr").expect("erase");
    assert!(outcome.summary_scrubbed);
    assert_eq!(load_key(&conn, exec).expect("load"), None, "no marker");
    assert_eq!(key_rows(&conn), 0);
}
