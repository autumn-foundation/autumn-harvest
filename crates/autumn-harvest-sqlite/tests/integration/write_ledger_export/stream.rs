//! The write ledger export stream on `SQLite` (issue #3074).
//!
//! This is the twin of the Postgres suite
//! `crates/autumn-harvest/tests/integration/write_ledger_export_db_tests/stream.rs`.
//! Each file streams under the shard that it drew at creation. The runtime
//! claims, delivers and applies through
//! [`SqliteRuntime::export_write_ledger_once`].

use std::path::Path;
use std::sync::{Arc, Mutex};

use autumn_harvest::audit_chain::{AuditChainKey, ChainFinding, GENESIS, KnownLink};
use autumn_harvest::audit_export::{ExportBackoff, ExportOutcome, SinkAttempt, SinkFuture};
use autumn_harvest::completion_callback::CallbackSecret;
use autumn_harvest::ledger_digest::{DigestRole, LedgerDigest, LedgerKey, LedgerRoot};
use autumn_harvest::time::Timestamp;
use autumn_harvest::types::{ActivityExecId, ExecutionId};
use autumn_harvest::write_ledger::{
    LEDGER_STREAM, LedgerPosition, LedgerStep, ROLE_TOOL_ARGS, ROLE_TOOL_RESULT, WriteLedgerBatch,
    WriteLedgerConfig, WriteLedgerEntry, WriteLedgerExport, WriteLedgerRecord, WriteLedgerSink,
    ledger_link,
};
use autumn_harvest_sqlite::SqliteRuntime;
use autumn_harvest_sqlite::write_ledger::{
    apply_export_outcome, claim_export_batch, ensure_export_cursor, file_shard, insert_entries,
    verify_export_chain,
};
use rusqlite::Connection;

use super::{at, code, ledger_rows};

/// The payload of each call. No exported byte may hold it.
const ARGS: &[u8] = br#"{"to":"carol@example.com","amount":4200}"#;
/// The tool result of each call.
const RESULT: &[u8] = br#"{"receipt":"carol@example.com"}"#;

/// A sink that keeps each batch and answers with a fixed status.
#[derive(Default)]
struct Capture {
    bodies: Mutex<Vec<Vec<u8>>>,
    records: Mutex<Vec<WriteLedgerRecord>>,
    status: Mutex<u16>,
}

impl Capture {
    fn new(status: u16) -> Arc<Self> {
        Arc::new(Self {
            status: Mutex::new(status),
            ..Self::default()
        })
    }

    fn set_status(&self, status: u16) {
        *self.status.lock().expect("lock") = status;
    }

    fn bodies(&self) -> Vec<Vec<u8>> {
        self.bodies.lock().expect("lock").clone()
    }

    fn records(&self) -> Vec<WriteLedgerRecord> {
        self.records.lock().expect("lock").clone()
    }
}

impl WriteLedgerSink for Capture {
    fn deliver<'a>(&'a self, batch: &'a WriteLedgerBatch<'a>) -> SinkFuture<'a> {
        let status = *self.status.lock().expect("lock");
        self.bodies.lock().expect("lock").push(batch.body.to_vec());
        if (200..300).contains(&status) {
            self.records
                .lock()
                .expect("lock")
                .extend_from_slice(batch.records);
        }
        Box::pin(async move { SinkAttempt::success(status) })
    }
}

fn chain_key(byte: u8) -> AuditChainKey {
    AuditChainKey::new(vec![byte; 32]).expect("a chain key")
}

fn export(sink: Arc<Capture>, key: AuditChainKey, batch_size: i64) -> WriteLedgerExport {
    WriteLedgerExport::new(
        sink,
        CallbackSecret::new(b"ledger-signing-secret".to_vec()),
        key,
    )
    .expect("an export")
    .with_batch_size(batch_size)
    .with_backoff(ExportBackoff {
        initial_interval: std::time::Duration::ZERO,
        backoff_coefficient: 1.0,
        max_interval: std::time::Duration::ZERO,
    })
}

/// A switch with `export`, or with none.
fn config(export: Option<WriteLedgerExport>) -> WriteLedgerConfig {
    let config = WriteLedgerConfig::new(code("root-1"), LedgerRoot::generate());
    match export {
        Some(export) => config.with_export(export),
        None => config,
    }
}

/// A runtime on `path` with the switch set to `config`.
fn runtime(path: &Path, config: WriteLedgerConfig) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).expect("open");
    rt.set_write_ledger(Some(Arc::new(config)));
    rt
}

/// A new file and a connection to it.
fn file() -> (tempfile::TempDir, std::path::PathBuf, Connection) {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("stream.sqlite3");
    drop(SqliteRuntime::open(&path).expect("open"));
    let conn = Connection::open(&path).expect("connect");
    (dir, path, conn)
}

/// A call entry with keyed digests of [`ARGS`] and [`RESULT`].
fn digested_call(key: &LedgerKey) -> WriteLedgerEntry {
    let mut entry = WriteLedgerEntry::new(
        ExecutionId::new(),
        ActivityExecId::new(),
        code("agent_tool_effect"),
        1,
        LedgerStep::Call,
        at(),
    );
    entry.outcome = Some(code("effect"));
    entry.input_digest = Some(key.digest(DigestRole::new(ROLE_TOOL_ARGS).expect("a role"), ARGS));
    entry.output_digest =
        Some(key.digest(DigestRole::new(ROLE_TOOL_RESULT).expect("a role"), RESULT));
    entry
}

fn insert_calls(conn: &Connection, key: &LedgerKey, count: usize) {
    for _ in 0..count {
        insert_entries(conn, &[digested_call(key)]).expect("insert");
    }
}

/// Export until no batch is left. Returns the count of records delivered.
async fn drain(rt: &mut SqliteRuntime) -> usize {
    let mut total = 0;
    for _ in 0..32 {
        let sent = rt.export_write_ledger_once().await.expect("export");
        if sent == 0 {
            return total;
        }
        total += sent;
    }
    panic!("the export did not drain");
}

fn stamped_seqs(conn: &Connection) -> Vec<Option<i64>> {
    let mut stmt = conn
        .prepare(
            "SELECT export_seq FROM harvest_write_ledger ORDER BY export_seq IS NULL, export_seq",
        )
        .expect("prepare");
    stmt.query_map([], |row| row.get(0))
        .expect("query")
        .collect::<Result<_, _>>()
        .expect("seqs")
}

fn verify(
    conn: &Connection,
    keys: &[CallbackSecret],
    known: Option<KnownLink>,
) -> autumn_harvest::audit_chain::ChainReport {
    let shard = file_shard(conn).expect("the shard of the file");
    verify_export_chain(conn, &LEDGER_STREAM, shard, keys, known).expect("verify")
}

/// R29 on `SQLite`: the export carries keyed digests and codes. It carries
/// no payload byte and no plain SHA-256 of a value.
#[tokio::test]
async fn the_export_carries_no_payload_and_no_plain_digest() {
    use sha2::Digest as _;

    let (_dir, path, conn) = file();
    let key = LedgerKey::generate();
    insert_calls(&conn, &key, 2);
    let sink = Capture::new(200);
    let mut rt = runtime(
        &path,
        config(Some(export(Arc::clone(&sink), chain_key(3), 100))),
    );

    assert_eq!(drain(&mut rt).await, 2);
    let bodies = sink.bodies();
    assert_eq!(bodies.len(), 1);
    let body = String::from_utf8(bodies[0].clone()).expect("utf-8");
    for value in [ARGS, RESULT] {
        let plain = LedgerDigest::from_bytes(&sha2::Sha256::digest(value))
            .expect("32 bytes")
            .to_hex();
        assert!(!body.contains(&plain), "the body holds a plain digest");
        assert!(!body.contains(std::str::from_utf8(value).expect("utf-8")));
    }
    assert!(
        !body.contains("carol@example.com"),
        "the body holds a payload"
    );
    let args = DigestRole::new(ROLE_TOOL_ARGS).expect("a role");
    assert!(body.contains(&key.digest(args, ARGS).to_hex()));
    for record in sink.records() {
        record.check().expect("a valid record");
    }
}

/// The seq is dense from 1, each record carries its link, and a receiver
/// with the key recomputes each link from the record alone.
#[tokio::test]
async fn the_claim_stamps_a_dense_seq_and_a_chain_that_verifies() {
    let (_dir, path, conn) = file();
    insert_calls(&conn, &LedgerKey::generate(), 5);
    let sink = Capture::new(200);
    let chain = chain_key(3);
    let mut rt = runtime(
        &path,
        config(Some(export(Arc::clone(&sink), chain.clone(), 2))),
    );

    assert_eq!(drain(&mut rt).await, 5);
    let records = sink.records();
    let seqs: Vec<i64> = records.iter().map(|r| r.stamp().seq).collect();
    assert_eq!(seqs, vec![1, 2, 3, 4, 5]);
    let mut prev = GENESIS;
    for record in &records {
        let stamp = record.stamp();
        assert_eq!(
            stamp.shard,
            rt.write_ledger_shard().expect("a shard"),
            "each record carries the shard of the file"
        );
        assert_eq!(stamp.chain_prev, prev);
        let position = LedgerPosition {
            stream_id: &stamp.stream_id,
            shard: stamp.shard,
            seq: stamp.seq,
        };
        let link = ledger_link(chain.secret(), &prev, position, record.entry()).expect("a link");
        assert_eq!(link, stamp.chain_hash, "the receiver recomputes the link");
        prev = stamp.chain_hash;
    }

    let report = rt
        .verify_write_ledger_chain(&[chain.secret().clone()], None)
        .expect("verify");
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 5);
}

#[tokio::test]
async fn a_deleted_ledger_row_shows_as_a_gap() {
    let (_dir, path, conn) = file();
    insert_calls(&conn, &LedgerKey::generate(), 4);
    let chain = chain_key(3);
    let mut rt = runtime(
        &path,
        config(Some(export(Capture::new(200), chain.clone(), 100))),
    );
    drain(&mut rt).await;

    conn.execute("DELETE FROM harvest_write_ledger WHERE export_seq = 2", [])
        .expect("delete");
    let report = verify(&conn, &[chain.secret().clone()], None);
    assert_eq!(
        report.findings,
        vec![ChainFinding::Gap {
            after_seq: 1,
            before_seq: 3
        }]
    );
}

#[tokio::test]
async fn a_changed_ledger_row_shows_as_a_break() {
    let (_dir, path, conn) = file();
    insert_calls(&conn, &LedgerKey::generate(), 3);
    let chain = chain_key(3);
    let mut rt = runtime(
        &path,
        config(Some(export(Capture::new(200), chain.clone(), 100))),
    );
    drain(&mut rt).await;
    drop(rt);

    // A writer of the file drops the guard and edits a stamped row.
    conn.execute_batch(
        "DROP TRIGGER harvest_write_ledger_stamp_once; \
         UPDATE harvest_write_ledger SET outcome = 'no_effect' WHERE export_seq = 2;",
    )
    .expect("tamper");
    let report = verify(&conn, &[chain.secret().clone()], None);
    assert_eq!(report.findings, vec![ChainFinding::Tampered { seq: 2 }]);
}

/// The links of an earlier claim never change. A later claim, under a
/// rotated key, extends the chain, and the whole chain verifies.
#[tokio::test]
async fn an_old_chain_keeps_its_links_and_still_verifies() {
    let (_dir, path, conn) = file();
    let key = LedgerKey::generate();
    insert_calls(&conn, &key, 3);
    let old_key = chain_key(3);
    let sink = Capture::new(200);
    let mut rt = runtime(
        &path,
        config(Some(export(Arc::clone(&sink), old_key.clone(), 100))),
    );
    drain(&mut rt).await;
    drop(rt);
    let old_records = sink.records();

    insert_calls(&conn, &key, 3);
    let rotated = chain_key(4).with_accepted_key(old_key.clone());
    let later = Capture::new(200);
    let mut rt = runtime(
        &path,
        config(Some(export(Arc::clone(&later), rotated.clone(), 100))),
    );
    drain(&mut rt).await;
    drop(rt);
    let new_records = later.records();
    assert_eq!(
        new_records
            .iter()
            .map(|r| r.stamp().seq)
            .collect::<Vec<_>>(),
        vec![4, 5, 6]
    );
    assert_eq!(
        new_records[0].stamp().chain_prev,
        old_records[2].stamp().chain_hash
    );

    let keys = [rotated.secret().clone(), old_key.secret().clone()];
    let known = KnownLink {
        seq: 3,
        hash: old_records[2].stamp().chain_hash,
    };
    let report = verify(&conn, &keys, Some(known));
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 6);

    // A redrive of the old rows sends the same bytes: the claim never
    // stamps a row twice.
    conn.execute(
        "UPDATE harvest_write_ledger_cursor SET last_acked_seq = 0",
        [],
    )
    .expect("rewind");
    let again = Capture::new(200);
    let mut rt = runtime(
        &path,
        config(Some(export(Arc::clone(&again), rotated, 100))),
    );
    drain(&mut rt).await;
    assert_eq!(&again.records()[..3], &old_records[..]);
}

/// A failed delivery holds the cursor. The next attempt sends the same
/// bytes, and a stale epoch cannot move the cursor.
#[tokio::test]
async fn a_failed_delivery_holds_the_cursor_and_resends_the_same_bytes() {
    let (_dir, path, conn) = file();
    insert_calls(&conn, &LedgerKey::generate(), 2);
    let sink = Capture::new(503);
    let mut rt = runtime(
        &path,
        config(Some(export(Arc::clone(&sink), chain_key(3), 100))),
    );

    assert_eq!(rt.export_write_ledger_once().await.expect("export"), 0);
    assert_eq!(sink.records(), Vec::new());
    sink.set_status(200);
    assert_eq!(rt.export_write_ledger_once().await.expect("export"), 2);
    let bodies = sink.bodies();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0], bodies[1], "a retry sends the same bytes");

    let outcome = ExportOutcome::Advance {
        through_seq: 1,
        status: 200,
    };
    let stale = apply_export_outcome(&conn, &LEDGER_STREAM, 0, 1, &outcome, Timestamp::now())
        .expect("apply");
    assert!(!stale, "a stale epoch moves nothing");
}

/// A checkpoint that no key signed stops the stamp. The rows stay
/// unstamped, so no seq is used. A re-anchor starts a new chain after the
/// stamped rows.
#[tokio::test]
async fn a_bad_checkpoint_stops_the_stamp_until_a_reanchor() {
    let (_dir, path, conn) = file();
    let key = LedgerKey::generate();
    insert_calls(&conn, &key, 2);
    let chain = chain_key(3);
    let mut rt = runtime(
        &path,
        config(Some(export(Capture::new(200), chain.clone(), 100))),
    );
    drain(&mut rt).await;

    conn.execute(
        "UPDATE harvest_write_ledger_cursor SET chain_mac = zeroblob(32)",
        [],
    )
    .expect("tamper");
    insert_calls(&conn, &key, 2);
    assert_eq!(drain(&mut rt).await, 0);
    assert_eq!(stamped_seqs(&conn), vec![Some(1), Some(2), None, None]);

    let checkpoint = rt
        .reanchor_write_ledger_chain()
        .expect("reanchor")
        .expect("a cursor");
    assert_eq!(checkpoint.start_seq, 3);
    assert_eq!(drain(&mut rt).await, 2);
    let report = verify(&conn, &[chain.secret().clone()], None);
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.unchained_prefix, 2);
    assert_eq!(report.checked, 2);
}

/// With the switch on and no export, the runtime stamps nothing and makes
/// no cursor row.
#[tokio::test]
async fn a_switch_with_no_export_stamps_nothing() {
    let (_dir, path, conn) = file();
    insert_calls(&conn, &LedgerKey::generate(), 2);
    let mut rt = runtime(&path, config(None));

    assert_eq!(rt.export_write_ledger_once().await.expect("export"), 0);
    assert!(rt.claim_write_ledger_export().expect("claim").is_none());
    assert!(
        rt.reanchor_write_ledger_chain()
            .expect("reanchor")
            .is_none()
    );
    assert_eq!(stamped_seqs(&conn), vec![None, None]);
    let cursors: i64 = conn
        .query_row(
            "SELECT count(*) FROM harvest_write_ledger_cursor",
            [],
            |r| r.get(0),
        )
        .expect("count");
    assert_eq!(cursors, 0);
    assert_eq!(ledger_rows(&conn), 2);
}

/// The cursor row starts at the stamped high-water mark, so a rebuilt
/// cursor never hands out a used seq. A live lease keeps a second claim out.
#[tokio::test]
async fn the_cursor_is_provisioned_once_and_claims_one_epoch_at_a_time() {
    let (_dir, _path, conn) = file();
    insert_calls(&conn, &LedgerKey::generate(), 1);
    let now = Timestamp::now();
    ensure_export_cursor(&conn, &LEDGER_STREAM, 0, now).expect("cursor");
    ensure_export_cursor(&conn, &LEDGER_STREAM, 0, now).expect("cursor");
    let export = export(Capture::new(200), chain_key(3), 100);
    let claim = claim_export_batch(&conn, &export, &LEDGER_STREAM, 0, now)
        .expect("claim")
        .expect("a batch");
    assert_eq!(claim.claim_epoch, 1);
    assert_eq!(claim.records.len(), 1);
    let second = claim_export_batch(&conn, &export, &LEDGER_STREAM, 0, now).expect("claim");
    assert!(second.is_none());
}

/// Two first ticks race on one file. Shard 0 creates its cursor in an open
/// writer turn. Shard 1 waits for that commit, then creates none. The
/// write lock of the file comes before the read of the insert, so the
/// check and the insert are one step. The Postgres twin needs an advisory
/// lock for this.
#[tokio::test]
async fn two_first_ticks_in_one_file_create_one_cursor() {
    let (_dir, path, conn) = file();
    let now = Timestamp::now();
    conn.execute_batch("BEGIN IMMEDIATE").expect("begin");
    ensure_export_cursor(&conn, &LEDGER_STREAM, 0, now).expect("cursor 0");

    let other = Connection::open(&path).expect("a second connection");
    other
        .busy_timeout(std::time::Duration::from_secs(30))
        .expect("busy timeout");
    let second = std::thread::spawn(move || {
        ensure_export_cursor(&other, &LEDGER_STREAM, 1, now).expect("cursor 1");
    });
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert!(
        !second.is_finished(),
        "the second tick waits for the writer turn of the first"
    );
    conn.execute_batch("COMMIT").expect("commit");
    second.join().expect("the second tick");

    let mut stmt = conn
        .prepare("SELECT shard_id FROM harvest_write_ledger_cursor ORDER BY shard_id")
        .expect("prepare");
    let shards: Vec<i32> = stmt
        .query_map([], |row| row.get(0))
        .expect("query")
        .collect::<Result<_, _>>()
        .expect("cursors");
    assert_eq!(shards, vec![0], "one cursor per file");
}

/// A file can stream under its own stream id, as a fleet tenant file does.
/// The links bind it, so the chain verifies under that id only.
#[tokio::test]
async fn a_file_streams_under_its_own_stream_id() {
    let (_dir, path, conn) = file();
    insert_calls(&conn, &LedgerKey::generate(), 2);
    let sink = Capture::new(200);
    let chain = chain_key(3);
    let mut rt = runtime(
        &path,
        config(Some(export(Arc::clone(&sink), chain.clone(), 100))),
    );
    let own = code("harvest_write_ledger:tenant:acme");
    rt.set_write_ledger_stream(own.clone());
    assert_eq!(rt.write_ledger_stream(), &own);

    assert_eq!(drain(&mut rt).await, 2);
    let records = sink.records();
    assert!(records.iter().all(|r| r.stamp().stream_id == own));
    let keys = [chain.secret().clone()];
    let report = rt.verify_write_ledger_chain(&keys, None).expect("verify");
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 2);
    // The links bind the stream id, so the default id breaks each one.
    let default = verify(&conn, &keys, None);
    assert!(!default.is_intact(), "{default:?}");
}

/// A receiver dedupes on the stream, the shard and the seq. A file that is
/// deleted and created again starts its seq at 1. So it must stream under
/// another shard, or the receiver drops its new records as duplicates.
#[tokio::test]
async fn a_recreated_file_never_reuses_a_record_key() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = dir.path().join("tenant.sqlite3");
    let sink = Capture::new(200);
    let chain = chain_key(3);
    for _ in 0..2 {
        drop(SqliteRuntime::open(&path).expect("open"));
        let conn = Connection::open(&path).expect("connect");
        insert_calls(&conn, &LedgerKey::generate(), 2);
        let mut rt = runtime(
            &path,
            config(Some(export(Arc::clone(&sink), chain.clone(), 100))),
        );
        assert_eq!(drain(&mut rt).await, 2);
        drop(rt);
        drop(conn);
        for suffix in ["", "-wal", "-shm"] {
            let mut name = path.clone().into_os_string();
            name.push(suffix);
            let _ = std::fs::remove_file(name);
        }
    }
    let keys: std::collections::BTreeSet<(String, i32, i64)> = sink
        .records()
        .iter()
        .map(|r| {
            let stamp = r.stamp();
            (stamp.stream_id.as_str().to_owned(), stamp.shard, stamp.seq)
        })
        .collect();
    assert_eq!(keys.len(), 4, "two files sent one key twice: {keys:?}");
}

/// A file with stamped rows that a runtime then streams under another
/// stream id never sends those rows again under the new id. Their links
/// bind the first id, so a receiver could not verify them.
#[tokio::test]
async fn a_second_stream_id_never_resends_the_rows_of_the_first() {
    let (_dir, path, conn) = file();
    insert_calls(&conn, &LedgerKey::generate(), 3);
    let sink = Capture::new(200);
    let chain = chain_key(3);
    let mut rt = runtime(
        &path,
        config(Some(export(Arc::clone(&sink), chain.clone(), 100))),
    );
    assert_eq!(drain(&mut rt).await, 3);

    rt.set_write_ledger_stream(code("harvest_write_ledger:tenant:acme"));
    insert_calls(&conn, &LedgerKey::generate(), 2);
    assert_eq!(drain(&mut rt).await, 0, "no resend under the new id");
    assert_eq!(sink.records().len(), 3);
}

/// Each file draws its own shard once. It never changes, and no statement
/// can rewrite it.
#[test]
fn each_file_draws_its_own_shard_once() {
    let (_dir, path, conn) = file();
    let shard = file_shard(&conn).expect("a shard");
    assert!(shard > 0, "{shard}");
    drop(SqliteRuntime::open(&path).expect("open again"));
    assert_eq!(
        file_shard(&conn).expect("a shard"),
        shard,
        "a reopen keeps it"
    );
    let (_other_dir, _other_path, other) = file();
    assert_ne!(file_shard(&other).expect("a shard"), shard);
    for sql in [
        "UPDATE harvest_write_ledger_file SET shard_id = 7",
        "DELETE FROM harvest_write_ledger_file",
    ] {
        let err = conn.execute(sql, []).expect_err(sql).to_string();
        assert!(err.contains("append-only"), "{err}");
    }
    conn.execute(
        "INSERT OR REPLACE INTO harvest_write_ledger_file (id, shard_id, created_at) \
         VALUES (1, 7, 0)",
        [],
    )
    .expect("the guard skips the insert");
    assert_eq!(file_shard(&conn).expect("a shard"), shard);
}

/// After the old stream id is retired, the new one streams the new rows
/// from the next seq, once an operator re-anchors its chain. It never sends
/// the old rows.
#[tokio::test]
async fn a_retired_stream_hands_the_file_to_the_new_stream_id() {
    let (_dir, path, conn) = file();
    insert_calls(&conn, &LedgerKey::generate(), 3);
    let sink = Capture::new(200);
    let chain = chain_key(3);
    let mut rt = runtime(
        &path,
        config(Some(export(Arc::clone(&sink), chain.clone(), 100))),
    );
    assert_eq!(drain(&mut rt).await, 3);
    let shard = rt.write_ledger_shard().expect("a shard");

    let tenant = code("harvest_write_ledger:tenant:acme");
    rt.set_write_ledger_stream(tenant.clone());
    insert_calls(&conn, &LedgerKey::generate(), 2);
    assert!(
        rt.retire_write_ledger_cursor(&LEDGER_STREAM, shard)
            .expect("retire")
    );
    assert!(
        !rt.retire_write_ledger_cursor(&LEDGER_STREAM, shard)
            .expect("retire again")
    );
    assert_eq!(drain(&mut rt).await, 0, "the new cursor needs a re-anchor");
    rt.reanchor_write_ledger_chain()
        .expect("reanchor")
        .expect("a cursor");
    assert_eq!(drain(&mut rt).await, 2);

    let records = sink.records();
    let tail: Vec<(String, i64)> = records[3..]
        .iter()
        .map(|r| (r.stamp().stream_id.as_str().to_owned(), r.stamp().seq))
        .collect();
    assert_eq!(
        tail,
        vec![
            (tenant.as_str().to_owned(), 4),
            (tenant.as_str().to_owned(), 5)
        ]
    );
    let report = rt
        .verify_write_ledger_chain(&[chain.secret().clone()], None)
        .expect("verify");
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 2);
}

/// A stamped row whose id column no longer parses reads as tampered, as on
/// Postgres. The verifier reports the seq and does not fail.
#[tokio::test]
async fn a_row_with_a_broken_id_shows_as_tampered() {
    let (_dir, path, conn) = file();
    insert_calls(&conn, &LedgerKey::generate(), 3);
    let chain = chain_key(3);
    let mut rt = runtime(
        &path,
        config(Some(export(Capture::new(200), chain.clone(), 100))),
    );
    drain(&mut rt).await;
    drop(rt);

    conn.execute_batch(
        "DROP TRIGGER harvest_write_ledger_stamp_once; \
         UPDATE harvest_write_ledger SET exec_id = 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx' \
         WHERE export_seq = 2;",
    )
    .expect("tamper");
    let report = verify(&conn, &[chain.secret().clone()], None);
    assert!(!report.is_intact(), "{report:?}");
    assert!(
        report
            .findings
            .iter()
            .any(|f| matches!(f, ChainFinding::Tampered { seq: 2 })),
        "{report:?}"
    );
}
