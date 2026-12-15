//! The write ledger export stream on Postgres (issue #3074).
//!
//! The claim gives each row a dense seq and a link of the keyed chain. A
//! sink gets a signed batch, and the apply moves the cursor. The `SQLite`
//! twin is `crates/autumn-harvest-sqlite/tests/integration/write_ledger_export.rs`.

use std::sync::{Arc, Mutex};

use autumn_harvest::audit_chain::{AuditChainKey, ChainFinding, KnownLink};
use autumn_harvest::audit_export::{SinkAttempt, SinkFuture};
use autumn_harvest::completion_callback::CallbackSecret;
use autumn_harvest::ledger_digest::{DigestRole, LedgerKey};
use autumn_harvest::types::{ActivityExecId, ExecutionId};
use autumn_harvest::write_ledger::pg::{
    WriteLedgerStoreError, apply_export_outcome, claim_export_batch, ensure_export_cursor,
    export_once, insert_entries, reanchor_export_chain, retire_export_cursor, verify_export_chain,
};
use autumn_harvest::write_ledger::{
    LEDGER_STREAM, LedgerPosition, LedgerStep, ROLE_TOOL_ARGS, ROLE_TOOL_RESULT, WriteLedgerBatch,
    WriteLedgerConfig, WriteLedgerEntry, WriteLedgerError, WriteLedgerExport, WriteLedgerRecord,
    WriteLedgerSink, ledger_link,
};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};

use super::{at, code, fixture, ledger_rows};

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
    .with_backoff(autumn_harvest::audit_export::ExportBackoff {
        initial_interval: std::time::Duration::ZERO,
        backoff_coefficient: 1.0,
        max_interval: std::time::Duration::ZERO,
    })
}

/// A call entry with keyed digests of [`ARGS`] and [`RESULT`].
fn digested_call(key: &LedgerKey) -> WriteLedgerEntry {
    let execution = ExecutionId::new();
    let mut entry = WriteLedgerEntry::new(
        execution,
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

async fn insert_calls(conn: &mut AsyncPgConnection, key: &LedgerKey, count: usize) {
    for _ in 0..count {
        insert_entries(conn, &[digested_call(key)])
            .await
            .expect("insert");
    }
}

/// Export until no batch is left. Returns the count of records delivered.
async fn drain(conn: &mut AsyncPgConnection, export: &WriteLedgerExport) -> usize {
    let mut total = 0;
    for _ in 0..32 {
        let sent = export_once(conn, export, 0).await.expect("export");
        if sent == 0 {
            return total;
        }
        total += sent;
    }
    panic!("the export did not drain");
}

#[derive(diesel::QueryableByName)]
struct Seq {
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::BigInt>)]
    export_seq: Option<i64>,
}

async fn stamped_seqs(conn: &mut AsyncPgConnection) -> Vec<Option<i64>> {
    diesel::sql_query("SELECT export_seq FROM harvest_write_ledger ORDER BY export_seq NULLS LAST")
        .load::<Seq>(conn)
        .await
        .expect("seqs")
        .into_iter()
        .map(|row| row.export_seq)
        .collect()
}

/// R29 on Postgres: the export carries keyed digests and codes. It carries
/// no payload byte and no plain SHA-256 of a value.
#[tokio::test]
async fn the_export_carries_no_payload_and_no_plain_digest() {
    use sha2::Digest as _;

    let mut f = fixture("wl_stream_r29").await;
    let conn = &mut f.conn;
    let key = LedgerKey::generate();
    insert_calls(conn, &key, 2).await;
    let sink = Capture::new(200);
    let export = export(Arc::clone(&sink), chain_key(3), 100);

    assert_eq!(drain(conn, &export).await, 2);
    let bodies = sink.bodies();
    assert_eq!(bodies.len(), 1);
    let body = String::from_utf8(bodies[0].clone()).expect("utf-8");
    for value in [ARGS, RESULT] {
        let plain =
            autumn_harvest::ledger_digest::LedgerDigest::from_bytes(&sha2::Sha256::digest(value))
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
    let mut f = fixture("wl_stream_chain").await;
    let conn = &mut f.conn;
    let key = LedgerKey::generate();
    insert_calls(conn, &key, 5).await;
    let sink = Capture::new(200);
    let chain = chain_key(3);
    let export = export(Arc::clone(&sink), chain.clone(), 2);

    assert_eq!(drain(conn, &export).await, 5);
    let records = sink.records();
    let seqs: Vec<i64> = records.iter().map(|r| r.stamp().seq).collect();
    assert_eq!(seqs, vec![1, 2, 3, 4, 5]);
    let mut prev = autumn_harvest::audit_chain::GENESIS;
    for record in &records {
        let stamp = record.stamp();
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

    let report = verify_export_chain(conn, &LEDGER_STREAM, 0, &[chain.secret().clone()], None)
        .await
        .expect("verify");
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 5);
}

#[tokio::test]
async fn a_deleted_ledger_row_shows_as_a_gap() {
    let mut f = fixture("wl_stream_gap").await;
    let conn = &mut f.conn;
    insert_calls(conn, &LedgerKey::generate(), 4).await;
    let chain = chain_key(3);
    let export = export(Capture::new(200), chain.clone(), 100);
    drain(conn, &export).await;

    conn.batch_execute("DELETE FROM harvest_write_ledger WHERE export_seq = 2")
        .await
        .expect("delete");
    let report = verify_export_chain(conn, &LEDGER_STREAM, 0, &[chain.secret().clone()], None)
        .await
        .expect("verify");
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
    let mut f = fixture("wl_stream_break").await;
    let conn = &mut f.conn;
    insert_calls(conn, &LedgerKey::generate(), 3).await;
    let chain = chain_key(3);
    let export = export(Capture::new(200), chain.clone(), 100);
    drain(conn, &export).await;

    // A database writer turns the guard off and edits a stamped row.
    conn.batch_execute(
        "ALTER TABLE harvest_write_ledger DISABLE TRIGGER harvest_write_ledger_stamp_once_trg; \
         UPDATE harvest_write_ledger SET outcome = 'no_effect' WHERE export_seq = 2; \
         ALTER TABLE harvest_write_ledger ENABLE TRIGGER harvest_write_ledger_stamp_once_trg;",
    )
    .await
    .expect("tamper");
    let report = verify_export_chain(conn, &LEDGER_STREAM, 0, &[chain.secret().clone()], None)
        .await
        .expect("verify");
    assert_eq!(report.findings, vec![ChainFinding::Tampered { seq: 2 }]);
}

/// The links of an earlier claim never change. A later claim, under a
/// rotated key, extends the chain, and the whole chain verifies.
#[tokio::test]
async fn an_old_chain_keeps_its_links_and_still_verifies() {
    let mut f = fixture("wl_stream_old").await;
    let conn = &mut f.conn;
    let key = LedgerKey::generate();
    insert_calls(conn, &key, 3).await;
    let old_key = chain_key(3);
    let sink = Capture::new(200);
    drain(conn, &export(Arc::clone(&sink), old_key.clone(), 100)).await;
    let old_records = sink.records();

    insert_calls(conn, &key, 3).await;
    let rotated = chain_key(4).with_accepted_key(old_key.clone());
    let later = Capture::new(200);
    drain(conn, &export(Arc::clone(&later), rotated.clone(), 100)).await;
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
    let report = verify_export_chain(conn, &LEDGER_STREAM, 0, &keys, Some(known))
        .await
        .expect("verify");
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 6);

    // A redrive of the old rows sends the same bytes: the claim never
    // stamps a row twice.
    conn.batch_execute("UPDATE harvest_write_ledger_cursor SET last_acked_seq = 0")
        .await
        .expect("rewind");
    let again = Capture::new(200);
    drain(conn, &export(Arc::clone(&again), rotated, 100)).await;
    assert_eq!(&again.records()[..3], &old_records[..]);
}

/// A failed delivery holds the cursor. The next attempt sends the same
/// bytes, and a stale epoch cannot move the cursor.
#[tokio::test]
async fn a_failed_delivery_holds_the_cursor_and_resends_the_same_bytes() {
    let mut f = fixture("wl_stream_retry").await;
    let conn = &mut f.conn;
    insert_calls(conn, &LedgerKey::generate(), 2).await;
    let sink = Capture::new(503);
    let export = export(Arc::clone(&sink), chain_key(3), 100);

    assert_eq!(export_once(conn, &export, 0).await.expect("export"), 0);
    assert_eq!(sink.records(), Vec::new());
    sink.set_status(200);
    assert_eq!(export_once(conn, &export, 0).await.expect("export"), 2);
    let bodies = sink.bodies();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0], bodies[1], "a retry sends the same bytes");

    let outcome = autumn_harvest::audit_export::ExportOutcome::Advance {
        through_seq: 1,
        status: 200,
    };
    let stale = apply_export_outcome(conn, &LEDGER_STREAM, 0, 1, &outcome, at())
        .await
        .expect("apply");
    assert!(!stale, "a stale epoch moves nothing");
}

/// A checkpoint that no key signed stops the stamp. The rows stay
/// unstamped, so no seq is used. A re-anchor starts a new chain after the
/// stamped rows.
#[tokio::test]
async fn a_bad_checkpoint_stops_the_stamp_until_a_reanchor() {
    let mut f = fixture("wl_stream_anchor").await;
    let conn = &mut f.conn;
    let key = LedgerKey::generate();
    insert_calls(conn, &key, 2).await;
    let chain = chain_key(3);
    let sink = Capture::new(200);
    let export = export(Arc::clone(&sink), chain.clone(), 100);
    drain(conn, &export).await;

    conn.batch_execute(
        "UPDATE harvest_write_ledger_cursor SET chain_mac = decode(repeat('00', 32), 'hex')",
    )
    .await
    .expect("tamper");
    insert_calls(conn, &key, 2).await;
    assert_eq!(drain(conn, &export).await, 0);
    assert_eq!(stamped_seqs(conn).await, vec![Some(1), Some(2), None, None]);

    let checkpoint = reanchor_export_chain(conn, &LEDGER_STREAM, 0, &chain)
        .await
        .expect("reanchor")
        .expect("a cursor");
    assert_eq!(checkpoint.start_seq, 3);
    assert_eq!(drain(conn, &export).await, 2);
    let report = verify_export_chain(conn, &LEDGER_STREAM, 0, &[chain.secret().clone()], None)
        .await
        .expect("verify");
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.unchained_prefix, 2);
    assert_eq!(report.checked, 2);
}

#[derive(diesel::QueryableByName)]
struct Audit {
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    stamped: i64,
    #[diesel(sql_type = diesel::sql_types::BigInt)]
    cursors: i64,
}

/// A run with the switch on and no export stamps nothing, and the audit
/// stream keeps its rows and its cursor as they were.
#[tokio::test]
async fn the_audit_stream_is_unchanged_with_the_ledger_on() {
    let mut f = fixture("wl_stream_audit").await;
    let conn = &mut f.conn;
    conn.batch_execute(
        "INSERT INTO harvest_audit_log \
             (actor, operation, target_type, target_id, route_or_command, status, source) \
         VALUES ('alice', 'workflow.cancel', 'workflow', 'exec-1', 'POST /x', 'succeeded', 'api')",
    )
    .await
    .expect("audit row");
    insert_calls(conn, &LedgerKey::generate(), 2).await;

    // No export: nothing is claimed and no cursor row is made.
    let root = autumn_harvest::ledger_digest::LedgerRoot::generate();
    let off = WriteLedgerConfig::new(code("root-1"), root);
    let sent =
        autumn_harvest::write_ledger::pg::fire_due_write_ledger_exports(conn, &None, &[], &off)
            .await
            .expect("fire");
    assert_eq!(sent, 0);
    assert_eq!(stamped_seqs(conn).await, vec![None, None]);

    // With an export the ledger stream runs, and the audit rows stay as
    // they were: no seq, no link, no audit cursor.
    let root = autumn_harvest::ledger_digest::LedgerRoot::generate();
    let on = WriteLedgerConfig::new(code("root-1"), root).with_export(export(
        Capture::new(200),
        chain_key(3),
        100,
    ));
    let sent =
        autumn_harvest::write_ledger::pg::fire_due_write_ledger_exports(conn, &None, &[], &on)
            .await
            .expect("fire");
    assert_eq!(sent, 2);
    let audit: Audit = diesel::sql_query(
        "SELECT (SELECT count(*) FROM harvest_audit_log \
                 WHERE export_seq IS NOT NULL OR chain_hash IS NOT NULL) AS stamped, \
                (SELECT count(*) FROM harvest_audit_export_cursor) AS cursors",
    )
    .get_result(conn)
    .await
    .expect("audit");
    assert_eq!((audit.stamped, audit.cursors), (0, 0));
    assert_eq!(ledger_rows(conn).await, 2);
}

/// The cursor row starts at the stamped high-water mark, so a rebuilt
/// cursor never hands out a used seq.
#[tokio::test]
async fn the_cursor_is_provisioned_once_and_claims_one_epoch_at_a_time() {
    let mut f = fixture("wl_stream_cursor").await;
    let conn = &mut f.conn;
    insert_calls(conn, &LedgerKey::generate(), 1).await;
    ensure_export_cursor(conn, &LEDGER_STREAM, 0)
        .await
        .expect("cursor");
    ensure_export_cursor(conn, &LEDGER_STREAM, 0)
        .await
        .expect("cursor");
    let sink = Capture::new(200);
    let export = export(sink, chain_key(3), 100);
    let claim = claim_export_batch(
        conn,
        &export,
        &LEDGER_STREAM,
        0,
        autumn_harvest::time::Timestamp::now(),
    )
    .await
    .expect("claim")
    .expect("a batch");
    assert_eq!(claim.claim_epoch, 1);
    // A live lease keeps a second claim out.
    let second = claim_export_batch(
        conn,
        &export,
        &LEDGER_STREAM,
        0,
        autumn_harvest::time::Timestamp::now(),
    )
    .await
    .expect("claim");
    assert!(second.is_none());
}

/// Export `shard` until no batch is left. Returns the count of records.
async fn drain_shard(
    conn: &mut AsyncPgConnection,
    export: &WriteLedgerExport,
    shard: i32,
) -> usize {
    let mut total = 0;
    for _ in 0..32 {
        let sent = export_once(conn, export, shard).await.expect("export");
        if sent == 0 {
            return total;
        }
        total += sent;
    }
    panic!("the export did not drain");
}

#[derive(diesel::QueryableByName)]
struct CursorRow {
    #[diesel(sql_type = diesel::sql_types::Integer)]
    shard_id: i32,
}

async fn cursor_shards(conn: &mut AsyncPgConnection) -> Vec<i32> {
    diesel::sql_query("SELECT shard_id FROM harvest_write_ledger_cursor ORDER BY shard_id")
        .load::<CursorRow>(conn)
        .await
        .expect("cursors")
        .into_iter()
        .map(|row| row.shard_id)
        .collect()
}

/// Two shards share one database, as in a pre-split rollout. The rows have
/// no shard, so one cursor exports the database. The second shard sends no
/// row again under its own label, and the stream never stops.
#[tokio::test]
async fn two_shards_in_one_database_export_each_row_once() {
    let mut f = fixture("wl_stream_two_shards").await;
    let conn = &mut f.conn;
    let key = LedgerKey::generate();
    insert_calls(conn, &key, 3).await;
    let chain = chain_key(5);
    let sink = Capture::new(200);
    let export = export(Arc::clone(&sink), chain.clone(), 100);

    assert_eq!(drain_shard(conn, &export, 0).await, 3);
    assert_eq!(drain_shard(conn, &export, 1).await, 0, "no resend");
    assert_eq!(
        cursor_shards(conn).await,
        vec![0],
        "one cursor per database"
    );

    insert_calls(conn, &key, 2).await;
    assert_eq!(drain_shard(conn, &export, 1).await, 0);
    assert_eq!(drain_shard(conn, &export, 0).await, 2, "the stream goes on");
    let records = sink.records();
    let seqs: Vec<i64> = records.iter().map(|r| r.stamp().seq).collect();
    assert_eq!(seqs, vec![1, 2, 3, 4, 5]);
    for record in &records {
        assert_eq!(record.stamp().shard, 0);
    }
    let report = verify_export_chain(conn, &LEDGER_STREAM, 0, &[chain.secret().clone()], None)
        .await
        .expect("verify");
    assert!(report.is_intact(), "{report:?}");
}

/// Two live cursors that already exist, as an operator insert can leave
/// them: the lower one exports, the other one sends nothing.
#[tokio::test]
async fn of_two_live_cursors_the_lower_one_exports() {
    let mut f = fixture("wl_stream_two_cursors").await;
    let conn = &mut f.conn;
    ensure_export_cursor(conn, &LEDGER_STREAM, 0)
        .await
        .expect("cursor 0");
    conn.batch_execute(
        "INSERT INTO harvest_write_ledger_cursor (stream_id, shard_id) \
         VALUES ('harvest_write_ledger', 1)",
    )
    .await
    .expect("cursor 1");
    let key = LedgerKey::generate();
    insert_calls(conn, &key, 2).await;
    let sink = Capture::new(200);
    let export = export(Arc::clone(&sink), chain_key(6), 100);

    assert_eq!(drain_shard(conn, &export, 1).await, 0);
    assert_eq!(stamped_seqs(conn).await, vec![None, None]);
    assert_eq!(drain_shard(conn, &export, 0).await, 2);
    assert_eq!(drain_shard(conn, &export, 1).await, 0);
    assert_eq!(sink.records().len(), 2);
}

#[derive(diesel::QueryableByName)]
struct Waiting {
    #[diesel(sql_type = diesel::sql_types::Bool)]
    waiting: bool,
}

/// Whether a session other than this one waits on an advisory lock.
async fn advisory_waiter(conn: &mut AsyncPgConnection) -> bool {
    diesel::sql_query(
        "SELECT EXISTS ( \
             SELECT 1 FROM pg_stat_activity \
             WHERE datname = current_database() AND pid <> pg_backend_pid() \
               AND wait_event_type = 'Lock' AND wait_event = 'advisory' \
         ) AS waiting",
    )
    .get_result::<Waiting>(conn)
    .await
    .expect("pg_stat_activity")
    .waiting
}

/// Two first ticks race on one database under the session default
/// `isolation`. Returns the shards of the cursors that remain.
///
/// Shard 0 creates its cursor in an open READ COMMITTED transaction. Shard
/// 1 runs while that transaction is open. Its provisioning must wait for
/// the commit, then create none.
async fn race_two_first_ticks(prefix: &str, isolation: &str) -> Vec<i32> {
    let f = fixture(prefix).await;
    let session = format!("SET default_transaction_isolation = '{isolation}'");
    let mut conn = AsyncPgConnection::establish(&f.db.url())
        .await
        .expect("a first connection");
    let mut other = AsyncPgConnection::establish(&f.db.url())
        .await
        .expect("a second connection");
    let mut probe = AsyncPgConnection::establish(&f.db.url())
        .await
        .expect("a probe connection");
    conn.batch_execute(&session).await.expect("session level");
    other.batch_execute(&session).await.expect("session level");
    // A diesel transaction, so the nested provisioning is a savepoint and
    // only this closure commits.
    let mut tx = conn.build_transaction().read_committed();
    let second = Box::pin(tx.run::<_, diesel::result::Error, _>(async move |conn| {
        ensure_export_cursor(conn, &LEDGER_STREAM, 0)
            .await
            .expect("cursor 0");
        let second = tokio::spawn(async move {
            ensure_export_cursor(&mut other, &LEDGER_STREAM, 1)
                .await
                .expect("cursor 1");
        });
        // Commit only when the second tick has finished or waits on the
        // lock. So it always runs while the first is uncommitted.
        for _ in 0..500 {
            if second.is_finished() || advisory_waiter(&mut probe).await {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        Ok(second)
    }))
    .await
    .expect("commit");
    second.await.expect("the second tick");
    cursor_shards(&mut conn).await
}

/// Two first ticks race on one database. A snapshot check alone lets each
/// one see no cursor and create its own.
#[tokio::test]
async fn two_first_ticks_in_one_database_create_one_cursor() {
    assert_eq!(
        race_two_first_ticks("wl_stream_cursor_race", "read committed").await,
        vec![0],
        "one cursor per database"
    );
}

/// A database default of REPEATABLE READ takes the snapshot before the lock
/// wait. The provisioning pins READ COMMITTED, so the default changes
/// nothing (issue #807 is the same bug class).
#[tokio::test]
async fn two_first_ticks_create_one_cursor_under_a_repeatable_read_default() {
    assert_eq!(
        race_two_first_ticks("wl_stream_cursor_race_rr", "repeatable read").await,
        vec![0],
        "one cursor per database"
    );
}

/// Inside a caller transaction, the provisioning cannot pin its level. It
/// refuses REPEATABLE READ rather than check a stale snapshot.
#[tokio::test]
async fn a_nested_provisioning_refuses_repeatable_read() {
    let mut f = fixture("wl_stream_cursor_rr_refused").await;
    let conn = &mut f.conn;
    let mut tx = conn.build_transaction().repeatable_read();
    let refused = Box::pin(tx.run::<_, diesel::result::Error, _>(async |conn| {
        Ok(ensure_export_cursor(conn, &LEDGER_STREAM, 0).await)
    }))
    .await
    .expect("the transaction");
    assert!(
        matches!(
            refused,
            Err(WriteLedgerStoreError::Invalid(
                WriteLedgerError::ProvisionIsolation
            ))
        ),
        "{refused:?}"
    );
    assert_eq!(cursor_shards(conn).await, Vec::<i32>::new());
}

/// An operator retires a cursor and provisions the next one in one
/// transaction. Both take the provisioning lock first, so the second take
/// is a re-entry and the flow commits.
#[tokio::test]
async fn a_retire_and_a_new_cursor_share_one_transaction() {
    let mut f = fixture("wl_stream_cursor_handover").await;
    let conn = &mut f.conn;
    ensure_export_cursor(conn, &LEDGER_STREAM, 0)
        .await
        .expect("cursor 0");
    let mut tx = conn.build_transaction().read_committed();
    Box::pin(tx.run::<_, WriteLedgerStoreError, _>(async |conn| {
        assert!(retire_export_cursor(conn, &LEDGER_STREAM, 0).await?);
        ensure_export_cursor(conn, &LEDGER_STREAM, 1).await
    }))
    .await
    .expect("the handover");
    assert_eq!(cursor_shards(conn).await, vec![0, 1]);
}

/// An unsharded cursor 0 stays in a database that became shard 1. An
/// operator retires it. The new cursor never sends the old rows under its
/// own label, and after a re-anchor it streams the new rows.
#[tokio::test]
async fn a_new_cursor_never_resends_the_rows_of_a_retired_one() {
    let mut f = fixture("wl_stream_retire").await;
    let conn = &mut f.conn;
    let key = LedgerKey::generate();
    insert_calls(conn, &key, 3).await;
    let chain = chain_key(7);
    let sink = Capture::new(200);
    let export = export(Arc::clone(&sink), chain.clone(), 100);
    assert_eq!(drain_shard(conn, &export, 0).await, 3);

    assert!(
        retire_export_cursor(conn, &LEDGER_STREAM, 0)
            .await
            .expect("retire")
    );
    assert!(
        !retire_export_cursor(conn, &LEDGER_STREAM, 0)
            .await
            .expect("retire again")
    );
    assert_eq!(
        drain_shard(conn, &export, 0).await,
        0,
        "a retired cursor stays"
    );
    insert_calls(conn, &key, 2).await;
    assert_eq!(drain_shard(conn, &export, 1).await, 0, "no resend of 1..3");
    assert_eq!(cursor_shards(conn).await, vec![0, 1]);
    assert_eq!(sink.records().len(), 3);

    reanchor_export_chain(conn, &LEDGER_STREAM, 1, &chain)
        .await
        .expect("reanchor")
        .expect("a cursor");
    assert_eq!(drain_shard(conn, &export, 1).await, 2);
    let records = sink.records();
    let tail: Vec<(i32, i64)> = records[3..]
        .iter()
        .map(|r| (r.stamp().shard, r.stamp().seq))
        .collect();
    assert_eq!(tail, vec![(1, 4), (1, 5)]);
    let report = verify_export_chain(conn, &LEDGER_STREAM, 1, &[chain.secret().clone()], None)
        .await
        .expect("verify");
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 2);
}
