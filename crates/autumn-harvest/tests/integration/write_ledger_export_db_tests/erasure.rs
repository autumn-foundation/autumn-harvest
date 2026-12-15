//! Erasure of the write ledger digest key on Postgres (issue #3075).
//!
//! Erasure destroys the per-execution key and leaves each ledger row as it
//! is. So the keyed chain still verifies, and nobody can recompute an old
//! digest (R29). The `SQLite` twin is
//! `crates/autumn-harvest-sqlite/tests/integration/write_ledger_export/erasure.rs`.

use std::sync::Arc;

use autumn_harvest::audit_chain::AuditChainKey;
use autumn_harvest::completion_callback::CallbackSecret;
use autumn_harvest::erase::erase_workflow_payloads;
use autumn_harvest::ledger_digest::{DigestRole, LedgerKey, LedgerRoot, SealedLedgerKey};
use autumn_harvest::types::ExecutionId;
use autumn_harvest::write_ledger::pg::{
    entries_of, export_once, insert_key, load_key, verify_export_chain,
};
use autumn_harvest::write_ledger::{
    LEDGER_STREAM, LedgerKeyPlan, LedgerPosition, NoDigest, ROLE_TOOL_ARGS, ROLE_TOOL_RESULT,
    StoredLedgerKey, WriteLedgerExport, WriteLedgerSink, ledger_link, plan_key,
};
use diesel::sql_types::{BigInt, Uuid as SqlUuid};
use diesel_async::{AsyncPgConnection, RunQueryDsl};
use serde_json::json;

use super::fixture;
use super::writer::{CALL_RESULT, Keep, ROOT, config, key_rows, run};

/// The workflow of each test: two digested calls.
const WORKFLOW: &str = "wl_two_calls";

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
async fn sealed_keys(conn: &mut AsyncPgConnection) -> i64 {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = BigInt)]
        n: i64,
    }
    let row: Count = diesel::sql_query(
        "SELECT count(*) AS n FROM harvest_write_ledger_keys WHERE sealed_key IS NOT NULL",
    )
    .get_result(conn)
    .await
    .expect("count the sealed keys");
    row.n
}

/// The unsealed key of `exec`. Panics when the run has no live key.
async fn live_key(conn: &mut AsyncPgConnection, exec: ExecutionId) -> LedgerKey {
    let Some(StoredLedgerKey::Live { sealed, .. }) = load_key(conn, exec).await.expect("load")
    else {
        panic!("a run that digests a value has a live key");
    };
    sealed.unseal(&LedgerRoot::from_bytes(&ROOT).expect("a root"), exec)
}

/// The acceptance case of issue #3075. Erasure destroys the key of the run.
/// It leaves a marker with no key material, and no ledger row changes.
#[tokio::test]
async fn erasure_destroys_the_digest_key() {
    let mut f = fixture("wl_erase_key").await;
    let url = f.db.url();
    let exec = run(&url, &mut f.conn, WORKFLOW, Some(config())).await;
    let before = entries_of(&mut f.conn, exec).await.expect("read");
    assert_eq!(before.len(), 2, "{before:?}");
    assert_eq!(sealed_keys(&mut f.conn).await, 1);

    let outcome = erase_workflow_payloads(&mut f.conn, exec, "gdpr")
        .await
        .expect("erase");
    assert!(outcome.execution_row_scrubbed, "{outcome:?}");
    assert_eq!(
        load_key(&mut f.conn, exec).await.expect("load"),
        Some(StoredLedgerKey::Destroyed),
        "erasure destroys the key"
    );
    assert_eq!(sealed_keys(&mut f.conn).await, 0, "no key material stays");
    assert_eq!(key_rows(&mut f.conn).await, 1, "the marker stays");
    assert_eq!(
        entries_of(&mut f.conn, exec).await.expect("read"),
        before,
        "erasure changes no ledger row"
    );

    // The marker refuses a fresh key, and a second erasure is a no-op.
    let root = LedgerRoot::from_bytes(&ROOT).expect("a root");
    let sealed = LedgerKey::generate().seal(&root, exec);
    let root_id = autumn_harvest::write_ledger::LedgerCode::new("root-1").expect("a code");
    assert!(
        !insert_key(&mut f.conn, exec, &root_id, &sealed)
            .await
            .expect("insert"),
        "a destroyed key is never recreated"
    );
    erase_workflow_payloads(&mut f.conn, exec, "gdpr")
        .await
        .expect("erase again");
    assert_eq!(
        load_key(&mut f.conn, exec).await.expect("load"),
        Some(StoredLedgerKey::Destroyed)
    );
    assert_eq!(entries_of(&mut f.conn, exec).await.expect("read"), before);
}

/// The chain covers ledger rows only, and erasure changes none. So the
/// chain verifies after erasure, and the stream goes on with no gap.
#[tokio::test]
async fn the_keyed_chain_verifies_after_erasure() {
    let mut f = fixture("wl_erase_chain").await;
    let url = f.db.url();
    let sink = Arc::new(Keep::default());
    let export = export(&sink);
    let erased = run(&url, &mut f.conn, WORKFLOW, Some(config())).await;
    assert_eq!(
        export_once(&mut f.conn, &export, 0).await.expect("export"),
        2
    );
    let stamped = entries_of(&mut f.conn, erased).await.expect("read");

    erase_workflow_payloads(&mut f.conn, erased, "gdpr")
        .await
        .expect("erase");
    assert_eq!(
        entries_of(&mut f.conn, erased).await.expect("read"),
        stamped,
        "erasure changes no stamped row"
    );
    let keys = [chain_key().secret().clone()];
    let report = verify_export_chain(&mut f.conn, &LEDGER_STREAM, 0, &keys, None)
        .await
        .expect("verify");
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 2);

    // A later run streams on from the same chain.
    let later = run(&url, &mut f.conn, WORKFLOW, Some(config())).await;
    assert_ne!(later, erased);
    assert_eq!(
        export_once(&mut f.conn, &export, 0).await.expect("export"),
        2
    );
    let report = verify_export_chain(&mut f.conn, &LEDGER_STREAM, 0, &keys, None)
        .await
        .expect("verify");
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 4);

    // A receiver recomputes each link from the delivered records alone.
    let records = sink.0.lock().expect("lock").clone();
    assert_eq!(records.len(), 4);
    let mut prev = autumn_harvest::audit_chain::GENESIS;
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

/// After erasure no key can reproduce an old digest. The sealed key is
/// gone, so the root alone unseals nothing. A later attempt of the run gets
/// no key, so it records no digest.
#[tokio::test]
async fn old_digests_match_no_recomputation_after_erasure() {
    use sha2::Digest as _;

    let mut f = fixture("wl_erase_digests").await;
    let url = f.db.url();
    let exec = run(&url, &mut f.conn, WORKFLOW, Some(config())).await;
    let rows = entries_of(&mut f.conn, exec).await.expect("read");
    let args = json!({"to": "alice"}).to_string();
    let input = rows[0].entry.input_digest.expect("an input digest");
    let output = rows[0].entry.output_digest.expect("an output digest");
    let args_role = DigestRole::new(ROLE_TOOL_ARGS).expect("a role");
    let result_role = DigestRole::new(ROLE_TOOL_RESULT).expect("a role");
    let before = live_key(&mut f.conn, exec).await;
    assert!(
        before.matches(args_role, args.as_bytes(), &input),
        "the live key tests a guess before erasure"
    );

    erase_workflow_payloads(&mut f.conn, exec, "gdpr")
        .await
        .expect("erase");
    drop(before);

    let stored = load_key(&mut f.conn, exec).await.expect("load");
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
    let root = LedgerRoot::from_bytes(&ROOT).expect("a root");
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
    assert_eq!(sealed_keys(&mut f.conn).await, 0);
}

/// A run that retention demoted to a summary keeps no execution row. The
/// summary-only erasure destroys its key too. The run is gone, so no later
/// attempt can add a key, and the erasure leaves no marker. Nothing would
/// ever delete such a marker.
#[tokio::test]
async fn erasure_of_a_summary_only_run_destroys_its_key() {
    let mut f = fixture("wl_erase_summary").await;
    let conn = &mut f.conn;
    let exec = ExecutionId::new();
    let root = LedgerRoot::from_bytes(&ROOT).expect("a root");
    let root_id = autumn_harvest::write_ledger::LedgerCode::new("root-1").expect("a code");
    let sealed = LedgerKey::generate().seal(&root, exec);
    assert!(
        insert_key(conn, exec, &root_id, &sealed)
            .await
            .expect("insert")
    );
    diesel::sql_query(
        "INSERT INTO harvest_execution_summaries \
         (execution_id, workflow_name, workflow_id, state, started_at, completed_at, shard_id, result) \
         VALUES ($1, 'wl', 'wl-summary', 'COMPLETED', now(), now(), 0, '{\"secret\": 1}')",
    )
    .bind::<SqlUuid, _>(exec.as_uuid())
    .execute(conn)
    .await
    .expect("a summary row");

    let outcome = erase_workflow_payloads(conn, exec, "gdpr")
        .await
        .expect("erase");
    assert!(outcome.summary_scrubbed, "{outcome:?}");
    assert_eq!(load_key(conn, exec).await.expect("load"), None);
    assert_eq!(sealed_keys(conn).await, 0);

    // A summary-only run with no key gets no marker either.
    let keyless = ExecutionId::new();
    diesel::sql_query(
        "INSERT INTO harvest_execution_summaries \
         (execution_id, workflow_name, workflow_id, state, started_at, completed_at, shard_id, result) \
         VALUES ($1, 'wl', 'wl-keyless', 'COMPLETED', now(), now(), 0, '{\"secret\": 1}')",
    )
    .bind::<SqlUuid, _>(keyless.as_uuid())
    .execute(conn)
    .await
    .expect("a summary row");
    erase_workflow_payloads(conn, keyless, "gdpr")
        .await
        .expect("erase");
    assert_eq!(load_key(conn, keyless).await.expect("load"), None);

    // A key with no run and no summary still counts as data to erase.
    let orphan = ExecutionId::new();
    let sealed = LedgerKey::generate().seal(&root, orphan);
    assert!(
        insert_key(conn, orphan, &root_id, &sealed)
            .await
            .expect("insert")
    );
    erase_workflow_payloads(conn, orphan, "gdpr")
        .await
        .expect("an erasure that destroys a key succeeds");
    assert_eq!(load_key(conn, orphan).await.expect("load"), None);

    // An id with nothing stored stays unknown, and gets no marker.
    let unknown = ExecutionId::new();
    let err = erase_workflow_payloads(conn, unknown, "gdpr")
        .await
        .expect_err("an unknown run");
    assert!(
        matches!(err, autumn_harvest::error::HarvestError::NotFound(_)),
        "{err:?}"
    );
    assert_eq!(load_key(conn, unknown).await.expect("load"), None);
}

/// The cascade destroys the key of each erased child on the same shard.
#[tokio::test]
async fn erasure_of_a_parent_destroys_the_key_of_its_child() {
    let mut f = fixture("wl_erase_child").await;
    let url = f.db.url();
    let parent = run(&url, &mut f.conn, WORKFLOW, Some(config())).await;
    let child = run(&url, &mut f.conn, WORKFLOW, Some(config())).await;
    diesel::sql_query("UPDATE harvest_workflow_executions SET parent_id = $1 WHERE id = $2")
        .bind::<SqlUuid, _>(parent.as_uuid())
        .bind::<SqlUuid, _>(child.as_uuid())
        .execute(&mut f.conn)
        .await
        .expect("link the child");
    let child_rows = entries_of(&mut f.conn, child).await.expect("read");

    let outcome = erase_workflow_payloads(&mut f.conn, parent, "gdpr")
        .await
        .expect("erase");
    assert_eq!(outcome.children.len(), 1, "{outcome:?}");
    for exec in [parent, child] {
        assert_eq!(
            load_key(&mut f.conn, exec).await.expect("load"),
            Some(StoredLedgerKey::Destroyed)
        );
    }
    assert_eq!(
        entries_of(&mut f.conn, child).await.expect("read"),
        child_rows
    );
    assert_eq!(sealed_keys(&mut f.conn).await, 0);
}
