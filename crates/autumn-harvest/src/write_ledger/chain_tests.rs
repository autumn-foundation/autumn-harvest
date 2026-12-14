//! Tests of the keyed chain of the write ledger stream (issue #3074).

use super::{
    LEDGER_ENCODING_TAG, LedgerAnchor, LedgerCallRef, LedgerChainFold, LedgerChainRefusal,
    LedgerChainRow, LedgerChainVerifier, LedgerCode, LedgerCursorChain, LedgerId, LedgerPosition,
    LedgerStep, WriteLedgerEntry, WriteLedgerRecord, canonical_ledger_entry, ledger_anchor,
    ledger_link, ledger_record, reanchored_checkpoint, serialize_ledger_batch,
};
use crate::audit_chain::{AuditChainKey, ChainFinding, ChainHash, GENESIS, KnownLink};
use crate::completion_callback::CallbackSecret;
use crate::ledger_digest::{DigestRole, LedgerKey};
use crate::time::Timestamp;
use crate::types::{ActivityExecId, ExecutionId};
use crate::write_ledger::{LEDGER_STREAM, LedgerExport, StoredLedgerEntry};

const ARGS: &[u8] = br#"{"to":"alice@example.com","amount":4200}"#;
const RESULT: &[u8] = br#"{"sent":"alice@example.com"}"#;

fn chain_key(byte: u8) -> AuditChainKey {
    AuditChainKey::new(vec![byte; 32]).unwrap()
}

fn fixed_entry(index: u8) -> WriteLedgerEntry {
    let execution = ExecutionId::from_uuid(uuid::Uuid::from_bytes([index; 16]));
    let mut entry = WriteLedgerEntry::new(
        execution,
        ActivityExecId::from_uuid(uuid::Uuid::from_bytes([index.wrapping_add(1); 16])),
        LedgerCode::new("agent_tool_effect").unwrap(),
        1,
        LedgerStep::Call,
        Timestamp::from_microsecond(1_765_000_000_000_000 + i64::from(index)).unwrap(),
    );
    entry.call = Some(LedgerCallRef::new(
        execution,
        u32::from(index),
        LedgerId::new("toolu_01").unwrap(),
    ));
    entry.tool = Some(LedgerId::new("send_email").unwrap());
    entry.outcome = Some(LedgerCode::new("effect").unwrap());
    entry
}

static STREAM: LedgerCode = LEDGER_STREAM;

fn position(seq: i64) -> LedgerPosition<'static> {
    LedgerPosition {
        stream_id: &STREAM,
        shard: 0,
        seq,
    }
}

/// Stamp `entries` as a first claim does, and return the rows.
fn stamped(key: &AuditChainKey, entries: &[WriteLedgerEntry]) -> Vec<(i64, ChainHash, ChainHash)> {
    let stream = LEDGER_STREAM;
    let mut fold = LedgerChainFold::new(key, &stream, 0, 0, LedgerAnchor::default());
    let mut out = Vec::new();
    for entry in entries {
        let link = fold.push(entry).unwrap();
        out.push((link.seq, link.prev, link.hash));
    }
    out
}

fn verify(
    keys: &[CallbackSecret],
    entries: &[WriteLedgerEntry],
    rows: &[(i64, ChainHash, ChainHash)],
) -> crate::audit_chain::ChainReport {
    let stream = LEDGER_STREAM;
    let mut verifier = LedgerChainVerifier::new(keys, &stream, 0);
    for ((seq, prev, hash), entry) in rows.iter().zip(entries) {
        verifier.push(LedgerChainRow {
            seq: *seq,
            entry: Some(entry),
            prev: Some(*prev),
            hash: Some(*hash),
        });
    }
    verifier.finish(None)
}

#[test]
fn the_canonical_bytes_start_with_the_encoding_tag() {
    let bytes = canonical_ledger_entry(position(1), &fixed_entry(1)).unwrap();
    let len = u32::try_from(LEDGER_ENCODING_TAG.len()).unwrap();
    assert_eq!(&bytes[..4], &len.to_be_bytes());
    assert_eq!(
        &bytes[4..4 + LEDGER_ENCODING_TAG.len()],
        LEDGER_ENCODING_TAG.as_bytes()
    );
}

/// An old link keeps its bytes. A change of the encoding or of a domain
/// fails here, so it needs a new tag. Python's `hmac` module gave the same
/// vector from the documented field order.
#[test]
fn an_old_link_matches_its_pinned_vector() {
    let key = CallbackSecret::new(vec![7_u8; 32]);
    let link = ledger_link(&key, &GENESIS, position(1), &fixed_entry(1)).unwrap();
    assert_eq!(
        crate::audit_chain::to_hex(&link),
        "be8590ffe32ffe0714c117f1cb072e4a6d83c9f61d6a70221078f3aadbb40c38"
    );
}

#[test]
fn the_ledger_link_differs_from_an_audit_link_under_one_key() {
    let key = CallbackSecret::new(vec![7_u8; 32]);
    let entry = fixed_entry(1);
    let bytes = canonical_ledger_entry(position(1), &entry).unwrap();
    let mut audit = crate::audit_chain::keyed_mac(&key);
    hmac::Mac::update(&mut audit, crate::audit_chain::CHAIN_DOMAIN);
    hmac::Mac::update(&mut audit, &GENESIS);
    hmac::Mac::update(&mut audit, &bytes);
    let audit: ChainHash = hmac::Mac::finalize(audit).into_bytes().into();
    assert_ne!(
        ledger_link(&key, &GENESIS, position(1), &entry).unwrap(),
        audit
    );
}

#[test]
fn the_link_binds_the_seq_the_shard_and_the_stream() {
    let key = CallbackSecret::new(vec![7_u8; 32]);
    let entry = fixed_entry(1);
    let base = ledger_link(&key, &GENESIS, position(1), &entry).unwrap();
    assert_ne!(
        base,
        ledger_link(&key, &GENESIS, position(2), &entry).unwrap()
    );
    let other_shard = LedgerPosition {
        shard: 1,
        ..position(1)
    };
    assert_ne!(
        base,
        ledger_link(&key, &GENESIS, other_shard, &entry).unwrap()
    );
    let stream = LedgerCode::new("another_stream").unwrap();
    let other_stream = LedgerPosition {
        stream_id: &stream,
        ..position(1)
    };
    assert_ne!(
        base,
        ledger_link(&key, &GENESIS, other_stream, &entry).unwrap()
    );
}

#[test]
fn a_stamped_chain_verifies() {
    let key = chain_key(3);
    let entries: Vec<_> = (1..=4).map(fixed_entry).collect();
    let rows = stamped(&key, &entries);
    let report = verify(std::slice::from_ref(key.secret()), &entries, &rows);
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 4);
    assert_eq!(rows[0].1, GENESIS);
    for pair in rows.windows(2) {
        assert_eq!(pair[1].0, pair[0].0 + 1, "the seq is dense");
        assert_eq!(pair[1].1, pair[0].2, "each link names the one before it");
    }
}

#[test]
fn a_missing_row_shows_as_a_gap() {
    let key = chain_key(3);
    let mut entries: Vec<_> = (1..=4).map(fixed_entry).collect();
    let mut rows = stamped(&key, &entries);
    rows.remove(1);
    entries.remove(1);
    let report = verify(std::slice::from_ref(key.secret()), &entries, &rows);
    assert!(
        report.findings.contains(&ChainFinding::Gap {
            after_seq: 1,
            before_seq: 3
        }),
        "{report:?}"
    );
}

#[test]
fn a_changed_row_shows_as_a_break() {
    let key = chain_key(3);
    let mut entries: Vec<_> = (1..=3).map(fixed_entry).collect();
    let rows = stamped(&key, &entries);
    entries[1].outcome = Some(LedgerCode::new("no_effect").unwrap());
    let report = verify(std::slice::from_ref(key.secret()), &entries, &rows);
    assert_eq!(report.findings, vec![ChainFinding::Tampered { seq: 2 }]);
}

#[test]
fn a_relinked_row_without_the_key_breaks_the_next_link() {
    let key = chain_key(3);
    let entries: Vec<_> = (1..=3).map(fixed_entry).collect();
    let mut rows = stamped(&key, &entries);
    // A writer with another key forges the link of row 2.
    let forged = ledger_link(
        &CallbackSecret::new(vec![9_u8; 32]),
        &rows[1].1,
        position(2),
        &entries[1],
    )
    .unwrap();
    rows[1].2 = forged;
    let report = verify(std::slice::from_ref(key.secret()), &entries, &rows);
    assert!(
        report.findings.contains(&ChainFinding::Tampered { seq: 2 }),
        "{report:?}"
    );
    assert!(
        report
            .findings
            .contains(&ChainFinding::LinkMismatch { seq: 3 }),
        "{report:?}"
    );
}

#[test]
fn an_old_chain_still_verifies_after_new_rows_and_a_key_rotation() {
    let old_key = chain_key(3);
    let entries: Vec<_> = (1..=6).map(fixed_entry).collect();
    let stream = LEDGER_STREAM;
    // A first claim stamps three rows under the old key.
    let mut fold = LedgerChainFold::new(&old_key, &stream, 0, 0, LedgerAnchor::default());
    let mut rows = Vec::new();
    for entry in &entries[..3] {
        let link = fold.push(entry).unwrap();
        rows.push((link.seq, link.prev, link.hash));
    }
    let checkpoint = fold.checkpoint().unwrap();
    let cursor = LedgerCursorChain::signed(&old_key, &stream, 0, &checkpoint);
    // A rotation: the new key signs, the old key stays accepted.
    let new_key = chain_key(4).with_accepted_key(old_key.clone());
    let anchor = ledger_anchor(&new_key, &stream, 0, 3, &cursor).unwrap();
    let mut fold = LedgerChainFold::new(&new_key, &stream, 0, 3, anchor);
    for entry in &entries[3..] {
        let link = fold.push(entry).unwrap();
        rows.push((link.seq, link.prev, link.hash));
    }
    let keys = [new_key.secret().clone(), old_key.secret().clone()];
    let report = verify(&keys, &entries, &rows);
    assert!(report.is_intact(), "{report:?}");
    assert_eq!(report.checked, 6);
    // The old links are the links of the first claim, byte for byte.
    assert_eq!(&rows[..3], &stamped(&old_key, &entries[..3])[..]);
}

#[test]
fn the_anchor_refuses_a_checkpoint_that_no_key_signed_or_that_lags() {
    let key = chain_key(3);
    let stream = LEDGER_STREAM;
    let checkpoint = crate::audit_chain::ChainCheckpoint {
        start_seq: 1,
        head_seq: 3,
        head: [5; 32],
        newest_at: Timestamp::UNIX_EPOCH,
    };
    let signed = LedgerCursorChain::signed(&key, &stream, 0, &checkpoint);
    assert!(ledger_anchor(&key, &stream, 0, 3, &signed).is_ok());
    assert_eq!(
        ledger_anchor(&chain_key(9), &stream, 0, 3, &signed),
        Err(LedgerChainRefusal::Checkpoint)
    );
    assert_eq!(
        ledger_anchor(&key, &stream, 0, 4, &signed),
        Err(LedgerChainRefusal::Checkpoint),
        "a head behind the cursor would skip a row"
    );
    assert_eq!(
        ledger_anchor(&key, &stream, 1, 3, &signed),
        Err(LedgerChainRefusal::Checkpoint),
        "the MAC binds the shard"
    );
    assert_eq!(
        ledger_anchor(&key, &stream, 0, 2, &LedgerCursorChain::default()),
        Err(LedgerChainRefusal::Checkpoint),
        "sequenced rows with no checkpoint need a re-anchor"
    );
    assert_eq!(
        ledger_anchor(&key, &stream, 0, 0, &LedgerCursorChain::default()),
        Ok(LedgerAnchor::default())
    );
    let reanchored = LedgerCursorChain::signed(
        &key,
        &stream,
        0,
        &reanchored_checkpoint(7, Timestamp::UNIX_EPOCH),
    );
    let anchor = ledger_anchor(&key, &stream, 0, 7, &reanchored).unwrap();
    assert_eq!(anchor.head, None);
    assert_eq!(anchor.start_seq, Some(8));
}

#[test]
fn a_known_head_detects_a_restored_older_chain() {
    let key = chain_key(3);
    let entries: Vec<_> = (1..=4).map(fixed_entry).collect();
    let rows = stamped(&key, &entries);
    let known = KnownLink {
        seq: 4,
        hash: rows[3].2,
    };
    let stream = LEDGER_STREAM;
    let mut verifier = LedgerChainVerifier::new(std::slice::from_ref(key.secret()), &stream, 0)
        .with_known_head(Some(known));
    for ((seq, prev, hash), entry) in rows.iter().zip(&entries).take(3) {
        verifier.push(LedgerChainRow {
            seq: *seq,
            entry: Some(entry),
            prev: Some(*prev),
            hash: Some(*hash),
        });
    }
    let report = verifier.finish(None);
    assert!(
        report.findings.contains(&ChainFinding::RolledBack {
            known_seq: 4,
            head_seq: Some(3)
        }),
        "{report:?}"
    );
}

/// R29: the wire bytes of a batch carry the keyed digests. They carry no
/// payload byte and no plain SHA-256 of a value.
#[test]
fn the_export_carries_no_payload_and_no_plain_digest() {
    use sha2::Digest as _;

    let key = LedgerKey::generate();
    let mut entry = fixed_entry(1);
    entry.input_digest = Some(key.digest(DigestRole::new("tool_args").unwrap(), ARGS));
    entry.output_digest = Some(key.digest(DigestRole::new("tool_result").unwrap(), RESULT));
    let chain = chain_key(3);
    let link = stamped(&chain, std::slice::from_ref(&entry))[0];
    let stored = StoredLedgerEntry {
        entry: entry.clone(),
        entry_index: 0,
        export: Some(LedgerExport {
            seq: link.0,
            chain_prev: link.1,
            chain_hash: link.2,
        }),
    };
    let record: WriteLedgerRecord = ledger_record(&LEDGER_STREAM, 0, stored).unwrap();
    let body = String::from_utf8(serialize_ledger_batch(&[record]).unwrap()).unwrap();
    for value in [ARGS, RESULT] {
        let text = std::str::from_utf8(value).unwrap();
        assert!(!body.contains(text), "the body holds a payload");
        assert!(
            !body.contains("alice@example.com"),
            "the body holds a payload field"
        );
        let plain =
            crate::ledger_digest::LedgerDigest::from_bytes(&sha2::Sha256::digest(value)).unwrap();
        assert!(
            !body.contains(&plain.to_hex()),
            "the body holds a plain digest"
        );
    }
    assert!(body.contains(&entry.input_digest.unwrap().to_hex()));
    assert!(body.contains(&entry.output_digest.unwrap().to_hex()));
}
