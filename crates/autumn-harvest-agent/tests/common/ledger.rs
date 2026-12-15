//! Shared checks of the write ledger end-to-end case (issue #3076).
//!
//! The Postgres and the `SQLite` suites run the same agent, export its rows
//! and destroy its key. Each backend only drives its own store. These checks
//! read what the sink got and what the store holds, so both backends meet
//! one bar.

use std::sync::{Arc, Mutex};

use autumn_harvest::ExecutionId;
use autumn_harvest::audit_chain::AuditChainKey;
use autumn_harvest::audit_export::{SinkAttempt, SinkFuture};
use autumn_harvest::completion_callback::CallbackSecret;
use autumn_harvest::ledger_digest::{DigestRole, LedgerKey, LedgerRoot, SealedLedgerKey};
use autumn_harvest::write_ledger::{
    LedgerId, LedgerKeyPlan, LedgerPosition, LedgerStep, NoDigest, ROLE_TOOL_ARGS,
    ROLE_TOOL_RESULT, StoredLedgerEntry, StoredLedgerKey, WriteLedgerBatch, WriteLedgerConfig,
    WriteLedgerExport, WriteLedgerRecord, WriteLedgerSink, ledger_link, plan_key,
};
use sha2::Digest as _;

/// The deployment root of the end-to-end case.
pub const ROOT: [u8; 32] = [0x5e; 32];

/// The argument of the first call. No exported byte may hold it.
pub const SECRET_A: &str = "ledger-e2e-secret-alice";

/// The argument of the second call. No exported byte may hold it.
pub const SECRET_B: &str = "ledger-e2e-secret-bob";

/// A sink that keeps each record it gets.
#[derive(Default)]
pub struct Keep(Mutex<Vec<WriteLedgerRecord>>);

impl Keep {
    /// The records of `exec` that the sink got, in delivery order.
    pub fn records_of(&self, exec: ExecutionId) -> Vec<WriteLedgerRecord> {
        let mut out = Vec::new();
        for record in self.0.lock().expect("lock").iter() {
            if record.entry().execution_id == exec {
                out.push(record.clone());
            }
        }
        out
    }
}

impl WriteLedgerSink for Keep {
    fn deliver<'a>(&'a self, batch: &'a WriteLedgerBatch<'a>) -> SinkFuture<'a> {
        self.0
            .lock()
            .expect("lock")
            .extend_from_slice(batch.records);
        Box::pin(async { SinkAttempt::success(204) })
    }
}

/// The chain key of the end-to-end case.
pub fn chain_key() -> AuditChainKey {
    AuditChainKey::new(vec![0x2b_u8; 32]).expect("a chain key")
}

/// The opt-in switch: the agent write path, with an export to `sink`.
pub fn config(sink: &Arc<Keep>) -> WriteLedgerConfig {
    let export = WriteLedgerExport::new(
        Arc::clone(sink) as Arc<dyn WriteLedgerSink>,
        CallbackSecret::new(b"ledger-e2e-signing-secret".to_vec()),
        chain_key(),
    )
    .expect("an export");
    let root = LedgerRoot::from_bytes(&ROOT).expect("a root");
    let root_id = autumn_harvest::write_ledger::LedgerCode::new("root-e2e").expect("a code");
    autumn_harvest_agent::reversibility::ledger::write_ledger_config(root_id, root)
        .expect("a config")
        .with_export(export)
}

/// The argument bytes that the agent digests for a call to `to`.
pub fn args_of(to: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({ "to": to })).expect("encode")
}

/// The unsealed key of a live key row.
pub fn unseal(stored: Option<StoredLedgerKey>, exec: ExecutionId) -> LedgerKey {
    let sealed = match stored {
        Some(StoredLedgerKey::Live { sealed, .. }) => sealed,
        other => panic!("a run that digests a value has a live key: {other:?}"),
    };
    sealed.unseal(&LedgerRoot::from_bytes(&ROOT).expect("a root"), exec)
}

/// Check the export of the two calls of `exec` to `tool` before the key
/// goes.
///
/// Each record is valid, names the run, and carries the outcome and the
/// class that history holds. It holds no argument, no result and no plain
/// SHA-256 of either. Its digests match the live key, and it equals the
/// stored row with its stamp.
pub fn check_export(
    exec: ExecutionId,
    records: &[WriteLedgerRecord],
    stored: &[StoredLedgerEntry],
    key: &LedgerKey,
    tool: &str,
    results: &[String],
) {
    assert_eq!(records.len(), 2, "one record per call: {records:?}");
    assert_eq!(stored.len(), 2, "one row per call: {stored:?}");
    let args_role = DigestRole::new(ROLE_TOOL_ARGS).expect("a role");
    let result_role = DigestRole::new(ROLE_TOOL_RESULT).expect("a role");
    let mut plain = Vec::new();
    for to in [SECRET_A, SECRET_B] {
        plain.push(hex(&sha2::Sha256::digest(args_of(to))));
    }
    for text in results {
        plain.push(hex(&sha2::Sha256::digest(text.as_bytes())));
    }
    let mut ids = Vec::new();
    for record in records {
        record.check().expect("a valid record");
        let entry = record.entry();
        assert_eq!(entry.execution_id, exec);
        assert_eq!(entry.step, LedgerStep::Call);
        assert!(entry.outcome.is_some(), "{entry:?}");
        assert!(entry.class.is_some(), "{entry:?}");
        let call = entry.call.as_ref().expect("a call ref");
        ids.push(call.call_id.as_str().to_owned());

        let wire = serde_json::to_string(record).expect("encode");
        for secret in [SECRET_A, SECRET_B] {
            assert!(!wire.contains(secret), "the export holds a payload: {wire}");
        }
        for text in results {
            assert!(!wire.contains(text.as_str()), "the export holds a result");
        }
        for digest in &plain {
            assert!(!wire.contains(digest.as_str()), "a plain SHA-256: {wire}");
        }

        let to = if call.call_id.as_str() == "c1" {
            SECRET_A
        } else {
            SECRET_B
        };
        let input = entry.input_digest.as_ref().expect("an input digest");
        assert!(key.matches(args_role, &args_of(to), input));
        let output = entry.output_digest.as_ref().expect("an output digest");
        let mut matched = 0;
        for text in results {
            if key.matches(result_role, text.as_bytes(), output) {
                matched += 1;
            }
        }
        assert_eq!(matched, 1, "the result digest matches one tool result");

        let mut found = false;
        for row in stored {
            if row.entry == *entry {
                let stamp = row.export.as_ref().expect("a stamped row");
                assert_eq!(stamp.seq, record.stamp().seq);
                assert_eq!(stamp.chain_hash, record.stamp().chain_hash);
                found = true;
            }
        }
        assert!(found, "each record equals a stored row: {entry:?}");
    }
    ids.sort();
    assert_eq!(ids, ["c1", "c2"]);
    for row in stored {
        assert_eq!(row.entry.tool.as_ref().map(LedgerId::as_str), Some(tool));
    }
}

/// Check the records of `exec` after its key is destroyed.
///
/// A receiver recomputes each link from the record alone, under the chain
/// key. Two records with adjacent seqs link to each other. No guessed key
/// matches an old digest, and a later attempt of the run gets no key.
pub fn check_after_erasure(
    exec: ExecutionId,
    records: &[WriteLedgerRecord],
    stored_key: Option<StoredLedgerKey>,
    switch: &WriteLedgerConfig,
    results: &[String],
) {
    let secret = chain_key().secret().clone();
    let mut prev: Option<&WriteLedgerRecord> = None;
    for record in records {
        let stamp = record.stamp();
        let position = LedgerPosition {
            stream_id: &stamp.stream_id,
            shard: stamp.shard,
            seq: stamp.seq,
        };
        let link =
            ledger_link(&secret, &stamp.chain_prev, position, record.entry()).expect("a link");
        assert_eq!(link, stamp.chain_hash, "the receiver recomputes the link");
        if let Some(before) = prev
            && before.stamp().seq + 1 == stamp.seq
        {
            assert_eq!(stamp.chain_prev, before.stamp().chain_hash);
        }
        prev = Some(record);
    }

    assert_eq!(stored_key, Some(StoredLedgerKey::Destroyed));
    assert!(
        matches!(
            plan_key(switch, exec, stored_key),
            LedgerKeyPlan::NoDigest(NoDigest::Destroyed)
        ),
        "a later attempt of the run records no digest"
    );
    let root = LedgerRoot::from_bytes(&ROOT).expect("a root");
    let guesses = [
        SealedLedgerKey::from_bytes(&[0_u8; 32])
            .expect("32 bytes")
            .unseal(&root, exec),
        LedgerKey::generate(),
    ];
    let args_role = DigestRole::new(ROLE_TOOL_ARGS).expect("a role");
    let result_role = DigestRole::new(ROLE_TOOL_RESULT).expect("a role");
    for record in records {
        let entry = record.entry();
        let input = entry.input_digest.as_ref().expect("an input digest");
        let output = entry.output_digest.as_ref().expect("an output digest");
        for guess in &guesses {
            for to in [SECRET_A, SECRET_B] {
                assert!(!guess.matches(args_role, &args_of(to), input));
            }
            for text in results {
                assert!(!guess.matches(result_role, text.as_bytes(), output));
            }
        }
    }
}

/// Lowercase hex of `bytes`.
fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}
