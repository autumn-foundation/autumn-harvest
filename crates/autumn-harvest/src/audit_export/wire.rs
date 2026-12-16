//! The wire shape of an exported batch: records, body and headers.

use crate::completion_callback::{CallbackSecret, SIGNATURE_HEADER, TIMESTAMP_HEADER};
use jiff::Timestamp;
use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

/// HTTP header naming the shard a batch came from.
///
/// **Routing and triage metadata only — not covered by the signature.** The
/// signature (per #605's scheme) covers the request body alone. So a receiver
/// must read the authoritative `(shard, seq)` pair from each record *in the
/// body*. Deduplicating on these headers means deduplicating on
/// unauthenticated input. An attacker could replay a captured, validly-signed
/// batch with a shifted range. That marks a real range as already-seen and
/// creates the silent gap this feature exists to prevent.
pub const SHARD_HEADER: &str = "X-Harvest-Audit-Shard";
/// HTTP header carrying the first (lowest) `seq` in the batch. Unsigned — see
/// [`SHARD_HEADER`].
pub const FIRST_SEQ_HEADER: &str = "X-Harvest-Audit-First-Seq";
/// HTTP header carrying the last (highest) `seq` in the batch. Unsigned — see
/// [`SHARD_HEADER`].
pub const LAST_SEQ_HEADER: &str = "X-Harvest-Audit-Last-Seq";

/// Default number of audit records claimed and delivered per batch.
pub const DEFAULT_EXPORT_BATCH_SIZE: i64 = 500;

/// Hard ceiling on the configurable batch size.
///
/// A batch is buffered in memory and `POSTed` as one body. Without a ceiling,
/// a misconfiguration could try to serialize an entire retention window into
/// one request.
pub const MAX_EXPORT_BATCH_SIZE: i64 = 5_000;

/// One exported audit record.
///
/// **The field set and JSON shape are a public contract** — a receiver's
/// index mappings depend on them. Do not reorder, rename, or drop a field
/// without a compatibility plan. Optional fields serialize as an explicit
/// `null` rather than being omitted, so a SIEM's schema inference sees a
/// stable object shape across every batch. The two chain fields are the
/// exception: they are omitted when absent (issue #1838).
///
/// Carries no workflow payloads, activity inputs, or signal bodies. The
/// audit trail is not a second PII store ([`crate::audit`]), and exporting it
/// must not make it one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditExportRecord {
    /// The shard whose database this record was read from — half of the
    /// receiver's dedup key and of the gap-detection tuple (AC4).
    pub shard: i32,
    /// Strictly monotonic, dense, per-shard sequence assigned by the
    /// exporter. The other half of `(shard, seq)`.
    pub seq: i64,
    /// The audit row's own primary key.
    pub id: Uuid,
    /// The shard the *operation* recorded itself against, straight from
    /// `harvest_audit_log.shard_id`.
    ///
    /// Distinct from [`Self::shard`], which names the database the record was
    /// read from and is the dedup dimension. The two normally agree. A
    /// control-plane mutation, though, writes its audit row on the default
    /// shard and names the shard it acted on. Exporting only one of them would
    /// silently break a receiver's correlation.
    pub shard_id: Option<i32>,
    pub occurred_at: Timestamp,
    pub actor: String,
    pub operation: String,
    pub target_type: String,
    pub target_id: Option<String>,
    pub route_or_command: String,
    pub request_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub status: String,
    pub error_summary: Option<String>,
    pub source: String,
    /// Lowercase hex of the link before this row (issue #1838).
    ///
    /// Present only on rows the chain covers. The field is omitted, not
    /// `null`, when absent. So a deployment without a chain key ships the
    /// same bytes as before. See [`crate::audit_chain`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain_prev: Option<String>,
    /// The newest `occurred_at` of every row chained before this one (issue
    /// #1838). The link covers it. Omitted when absent, as
    /// [`Self::chain_prev`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain_newest_before: Option<Timestamp>,
    /// Lowercase hex of the row's audit-chain link (issue #1838). Omitted
    /// when absent, as [`Self::chain_prev`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain_hash: Option<String>,
}

#[cfg(feature = "db")]
impl AuditExportRecord {
    /// Build the record the exporter ships for `row`, read from `shard`.
    ///
    /// Returns `None` for a row with no `export_seq`. A fabricated sequence
    /// would corrupt the receiver's gap accounting.
    ///
    /// The chain fields come along only when `shard` made the links. Another
    /// shard on the same database ships the row without them.
    #[must_use]
    pub fn from_row(shard: i32, row: crate::models::AuditExportRow) -> Option<Self> {
        let own = row.chain_shard == Some(shard);
        Some(Self {
            shard,
            seq: row.export_seq?,
            id: row.id,
            shard_id: row.shard_id,
            occurred_at: row.occurred_at,
            actor: row.actor,
            operation: row.operation,
            target_type: row.target_type,
            target_id: row.target_id,
            route_or_command: row.route_or_command,
            request_id: row.request_id,
            idempotency_key: row.idempotency_key,
            status: row.status,
            error_summary: row.error_summary,
            source: row.source,
            chain_prev: chain_hex(row.chain_prev.as_deref().filter(|_| own)),
            chain_newest_before: row.chain_newest_before.filter(|_| own),
            chain_hash: chain_hex(row.chain_hash.as_deref().filter(|_| own)),
        })
    }
}

/// Lowercase hex of a stored 32-byte link.
#[cfg(feature = "db")]
fn chain_hex(bytes: Option<&[u8]>) -> Option<String> {
    bytes
        .and_then(crate::audit_chain::from_bytes)
        .map(|hash| crate::audit_chain::to_hex(&hash))
}

/// Serialize a batch as JSON lines — one compact JSON object per line,
/// newline-terminated.
///
/// These are the exact bytes that get signed and delivered. A caller signs
/// *these* bytes, never a re-serialization, so the receiver verifies exactly
/// what it received. `serde_json` emits struct fields in
/// declaration order with no interior newlines, so the output is
/// deterministic — which is what makes a redrive byte-identical (AC6).
///
/// An empty slice produces zero bytes (callers never deliver an empty
/// batch).
///
/// # Errors
/// Returns `Err` only if a record fails to serialize. That cannot happen for
/// [`AuditExportRecord`]'s field types. It stays fallible so a future field
/// change cannot panic in the delivery path.
pub fn serialize_batch(records: &[AuditExportRecord]) -> Result<Vec<u8>, serde_json::Error> {
    let mut out = Vec::with_capacity(records.len() * 256);
    for record in records {
        serde_json::to_writer(&mut out, record)?;
        out.push(b'\n');
    }
    Ok(out)
}

/// Build the signed header set for one exported batch.
///
/// Uses the same `X-Harvest-Signature` HMAC-SHA256 scheme as issue #605
/// (delegating to [`crate::completion_callback::sign`], so the two can never
/// drift). **The signature covers the body only** — the shard/sequence/
/// timestamp headers are unauthenticated routing metadata; see
/// [`SHARD_HEADER`].
#[must_use]
pub fn export_headers(
    secret: &CallbackSecret,
    body: &[u8],
    shard: i32,
    first_seq: i64,
    last_seq: i64,
    now: Timestamp,
) -> Vec<(&'static str, String)> {
    vec![
        (
            SIGNATURE_HEADER,
            crate::completion_callback::sign(secret, body),
        ),
        (TIMESTAMP_HEADER, crate::time::rfc3339(now)),
        (SHARD_HEADER, shard.to_string()),
        (FIRST_SEQ_HEADER, first_seq.to_string()),
        (LAST_SEQ_HEADER, last_seq.to_string()),
    ]
}
