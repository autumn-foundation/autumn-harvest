//! The export of the write ledger stream: the sink seam, the wire batch and
//! one delivery (issue #3074).
//!
//! The ledger is its own stream on each backend (record section 5.2). It
//! reuses the transport, the signing, the backoff and the delivery rules of
//! `audit_export`, through a trait of its own. [`AuditSink`] does not
//! change, and the audit stream keeps its bytes.
//!
//! - [`WriteLedgerSink`] carries a [`WriteLedgerBatch`] of
//!   [`WriteLedgerRecord`] values. The plugin's `ReqwestAuditSink`
//!   implements both traits.
//! - [`WriteLedgerExport`] is the export half of the switch. It needs a
//!   signing secret and a chain key, because each ledger row is chained.
//! - [`deliver_ledger_claim`] runs one delivery of a claimed batch. The
//!   Postgres streamer and the `SQLite` streamer both call it, so the two
//!   send the same bytes and classify an attempt the same way.
//!
//! A batch carries keyed digests and codes, never a payload and never a
//! plain hash of a value (R29).
//!
//! [`AuditSink`]: crate::audit_export::AuditSink

use std::sync::Arc;

use super::WriteLedgerError;
use super::code::LedgerCode;
use super::ocsf::WriteLedgerRecord;
use crate::audit_chain::AuditChainKey;
use crate::audit_export::{
    DEFAULT_EXPORT_BATCH_SIZE, DEFAULT_EXPORT_LEASE, ExportBackoff, ExportOutcome,
    MAX_EXPORT_BATCH_SIZE, SinkAttempt, SinkFuture, classify_export_outcome,
};
use crate::completion_callback::{CallbackSecret, SIGNATURE_HEADER, TIMESTAMP_HEADER};
use crate::time::Timestamp;

/// HTTP header naming the stream of a batch. Unsigned, as the audit
/// headers: a receiver reads the stamp of each record in the signed body.
pub const LEDGER_STREAM_HEADER: &str = "X-Harvest-Ledger-Stream";
/// HTTP header naming the shard of a batch. Unsigned.
pub const LEDGER_SHARD_HEADER: &str = "X-Harvest-Ledger-Shard";
/// HTTP header carrying the lowest seq of a batch. Unsigned.
pub const LEDGER_FIRST_SEQ_HEADER: &str = "X-Harvest-Ledger-First-Seq";
/// HTTP header carrying the highest seq of a batch. Unsigned.
pub const LEDGER_LAST_SEQ_HEADER: &str = "X-Harvest-Ledger-Last-Seq";

/// One batch handed to a [`WriteLedgerSink`].
///
/// It carries the signed `body` and the parsed `records`. A non-HTTP sink
/// maps the records without a parse.
pub struct WriteLedgerBatch<'a> {
    /// The stream of the batch.
    pub stream_id: &'a LedgerCode,
    /// The shard whose database the batch came from.
    pub shard: i32,
    /// The lowest seq of the batch.
    pub first_seq: i64,
    /// The highest seq of the batch. The cursor moves here on success.
    pub last_seq: i64,
    /// The records, by ascending seq.
    pub records: &'a [WriteLedgerRecord],
    /// The JSON-lines body: exactly the bytes that the signature covers.
    pub body: &'a [u8],
    /// The signature, the time, the stream, the shard and the seq range.
    pub headers: &'a [(&'static str, String)],
}

/// The transport of the write ledger export.
///
/// It is a thin seam, as [`AuditSink`](crate::audit_export::AuditSink) is.
/// Core does the batching, the seq, the signing, the cursor and the backoff.
/// An implementation must not report success for a batch that it did not
/// durably accept, because success moves the cursor past it.
pub trait WriteLedgerSink: Send + Sync + 'static {
    /// Deliver `batch` once and report what happened.
    fn deliver<'a>(&'a self, batch: &'a WriteLedgerBatch<'a>) -> SinkFuture<'a>;

    /// The URL that the sink posts to, when it has one.
    ///
    /// The build compares it with the audit export webhook. The two streams
    /// must not share a destination, because a receiver dedupes each stream
    /// on its own seq.
    fn endpoint(&self) -> Option<&str> {
        None
    }
}

/// The export half of the write ledger switch.
///
/// With it, the streamer of each backend claims, chains and delivers the
/// ledger rows. Without it, rows stay in the store unstamped.
///
/// `Debug` prints the batch size and the lease, never a key or a secret.
#[derive(Clone)]
pub struct WriteLedgerExport {
    sink: Arc<dyn WriteLedgerSink>,
    secret: CallbackSecret,
    chain_key: AuditChainKey,
    batch_size: i64,
    lease: std::time::Duration,
    backoff: ExportBackoff,
}

impl WriteLedgerExport {
    /// An export through `sink`, with each batch signed under `secret` and
    /// each row chained under `chain_key`.
    ///
    /// The chain key is required: a ledger row gets its seq and its link in
    /// one write. Use a key apart from the audit chain key where you can.
    /// The domains keep the two chains apart either way.
    ///
    /// # Errors
    ///
    /// [`WriteLedgerError::EmptySecret`] for an empty signing secret. Its
    /// signature would carry no authenticity.
    pub fn new(
        sink: Arc<dyn WriteLedgerSink>,
        secret: CallbackSecret,
        chain_key: AuditChainKey,
    ) -> Result<Self, WriteLedgerError> {
        if secret.as_bytes().is_empty() {
            return Err(WriteLedgerError::EmptySecret);
        }
        Ok(Self {
            sink,
            secret,
            chain_key,
            batch_size: DEFAULT_EXPORT_BATCH_SIZE,
            lease: DEFAULT_EXPORT_LEASE,
            backoff: ExportBackoff::default(),
        })
    }

    /// Set the rows per batch, clamped to `1..=MAX_EXPORT_BATCH_SIZE`.
    #[must_use]
    pub fn with_batch_size(mut self, batch_size: i64) -> Self {
        self.batch_size = batch_size.clamp(1, MAX_EXPORT_BATCH_SIZE);
        self
    }

    /// Set the lease of a claim. It also bounds the sink call. A zero lease
    /// takes the default.
    #[must_use]
    pub const fn with_lease(mut self, lease: std::time::Duration) -> Self {
        self.lease = if lease.is_zero() {
            DEFAULT_EXPORT_LEASE
        } else {
            lease
        };
        self
    }

    /// Set the backoff after a failed delivery.
    #[must_use]
    pub const fn with_backoff(mut self, backoff: ExportBackoff) -> Self {
        self.backoff = backoff;
        self
    }

    /// The transport.
    #[must_use]
    pub fn sink(&self) -> &Arc<dyn WriteLedgerSink> {
        &self.sink
    }

    /// The chain key.
    #[must_use]
    pub const fn chain_key(&self) -> &AuditChainKey {
        &self.chain_key
    }

    /// The rows per batch.
    #[must_use]
    pub const fn batch_size(&self) -> i64 {
        self.batch_size
    }

    /// The lease of a claim.
    #[must_use]
    pub const fn lease(&self) -> std::time::Duration {
        self.lease
    }

    /// The backoff after a failed delivery.
    #[must_use]
    pub const fn backoff(&self) -> &ExportBackoff {
        &self.backoff
    }
}

impl std::fmt::Debug for WriteLedgerExport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteLedgerExport")
            .field("batch_size", &self.batch_size)
            .field("lease", &self.lease)
            .field("backoff", &self.backoff)
            .finish_non_exhaustive()
    }
}

/// A claimed batch: transaction 1 of the two-transaction shape.
///
/// The claim stamped the seq and the chain, took the next epoch and set the
/// lease. Delivery holds no lock and no connection.
#[derive(Debug, Clone)]
pub struct LedgerClaim {
    /// The stream of the batch.
    pub stream_id: LedgerCode,
    /// The shard whose database the batch came from.
    pub shard: i32,
    /// The epoch that the apply write is guarded on.
    pub claim_epoch: i64,
    /// The failure count before this attempt.
    pub consecutive_failures: i32,
    /// The records, by ascending seq. Never empty.
    pub records: Vec<WriteLedgerRecord>,
    /// The end of the lease that the claim wrote.
    pub lease_until: Timestamp,
}

impl LedgerClaim {
    /// The lowest seq of the batch.
    #[must_use]
    pub fn first_seq(&self) -> i64 {
        self.records.first().map_or(0, |r| r.stamp().seq)
    }

    /// The highest seq of the batch.
    #[must_use]
    pub fn last_seq(&self) -> i64 {
        self.records.last().map_or(0, |r| r.stamp().seq)
    }
}

/// Serialize records as JSON lines: one compact object per line, each line
/// ending in a newline.
///
/// These are the signed bytes. A redrive reads the same stored rows, so it
/// sends the same bytes.
///
/// # Errors
///
/// The error of `serde_json`, which a record cannot raise today. It stays
/// fallible, so a later field cannot panic in the delivery path.
pub fn serialize_ledger_batch(records: &[WriteLedgerRecord]) -> Result<Vec<u8>, serde_json::Error> {
    let mut out = Vec::with_capacity(records.len() * 1024);
    for record in records {
        serde_json::to_writer(&mut out, record)?;
        out.push(b'\n');
    }
    Ok(out)
}

/// The header set of one batch.
///
/// The signature is the `X-Harvest-Signature` HMAC of the audit export and
/// the completion callback. It covers the body only.
#[must_use]
pub fn ledger_export_headers(
    secret: &CallbackSecret,
    body: &[u8],
    stream_id: &LedgerCode,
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
        (LEDGER_STREAM_HEADER, stream_id.as_str().to_owned()),
        (LEDGER_SHARD_HEADER, shard.to_string()),
        (LEDGER_FIRST_SEQ_HEADER, first_seq.to_string()),
        (LEDGER_LAST_SEQ_HEADER, last_seq.to_string()),
    ]
}

/// Deliver `claim` once and classify the attempt.
///
/// The sink call ends `reserve` before the lease ends, so the apply write
/// still runs inside the lease. A call that runs out of time counts as a
/// transport failure: the cursor holds and the batch goes again. A batch
/// that does not serialize backs off too, so the shard does not spin.
pub async fn deliver_ledger_claim(
    export: &WriteLedgerExport,
    claim: &LedgerClaim,
    reserve: std::time::Duration,
) -> ExportOutcome {
    let first_seq = claim.first_seq();
    let last_seq = claim.last_seq();
    let attempt = match serialize_ledger_batch(&claim.records) {
        Ok(body) => {
            let headers = ledger_export_headers(
                &export.secret,
                &body,
                &claim.stream_id,
                claim.shard,
                first_seq,
                last_seq,
                Timestamp::now(),
            );
            let batch = WriteLedgerBatch {
                stream_id: &claim.stream_id,
                shard: claim.shard,
                first_seq,
                last_seq,
                records: &claim.records,
                body: &body,
                headers: &headers,
            };
            let left = std::time::Duration::try_from(claim.lease_until - Timestamp::now())
                .unwrap_or(std::time::Duration::ZERO)
                .saturating_sub(reserve);
            tokio::time::timeout(left, export.sink.deliver(&batch))
                .await
                .unwrap_or_else(|_| {
                    SinkAttempt::transport_error(format!(
                        "the write ledger sink did not answer within the {}s left on the \
                         {}s export lease",
                        left.as_secs(),
                        export.lease.as_secs()
                    ))
                })
        }
        Err(error) => {
            SinkAttempt::transport_error(format!("ledger batch serialization failed: {error}"))
        }
    };
    classify_export_outcome(
        &attempt,
        last_seq,
        claim.consecutive_failures,
        &export.backoff,
        Timestamp::now(),
    )
}

/// The part of the lease that the apply write keeps: the given bound, but
/// at most half of the lease.
///
/// A short lease thus keeps half of its time for the sink call.
#[must_use]
pub fn apply_reserve(
    lease: std::time::Duration,
    bound: std::time::Duration,
) -> std::time::Duration {
    bound.min(lease / 2)
}

/// The cursor row of one stream on one shard, as a store reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerCursorState {
    /// The highest seq handed out. It never moves back.
    pub last_assigned_seq: i64,
    /// The highest seq that a sink acknowledged.
    pub last_acked_seq: i64,
    /// The epoch of the last claim. It never moves back.
    pub claim_epoch: i64,
    /// The end of the lease of the claim in flight, if any.
    pub lease_until: Option<Timestamp>,
    /// The earliest time of the next claim, after a backoff.
    pub next_attempt_at: Timestamp,
    /// The failures since the last success.
    pub consecutive_failures: i32,
    /// Whether an operator retired the cursor.
    pub retired: bool,
    /// The chain checkpoint columns.
    pub chain: super::chain::LedgerCursorChain,
}

impl LedgerCursorState {
    /// Whether a claim may take the cursor at `now`.
    ///
    /// A retired cursor is inert. A cursor in backoff, or under a live lease
    /// of another attempt, is not due.
    #[must_use]
    pub fn is_due(&self, now: Timestamp) -> bool {
        !self.retired
            && self.next_attempt_at <= now
            && self.lease_until.is_none_or(|until| until <= now)
    }
}

/// The exported record of a stamped row.
///
/// # Errors
///
/// - [`WriteLedgerError::Row`] with the rule `stamp` for a row with no
///   stamp. A record with a made-up seq would break the gap check of the
///   receiver.
/// - The errors of [`WriteLedgerRecord::new`].
pub fn ledger_record(
    stream_id: &LedgerCode,
    shard: i32,
    stored: super::row::StoredLedgerEntry,
) -> Result<WriteLedgerRecord, WriteLedgerError> {
    let export = stored.export.ok_or(WriteLedgerError::Row("stamp"))?;
    let stamp = super::ocsf::LedgerStamp::new(
        stream_id.clone(),
        shard,
        export.seq,
        export.chain_prev,
        export.chain_hash,
    );
    WriteLedgerRecord::new(stored.entry, stamp)
}

/// The stream code of [`super::WRITE_LEDGER_STREAM`]. The compiler checks
/// the code.
pub const LEDGER_STREAM: LedgerCode = LedgerCode::from_static(super::WRITE_LEDGER_STREAM);
