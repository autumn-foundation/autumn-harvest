//! The delivery of one claimed batch, shared by each backend.
//!
//! A store claims a batch and applies the outcome. Between the two, this
//! module serializes, signs and delivers the batch, bounded by the lease of
//! the claim. So the lease bound, the sink swap fence and the retry decision
//! have one copy for Postgres and `SQLite`.

use super::decisions::ExportOutcome;
use super::decisions::classify_export_outcome;
use super::runtime_config::AuditExportRuntimeConfig;
use super::runtime_config::read_global_audit_export_config;
use super::sink::AuditBatch;
use super::sink::SinkAttempt;
use super::wire::AuditExportRecord;
use super::wire::export_headers;
use super::wire::serialize_batch;
use jiff::Timestamp;

/// What a successful claim hands back to the delivery step.
#[derive(Debug, Clone)]
pub struct ClaimedBatch {
    /// The shard this batch belongs to.
    pub shard: i32,
    /// The epoch the post-delivery write must be guarded on.
    pub claim_epoch: i64,
    /// Failure count before this attempt, threaded into
    /// [`classify_export_outcome`](super::classify_export_outcome).
    pub consecutive_failures: i32,
    /// Records to deliver, ascending by `seq`. Never empty — a claim with
    /// nothing to send is released instead.
    pub records: Vec<AuditExportRecord>,
    /// When this claim's database lease expires — the same `lease_until`
    /// written to the cursor row inside the claim transaction.
    ///
    /// Delivery is bounded by what **remains** of this, not by the full lease
    /// (issue #953). The lease starts running when the claim commits.
    /// Serializing the batch and reaching the sink consume some of it. A sink
    /// call bounded by the whole lease can outlive the row lease. Another
    /// exporter can then reclaim the shard and bump the epoch, so this
    /// attempt's acknowledgement is refused. With sink latency near the lease,
    /// that repeats indefinitely. The cursor never advances and the sink gets
    /// the same batch over and over.
    pub lease_until: Timestamp,
}

/// Deliver `batch`, bounded by what remains of this claim's database lease.
///
/// Never the full `config.lease` (issue #953). The lease starts running when
/// the claim commits. Claiming, serializing and signing the batch have already
/// consumed part of it. Bounding by the whole lease would let the call outlive
/// the row lease. Another exporter can then reclaim the shard and bump the
/// epoch. So this attempt's acknowledgement is refused and the batch is
/// redelivered. At sink latencies near the lease, that never converges. The
/// cursor stays put while the sink receives the same batch forever.
///
/// An already-elapsed remainder is not skipped. It is an immediate timeout,
/// classified like any other transport failure. So the cursor is held and the
/// batch retried under a fresh claim. Never a loss.
pub(super) async fn deliver_within_lease(
    config: &AuditExportRuntimeConfig,
    batch: &AuditBatch<'_>,
    lease_until: Timestamp,
) -> SinkAttempt {
    let remaining = std::time::Duration::try_from(lease_until - Timestamp::now())
        .unwrap_or(std::time::Duration::ZERO);
    tokio::time::timeout(remaining, config.sink.deliver(batch))
        .await
        .unwrap_or_else(|_| {
            SinkAttempt::transport_error(format!(
                "audit sink did not respond within the {}s remaining on this claim's {}s \
                 export lease",
                remaining.as_secs(),
                config.lease.as_secs()
            ))
        })
}

/// Discard a delivery whose sink was replaced while it was in flight.
///
/// `read_global_audit_export_config` clones the `Arc` at the top of a tick. A
/// second runtime that publishes a different sink does not disturb that clone.
/// So the batch reaches the OLD destination (issue #953). `apply_outcome` is
/// guarded on `claim_epoch`, which a config swap does not change. So a 2xx
/// from the old sink would advance the cursor. The records would be
/// delivered, marked delivered, and absent from the SIEM the operator actually
/// configured.
///
/// Comparing the `Arc` this attempt used against the one now installed closes
/// that window. A mismatch becomes a transport failure, so the cursor is held
/// and the batch is redelivered under the new sink. The old sink keeps its
/// copy — that is the at-least-once contract, not a leak.
///
/// A `current` of `None` also counts as swapped. Export was turned off
/// mid-flight. Advancing the cursor on the retired sink's answer would strand
/// those records.
///
/// Takes `current` rather than reading the global itself. So the decision is
/// a pure function of its inputs, the same shape as
/// [`classify_export_outcome`]. A version that read the process-wide static
/// could only be tested by mutating that static. Two tests failed on CI for
/// exactly that reason while they passed locally.
pub(super) fn fence_against_sink_swap(
    attempt: SinkAttempt,
    delivered_with: &std::sync::Arc<AuditExportRuntimeConfig>,
    current: Option<&std::sync::Arc<AuditExportRuntimeConfig>>,
) -> SinkAttempt {
    if current.is_some_and(|current| std::sync::Arc::ptr_eq(current, delivered_with)) {
        return attempt;
    }
    SinkAttempt::transport_error(
        "the audit sink was replaced while this batch was in flight; holding the cursor so \
         the batch is redelivered to the newly configured sink"
            .to_string(),
    )
}

/// Deliver `claim` and decide what the store writes after it.
///
/// It serializes and signs the batch, and delivers it until `reserve`
/// before the end of the lease. The store then still has `reserve` to
/// apply the outcome inside the lease. A batch that does not serialize
/// backs off, so the shard does not spin. A sink that was replaced in
/// flight counts as a transport failure, as on the Postgres exporter.
pub async fn deliver_claim(
    config: &std::sync::Arc<AuditExportRuntimeConfig>,
    claim: &ClaimedBatch,
    reserve: std::time::Duration,
) -> ExportOutcome {
    let first_seq = claim.records.first().map_or(0, |r| r.seq);
    let last_seq = claim.records.last().map_or(0, |r| r.seq);
    let attempt = match serialize_batch(&claim.records) {
        Ok(body) => {
            let headers = export_headers(
                &config.secret,
                &body,
                claim.shard,
                first_seq,
                last_seq,
                Timestamp::now(),
            );
            let batch = AuditBatch {
                shard: claim.shard,
                first_seq,
                last_seq,
                records: &claim.records,
                body: &body,
                headers: &headers,
            };
            let deadline = claim.lease_until
                - jiff::SignedDuration::try_from(reserve).unwrap_or(jiff::SignedDuration::ZERO);
            let attempt = deliver_within_lease(config, &batch, deadline).await;
            fence_against_sink_swap(attempt, config, read_global_audit_export_config().as_ref())
        }
        Err(error) => {
            tracing::error!(
                shard = claim.shard,
                error = %error,
                "failed to serialize an audit export batch; holding the cursor"
            );
            SinkAttempt::transport_error(format!("batch serialization failed: {error}"))
        }
    };
    classify_export_outcome(
        &attempt,
        last_seq,
        claim.consecutive_failures,
        &config.backoff,
        Timestamp::now(),
    )
}
