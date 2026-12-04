//! The embedder transport seam: one delivery attempt to a sink.

use super::wire::AuditExportRecord;

/// The result of one sink delivery attempt.
///
/// Either a response status was observed (`status`, whatever it was), or the
/// request never got one (`transport_error` — connect failure, timeout, TLS
/// or DNS error). Mirrors
/// [`crate::completion_callback::DeliveryAttempt`] rather than reusing it.
/// So a change to callback delivery semantics cannot silently alter
/// audit-export semantics. Here a misclassification costs a compliance gap,
/// not a missed notification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinkAttempt {
    pub status: Option<u16>,
    pub transport_error: Option<String>,
}

impl SinkAttempt {
    /// A response was received with this status (success or not).
    #[must_use]
    pub const fn success(status: u16) -> Self {
        Self {
            status: Some(status),
            transport_error: None,
        }
    }

    /// No response was received at all.
    #[must_use]
    pub const fn transport_error(message: String) -> Self {
        Self {
            status: None,
            transport_error: Some(message),
        }
    }

    /// `true` only for a 2xx response status.
    ///
    /// A 3xx is *not* a success. The plugin sink never follows redirects
    /// (`redirect::Policy::none()`). So a 3xx means the batch was not accepted
    /// and must be retried, not acknowledged.
    #[must_use]
    pub fn is_success(&self) -> bool {
        matches!(self.status, Some(s) if (200..300).contains(&s))
    }
}

/// One batch handed to an [`AuditSink`].
///
/// Carries both the canonical `body` (the signed bytes an HTTP sink POSTs
/// verbatim) and the parsed `records`. A non-HTTP sink, such as Kinesis, a
/// file or an OTLP-logs bridge, maps the structured form without re-parsing.
pub struct AuditBatch<'a> {
    /// Shard this batch was read from.
    pub shard: i32,
    /// Lowest `seq` in the batch.
    pub first_seq: i64,
    /// Highest `seq` in the batch; the position the cursor advances to on
    /// acknowledgement.
    pub last_seq: i64,
    /// The records, ascending by `seq`.
    pub records: &'a [AuditExportRecord],
    /// Canonical JSON-lines body — exactly the bytes covered by the
    /// signature in `headers`.
    pub body: &'a [u8],
    /// Signature, timestamp, shard, and sequence-range headers.
    pub headers: &'a [(&'static str, String)],
}

/// Future returned by [`AuditSink::deliver`].
pub type SinkFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = SinkAttempt> + Send + 'a>>;

/// An embedder-supplied (or plugin-default) transport for audit-record
/// export.
///
/// Implementations are a thin transport: hand `batch` to the destination and
/// report what happened. Batching, sequencing, HMAC signing, cursor
/// management, retry/backoff, and lag accounting all happen in core, above
/// this trait. An implementation **must not** acknowledge a batch it did not
/// durably accept. A `success` return advances the cursor past those records.
///
/// Core ships no HTTP client, so there is no default implementation here.
/// `autumn-harvest-plugin` supplies the `reqwest`-based signed-webhook sink,
/// as it does for [`crate::completion_callback::CompletionCallbackDeliverer`]
/// and [`crate::payload_store::PayloadStore`].
pub trait AuditSink: Send + Sync + 'static {
    fn deliver<'a>(&'a self, batch: &'a AuditBatch<'a>) -> SinkFuture<'a>;
}
