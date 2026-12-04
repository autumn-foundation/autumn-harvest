//! The history archiver hook and its future types.

/// Future type returned by [`HistoryArchiver::archive`].
pub type ArchiverFuture<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<Output = Result<(), Box<dyn std::error::Error + Send + Sync>>>
            + Send
            + 'a,
    >,
>;

/// Future type returned by [`HistoryArchiver::fetch`] (issue #1983).
///
/// `Ok(None)` means that the archive has no document for the run.
pub type ArchiveFetchFuture<'a> = std::pin::Pin<
    Box<
        dyn std::future::Future<
                Output = Result<
                    Option<crate::history_export::HistoryExportDocument>,
                    ArchiveFetchError,
                >,
            > + Send
            + 'a,
    >,
>;

/// Error returned by [`HistoryArchiver::fetch`] (issue #1983).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ArchiveFetchError {
    /// The archiver can write but cannot read back.
    #[error("the history archiver does not support read-back")]
    Unsupported,
    /// The store or the decode fails.
    #[error("archived history read failed: {0}")]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

/// Trait for pre-retention workflow history cold storage archivers.
///
/// The retention janitor calls it to ship the event history of a completed
/// execution to cold storage *before* the permanent delete.
///
/// Payload fields in the document are in their stored form. With a payload
/// codec on, they are codec envelopes (ciphertext). Issue #1983.
pub trait HistoryArchiver: Send + Sync + 'static {
    /// Ship the history export document to cold storage.
    ///
    /// On `Err`, the retention janitor keeps the execution and its events this
    /// tick. It retries on the next tick, so no data is lost.
    fn archive(&self, doc: &crate::history_export::HistoryExportDocument) -> ArchiverFuture<'_>;

    /// Read back the archived document for `execution_id` (issue #1983).
    ///
    /// The management API and Vantage call this to show a pruned run.
    /// The default returns [`ArchiveFetchError::Unsupported`], so an
    /// archiver that only writes still compiles.
    fn fetch(&self, execution_id: &crate::types::ExecutionId) -> ArchiveFetchFuture<'_> {
        let _ = execution_id;
        Box::pin(async { Err(ArchiveFetchError::Unsupported) })
    }
}

#[cfg(test)]
mod archive_fetch_tests {
    use super::{ArchiveFetchError, ArchiverFuture, HistoryArchiver};
    use crate::history_export::HistoryExportDocument;
    use crate::types::ExecutionId;

    /// An archiver that writes only, as every archiver did before issue #1983.
    struct WriteOnly;

    impl HistoryArchiver for WriteOnly {
        fn archive(&self, _doc: &HistoryExportDocument) -> ArchiverFuture<'_> {
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn default_fetch_is_unsupported() {
        let result = WriteOnly.fetch(&ExecutionId::new()).await;
        assert!(
            matches!(result, Err(ArchiveFetchError::Unsupported)),
            "a write-only archiver reports that it cannot read back"
        );
    }
}
