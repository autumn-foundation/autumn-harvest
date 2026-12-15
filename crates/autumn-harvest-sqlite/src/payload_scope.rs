//! The Harvest files that share one payload store.
//!
//! Each file records the blobs that its own runs reference. A store that
//! several files share holds the blobs of each of them. So a delete of a
//! blob is safe only when no sharing file references it. A host that shares
//! one store across files sets a [`PayloadRefScope`] on each runtime, and
//! the orphan sweep and the purge release then read each of those files.

use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;

/// The future of [`PayloadRefScope::sharing_files`].
pub type PayloadScopeFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Vec<PathBuf>, PayloadScopeError>> + Send + 'a>>;

/// Why a scope cannot name its files.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PayloadScopeError {
    /// The scope cannot read its files now, for example after a failed
    /// directory listing. A later call can succeed.
    #[error("the files that share the payload store cannot be read: {0}")]
    Unreadable(String),
    /// The scope can never name every file, for example when other hosts
    /// keep some of them.
    #[error("the files that share the payload store cannot all be listed: {0}")]
    Incomplete(String),
}

/// The Harvest files that share the payload store of a runtime.
pub trait PayloadRefScope: Send + Sync {
    /// Every Harvest file that shares the store. The list can hold the own
    /// file of the runtime. A missing file references no blob.
    fn sharing_files(&self) -> PayloadScopeFuture<'_>;
}
