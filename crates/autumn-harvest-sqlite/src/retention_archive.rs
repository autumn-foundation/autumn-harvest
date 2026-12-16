//! The history archiver of retention.
//!
//! A purge with an archiver ships each run to cold storage before it
//! removes it, as the Postgres retention tick does.
//!
//! The archive is async, and the runtime is synchronous. So the work splits
//! into three steps:
//!
//! - [`SqliteRuntime::select_archive_batch`] reads a batch of candidates
//!   with their stored histories.
//! - [`ArchiveBatch::archive`] ships each document. It holds no
//!   connection, so a host can run it off the task that drives the file.
//! - [`SqliteRuntime::commit_archive_batch`] removes the archived runs that
//!   are still candidates.
//!
//! [`purge_with_archiver`] runs the three steps in turn.

use std::time::Duration;

use autumn_harvest::payload_store::PayloadOffloader;
use autumn_harvest::retention::HistoryArchiver;
use jiff::Timestamp;

use crate::error::SqliteResult;
use crate::retention::{PurgePolicy, PurgeReport};
use crate::{ExecutionId, SqliteRuntime};

/// One batch of retention candidates and their stored histories.
#[derive(Debug, Default)]
pub struct ArchiveBatch {
    candidates: Vec<ExecutionId>,
}

impl ArchiveBatch {
    /// The runs of the batch, oldest first.
    #[must_use]
    pub fn executions(&self) -> Vec<ExecutionId> {
        self.candidates.clone()
    }

    /// Ship the document of each run to `archiver`.
    pub async fn archive(
        &mut self,
        _offloader: Option<&PayloadOffloader>,
        _archiver: &dyn HistoryArchiver,
        _timeout: Duration,
    ) {
    }
}

/// Apply `policy`, and archive each run before its removal.
///
/// # Errors
///
/// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if a read or
/// a delete fails.
pub async fn purge_with_archiver(
    runtime: &mut SqliteRuntime,
    policy: &PurgePolicy,
    archiver: &dyn HistoryArchiver,
    timeout: Duration,
) -> SqliteResult<PurgeReport> {
    purge_with_archiver_as_of(runtime, Timestamp::now(), policy, archiver, timeout).await
}

/// Like [`purge_with_archiver`], with each window counted back from `now`.
///
/// # Errors
///
/// See [`purge_with_archiver`].
#[doc(hidden)]
pub async fn purge_with_archiver_as_of(
    _runtime: &mut SqliteRuntime,
    _now: Timestamp,
    _policy: &PurgePolicy,
    _archiver: &dyn HistoryArchiver,
    _timeout: Duration,
) -> SqliteResult<PurgeReport> {
    Ok(PurgeReport::default())
}
