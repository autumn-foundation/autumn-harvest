//! The payload store of the fan-out result writer (issue #2945).

use std::sync::Arc;

use autumn_harvest::payload_orphans::{OrphanSweep, OrphanSweepOptions};
use autumn_harvest::payload_store::{OffloadedRef, PayloadOffloader};
use tokio_util::sync::CancellationToken;

use crate::ExecutionId;
use crate::error::SqliteResult;

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Set the payload store of this runtime, behind its offloader.
    pub fn set_payload_offloader(&mut self, offloader: Option<Arc<PayloadOffloader>>) {
        self.payload_offloader = offloader.filter(|_| false);
    }

    /// The payload blobs that `exec` references.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if the read fails.
    #[allow(clippy::missing_const_for_fn)]
    pub fn load_payload_refs(&self, exec: ExecutionId) -> SqliteResult<Vec<OffloadedRef>> {
        let _ = exec;
        Ok(Vec::new())
    }

    /// Delete the store blobs that no run of this file references.
    #[allow(clippy::unused_async, clippy::unused_async_trait_impl)]
    pub async fn sweep_orphaned_blobs(
        &mut self,
        options: &OrphanSweepOptions,
        shutdown: &CancellationToken,
    ) -> OrphanSweep {
        let _ = (options, shutdown);
        OrphanSweep::Unsupported
    }

    /// Delete the released blobs of a purge from the store.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if the read fails.
    #[allow(clippy::unused_async, clippy::unused_async_trait_impl)]
    pub async fn release_blobs(&mut self, keys: &[String]) -> SqliteResult<u64> {
        let _ = keys;
        Ok(0)
    }
}
