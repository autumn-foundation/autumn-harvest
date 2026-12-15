//! The payload store of the fan-out result writer.

use std::sync::Arc;

use autumn_harvest::error::HarvestError;
use autumn_harvest::payload_orphans::{
    OrphanSweep, OrphanSweepOptions, OrphanSweepState, sweep_orphaned_blobs_with,
};
use autumn_harvest::payload_store::{OffloadedRef, PayloadOffloader};
use autumn_harvest::retention::RetentionConfig;
use tokio_util::sync::CancellationToken;

use crate::ExecutionId;
use crate::PayloadRefScope;
use crate::error::SqliteResult;
use crate::payload_refs;

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Set the payload store of this runtime, behind its offloader.
    ///
    /// A fan-out with the result writer then stores each result in the
    /// store, as the Postgres worker does. The offload threshold of the
    /// offloader has no effect here. This backend does not move an
    /// over-threshold payload out of line, so the input caps still apply.
    pub fn set_payload_offloader(&mut self, offloader: Option<Arc<PayloadOffloader>>) {
        // A parked context holds the old offload threshold.
        self.history_cache.drop_residents();
        self.payload_offloader = offloader;
    }

    /// The payload store of this runtime, behind its offloader.
    #[must_use]
    pub const fn payload_offloader(&self) -> Option<&Arc<PayloadOffloader>> {
        self.payload_offloader.as_ref()
    }

    /// Set the files that share the payload store of this runtime.
    ///
    /// A host that gives one store to several Harvest files sets it on each
    /// runtime. `None` checks the own file only.
    pub fn set_payload_ref_scope(&mut self, scope: Option<Arc<dyn PayloadRefScope>>) {
        self.payload_ref_scope = scope;
    }

    /// The files that share the payload store of this runtime.
    #[must_use]
    pub fn payload_ref_scope(&self) -> Option<&Arc<dyn PayloadRefScope>> {
        self.payload_ref_scope.as_ref()
    }

    /// The payload blobs that `exec` references, ordered by key.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if the read fails.
    pub fn load_payload_refs(&self, exec: ExecutionId) -> SqliteResult<Vec<OffloadedRef>> {
        payload_refs::load_refs(&self.conn, exec)
    }

    /// Delete the store blobs that no run of this file references.
    ///
    /// The shared body of the Postgres sweep lists the store, skips a blob
    /// younger than the grace period and deletes the rest. Each page checks
    /// its keys against `harvest_payload_refs`. A runtime with no store
    /// returns [`OrphanSweep::Unsupported`].
    pub async fn sweep_orphaned_blobs(
        &mut self,
        options: &OrphanSweepOptions,
        shutdown: &CancellationToken,
    ) -> OrphanSweep {
        let Some(offloader) = self.payload_offloader.clone() else {
            return OrphanSweep::Unsupported;
        };
        // A unique borrow keeps the future `Send`. A shared borrow of a
        // connection is not `Send`, because a connection is not `Sync`.
        let conn = &mut self.conn;
        let referenced = move |keys: Vec<String>| {
            std::future::ready(
                payload_refs::referenced_keys(conn, &keys)
                    .map_err(|error| HarvestError::Database(error.to_string())),
            )
        };
        sweep_orphaned_blobs_with(offloader.store().as_ref(), referenced, options, shutdown).await
    }

    /// One pass of the orphan sweep of a retention loop.
    ///
    /// This is the pass that the Postgres retention loop runs on each tick.
    /// It reads the grace of `config`, at most a bounded count of pages, and
    /// resumes at the cursor of `state`. No grace skips the pass. A missing
    /// store, a store that cannot list and a grace out of range each turn it
    /// off in `state`, with one log line. The metrics of the runtime record
    /// the outcome.
    pub async fn run_orphan_sweep_pass(
        &mut self,
        config: &RetentionConfig,
        state: &mut OrphanSweepState,
        shutdown: &CancellationToken,
    ) {
        let offloader = self.payload_offloader.clone();
        let metrics = Arc::clone(&self.metrics);
        // A unique borrow keeps the future `Send`, as in the direct sweep.
        let conn = &mut self.conn;
        let referenced = move |keys: Vec<String>| {
            std::future::ready(
                payload_refs::referenced_keys(conn, &keys)
                    .map_err(|error| HarvestError::Database(error.to_string())),
            )
        };
        autumn_harvest::payload_orphans::run_orphan_sweep_pass(
            referenced,
            config,
            offloader.as_deref(),
            state,
            metrics.as_ref(),
            shutdown,
        )
        .await;
    }

    /// Delete the released blobs of a purge from the store.
    ///
    /// The call checks each key again first, so a blob that a run references
    /// now stays. A failed delete only leaks storage, so the call logs it and
    /// goes on. The orphan sweep deletes that blob later. A runtime with no
    /// store deletes nothing. Returns the count of deleted blobs.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if the read fails.
    pub async fn release_blobs(&mut self, keys: &[String]) -> SqliteResult<u64> {
        let Some(offloader) = self.payload_offloader.clone() else {
            return Ok(0);
        };
        let still_referenced = payload_refs::referenced_keys(&self.conn, keys)?;
        let mut deleted = 0;
        for key in keys.iter().filter(|key| !still_referenced.contains(*key)) {
            match offloader.store().delete(key).await {
                Ok(()) => deleted += 1,
                Err(error) => tracing::warn!(
                    blob_key = %key,
                    error = %error.0,
                    "failed to delete a released payload blob; leaving it for the orphan sweep"
                ),
            }
        }
        Ok(deleted)
    }
}
