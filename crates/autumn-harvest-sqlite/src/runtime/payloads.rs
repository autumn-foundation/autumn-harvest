//! The payload store of the fan-out result writer.

use std::collections::HashSet;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use autumn_harvest::error::{HarvestError, HarvestResult};
use autumn_harvest::payload_orphans::{
    OrphanSweep, OrphanSweepOptions, OrphanSweepReport, OrphanSweepState,
    release_unreferenced_blobs, sweep_orphaned_blobs_with,
};
use autumn_harvest::payload_store::{OffloadedRef, PayloadOffloader};
use autumn_harvest::retention::RetentionConfig;
use tokio_util::sync::CancellationToken;

use rusqlite::Connection;

use crate::error::{SqliteError, SqliteResult};
use crate::payload_refs;
use crate::{ExecutionId, PayloadRefScope, PayloadScopeError};

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Set the payload store of this runtime, behind its offloader.
    ///
    /// Each append then moves each payload field over the offload threshold
    /// to the store, as the Postgres worker does. History keeps a small
    /// reference, and each replay load reads the field back. So the payload
    /// caps count the reference. A fan-out with the result writer stores
    /// each result in the store too.
    ///
    /// Each offload records `harvest.payload.offloaded` on the recorder of
    /// [`set_metrics`](Self::set_metrics), as the Postgres builder gives its
    /// offloader the recorder of the engine. The recorder of `offloader`
    /// itself records nothing here.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] when `SQLite` refuses the codec
    /// functions.
    pub fn set_payload_offloader(
        &mut self,
        offloader: Option<Arc<PayloadOffloader>>,
    ) -> SqliteResult<()> {
        let offloader =
            offloader.map(|offloader| Arc::new(offloader.with_metrics(Arc::clone(&self.metrics))));
        crate::codec::install_with_store(
            &self.conn,
            self.payload_codecs.clone(),
            offloader.clone(),
        )?;
        // A parked context holds the old offload threshold.
        self.history_cache.drop_residents();
        self.payload_offloader = offloader;
        Ok(())
    }

    /// The payload store of this runtime, behind its offloader.
    #[must_use]
    pub const fn payload_offloader(&self) -> Option<&Arc<PayloadOffloader>> {
        self.payload_offloader.as_ref()
    }

    /// Does the store of this runtime take `value` out of line?
    ///
    /// A value over the offload threshold goes to the store when it is
    /// appended. So a cap counts its reference and does not apply to it.
    pub(super) fn offloads(&self, value: &serde_json::Value) -> bool {
        self.payload_offloader.as_ref().is_some_and(|offloader| {
            serde_json::to_vec(value).is_ok_and(|bytes| bytes.len() as u64 > offloader.threshold())
        })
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

    /// Delete the store blobs that no run of a sharing file references.
    ///
    /// The shared body of the Postgres sweep lists the store, skips a blob
    /// younger than the grace period and deletes the rest. Each page checks
    /// its keys against `harvest_payload_refs` of this file and of each file
    /// that the scope names. A file that cannot be read stops the sweep
    /// before any delete. A scope that cannot name every file deletes
    /// nothing. A runtime with no store returns [`OrphanSweep::Unsupported`].
    pub async fn sweep_orphaned_blobs(
        &mut self,
        options: &OrphanSweepOptions,
        shutdown: &CancellationToken,
    ) -> OrphanSweep {
        let Some(offloader) = self.payload_offloader.clone() else {
            return OrphanSweep::Unsupported;
        };
        if let Some(reason) = self.incomplete_scope().await {
            return OrphanSweep::Swept(OrphanSweepReport {
                next_cursor: options.cursor.clone(),
                error: Some(reason),
                ..OrphanSweepReport::default()
            });
        }
        let scope = self.payload_ref_scope.clone();
        // A unique borrow keeps the future `Send`. A shared borrow of a
        // connection is not `Send`, because a connection is not `Sync`.
        let conn = &mut self.conn;
        let referenced = move |keys: Vec<String>| sweep_check(&*conn, scope.clone(), keys);
        sweep_orphaned_blobs_with(offloader.store().as_ref(), referenced, options, shutdown).await
    }

    /// One pass of the orphan sweep of a retention loop.
    ///
    /// This is the pass that the Postgres retention loop runs on each tick.
    /// It reads the grace of `config`, at most a bounded count of pages, and
    /// resumes at the cursor of `state`. No grace skips the pass. A missing
    /// store, a store that cannot list and a grace out of range each turn it
    /// off in `state`, with one log line. A scope that cannot name every
    /// sharing file skips each pass, with one log line. The metrics of the
    /// runtime record the outcome.
    pub async fn run_orphan_sweep_pass(
        &mut self,
        config: &RetentionConfig,
        state: &mut OrphanSweepState,
        shutdown: &CancellationToken,
    ) {
        let active = config.payload_orphan_grace().is_some()
            && !state.is_disabled()
            && self.payload_offloader.is_some();
        if active && self.incomplete_scope().await.is_some() {
            return;
        }
        let offloader = self.payload_offloader.clone();
        let metrics = Arc::clone(&self.metrics);
        let scope = self.payload_ref_scope.clone();
        // A unique borrow keeps the future `Send`, as in the direct sweep.
        let conn = &mut self.conn;
        let referenced = move |keys: Vec<String>| sweep_check(&*conn, scope.clone(), keys);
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
    /// The call checks each key again first, in this file and in each file
    /// that the scope names. So a blob that any run of a sharing file
    /// references now stays. A content-addressed store gives one key to
    /// equal bytes, so two files can name one blob. A scope that cannot name
    /// every file deletes nothing, with one log line. A failed delete only
    /// leaks storage, so the call logs it and goes on. The orphan sweep
    /// deletes that blob later. A runtime with no store deletes nothing.
    /// Returns the count of deleted blobs.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if the read
    /// of this file fails. Returns
    /// [`SqliteError::PayloadScope`](crate::SqliteError::PayloadScope) if a
    /// sharing file cannot be read. The call then deletes nothing.
    pub async fn release_blobs(&mut self, keys: &[String]) -> SqliteResult<u64> {
        let Some(offloader) = self.payload_offloader.clone() else {
            return Ok(0);
        };
        // The release rule is the one that the Postgres purge uses. Only the
        // reference check is local.
        let check = referenced_in_scope(&self.conn, self.payload_ref_scope.clone(), keys.to_vec());
        let released = release_unreferenced_blobs(offloader.store().as_ref(), keys, |_| check);
        match released.await {
            Err(SqliteError::PayloadScope(PayloadScopeError::Incomplete(reason))) => {
                self.log_incomplete_scope(&reason);
                Ok(0)
            }
            other => other,
        }
    }

    /// The reason that the scope cannot name every sharing file, if any.
    ///
    /// The first such answer logs one line. A scope that cannot be read now
    /// returns `None`, so the reference check of each page fails closed.
    async fn incomplete_scope(&mut self) -> Option<String> {
        let scope = self.payload_ref_scope.clone()?;
        match scope.sharing_files().await {
            Err(PayloadScopeError::Incomplete(reason)) => {
                self.log_incomplete_scope(&reason);
                Some(format!(
                    "the files that share the payload store cannot all be listed: {reason}"
                ))
            }
            Ok(_) | Err(PayloadScopeError::Unreadable(_)) => None,
        }
    }

    /// Log once that the orphan sweep and the release delete are off.
    fn log_incomplete_scope(&mut self, reason: &str) {
        if !self.payload_scope_off_logged {
            self.payload_scope_off_logged = true;
            tracing::warn!(
                %reason,
                "harvest-sqlite deletes no payload blob: \
                 the files that share the payload store cannot all be listed"
            );
        }
    }
}

/// The future of one reference check across the sharing files.
type RefCheck = Pin<Box<dyn Future<Output = SqliteResult<HashSet<String>>> + Send>>;

/// The reference check of one page of the orphan sweep.
fn sweep_check(
    conn: &Connection,
    scope: Option<Arc<dyn PayloadRefScope>>,
    keys: Vec<String>,
) -> impl Future<Output = HarvestResult<HashSet<String>>> + Send + use<> {
    let check = referenced_in_scope(conn, scope, keys);
    async move {
        check
            .await
            .map_err(|error| HarvestError::Database(error.to_string()))
    }
}

/// The subset of `keys` that this file or a file of `scope` references.
///
/// The own file is read first, on `conn`. Only the keys that it does not
/// name go to the other files. The future holds no borrow of `conn`, so it
/// stays `Send`. A file that cannot be read fails the whole check, as the
/// Postgres check of each shard does. The caller then deletes nothing.
fn referenced_in_scope(
    conn: &Connection,
    scope: Option<Arc<dyn PayloadRefScope>>,
    keys: Vec<String>,
) -> RefCheck {
    let mut referenced = match payload_refs::referenced_keys(conn, &keys) {
        Ok(referenced) => referenced,
        Err(error) => return Box::pin(std::future::ready(Err(error))),
    };
    let rest: Vec<String> = keys
        .into_iter()
        .filter(|key| !referenced.contains(key))
        .collect();
    let Some(scope) = scope.filter(|_| !rest.is_empty()) else {
        return Box::pin(std::future::ready(Ok(referenced)));
    };
    let own = conn
        .path()
        .filter(|path| !path.is_empty())
        .map(|path| canonical(Path::new(path)));
    Box::pin(async move {
        let files = scope.sharing_files().await?;
        for file in files {
            if own.as_deref() == Some(canonical(&file).as_path()) {
                continue;
            }
            let found = payload_refs::referenced_keys_in_file(&file, &rest).map_err(|error| {
                PayloadScopeError::Unreadable(format!("{}: {error}", file.display()))
            })?;
            referenced.extend(found);
        }
        Ok(referenced)
    })
}

/// `path` with its links resolved, or `path` itself when it is missing.
fn canonical(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}
