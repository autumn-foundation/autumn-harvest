//! The run-default overrides that each start of this runtime applies.
//!
//! An operator can override five values of a type: the execution timeout,
//! the SLA, the chain cap, the concurrency limit and the quota caps. An
//! override wins over the declared value at each new start.
//! [`WorkflowPolicies::get`](super::WorkflowPolicies::get)
//! applies it. A run in flight keeps its stored values.
//!
//! A standalone runtime reloads its cache from its own file when the cache
//! is older than [`RUN_DEFAULTS_TTL`](autumn_harvest::run_defaults::RUN_DEFAULTS_TTL). It checks at each drive pass and at
//! each start, so a change in the file reaches it within one TTL. An app
//! that installs one shared cache on many runtimes reloads it itself.

use std::sync::Arc;

use autumn_harvest::run_defaults::RunDefaultsCache;

use crate::error::SqliteResult;

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Install a shared run-default cache.
    ///
    /// From then on, this runtime never reloads the cache. Its owner reloads
    /// it, as the plugin reloads one cache from the control file for each
    /// tenant runtime. A route that changes an override writes it through to
    /// the same cache.
    pub fn set_run_defaults(&mut self, cache: Arc<RunDefaultsCache>) {
        self.workflow_policies.install(cache);
    }

    /// The run-default cache of this runtime.
    ///
    /// A route writes a change through to it after its write commits, as on
    /// Postgres. The next reload then reads the stored row.
    #[must_use]
    pub const fn run_defaults(&self) -> &Arc<RunDefaultsCache> {
        self.workflow_policies.run_defaults()
    }

    /// Reload the run-default cache from this file when it is older than
    /// [`RUN_DEFAULTS_TTL`](autumn_harvest::run_defaults::RUN_DEFAULTS_TTL), or never loaded.
    /// With a store set by [`Self::set_run_default_store`], it reads the
    /// store instead.
    ///
    /// Returns whether it sent a query. A warm cache sends none. The owner
    /// of an installed cache calls it on the file that holds the overrides.
    ///
    /// # Errors
    ///
    /// A failed read of the override table. The cache then keeps its last
    /// snapshot.
    pub fn refresh_run_defaults(&self) -> SqliteResult<bool> {
        let Some(store) = self.workflow_policies.store() else {
            return crate::run_defaults::refresh_if_stale(self.run_defaults(), &self.conn);
        };
        let cache = self.run_defaults();
        if !cache.is_stale(autumn_harvest::run_defaults::RUN_DEFAULTS_TTL) {
            return Ok(false);
        }
        if let Some(conn) = open_control(Some(store))? {
            crate::run_defaults::refresh(cache, &conn)?;
        }
        Ok(true)
    }

    /// Read the overrides from the database at `store`, not from this file.
    ///
    /// A fleet with many hosts keeps its overrides on its control database,
    /// which every host shares. Each runtime of the fleet then reloads its
    /// cache from there, and each batch of a recompute or a raise checks the
    /// override there. So a change on one host reaches every host. `None`
    /// reads this file again, or the path that a batch names.
    pub fn set_run_default_store(&mut self, store: Option<std::path::PathBuf>) {
        self.workflow_policies.set_store(store);
    }

    /// Move one batch of the in-flight runs of `workflow_name` on this file
    /// to `sla`.
    ///
    /// `control` is the path of the control file, which holds the override.
    /// `None` means that this file is the control file. Returns the count
    /// of moved runs, or `None` when a newer change replaced `sla`. See
    /// [`crate::run_defaults::recompute_batch`].
    ///
    /// # Errors
    ///
    /// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the control
    /// file does not open, else as [`crate::run_defaults::recompute_batch`].
    pub fn recompute_sla_batch(
        &self,
        control: Option<&std::path::Path>,
        workflow_name: &str,
        code_sla: Option<std::time::Duration>,
        sla: Option<std::time::Duration>,
    ) -> SqliteResult<Option<u64>> {
        let store = open_control(self.workflow_policies.store().or(control))?;
        crate::run_defaults::recompute_batch(
            &self.conn,
            store.as_ref(),
            workflow_name,
            code_sla,
            sla,
        )
    }

    /// Set the stored cap of one batch of the live task rows of
    /// `activity_name` on this file to `cap`.
    ///
    /// `control` is the path of the control file, which holds the override.
    /// `None` means that this file is the control file. Returns the count
    /// of changed rows, or `None` when a newer change replaced `cap`. See
    /// [`crate::run_defaults::cap_rewrite_batch`].
    ///
    /// # Errors
    ///
    /// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the control
    /// file does not open, else as [`crate::run_defaults::cap_rewrite_batch`].
    pub fn activity_cap_batch(
        &self,
        control: Option<&std::path::Path>,
        activity_name: &str,
        code_cap: u32,
        cap: u32,
    ) -> SqliteResult<Option<u64>> {
        let store = open_control(self.workflow_policies.store().or(control))?;
        crate::run_defaults::cap_rewrite_batch(
            &self.conn,
            store.as_ref(),
            activity_name,
            code_cap,
            cap,
        )
    }

    /// Raise the stored concurrency limit of one batch of the open runs of
    /// `workflow_name` on this file to `limit`.
    ///
    /// `control` is the path of the control file, which holds the override.
    /// `None` means that this file is the control file. `code` is the code
    /// policy of the type. Returns the count of raised runs, or `None` when
    /// a newer change replaced `limit`. See [`crate::run_defaults::raise_batch`].
    ///
    /// # Errors
    ///
    /// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when the control
    /// file does not open, else as [`crate::run_defaults::raise_batch`].
    pub fn concurrency_raise_batch(
        &self,
        control: Option<&std::path::Path>,
        workflow_name: &str,
        code: autumn_harvest::concurrency::ConcurrencyPolicy,
        limit: u32,
    ) -> SqliteResult<Option<u64>> {
        let store = open_control(self.workflow_policies.store().or(control))?;
        crate::run_defaults::raise_batch(&self.conn, store.as_ref(), workflow_name, code, limit)
    }

    /// Reload a cache that this runtime owns, when it is stale.
    ///
    /// A failed reload keeps the last snapshot and logs a warning, as the
    /// Postgres refresh loop does. A start never fails on it.
    pub(super) fn refresh_own_run_defaults(&self) {
        if !self.workflow_policies.owns_cache() {
            return;
        }
        if let Err(error) = self.refresh_run_defaults() {
            tracing::warn!(%error, "cannot reload the run-default overrides; the last snapshot stays");
        }
    }
}

/// A read connection on the control file at `control`, or `None` when the
/// file of the runtime is the control file.
fn open_control(control: Option<&std::path::Path>) -> SqliteResult<Option<rusqlite::Connection>> {
    let Some(path) = control else {
        return Ok(None);
    };
    let conn = rusqlite::Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    // The read waits for the writer of the control file to commit.
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    Ok(Some(conn))
}
