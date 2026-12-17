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
    ///
    /// Returns whether it sent a query. A warm cache sends none. The owner
    /// of an installed cache calls it on the file that holds the overrides.
    ///
    /// # Errors
    ///
    /// A failed read of the override table. The cache then keeps its last
    /// snapshot.
    pub fn refresh_run_defaults(&self) -> SqliteResult<bool> {
        crate::run_defaults::refresh_if_stale(self.run_defaults(), &self.conn)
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
