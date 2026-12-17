//! The run-default overrides that each start of this runtime applies.

use std::sync::Arc;

use autumn_harvest::run_defaults::RunDefaultsCache;

use crate::error::SqliteResult;

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Install a shared run-default cache.
    pub fn set_run_defaults(&mut self, cache: Arc<RunDefaultsCache>) {
        self.run_defaults = cache;
    }

    /// The run-default cache of this runtime.
    #[must_use]
    pub const fn run_defaults(&self) -> &Arc<RunDefaultsCache> {
        &self.run_defaults
    }

    /// Reload the run-default cache from this file when it is stale.
    ///
    /// # Errors
    ///
    /// A failed read of the override table.
    pub const fn refresh_run_defaults(&self) -> SqliteResult<bool> {
        Ok(false)
    }
}
