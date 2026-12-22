//! Completion callbacks on this runtime.

use std::sync::Arc;

use autumn_harvest::completion_callback::CallbackRuntimeConfig;

impl super::SqliteRuntime {
    /// Set the completion-callback config of this runtime. `None`, the
    /// default, writes no delivery row.
    ///
    /// Postgres keeps one config for the whole process. This runtime keeps
    /// its own, so two tenants in one process never share a secret.
    pub fn set_completion_callback_config(&mut self, config: Option<Arc<CallbackRuntimeConfig>>) {
        self.callback_config = config;
    }
}
