//! Completion callbacks on this runtime.

use std::sync::Arc;

use autumn_harvest::ExecutionId;
use autumn_harvest::completion_callback::{
    CallbackRuntimeConfig, CallbackTargetsError, SsrfPolicy, parse_and_validate_callback_targets,
};
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};

impl super::SqliteRuntime {
    /// Set the completion-callback config of this runtime. `None`, the
    /// default, writes no delivery row.
    ///
    /// Postgres keeps one config for the whole process. This runtime keeps
    /// its own, so two tenants in one process never share a secret.
    pub fn set_completion_callback_config(&mut self, config: Option<Arc<CallbackRuntimeConfig>>) {
        self.callback_config = config;
    }

    /// The completion-callback config of this runtime, if any.
    #[must_use]
    pub const fn completion_callback_config(&self) -> Option<&Arc<CallbackRuntimeConfig>> {
        self.callback_config.as_ref()
    }
}

/// Check the stored targets `stored` of the source `exec` of a copy that
/// sends them, and return them as JSON.
///
/// The terminal of the new run checks each target again and skips a
/// refused one in silence. So a live fork and a rerun refuse the copy
/// first, as the Postgres routes do. With no `config`, the policy is the
/// default one, which allows no host, as on a Postgres app with no
/// allowlist.
pub(super) fn checked_stored_targets(
    config: Option<&CallbackRuntimeConfig>,
    exec: ExecutionId,
    stored: Option<&str>,
) -> SqliteResult<Option<Value>> {
    let Some(text) = stored else {
        return Ok(None);
    };
    let refused = |error| SqliteError::StoredCallbackTargets {
        exec_id: exec,
        error,
    };
    let value: Value = serde_json::from_str(text)
        .map_err(|e| refused(CallbackTargetsError::Malformed(e.to_string())))?;
    let policy = config.map_or_else(SsrfPolicy::default, |config| config.ssrf_policy.clone());
    parse_and_validate_callback_targets(value.clone(), &policy).map_err(refused)?;
    Ok(Some(value))
}
