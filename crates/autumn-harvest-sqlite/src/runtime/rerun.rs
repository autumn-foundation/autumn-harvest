//! Operator rerun of a finished run.

use autumn_harvest::ExecutionId;
use autumn_harvest::rerun_plan::RerunOutcome;
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};

use super::SqliteRuntime;

/// The caller options of [`SqliteRuntime::rerun`].
#[derive(Debug, Clone, Default)]
pub struct SqliteRerunRequest {
    /// The input of the new run. `None` clones the stored input of the
    /// source. `Some(Value::Null)` is a real override.
    pub input_override: Option<Value>,
    /// The business key of the new run. `None` reuses the key of the source.
    pub workflow_id_override: Option<String>,
}

impl SqliteRuntime {
    /// Start a new run from the recorded start parameters of `exec`.
    ///
    /// # Errors
    ///
    /// Returns a refusal.
    pub fn rerun(
        &mut self,
        exec: ExecutionId,
        request: SqliteRerunRequest,
    ) -> SqliteResult<RerunOutcome> {
        drop(request);
        Err(SqliteError::Rerun(format!("rerun of {exec} is not built")))
    }
}
