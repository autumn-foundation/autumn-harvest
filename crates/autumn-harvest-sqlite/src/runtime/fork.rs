//! Fork of a workflow run.

use autumn_harvest::ExecutionId;
use autumn_harvest::fork_plan::{ForkResult, WorkflowForkRequest};

use crate::error::{SqliteError, SqliteResult};

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Fork `exec` to a new run with a new workflow id.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Unsupported`] in this build.
    pub fn fork(
        &mut self,
        _exec: ExecutionId,
        _request: WorkflowForkRequest,
    ) -> SqliteResult<ForkResult> {
        Err(SqliteError::Unsupported("fork".to_string()))
    }
}
