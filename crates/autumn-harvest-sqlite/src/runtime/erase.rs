//! PII erasure of a terminal run.

use autumn_harvest::erase::EraseOutcome;

use crate::ExecutionId;
use crate::error::{SqliteError, SqliteResult};

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Erase the payloads of the terminal run `exec`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Unsupported`] until the erasure ships.
    pub fn erase_workflow_payloads(
        &mut self,
        exec: ExecutionId,
        _reason: &str,
    ) -> SqliteResult<EraseOutcome> {
        Err(SqliteError::Unsupported(format!("erasure of {exec}")))
    }
}
