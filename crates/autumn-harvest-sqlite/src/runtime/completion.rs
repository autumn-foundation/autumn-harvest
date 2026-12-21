//! Completion triggers on this runtime.

use autumn_harvest::completion_trigger::{CompletionTrigger, CompletionTriggerView, TerminalState};
use autumn_harvest::types::ExecutionId;
use uuid::Uuid;

use crate::completion_trigger::TriggerFire;
use crate::error::{SqliteError, SqliteResult};

// The stubs of the failing tests. The implementation replaces them.
#[allow(clippy::missing_const_for_fn, clippy::unnecessary_wraps)]
impl super::SqliteRuntime {
    /// Store the triggers in code as the static rows of this file.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn sync_completion_triggers(
        &mut self,
        _triggers: &[CompletionTrigger],
    ) -> SqliteResult<()> {
        Ok(())
    }

    /// Store one trigger.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn put_completion_trigger(&mut self, _trigger: &CompletionTrigger) -> SqliteResult<()> {
        Err(SqliteError::Unsupported("completion triggers".to_string()))
    }

    /// The triggers of this file.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn completion_triggers(&self) -> SqliteResult<Vec<CompletionTriggerView>> {
        Ok(Vec::new())
    }

    /// The fires row of a pair.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn completion_trigger_fire(
        &self,
        _source: ExecutionId,
        _trigger: Uuid,
    ) -> SqliteResult<Option<TriggerFire>> {
        Err(SqliteError::Unsupported("completion triggers".to_string()))
    }

    /// Evaluate the triggers of `exec` for `state`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn evaluate_completion_triggers(
        &mut self,
        _exec: ExecutionId,
        _state: TerminalState,
    ) -> SqliteResult<()> {
        Err(SqliteError::Unsupported("completion triggers".to_string()))
    }
}
