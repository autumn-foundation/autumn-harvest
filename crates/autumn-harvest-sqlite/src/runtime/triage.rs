//! Triage tags and the legal hold of a run.

use autumn_harvest::{LegalHoldOutcome, TriageOutcome, TriagePatch};
use jiff::Timestamp;

use crate::ExecutionId;
use crate::error::{SqliteError, SqliteResult};

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Set, change or clear the triage tags of `exec`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Unsupported`] until the port lands.
    pub fn annotate_workflow(
        &mut self,
        _exec: ExecutionId,
        _patch: TriagePatch,
    ) -> SqliteResult<TriageOutcome> {
        Err(SqliteError::Unsupported("annotate_workflow".to_string()))
    }

    /// Place a legal hold on `exec`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Unsupported`] until the port lands.
    pub fn set_legal_hold(
        &mut self,
        _exec: ExecutionId,
        _reason: &str,
        _hold_until: Option<Timestamp>,
        _actor: &str,
    ) -> SqliteResult<LegalHoldOutcome> {
        Err(SqliteError::Unsupported("set_legal_hold".to_string()))
    }

    /// Release the legal hold of `exec`.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Unsupported`] until the port lands.
    pub fn release_legal_hold(&mut self, _exec: ExecutionId) -> SqliteResult<LegalHoldOutcome> {
        Err(SqliteError::Unsupported("release_legal_hold".to_string()))
    }
}
