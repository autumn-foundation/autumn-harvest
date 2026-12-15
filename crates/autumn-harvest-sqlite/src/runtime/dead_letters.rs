//! The dead letter queue of the runtime, as on Postgres.

use autumn_harvest::dlq_model::{
    BulkDlqFilter, BulkDlqResult, DlqAggregateParams, DlqAggregatePartial, RedriveFilter,
    RedriveOutcome, RedriveResult,
};
use uuid::Uuid;

use crate::dead_letter::DeadLetter;
use crate::error::{SqliteError, SqliteResult};

use super::SqliteRuntime;

/// The refusal of each stub below.
fn not_built() -> SqliteError {
    SqliteError::Unsupported("dead letters".to_string())
}

impl SqliteRuntime {
    /// The dead letters, newest first.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn list_dead_letters(
        &self,
        _limit: i64,
        _owner: Option<&str>,
    ) -> SqliteResult<Vec<DeadLetter>> {
        Err(not_built())
    }

    /// The number of dead letters.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn dead_letter_count(&self) -> SqliteResult<i64> {
        Err(not_built())
    }

    /// The aggregate of the dead letters of this file.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn aggregate_dead_letters(
        &self,
        _params: &DlqAggregateParams,
    ) -> SqliteResult<DlqAggregatePartial> {
        Err(not_built())
    }

    /// Replay the dead letter `id`.
    ///
    /// # Errors
    ///
    /// Returns a refusal or a persistence error.
    pub fn replay_dead_letter(&mut self, _id: Uuid) -> SqliteResult<Uuid> {
        Err(not_built())
    }

    /// Replay the dead letters that match `filter`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn bulk_replay_dead_letters(
        &mut self,
        _filter: &BulkDlqFilter,
    ) -> SqliteResult<BulkDlqResult> {
        Err(not_built())
    }

    /// Delete the dead letters `ids`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn discard_dead_letters_batch(&mut self, _ids: &[Uuid]) -> SqliteResult<Vec<Uuid>> {
        Err(not_built())
    }

    /// Delete the dead letters that match `filter`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn bulk_discard_dead_letters(
        &mut self,
        _filter: &BulkDlqFilter,
    ) -> SqliteResult<BulkDlqResult> {
        Err(not_built())
    }

    /// Redrive the dead letter `id`.
    ///
    /// # Errors
    ///
    /// Returns a refusal or a persistence error.
    pub fn redrive_dead_letter(
        &mut self,
        _id: Uuid,
        _reason: Option<&str>,
    ) -> SqliteResult<RedriveOutcome> {
        Err(not_built())
    }

    /// Redrive the dead letters that match `filter`.
    ///
    /// # Errors
    ///
    /// Returns a persistence error.
    pub fn redrive_dead_letters(
        &mut self,
        _filter: &RedriveFilter,
        _reason: Option<&str>,
    ) -> SqliteResult<RedriveResult> {
        Err(not_built())
    }
}
