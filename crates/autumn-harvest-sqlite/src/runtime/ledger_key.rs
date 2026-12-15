//! The destruction of a write ledger digest key (issue #3075).
//!
//! Postgres erasure destroys the key of each erased execution. This backend
//! has no erase yet (#2945). So the runtime gives the same operation on its
//! own, and the later erase calls it for each execution that it erases.

use autumn_harvest::types::ExecutionId;

use super::SqliteRuntime;
use crate::error::SqliteResult;

impl SqliteRuntime {
    /// Destroy the write ledger digest key of `execution` (issue #3075).
    ///
    /// It deletes the sealed key and leaves a marker with no key material.
    /// The marker keeps a later attempt from adding a fresh key, so that
    /// attempt records no digest. No ledger row changes. So the keyed chain
    /// still verifies. The delete zeroes the freed page, so the live file and
    /// the root cannot recompute an old digest of the run. A WAL frame, a
    /// replica or a backup from before the call keeps the sealed key until
    /// that copy expires.
    ///
    /// This is the twin of the key step of Postgres erasure. It checks no
    /// run state, as `autumn_harvest::write_ledger::pg::destroy_key` checks
    /// none. A run with no key gets the marker too. A retention purge and
    /// a fleet delete remove the key with the run on their own.
    ///
    /// Returns `true` when a live key was deleted.
    ///
    /// # Errors
    ///
    /// [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) when a statement
    /// fails. The key then stays as it was.
    pub fn destroy_write_ledger_key(&self, execution: ExecutionId) -> SqliteResult<bool> {
        crate::write_ledger::destroy_key(&self.conn, execution)
    }
}
