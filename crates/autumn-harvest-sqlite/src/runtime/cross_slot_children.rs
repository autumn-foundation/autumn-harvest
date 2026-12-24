//! The parent side of a child in another slot file.
//!
//! The relay of the plugin reads the rows of this file, runs one op in the
//! file of each child, and records the result here. Each record is one
//! transaction of this file. See [`crate::cross_slot_child`].

use autumn_harvest::types::ParentClosePolicy;
use autumn_harvest::{ExecutionId, WorkflowEvent};

use super::SqliteRuntime;
use crate::cross_slot_child::{self, CrossSlotChild};
use crate::error::SqliteResult;

impl SqliteRuntime {
    /// The next page of the children that parents of this file placed in
    /// other slot files, at most `limit`.
    ///
    /// Each call reads the page after the page of the call before, and a
    /// short page starts again at the first row. So a full page never hides
    /// a later row. A row that failed waits its backoff. The read writes
    /// nothing.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the read fails or a row is corrupt.
    pub fn next_cross_slot_children(&self, limit: usize) -> SqliteResult<Vec<CrossSlotChild>> {
        let now = (self.now_fn)().as_millisecond();
        let after = self.cross_slot_cursor.borrow().clone();
        let rows = cross_slot_child::due(&self.conn, after.as_deref(), now, limit)?;
        *self.cross_slot_cursor.borrow_mut() = if rows.len() < limit {
            None
        } else {
            rows.last().map(|row| row.child.to_string())
        };
        Ok(rows)
    }

    /// Mark the row of `child` started: its file holds the child now.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the write fails.
    pub fn cross_slot_child_started(&mut self, child: ExecutionId) -> SqliteResult<()> {
        cross_slot_child::mark_started(&self.conn, child)
    }

    /// Clear the cancel flag of `child`: its file ended the child.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the write fails.
    pub fn cross_slot_cancel_delivered(&mut self, child: ExecutionId) -> SqliteResult<()> {
        cross_slot_child::clear_cancel(&self.conn, child)
    }

    /// Drop the row of `child`, which is owed nothing more. A cancel that
    /// came after the read keeps it.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the write fails.
    pub fn retire_cross_slot_child(&mut self, child: ExecutionId) -> SqliteResult<()> {
        cross_slot_child::retire(&self.conn, child)
    }

    /// Write the result `event` of the awaited `child` to `parent`, and drop
    /// the row, in one transaction. Returns `true` when the parent got the
    /// event. A parent that ended gets none. The next pass drives the
    /// parent.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the transaction fails.
    pub fn deliver_cross_slot_child(
        &mut self,
        child: ExecutionId,
        parent: ExecutionId,
        event: &WorkflowEvent,
    ) -> SqliteResult<bool> {
        let now = (self.now_fn)().as_millisecond();
        let tx = self.conn.transaction()?;
        let delivered = cross_slot_child::deliver(&tx, child, parent, event, now)?;
        tx.commit()?;
        Ok(delivered)
    }

    /// Record the parent-close cascade of the detached `child`, and drop the
    /// row, in one transaction.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the transaction fails.
    pub fn cross_slot_cascade_applied(
        &mut self,
        child: ExecutionId,
        parent: ExecutionId,
        policy: ParentClosePolicy,
    ) -> SqliteResult<()> {
        let tx = self.conn.transaction()?;
        cross_slot_child::cascaded(&tx, child, parent, policy)?;
        tx.commit()?;
        Ok(())
    }

    /// Count one failed relay step of `child`. The row then waits its
    /// backoff.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the write fails.
    pub fn cross_slot_child_failed(&mut self, child: ExecutionId, error: &str) -> SqliteResult<()> {
        let now = (self.now_fn)().as_millisecond();
        cross_slot_child::attempt_failed(&self.conn, child, error, now)
    }
}
