//! PII erasure of a terminal run, as the Postgres `erase_workflow_payloads`
//! does it.
//!
//! An erasure tombstones each payload field of the stored events of a run.
//! The event type, the `seq`, the order and the append time stay, so an
//! erased history still replays structurally. It also tombstones the run
//! row, the signals, the activity rows and the entity state snapshot. The
//! activity rows include the task inputs and their heartbeat checkpoints.
//! It tombstones the input of each external activity handoff too. It
//! deletes the log lines and the cost ledger rows.
//!
//! The gate refuses a run that is not terminal, and a run under an active
//! legal hold. The cascade then erases each terminal child. A child that is
//! not terminal, or under an active hold, is a skip, not a failure.
//!
//! One write transaction holds the gate reads and every scrub. So a hold
//! set after a list read is still seen, and a failure changes nothing.

use std::collections::HashSet;

use autumn_harvest::erase::{EraseFailure, EraseOutcome, SkippedChild};
use jiff::Timestamp;
use rusqlite::Connection;

use crate::ExecutionId;
use crate::erase as stored;
use crate::error::{SqliteError, SqliteResult};

use super::SqliteRuntime;

impl SqliteRuntime {
    /// Erase the payloads of the terminal run `exec` and of its terminal
    /// children, as the Postgres `erase_workflow_payloads` does.
    ///
    /// A repeat is idempotent. It reports no newly tombstoned field. The
    /// `reason` is for the audit row of the caller, as on Postgres.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown run, and
    /// [`SqliteError::EraseRefused`] for a run that is not terminal or that
    /// is under an active legal hold. A refusal writes nothing. Returns
    /// [`SqliteError::Sqlite`] when a write fails.
    pub fn erase_workflow_payloads(
        &mut self,
        exec: ExecutionId,
        _reason: &str,
    ) -> SqliteResult<EraseOutcome> {
        let now = (self.now_fn)();
        let tx = self.conn.transaction()?;
        let gate = stored::gate_row(&tx, exec)?.ok_or(SqliteError::ExecutionNotFound(exec))?;
        if let Some(refusal) = gate.refusal(&exec, now) {
            return Err(SqliteError::EraseRefused(refusal));
        }
        let mut visited = HashSet::from([exec]);
        let outcome = scrub_node(&tx, exec, now, &mut visited)?;
        tx.commit()?;
        // The cache holds the events from before the scrub.
        for erased in visited {
            self.history_cache.forget(erased);
        }
        Ok(outcome)
    }
}

/// Scrub the rows of one run that the gate passed, then cascade to its
/// children.
fn scrub_node(
    conn: &Connection,
    exec: ExecutionId,
    now: Timestamp,
    visited: &mut HashSet<ExecutionId>,
) -> SqliteResult<EraseOutcome> {
    let (events_scrubbed, fields_tombstoned) = stored::scrub_events(conn, exec)?;
    stored::scrub_execution_row(conn, exec)?;
    let signals_scrubbed = stored::scrub_signals(conn, exec)?;
    stored::scrub_activity_rows(conn, exec)?;
    stored::scrub_external_inputs(conn, exec)?;
    let logs_deleted = stored::delete_logs(conn, exec)?;
    let ledger_rows_deleted = stored::delete_ledger(conn, exec)?;
    let entity_states_scrubbed = stored::scrub_entity_state(conn, exec)?;
    let (children, skipped_children, failures) = cascade(conn, exec, now, visited)?;
    Ok(EraseOutcome {
        execution_id: exec.to_string(),
        events_scrubbed,
        fields_tombstoned,
        execution_row_scrubbed: true,
        // This backend keeps no execution summary.
        summary_scrubbed: false,
        signals_scrubbed,
        logs_deleted,
        // This backend keeps no durable stream chunk.
        stream_chunks_deleted: 0,
        ledger_rows_deleted,
        entity_states_scrubbed,
        // This backend keeps no completion delivery and no callback dead
        // letter.
        completion_deliveries_scrubbed: 0,
        dead_letters_scrubbed: 0,
        children,
        skipped_children,
        failures,
        // A file has one residence.
        prior_residences: Vec::new(),
        retired_residences: Vec::new(),
    })
}

/// The cascade of one run: the erased children, the skipped children and
/// the failures.
type Cascade = (Vec<EraseOutcome>, Vec<SkippedChild>, Vec<EraseFailure>);

/// Erase each child of `exec` that the gate passes.
///
/// The gate of each child is read again here, so a hold placed on a child
/// after a list read is still seen. The `visited` set guards against a
/// cycle of `parent_exec_id` links.
fn cascade(
    conn: &Connection,
    exec: ExecutionId,
    now: Timestamp,
    visited: &mut HashSet<ExecutionId>,
) -> SqliteResult<Cascade> {
    let mut children = Vec::new();
    let mut skipped = Vec::new();
    let failures = Vec::new();
    for child in stored::child_ids(conn, exec)? {
        if !visited.insert(child) {
            continue;
        }
        let Some(gate) = stored::gate_row(conn, child)? else {
            continue;
        };
        if let Some(skip) = gate.child_skip(&child, now) {
            skipped.push(skip);
            continue;
        }
        children.push(scrub_node(conn, child, now, visited)?);
    }
    Ok((children, skipped, failures))
}
