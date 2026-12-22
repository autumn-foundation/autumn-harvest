//! PII erasure of a terminal run, as the Postgres `erase_workflow_payloads`
//! does it.
//!
//! An erasure tombstones each payload field of the stored events of a run.
//! The event type, the `seq`, the order and the append time stay, so an
//! erased history still replays structurally. It also tombstones the run
//! row, the signals, the activity rows and the entity state snapshot. The
//! activity rows include the task inputs and their heartbeat checkpoints.
//! It tombstones the input of each external activity handoff too, and the
//! input of each dead letter and the payload of each completion delivery.
//! It deletes the log lines and the cost ledger rows.
//!
//! An erasure also deletes each completion-trigger start of the run that
//! waits in the outbox, as on Postgres. Its fires row records
//! `source_erased`, so the target never starts from the erased output.
//!
//! A purge with a summary policy keeps only a summary of a run. An erasure
//! of that run tombstones the result and the search attributes of the
//! summary, as on Postgres. The cascade reaches a summarized child too. A
//! purge also keeps a delivery that is not `DELIVERED` and its `CALLBACK`
//! dead letter. An erasure of a purged run tombstones both.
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
        let mut visited = HashSet::from([exec]);
        let outcome = match stored::gate_row(&tx, exec)? {
            Some(gate) => {
                if let Some(refusal) = gate.refusal(&exec, now) {
                    return Err(SqliteError::EraseRefused(refusal));
                }
                scrub_node(&tx, exec, now, &mut visited)?
            }
            // A purge with a summary policy keeps only a summary of the run.
            // An id with no run and no summary is unknown, as on Postgres.
            None => summary_only_node(&tx, exec, now, &mut visited)?
                .ok_or(SqliteError::ExecutionNotFound(exec))?,
        };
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
    let (completion_deliveries_scrubbed, dead_letters_scrubbed) = scrub_payload_copies(conn, exec)?;
    let logs_deleted = stored::delete_logs(conn, exec)?;
    let stream_chunks_deleted = crate::stream_chunks::delete(conn, exec)?;
    let ledger_rows_deleted = stored::delete_ledger(conn, exec)?;
    // Destroy the write ledger digest key of the run, and leave a marker. No
    // ledger row changes, so the keyed chain still verifies.
    crate::write_ledger::destroy_key(conn, exec)?;
    let entity_states_scrubbed = stored::scrub_entity_state(conn, exec)?;
    let trigger_outbox_rows_deleted = stored::drop_trigger_starts(conn, exec)?;
    // A run and its summary do not exist together. The scrub is harmless and
    // idempotent, as on Postgres.
    let summary_scrubbed = stored::scrub_summary(conn, exec)?;
    let (children, skipped_children, failures) = cascade(conn, exec, now, visited)?;
    Ok(EraseOutcome {
        execution_id: exec.to_string(),
        events_scrubbed,
        fields_tombstoned,
        execution_row_scrubbed: true,
        summary_scrubbed,
        signals_scrubbed,
        logs_deleted,
        stream_chunks_deleted,
        ledger_rows_deleted,
        entity_states_scrubbed,
        completion_deliveries_scrubbed,
        dead_letters_scrubbed,
        trigger_outbox_rows_deleted,
        children,
        skipped_children,
        failures,
        trigger_targets: Vec::new(),
        skipped_trigger_targets: Vec::new(),
        // A file has one residence.
        prior_residences: Vec::new(),
        retired_residences: Vec::new(),
    })
}

/// Scrub the frozen copies of the output of `exec` that its run row does
/// not hold, as the Postgres `scrub_payload_copies` does. Returns
/// `(completion_deliveries_scrubbed, dead_letters_scrubbed)`.
///
/// Both tables key on the run id alone, so the scrub works with and without
/// a run row. Retention keeps a delivery that is not `DELIVERED` and its
/// `CALLBACK` dead letter. Each still holds the result or the error of the
/// run.
fn scrub_payload_copies(conn: &Connection, exec: ExecutionId) -> SqliteResult<(usize, usize)> {
    Ok((
        stored::scrub_completion_deliveries(conn, exec)?,
        stored::scrub_dead_letters(conn, exec)?,
    ))
}

/// Scrub the summary of a purged run, then cascade to its children, as the
/// Postgres `erase_summary_only_node` does.
///
/// The purge removed most rows of the run. It kept a waiting trigger start,
/// a delivery that is not `DELIVERED` and a `CALLBACK` dead letter. So only
/// the summary and those rows hold its data. Returns `None` when
/// `exec` has none of them and no child.
fn summary_only_node(
    conn: &Connection,
    exec: ExecutionId,
    now: Timestamp,
    visited: &mut HashSet<ExecutionId>,
) -> SqliteResult<Option<EraseOutcome>> {
    let summary_scrubbed = stored::scrub_summary(conn, exec)?;
    // A live key is data to erase, even with no run row. The run is gone, so
    // no attempt can add a key, and this path leaves no marker.
    let key_destroyed = crate::write_ledger::delete_keys_of_run(conn, exec)?;
    // The purge keeps the outbox rows of the run, so a waiting start still
    // holds a copy of the erased output.
    let trigger_outbox_rows_deleted = stored::drop_trigger_starts(conn, exec)?;
    let (completion_deliveries_scrubbed, dead_letters_scrubbed) = scrub_payload_copies(conn, exec)?;
    let (children, skipped_children, failures) = cascade(conn, exec, now, visited)?;
    if !summary_scrubbed
        && !key_destroyed
        && completion_deliveries_scrubbed == 0
        && dead_letters_scrubbed == 0
        && trigger_outbox_rows_deleted == 0
        && children.is_empty()
        && skipped_children.is_empty()
    {
        return Ok(None);
    }
    Ok(Some(EraseOutcome {
        execution_id: exec.to_string(),
        events_scrubbed: 0,
        fields_tombstoned: 0,
        execution_row_scrubbed: false,
        summary_scrubbed,
        signals_scrubbed: 0,
        // The purge removed the log lines, the stream chunks, the ledger
        // rows and the entity state of the run.
        logs_deleted: 0,
        stream_chunks_deleted: 0,
        ledger_rows_deleted: 0,
        entity_states_scrubbed: 0,
        completion_deliveries_scrubbed,
        dead_letters_scrubbed,
        trigger_outbox_rows_deleted,
        children,
        skipped_children,
        failures,
        trigger_targets: Vec::new(),
        skipped_trigger_targets: Vec::new(),
        prior_residences: Vec::new(),
        retired_residences: Vec::new(),
    }))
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
            // A purged child keeps only its summary.
            children.extend(summary_only_node(conn, child, now, visited)?);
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
