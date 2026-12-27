//! History, outcome and visibility reads.

use autumn_harvest::{ExecutionId, WorkflowEvent};
use jiff::Timestamp;
use serde_json::Value;

use crate::error::{SqliteError, SqliteResult};
use crate::llm_ledger::LlmLedgerRow;
use crate::visibility::{ExecutionDescription, ExecutionFilter, ExecutionPage, ListCursor};
use crate::{llm_ledger, store, visibility};

use super::SqliteRuntime;
use super::outcome::ExecutionOutcome;

impl SqliteRuntime {
    /// The run that `exec` continued as, or the retry that it started, if
    /// any (issues #2023 and #2029).
    ///
    /// `Some` for a run that `continue_as_new` sealed, and for a `FAILED` run
    /// that started a workflow retry. A reuse-policy seal shares the
    /// `CONTINUED_AS_NEW` state but has no successor.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns a
    /// persistence error if the history cannot be read.
    pub fn successor(&self, exec: ExecutionId) -> SqliteResult<Option<ExecutionId>> {
        store::successor(&self.conn, exec)
    }

    /// The verified tenant of `exec`, or `None` for a run with no tenant
    /// (issue #1977).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns a
    /// persistence error if the row cannot be read.
    pub fn run_tenant(&self, exec: ExecutionId) -> SqliteResult<Option<String>> {
        store::run_tenant(&self.conn, exec)
    }

    /// Up to `limit` durable stream chunks of `exec` above `after`, in
    /// offset order. `None` reads from the first chunk.
    ///
    /// The caller checks that the run exists. A run with no chunk reads as
    /// an empty page.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the chunks cannot be read.
    pub fn stream_chunks_after(
        &self,
        exec: ExecutionId,
        after: Option<i64>,
        limit: i64,
    ) -> SqliteResult<Vec<crate::stream_chunks::StreamChunkRow>> {
        crate::stream_chunks::load_after(&self.conn, exec, after, limit)
    }

    /// The full ordered event history — the canonical, replayable log.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns a
    /// persistence error if the history cannot be read or a stored event
    /// cannot be parsed.
    pub fn load_history(&self, exec: ExecutionId) -> SqliteResult<Vec<WorkflowEvent>> {
        self.known_or_not_found(exec, store::load_history(&self.conn, exec)?)
    }

    /// The per-attempt audit log for `activity_name` (retryable failures live
    /// here, not in the replayable event log).
    ///
    /// **Name-scoped:** the audit view keys on `(exec_id, activity_name)`, not the
    /// per-instance `ActivityExecId`. A workflow can schedule the same activity
    /// *name* more than once. It then gets one merged, attempt-ordered list across
    /// those instances. Each instance's `attempt` counter restarts at 1, so
    /// numbers can repeat. This is a debug/audit accessor; the replayable
    /// history in [`load_history`](Self::load_history) is the per-instance source
    /// of truth.
    ///
    /// A known execution with no attempts for `activity_name` returns an empty
    /// list.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns a
    /// persistence error if the audit rows cannot be read.
    pub fn activity_attempts(
        &self,
        exec: ExecutionId,
        activity_name: &str,
    ) -> SqliteResult<Vec<store::ActivityAttempt>> {
        self.known_or_not_found(exec, store::load_attempts(&self.conn, exec, activity_name)?)
    }

    /// The cost ledger rows of `exec`, in completion order, then call order
    /// (issue #2275).
    ///
    /// Each row is one LLM call of a completed activity attempt. A known
    /// execution with no recorded call returns an empty list. Sum the rows
    /// for the tokens and the cost of a run.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns
    /// [`SqliteError::Sqlite`] if the read fails, and
    /// [`SqliteError::Corrupt`] for a row that does not parse.
    pub fn llm_ledger(&self, exec: ExecutionId) -> SqliteResult<Vec<LlmLedgerRow>> {
        self.known_or_not_found(exec, llm_ledger::rows_of(&self.conn, exec)?)
    }

    /// The cost ledger rows recorded at or after `from` and before `until`,
    /// oldest first, across every run (issue #2275).
    ///
    /// `recorded_at` is the drive clock at the completion. An index on it
    /// serves the window.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`] if the read fails, and
    /// [`SqliteError::Corrupt`] for a row that does not parse.
    pub fn llm_ledger_between(
        &self,
        from: Timestamp,
        until: Timestamp,
    ) -> SqliteResult<Vec<LlmLedgerRow>> {
        llm_ledger::rows_between(&self.conn, from, until)
    }

    /// Returns `rows`, or [`SqliteError::ExecutionNotFound`] when `rows` is
    /// empty and `exec` has no execution row (issue #1735).
    ///
    /// The existence check runs only on an empty result. A non-empty result
    /// proves that `exec` exists, so the common read costs no extra query.
    /// The proof holds because the runtime never deletes an execution row and
    /// writes child rows only for a stored execution.
    fn known_or_not_found<T>(&self, exec: ExecutionId, rows: Vec<T>) -> SqliteResult<Vec<T>> {
        if rows.is_empty() && !store::execution_exists(&self.conn, exec)? {
            return Err(SqliteError::ExecutionNotFound(exec));
        }
        Ok(rows)
    }

    /// The parent of `exec`, or `None` for a top-level run (issue #2026). A pure
    /// read. It matches `ctx.info().parent_execution_id` inside the run.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id, or a
    /// persistence error.
    pub fn parent_execution(&self, exec: ExecutionId) -> SqliteResult<Option<ExecutionId>> {
        if !store::execution_exists(&self.conn, exec)? {
            return Err(SqliteError::ExecutionNotFound(exec));
        }
        Ok(store::parent_link(&self.conn, exec)?.map(|(parent, _)| parent))
    }

    /// The stored, non-driving outcome of `exec` (a pure read; does not advance
    /// the workflow).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id, or a
    /// persistence error.
    pub fn outcome(&self, exec: ExecutionId) -> SqliteResult<ExecutionOutcome> {
        match store::execution_state(&self.conn, exec)?.as_str() {
            "COMPLETED" => Ok(ExecutionOutcome::Completed(
                store::execution_output(&self.conn, exec)?.unwrap_or(Value::Null),
            )),
            "FAILED" => Ok(ExecutionOutcome::Failed(
                store::execution_error(&self.conn, exec)?.unwrap_or_default(),
            )),
            // Any OTHER terminal state is inert and must be reported TERMINALLY.
            // Examples: a prior SEALED to `CONTINUED_AS_NEW` by a
            // `TerminateIfRunning`/`AllowDuplicateFailedOnly` replace (issue #1068),
            // or a `CANCELLED`/`TIMED_OUT`/`TERMINATED` run. This matches the
            // driver's `erase::is_terminal_state` short-circuit (PR #1080).
            // Mapping it to `Running` (the old behavior) left a client polling a
            // superseded run seeing it active forever. `drive_one_cycle` already
            // treats it as terminal.
            other if autumn_harvest::erase::is_terminal_state(other) => {
                Ok(ExecutionOutcome::Terminated(other.to_string()))
            }
            _ => Ok(ExecutionOutcome::Running),
        }
    }

    /// The newest run of the key `(workflow_name, workflow_id)`, in any state,
    /// or `None` (issue #2470).
    ///
    /// A terminated or continued run counts too. Unlike a filtered listing,
    /// the key index answers it, so it costs one seek.
    ///
    /// # Errors
    ///
    /// Returns a persistence error if the read fails.
    pub fn newest_run_of_key(
        &self,
        workflow_name: &str,
        workflow_id: &str,
    ) -> SqliteResult<Option<ExecutionId>> {
        store::newest_execution_by_key(&self.conn, workflow_name, workflow_id)
    }

    /// One page of executions, newest first, with no payloads (issue #2027).
    ///
    /// [`SqliteReader`](crate::SqliteReader) has the same read without the
    /// writer.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::InvalidSearchAttribute`] for a filter value that
    /// is not a JSON primitive. Returns [`SqliteError::Sqlite`] if the query
    /// fails.
    pub fn list_executions(&self, filter: &ExecutionFilter) -> SqliteResult<ExecutionPage> {
        visibility::list(&self.conn, filter)
    }

    /// The newest state snapshot of the entity key `(workflow_name,
    /// workflow_id)`, from the projection (issue #2259). `None` when the
    /// key recorded no snapshot since the projection exists. The caller
    /// then reads the history.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::Sqlite`](crate::SqliteError::Sqlite) if the
    /// query fails, and [`SqliteError::Json`](crate::SqliteError::Json) if a
    /// stored snapshot is not JSON.
    pub fn entity_state(
        &self,
        workflow_name: &str,
        workflow_id: &str,
    ) -> SqliteResult<Option<crate::EntityStateRow>> {
        crate::entity_state::read(&self.conn, workflow_name, workflow_id)
    }

    /// Call `visit` once for each row of one page, newest first, with its
    /// payloads (issue #2027). Only one row is in memory at a time. Returns
    /// the cursor of the next page.
    ///
    /// # Errors
    ///
    /// The errors of [`list_executions`](Self::list_executions).
    pub fn visit_executions(
        &self,
        filter: &ExecutionFilter,
        visit: impl FnMut(ExecutionDescription),
    ) -> SqliteResult<Option<ListCursor>> {
        visibility::visit_rows(&self.conn, filter, visit)
    }

    /// One execution with its payloads (issue #2027).
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown id. Returns
    /// [`SqliteError::Sqlite`] if the query fails.
    pub fn describe(&self, exec: ExecutionId) -> SqliteResult<ExecutionDescription> {
        visibility::describe(&self.conn, exec)
    }
}
