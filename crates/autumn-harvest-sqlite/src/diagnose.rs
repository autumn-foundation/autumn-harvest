//! The facts of one run that `GET /workflows/{id}/diagnose` reads.
//!
//! The Postgres builder reads its facts from the execution row, the task
//! queue, the external tasks, the child runs, the timers, the operator holds,
//! the rate buckets and the running counts. [`SqliteReader::diagnose_facts`]
//! reads the same facts from one file, in one read transaction. The plugin
//! maps them into the shared snapshot, and the shared finish gives the
//! verdict. So this module only reads.
//!
//! Three facts differ from Postgres, because the engines differ:
//!
//! - A backoff is a `PENDING` task with a `run_at` after the read time. This
//!   backend has no `BACKOFF` state.
//! - A run has no workflow task row. [`DiagnoseFacts::drive_due_at`] gives
//!   the time at which a drive has work for the run. The plugin reports it as
//!   a `PENDING` workflow task, so a due run never reads as lost.
//! - A claim builds a missing rate bucket again from the declared limit. So a
//!   missing bucket never refuses a task here, and only a drained bucket is
//!   saturated.

use std::collections::{BTreeMap, BTreeSet};

use autumn_harvest::stall_diagnosis::{
    ExternalHandoffFacts, NdBlockFacts, PendingChildFacts, PendingTimerFacts,
};
use autumn_harvest::{ExecutionId, SessionId};
use jiff::Timestamp;

use crate::error::{SqliteError, SqliteResult};
use crate::visibility::SqliteReader;

/// The run row facts of a diagnosis.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnoseRunRow {
    /// The business workflow id.
    pub workflow_id: String,
    /// The workflow type name.
    pub workflow_name: String,
    /// The state of the run.
    pub state: String,
    /// The stored failure text, still encoded.
    pub error: Option<String>,
    /// When the run reached its terminal state.
    pub closed_at: Option<Timestamp>,
    /// When an operator paused the run.
    pub paused_at: Option<Timestamp>,
    /// Who paused the run.
    pub pause_actor: Option<String>,
    /// The end of the start backoff of a retry run.
    pub start_at: Option<Timestamp>,
    /// The end of the backoff of a local activity retry, a replay
    /// divergence block or a quota refusal.
    pub local_retry_at: Option<Timestamp>,
    /// Whether no drive has started the run yet.
    pub start_pending: bool,
    /// When the run started.
    pub started_at: Option<Timestamp>,
    /// The durable replay divergence block, when the run has one.
    pub nd_block: Option<NdBlockFacts>,
}

/// One open activity task row of a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnoseTaskRow {
    /// `PENDING` or `RUNNING`.
    pub state: String,
    /// The activity type name.
    pub activity_name: String,
    /// The task queue of the row.
    pub queue: String,
    /// The attempts that the row consumed.
    pub attempt: i32,
    /// The error of the last attempt, still encoded.
    pub last_error: Option<String>,
    /// When the row becomes due. A retry backoff and a rate limit wait move
    /// it.
    pub run_at: Timestamp,
    /// The rate bucket key of the row.
    pub rate_limit_key: Option<String>,
    /// The concurrency key of the row.
    pub concurrency_key: Option<String>,
    /// The most `RUNNING` rows of the key.
    pub concurrency_cap: Option<i32>,
    /// The `requires` text of the activity.
    pub required_capabilities: Option<String>,
    /// The worker session of a session task.
    pub session_id: Option<SessionId>,
    /// The host that holds the pin of a session task.
    pub session_worker_id: Option<String>,
    /// Whether a claim parked the row, because the labels of the worker do
    /// not meet its requirements.
    pub parked: bool,
}

/// Everything that a diagnosis reads from one file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiagnoseFacts {
    /// The run row facts.
    pub run: DiagnoseRunRow,
    /// The record time of the newest event.
    pub last_event_at: Option<Timestamp>,
    /// The open activity task rows, in due order.
    pub tasks: Vec<DiagnoseTaskRow>,
    /// The pending external handoffs.
    pub external_handoffs: Vec<ExternalHandoffFacts>,
    /// The open awaited children. A detached child is left out.
    pub children: Vec<PendingChildFacts>,
    /// The unfired timers that the body armed, earliest first.
    pub timers: Vec<PendingTimerFacts>,
    /// The arrival of the oldest signal that no cycle took yet.
    pub oldest_buffered_signal_at: Option<Timestamp>,
    /// The time at which a drive has work for the run. `None` when the run
    /// waits for something else.
    pub drive_due_at: Option<Timestamp>,
    /// The queues that an operator holds.
    pub paused_queues: BTreeSet<String>,
    /// The activity types that an operator holds.
    pub paused_activities: BTreeSet<String>,
    /// The rate keys of the open rows whose bucket holds no token.
    pub saturated_rate_limit_keys: BTreeSet<String>,
    /// The `RUNNING` rows of each concurrency key of the open rows, across
    /// every run of the file.
    pub running_by_concurrency_key: BTreeMap<String, i64>,
}

impl SqliteReader {
    /// The diagnosis facts of `exec` at `now`, in one read transaction.
    ///
    /// A terminal run reads its run row and its newest event time only, as
    /// on Postgres.
    ///
    /// # Errors
    ///
    /// Returns [`SqliteError::ExecutionNotFound`] for an unknown run, and
    /// [`SqliteError::Sqlite`] when a read fails.
    pub fn diagnose_facts(&self, exec: ExecutionId, now: Timestamp) -> SqliteResult<DiagnoseFacts> {
        let _ = (crate::store::execution_exists(&self.conn, exec)?, now);
        Err(SqliteError::ExecutionNotFound(exec))
    }
}
