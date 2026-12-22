//! The `SQLite` half of `GET /workflows/{id}/diagnose`.
//!
//! [`snapshot`] maps the facts of `SqliteReader::diagnose_facts` into the
//! shared [`DiagnoseSnapshot`]. [`SqliteLiveness`] answers the worker
//! questions of each row for the one worker of a file: its driver. The shared
//! `finish` then gives the verdict, so both backends share one rule.

// The diagnose route reads these items. Until it does, only the tests do.
#![cfg_attr(not(test), expect(dead_code, reason = "the diagnose route reads it"))]

use std::collections::{HashMap, HashSet};

use autumn_harvest::ExecutionId;
use autumn_harvest_sqlite::DiagnoseFacts;
use jiff::Timestamp;

use crate::diagnose_core::{
    DiagnoseSnapshot, DiagnoseTask, DiagnoseWorkflowTask, Liveness, TaskLiveness,
    WorkflowTaskLiveness,
};

/// The queue that the shared verdict names for the decision cycles of a run.
/// A run on this backend has no task queue, so the name is the default one.
pub const WORKFLOW_QUEUE: &str = "default";

/// The worker model of one `SQLite` file.
///
/// The driver of the file is its one worker. It runs each decision cycle and
/// each activity body in this process.
#[derive(Debug, Clone)]
pub struct SqliteLiveness {
    /// Whether the driver of the file still runs.
    pub driver_runs: bool,
    /// The worker id that hosts the sessions of the driver.
    pub worker_id: String,
    /// The labels of the worker. A row runs only when they meet its
    /// requirements.
    pub labels: HashMap<String, String>,
    /// The activity types that the driver can run.
    pub activities: HashSet<String>,
    /// Whether the driver can run the workflow type of the run.
    pub workflow_registered: bool,
}

impl Liveness for SqliteLiveness {
    fn activity(&self, task: &DiagnoseTask, locally_tracked: bool) -> TaskLiveness {
        let _ = (task.parked, locally_tracked);
        TaskLiveness {
            has_live_worker: true,
            claimant_is_live: None,
            local_breaker_authoritative: false,
            rate_limit_gate_applies: false,
        }
    }

    fn workflow_task(&self, task: &DiagnoseWorkflowTask) -> WorkflowTaskLiveness {
        let _ = task.held_by_queue_pause;
        WorkflowTaskLiveness {
            has_live_worker: true,
            claimant_is_live: None,
        }
    }
}

/// The shared snapshot of the facts of `exec`.
///
/// `report_started_at` backs the event age only. `now` is the instant of
/// every comparison, as the reader used it. The caller adds the breakers of
/// the driver.
pub fn snapshot(
    exec: ExecutionId,
    facts: DiagnoseFacts,
    report_started_at: Timestamp,
    now: Timestamp,
) -> DiagnoseSnapshot {
    let _ = (exec, facts, now);
    unimplemented!("diagnose snapshot at {report_started_at}")
}

#[cfg(test)]
mod tests;
