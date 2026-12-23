//! The `SQLite` half of `GET /workflows/{id}/diagnose`.
//!
//! [`snapshot`] maps the facts of `SqliteReader::diagnose_facts` into the
//! shared [`DiagnoseSnapshot`]. [`SqliteLiveness`] answers the worker
//! questions of each row for the one worker of a file: its driver. The shared
//! `finish` then gives the verdict, so both backends share one rule.

use std::collections::{HashMap, HashSet};

use autumn_harvest::ExecutionId;
use autumn_harvest::context::SESSION_ACQUIRE_ACTIVITY_NAME;
use autumn_harvest::eligibility::{matches_requirements, parse_requirements};
use autumn_harvest_sqlite::{DiagnoseFacts, DiagnoseTaskRow};
use jiff::Timestamp;

use crate::diagnose_core::{
    DiagnoseRun, DiagnoseSnapshot, DiagnoseTask, DiagnoseWorkflowTask, Liveness, TaskLiveness,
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
    /// Whether the report reads the live breakers of the driver. A front
    /// process reads none, as a Postgres API replica with no worker.
    pub breakers_live: bool,
    /// The activity types that the driver can run.
    pub activities: HashSet<String>,
    /// Whether the driver can run the workflow type of the run.
    pub workflow_registered: bool,
}

impl SqliteLiveness {
    /// Whether the labels of the worker meet the requirements of a row.
    ///
    /// A requirement that does not parse matches no worker, as the claim
    /// decides it.
    fn meets(&self, requirements: Option<&serde_json::Value>) -> bool {
        let Some(raw) = requirements.and_then(serde_json::Value::as_str) else {
            return true;
        };
        parse_requirements(raw).is_ok_and(|reqs| matches_requirements(&reqs, &self.labels))
    }

    /// Whether the host of the driver can run a row of a session.
    ///
    /// The acquire of a session runs on any host and pins the session to
    /// it. Every other row of the session runs only on the pinned host.
    fn hosts(&self, task: &DiagnoseTask) -> bool {
        task.session_id.is_none()
            || task.activity_name.as_deref() == Some(SESSION_ACQUIRE_ACTIVITY_NAME)
            || task.sticky_worker_id.as_deref() == Some(self.worker_id.as_str())
    }

    /// Whether the driver can run the activity type of a row.
    ///
    /// A reserved session row runs in the driver with no registration.
    fn runs(&self, activity: Option<&str>) -> bool {
        activity.is_some_and(|name| {
            self.activities.contains(name) || name.starts_with(RESERVED_ACTIVITY_PREFIX)
        })
    }
}

/// The prefix of each activity that the engine runs with no registration.
const RESERVED_ACTIVITY_PREFIX: &str = "__harvest_";

impl Liveness for SqliteLiveness {
    fn activity(&self, task: &DiagnoseTask, locally_tracked: bool) -> TaskLiveness {
        TaskLiveness {
            has_live_worker: self.driver_runs
                && !task.parked
                && self.runs(task.activity_name.as_deref())
                && self.meets(task.required_capabilities.as_ref())
                && self.hosts(task),
            // The driver is the only claimant of a file. A row that it holds
            // while it does not run is an orphan.
            claimant_is_live: (task.state == "RUNNING").then_some(self.driver_runs),
            // The breakers of the driver gate every claim of the file. A
            // front process does not see them.
            local_breaker_authoritative: self.breakers_live,
            // A breaker of the driver holds back a tracked activity before
            // its rate gate, as on Postgres.
            rate_limit_gate_applies: !locally_tracked,
        }
    }

    fn workflow_task(&self, task: &DiagnoseWorkflowTask) -> WorkflowTaskLiveness {
        // The synthesized row is never held. Each drive runs in one call.
        debug_assert!(task.worker_id.is_none(), "a drive holds no row");
        WorkflowTaskLiveness {
            has_live_worker: self.driver_runs && self.workflow_registered,
            claimant_is_live: None,
        }
    }
}

/// The shared snapshot of the facts of `exec`.
///
/// `report_started_at` backs the event age only. `now` is the instant of
/// every comparison, as the reader used it. `registered` holds the `requires`
/// of each registered activity, by name. The caller adds the breakers of the
/// driver.
pub fn snapshot(
    exec: ExecutionId,
    facts: DiagnoseFacts,
    report_started_at: Timestamp,
    now: Timestamp,
    registered: &HashMap<String, String>,
) -> DiagnoseSnapshot {
    let DiagnoseFacts {
        run,
        last_event_at,
        tasks,
        external_handoffs,
        children,
        timers,
        drive_due_at,
        paused_queues,
        paused_activities,
        saturated_rate_limit_keys,
        running_by_concurrency_key,
        ..
    } = facts;
    let mut snapshot = DiagnoseSnapshot::new(
        DiagnoseRun {
            execution_id: exec.to_string(),
            workflow_id: run.workflow_id,
            workflow_name: run.workflow_name,
            state: run.state,
            error: run.error,
            completed_at: run.closed_at,
            pause_actor: run.pause_actor,
            paused_at: run.paused_at,
            nd_block: run.nd_block,
        },
        report_started_at,
        last_event_at,
    );
    snapshot.now = now;
    snapshot.tasks = tasks.into_iter().map(|row| task(row, registered)).collect();
    snapshot.workflow_task = drive_due_at.map(workflow_task);
    snapshot.external_handoffs = external_handoffs;
    snapshot.children = children;
    snapshot.timers = timers;
    snapshot.paused_queues = paused_queues.into_iter().collect();
    snapshot.paused_activities = paused_activities.into_iter().collect();
    // A claim builds a missing bucket again, so no key is ever missing.
    snapshot.rate_limit_gate.saturated = saturated_rate_limit_keys.into_iter().collect();
    snapshot.running_by_key = running_by_concurrency_key
        .into_iter()
        .map(|(key, running)| ((key, ACTIVITY_TASK.to_owned()), running))
        .collect();
    snapshot
}

/// The task type of each row. A run on this backend has no workflow task
/// row.
const ACTIVITY_TASK: &str = "activity";

/// The neutral row of a task row.
///
/// A row that the run scheduled before its activity was registered stores no
/// requirement. Its first claim freezes the registered `requires` and then
/// gates on them. So the row takes them here, as the Postgres report falls
/// back to the registry for a row with no snapshot. A frozen row keeps the
/// value that it froze.
fn task(row: DiagnoseTaskRow, registered: &HashMap<String, String>) -> DiagnoseTask {
    let required_capabilities = row.required_capabilities.or_else(|| {
        (!row.defaults_frozen)
            .then(|| registered.get(&row.activity_name).cloned())
            .flatten()
    });
    DiagnoseTask {
        state: row.state,
        activity_name: Some(row.activity_name),
        queue_name: row.queue,
        attempt: row.attempt,
        error: row.last_error,
        // A retry backoff keeps the row `PENDING` with a later `run_at`.
        scheduled_at: row.run_at,
        rate_limit_key: row.rate_limit_key,
        concurrency_key: row.concurrency_key,
        concurrency_cap: row.concurrency_cap,
        task_type: ACTIVITY_TASK.to_owned(),
        required_build_id: None,
        required_capabilities: required_capabilities.map(serde_json::Value::String),
        session_id: row.session_id.map(|session| session.as_uuid()),
        sticky_worker_id: row.session_worker_id,
        // The driver runs the row in its own claim, so no row records a
        // claimant id.
        worker_id: None,
        parked: row.parked,
    }
}

/// The `PENDING` workflow task that stands in for the next drive of a run.
///
/// A drive has no row, so no timer owns it, no repend stamped it and no queue
/// hold holds it.
fn workflow_task(due: Timestamp) -> DiagnoseWorkflowTask {
    DiagnoseWorkflowTask {
        state: "PENDING".to_owned(),
        worker_id: None,
        queue_name: WORKFLOW_QUEUE.to_owned(),
        scheduled_at: due,
        required_build_id: None,
        required_capabilities: None,
        session_id: None,
        sticky_worker_id: None,
        // No repend of a row moved the drive time.
        created_at: None,
        timer_fires_at: None,
        held_by_queue_pause: false,
    }
}

#[cfg(test)]
mod tests;
