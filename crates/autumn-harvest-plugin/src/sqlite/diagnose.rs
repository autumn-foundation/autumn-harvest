//! The `SQLite` half of `GET /workflows/{id}/diagnose`.
//!
//! [`snapshot`] maps the facts of `SqliteReader::diagnose_facts` into the
//! shared [`DiagnoseSnapshot`]. [`SqliteLiveness`] answers the worker
//! questions of each row for the one worker of a file: its driver. The shared
//! `finish` then gives the verdict, so both backends share one rule.
//!
//! A slot fleet hands a task or a decision of a queue that the driver does
//! not serve to the task market. Such work stays `RUNNING` in the file, but
//! the driver does not run it. Its market row says who holds it. So the
//! snapshot maps it through [`ClaimStates`], and [`MarketLiveness`] answers
//! for it from the live rows of the worker registry:
//!
//! - Work that waits in the market is `PENDING`. A live process that serves
//!   its queue, registers its type and runs a build that may claim the row
//!   is its worker. The market row names those builds: the build of the
//!   run and each build of a compat pair. So a run of a build that no live
//!   process runs has no worker, as on Postgres.
//! - Held work is `RUNNING`. The registry row of its claimant says whether
//!   the claimant lives. A dead claimant makes the row an orphan.
//! - A posted outcome waits for the driver. It is `RUNNING` and live.

use std::collections::{HashMap, HashSet};

use autumn_harvest::ExecutionId;
use autumn_harvest::context::SESSION_ACQUIRE_ACTIVITY_NAME;
use autumn_harvest::eligibility::{matches_requirements, parse_requirements};
use autumn_harvest_sqlite::{DiagnoseFacts, DiagnoseTaskRow};
use jiff::Timestamp;

use super::market::claim_state::{ClaimState, ClaimStates, MarketDecision, Pollers};
use crate::diagnose_core::{
    DiagnoseRun, DiagnoseSnapshot, DiagnoseTask, DiagnoseWorkflowTask, Liveness, TaskLiveness,
    WorkflowTaskLiveness,
};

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
    /// The workers of the work that the task market holds.
    pub market: MarketLiveness,
}

/// The worker model of the work that the task market of a slot fleet holds.
#[derive(Debug, Clone, Default)]
pub struct MarketLiveness {
    /// The live processes of the registry.
    pub(super) pollers: Pollers,
    /// Whether each claimant of the run lives, by worker id.
    pub(super) claimants: HashMap<String, bool>,
    /// Whether the market holds the next decision of the run.
    pub(super) decides_elsewhere: bool,
    /// The workflow type of the run.
    pub(super) workflow_name: String,
    /// The builds that may claim each market row of the run, by the build
    /// that the row requires.
    pub(super) allowed_builds: HashMap<String, Vec<String>>,
}

impl MarketLiveness {
    /// The market view of a run with the market rows `claims`, the live
    /// processes `pollers` and the workflow type `workflow_name`.
    pub(super) fn of(claims: &ClaimStates, pollers: Pollers, workflow_name: String) -> Self {
        Self {
            pollers,
            claimants: claims.claimants(),
            decides_elsewhere: claims.decision().is_some(),
            workflow_name,
            allowed_builds: claims.allowed_builds(),
        }
    }

    /// The builds that may claim a row that requires `required`. A row
    /// whose builds the read lost gets no build, so no process claims it.
    fn builds(&self, required: &str) -> &[String] {
        self.allowed_builds.get(required).map_or(&[], Vec::as_slice)
    }

    /// Whether the claimant of a held row lives. A row with no claimant
    /// holds a posted outcome, so it is live.
    fn claimant_is_live(&self, worker_id: Option<&str>) -> bool {
        worker_id.is_none_or(|id| self.claimants.get(id).copied().unwrap_or(false))
    }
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
        if task.remote {
            let market = &self.market;
            return TaskLiveness {
                has_live_worker: !task.parked
                    && task.activity_name.as_deref().is_some_and(|name| {
                        market.pollers.run(
                            &task.queue_name,
                            name,
                            task.required_capabilities
                                .as_ref()
                                .and_then(serde_json::Value::as_str),
                            task.required_build_id
                                .as_deref()
                                .map(|build| market.builds(build)),
                        )
                    }),
                claimant_is_live: (task.state == "RUNNING")
                    .then(|| market.claimant_is_live(task.worker_id.as_deref())),
                // The breakers of the driver do not gate a claim of the task
                // market.
                local_breaker_authoritative: false,
                rate_limit_gate_applies: !locally_tracked,
            };
        }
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
        let market = &self.market;
        if market.decides_elsewhere {
            return WorkflowTaskLiveness {
                has_live_worker: market.pollers.decide(
                    &task.queue_name,
                    &market.workflow_name,
                    task.required_build_id
                        .as_deref()
                        .map(|build| market.builds(build)),
                ),
                claimant_is_live: (task.state == "RUNNING")
                    .then(|| market.claimant_is_live(task.worker_id.as_deref())),
            };
        }
        // The synthesized row of a local drive is never held. Each drive
        // runs in one call.
        debug_assert!(task.worker_id.is_none(), "a drive holds no row");
        WorkflowTaskLiveness {
            has_live_worker: self.driver_runs && self.workflow_registered,
            claimant_is_live: None,
        }
    }
}

/// The shared snapshot of the facts of `exec`, with no task market.
///
/// `report_started_at` backs the event age only. `now` is the instant of
/// every comparison, as the reader used it. `registered` holds the `requires`
/// of each registered activity, by name. The caller adds the breakers of the
/// driver.
#[cfg(test)]
pub fn snapshot(
    exec: ExecutionId,
    facts: DiagnoseFacts,
    report_started_at: Timestamp,
    now: Timestamp,
    registered: &HashMap<String, String>,
) -> DiagnoseSnapshot {
    snapshot_in_market(
        exec,
        facts,
        report_started_at,
        now,
        registered,
        &Market::default(),
    )
}

/// The market rows of the run of a snapshot.
#[derive(Debug, Default)]
pub(super) struct Market<'a> {
    /// The market key of the file of the run.
    pub(super) key: &'a str,
    /// The market rows of the run.
    pub(super) claims: ClaimStates,
}

/// The shared snapshot of the facts of `exec`. Each remote row and the
/// market decision of the run map through `market`. See the module docs.
pub(super) fn snapshot_in_market(
    exec: ExecutionId,
    facts: DiagnoseFacts,
    report_started_at: Timestamp,
    now: Timestamp,
    registered: &HashMap<String, String>,
    market: &Market<'_>,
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
    let run_queue = run.queue;
    snapshot.now = now;
    snapshot.tasks = tasks
        .into_iter()
        .map(|row| {
            let claim = row.remote.as_ref().map(|key| {
                (
                    market.claims.of_task(market.key, key),
                    market.claims.builds_of_task(market.key, key),
                )
            });
            task(row, registered, claim.as_ref())
        })
        .collect();
    snapshot.workflow_task = market
        .claims
        .decision()
        .map(market_workflow_task)
        .or_else(|| drive_due_at.map(|due| workflow_task(due, run_queue)));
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
/// value that it froze. `market` is the claim state of a remote row, with
/// the builds that may claim its market row. The first of them is the build
/// that the run requires.
fn task(
    row: DiagnoseTaskRow,
    registered: &HashMap<String, String>,
    claim: Option<&(ClaimState, Option<Vec<String>>)>,
) -> DiagnoseTask {
    let market = claim.map(|(state, _)| state);
    let required_build_id = claim
        .and_then(|(_, builds)| builds.as_ref())
        .map(|builds| builds.first().cloned().unwrap_or_default());
    let required_capabilities = row.required_capabilities.or_else(|| {
        (!row.defaults_frozen)
            .then(|| registered.get(&row.activity_name).cloned())
            .flatten()
    });
    let (state, worker_id) = match market {
        None => (row.state, None),
        Some(ClaimState::Waiting) => ("PENDING".to_owned(), None),
        Some(ClaimState::Held { claimant, .. }) => ("RUNNING".to_owned(), Some(claimant.clone())),
        Some(ClaimState::Posted) => ("RUNNING".to_owned(), None),
    };
    DiagnoseTask {
        state,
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
        required_build_id,
        required_capabilities: required_capabilities.map(serde_json::Value::String),
        session_id: row.session_id.map(|session| session.as_uuid()),
        sticky_worker_id: row.session_worker_id,
        // The driver runs a local row in its own claim, so no row records a
        // claimant id. The market row names the claimant of a remote row.
        worker_id,
        parked: row.parked,
        remote: market.is_some(),
    }
}

/// The workflow task of a decision that the task market holds.
fn market_workflow_task(decision: MarketDecision) -> DiagnoseWorkflowTask {
    let required_build_id = decision
        .builds
        .map(|builds| builds.first().cloned().unwrap_or_default());
    let (state, worker_id) = match decision.state {
        ClaimState::Waiting => ("PENDING", None),
        ClaimState::Held { claimant, .. } => ("RUNNING", Some(claimant)),
        ClaimState::Posted => ("RUNNING", None),
    };
    DiagnoseWorkflowTask {
        state: state.to_owned(),
        worker_id,
        queue_name: decision.queue,
        scheduled_at: decision.posted_at,
        required_build_id,
        required_capabilities: None,
        session_id: None,
        sticky_worker_id: None,
        created_at: None,
        timer_fires_at: None,
        // A queue hold holds the decisions of the queue, as on Postgres.
        held_by_queue_pause: true,
    }
}

/// The `PENDING` workflow task that stands in for the next drive of a run.
///
/// The drive takes the decisions of the run on `queue`, the task queue of
/// the run. A hold on that queue holds the drive, as a Postgres hold holds
/// the workflow task. A drive has no row, so no timer owns it and no repend
/// stamped it.
fn workflow_task(due: Timestamp, queue: String) -> DiagnoseWorkflowTask {
    DiagnoseWorkflowTask {
        state: "PENDING".to_owned(),
        worker_id: None,
        queue_name: queue,
        scheduled_at: due,
        required_build_id: None,
        required_capabilities: None,
        session_id: None,
        sticky_worker_id: None,
        // No repend of a row moved the drive time.
        created_at: None,
        timer_fires_at: None,
        held_by_queue_pause: true,
    }
}

#[cfg(test)]
mod tests;
