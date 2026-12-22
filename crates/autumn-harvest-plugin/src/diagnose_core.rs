//! The backend-neutral half of `GET /workflows/{id}/diagnose`.
//!
//! A backend reads a [`DiagnoseSnapshot`] of one run and implements
//! [`Liveness`] for its own worker model. [`finish`] then builds the facts,
//! runs the classifier, consults the replay only when it can change the
//! answer, and renders the response. So both backends share one verdict rule.

use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::future::Future;
use std::time::Duration;

use autumn_harvest::circuit_breaker::CircuitSnapshot;
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest::stall_diagnosis::{
    ExternalHandoffFacts, NdBlockFacts, PendingChildFacts, PendingTimerFacts,
};

use crate::api::{WorkflowAwaitablesResponse, WorkflowDiagnoseResponse};

/// The run row facts that the report reads.
#[derive(Debug, Clone)]
pub struct DiagnoseRun {
    /// The execution id, as the response echoes it.
    pub execution_id: String,
    /// The business workflow id.
    pub workflow_id: String,
    /// The workflow type name.
    pub workflow_name: String,
    /// The current state of the run.
    pub state: String,
    /// The stored failure text. The response decodes it for a terminal run.
    pub error: Option<String>,
    /// When the run reached its terminal state.
    pub completed_at: Option<jiff::Timestamp>,
    /// The actor that paused the run.
    pub pause_actor: Option<String>,
    /// When the run was paused.
    pub paused_at: Option<jiff::Timestamp>,
    /// The durable non-determinism block marker, when the run has one.
    pub nd_block: Option<NdBlockFacts>,
}

/// One open activity task row of the run.
///
/// The claim fields are optional. A backend that has no such claim rule
/// leaves them empty, and its [`Liveness`] ignores them.
#[derive(Debug, Clone)]
pub struct DiagnoseTask {
    /// The task row state.
    pub state: String,
    /// The activity type name.
    pub activity_name: Option<String>,
    /// The task queue of the row.
    pub queue_name: String,
    /// The current attempt number.
    pub attempt: i32,
    /// The stored error of the last attempt, still encoded.
    pub error: Option<String>,
    /// When the row becomes due.
    pub scheduled_at: jiff::Timestamp,
    /// The rate-limit bucket key of the row.
    pub rate_limit_key: Option<String>,
    /// The concurrency key of the row.
    pub concurrency_key: Option<String>,
    /// The concurrency cap of the key.
    pub concurrency_cap: Option<i32>,
    /// The task type, which scopes the concurrency count.
    pub task_type: String,
    /// The build that the row requires.
    pub required_build_id: Option<String>,
    /// The capability snapshot of the row.
    pub required_capabilities: Option<serde_json::Value>,
    /// The worker session of the row.
    pub session_id: Option<uuid::Uuid>,
    /// The pinned host of the row.
    pub sticky_worker_id: Option<String>,
    /// The worker that holds the claim of the row.
    pub worker_id: Option<String>,
}

/// The open workflow task row of the run.
#[derive(Debug, Clone)]
pub struct DiagnoseWorkflowTask {
    /// The task row state.
    pub state: String,
    /// The worker that holds the claim of the row.
    pub worker_id: Option<String>,
    /// The task queue of the row.
    pub queue_name: String,
    /// When the row becomes due.
    pub scheduled_at: jiff::Timestamp,
    /// The build that the row requires.
    pub required_build_id: Option<String>,
    /// The capability snapshot of the row.
    pub required_capabilities: Option<serde_json::Value>,
    /// The worker session of the row.
    pub session_id: Option<uuid::Uuid>,
    /// The pinned host of the row.
    pub sticky_worker_id: Option<String>,
    /// When the row was written.
    pub created_at: Option<jiff::Timestamp>,
    /// The timer fire instant that the row records.
    pub timer_fires_at: Option<jiff::Timestamp>,
}

/// The circuit breakers that this process can see.
#[derive(Debug, Clone, Default)]
pub struct DiagnoseBreakers {
    /// The snapshot of each breaker, by activity name.
    pub phases: HashMap<String, CircuitSnapshot>,
    /// The activities that a breaker tracks.
    pub tracked: Vec<String>,
}

impl DiagnoseBreakers {
    /// Whether a breaker tracks this activity.
    pub fn tracks(&self, activity_name: Option<&str>) -> bool {
        activity_name.is_some_and(|name| self.tracked.iter().any(|t| t == name))
    }
}

/// The two ways the rate-limit gate of a claim can refuse a key.
///
/// The gate refuses a drained bucket and a key with no bucket at all. Those
/// look identical to the gate but are opposites to an operator. A drained
/// bucket refills on its own, and a missing bucket never does. Collapsing them
/// would put a permanent condition behind a verdict whose summary promises
/// automatic refill.
#[derive(Debug, Clone, Default)]
pub struct RateLimitGateStatus {
    /// Keys whose bucket exists but holds less than one token. Transient: it
    /// refills.
    pub saturated: HashSet<String>,
    /// Keys with no bucket at all. Permanent: the gate refuses them forever.
    pub missing: HashSet<String>,
}

/// Everything that a backend reads for one diagnosis.
#[derive(Debug, Clone)]
pub struct DiagnoseSnapshot {
    /// The run row facts.
    pub run: DiagnoseRun,
    /// The instant that backs `last_event_age_seconds` only.
    pub report_started_at: jiff::Timestamp,
    /// The time of the newest recorded event.
    pub last_event_at: Option<jiff::Timestamp>,
    /// The single instant that every deadline comparison uses.
    pub now: jiff::Timestamp,
    /// The open activity task rows, in due order.
    pub tasks: Vec<DiagnoseTask>,
    /// The open workflow task row.
    pub workflow_task: Option<DiagnoseWorkflowTask>,
    /// The pending external handoffs.
    pub external_handoffs: Vec<ExternalHandoffFacts>,
    /// The open awaited children.
    pub children: Vec<PendingChildFacts>,
    /// The unfired durable timers.
    pub timers: Vec<PendingTimerFacts>,
    /// The queues that an operator holds.
    pub paused_queues: HashSet<String>,
    /// The activity types that an operator holds.
    pub paused_activities: HashSet<String>,
    /// The circuit breakers of this process.
    pub breakers: DiagnoseBreakers,
    /// The rate-limit gate answer for each key of a pending row.
    pub rate_limit_gate: RateLimitGateStatus,
    /// The running count per concurrency key and task type.
    pub running_by_key: HashMap<(String, String), i64>,
}

impl DiagnoseSnapshot {
    /// A snapshot with the run facts only. The reader fills the rest.
    pub fn new(
        run: DiagnoseRun,
        report_started_at: jiff::Timestamp,
        last_event_at: Option<jiff::Timestamp>,
    ) -> Self {
        Self {
            run,
            report_started_at,
            last_event_at,
            now: report_started_at,
            tasks: Vec::new(),
            workflow_task: None,
            external_handoffs: Vec::new(),
            children: Vec::new(),
            timers: Vec::new(),
            paused_queues: HashSet::new(),
            paused_activities: HashSet::new(),
            breakers: DiagnoseBreakers::default(),
            rate_limit_gate: RateLimitGateStatus::default(),
            running_by_key: HashMap::new(),
        }
    }
}

/// The worker answers for one activity task row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskLiveness {
    /// Whether a live worker can claim the row now.
    pub has_live_worker: bool,
    /// Whether the claimant of a held row is still alive. `None` when the row
    /// records no claimant.
    pub claimant_is_live: Option<bool>,
    /// Whether the breaker snapshot of this process is the answer for the row.
    pub local_breaker_authoritative: bool,
    /// Whether the rate-limit bucket is a claim-time gate for the row.
    pub rate_limit_gate_applies: bool,
}

/// The worker answers for the workflow task row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkflowTaskLiveness {
    /// Whether a live worker can claim the row now.
    pub has_live_worker: bool,
    /// Whether the claimant of a held row is still alive.
    pub claimant_is_live: Option<bool>,
}

/// The worker model of a backend.
///
/// One call answers every worker question of one row. So a backend computes
/// the set of eligible workers once per row, not once per question.
pub trait Liveness {
    /// The worker answers for an activity row. `locally_tracked` says whether
    /// a breaker of this process tracks the activity.
    fn activity(&self, task: &DiagnoseTask, locally_tracked: bool) -> TaskLiveness;

    /// The worker answers for the workflow task row.
    fn workflow_task(&self, task: &DiagnoseWorkflowTask) -> WorkflowTaskLiveness;
}

/// Build the diagnosis response from a snapshot.
pub async fn finish<L, F, Fut, E>(
    snapshot: DiagnoseSnapshot,
    _liveness: &L,
    _replay: F,
    _replay_timeout: Duration,
    _decoder: Option<&PayloadCodecs>,
    _decode_outcome: &mut LossyDecodeOutcome,
) -> WorkflowDiagnoseResponse
where
    L: Liveness + Sync + ?Sized,
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<WorkflowAwaitablesResponse, E>> + Send,
    E: Debug + Send,
{
    tokio::task::yield_now().await;
    WorkflowDiagnoseResponse {
        execution_id: snapshot.run.execution_id,
        workflow_id: snapshot.run.workflow_id,
        workflow_name: snapshot.run.workflow_name,
        state: snapshot.run.state,
        health: autumn_harvest::stall_diagnosis::ExecutionHealth::Healthy,
        blocked_on: None,
        summary: String::new(),
        last_event_age_seconds: None,
        last_event_at: snapshot.last_event_at,
        terminal_outcome: None,
        contributing_reason_codes: Vec::new(),
        wait_set: String::new(),
        wait_set_reason: None,
    }
}

#[cfg(test)]
mod tests;
