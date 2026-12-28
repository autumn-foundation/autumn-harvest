//! The holds, the overrides and the operator calls that a front forwards.
//!
//! Each type is one [`Forward`] write. A route builds it, and
//! [`HarvestSqlite::forward`] runs it on the driver of the file. So a front
//! answers each call as the driver process does. The module doc of
//! [`super::front`] explains the design.
//!
//! A hold of a queue or of an activity type reaches each file of its
//! scope. A request open creates a missing slot file for it. So those
//! writes can create their file, as a start can.
//!
//! A fan-out write that opens no missing file reaches a missing slot file
//! of another host too. That file holds nothing to change, so its
//! [`Forward::absent`] answer is the answer of a file with nothing to
//! change.

use std::collections::HashMap;

use autumn_harvest::activity_pause::{ActivityPauseOutcome, ActivityResumeOutcome};
use autumn_harvest::admission_gate::{AdmissionGateView, GateScope};
use autumn_harvest::build_routing::{BuildCompatEntry, BuildPolicy};
use autumn_harvest::queue_fairness::FairnessWeight;
use autumn_harvest::queue_pause::{PauseOutcome, ResumeOutcome};
use autumn_harvest::types::ExternalActivityToken;
use autumn_harvest::{ExecutionId, LegalHoldOutcome};
use autumn_harvest_sqlite::{
    CalendarRow, ExternalHandoffFilter, ExternalTaskState, ForceFailActivityOutcome,
    PausedWorkflowExecution, RatePacing, ResumedWorkflowExecution, RetryActivityNowOutcome,
    SqliteError, SqliteRuntime, StartOptions, StartOutcome, ThrottleBucket, ThrottleOverride,
};
use autumn_web::error::AutumnError;
use autumn_web::middleware::AutumnErrorInfo;
use autumn_web::reexports::axum;
use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::driver::Started;
use super::front::{Forward, Reach};
use super::handle::{HarvestSqlite, HarvestSqliteError};

/// Run `job` on the driver task of `file`, and fold its store error into
/// the backend error.
pub(super) async fn on_driver<T: Send + 'static>(
    file: &HarvestSqlite,
    job: impl FnOnce(&mut SqliteRuntime) -> Result<T, SqliteError> + Send + 'static,
) -> Result<T, HarvestSqliteError> {
    Ok(file.run(job).await??)
}

// ── Runs ─────────────────────────────────────────────────────────────────────

/// The read of a live claim of a start idempotency key, for a retry of a
/// committed keyed start.
///
/// A start reads the claim before each fresh-start check, as the Postgres
/// committed-replay probe does. A front sends the read to the driver of
/// the file, because the driver owns the window and the clock of the key.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayStart {
    pub workflow_name: String,
    pub key: String,
    /// The verified tenant of the caller. A claim on a run of another
    /// tenant is a miss.
    pub tenant: Option<String>,
}

impl Forward for ReplayStart {
    type Output = Option<Started<StartOutcome>>;
    const READ: bool = true;

    /// A file that does not exist holds no claim.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(None)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            workflow_name,
            key,
            tenant,
        } = self;
        on_driver(file, move |runtime| {
            let mut options = StartOptions::new().idempotency_key(key);
            options.tenant = tenant;
            let Some(outcome) = runtime.replayed_start(&workflow_name, &options)? else {
                return Ok(None);
            };
            // A failed read reports `RUNNING` and no id, as after a start. A
            // committed start must not answer an error.
            let summary = runtime
                .describe(outcome.exec_id)
                .ok()
                .map(|row| row.summary);
            Ok(Some(Started {
                outcome,
                state: summary
                    .as_ref()
                    .and_then(|summary| summary.state.value().cloned())
                    .unwrap_or_else(|| "RUNNING".to_owned()),
                workflow_id: summary.and_then(|summary| summary.workflow_id.into_value()),
            }))
        })
        .await
    }
}

/// The pause of a run. A `FAILED` run with a live retry hands it to the
/// retry, as on Postgres.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PauseWorkflow {
    pub exec: ExecutionId,
    pub reason: Option<String>,
    pub actor: String,
}

impl Forward for PauseWorkflow {
    type Output = PausedWorkflowExecution;

    fn exec(&self) -> Option<ExecutionId> {
        Some(self.exec)
    }

    fn output_exec(output: &Self::Output) -> Option<ExecutionId> {
        Some(output.exec_id)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            exec,
            reason,
            actor,
        } = self;
        on_driver(file, move |runtime| {
            let exec = super::driver::live_attempt(runtime, exec)?;
            runtime.pause_workflow(exec, reason.as_deref(), &actor)
        })
        .await
    }
}

/// The resume of a paused run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResumeWorkflow {
    pub exec: ExecutionId,
    pub actor: String,
}

impl Forward for ResumeWorkflow {
    type Output = ResumedWorkflowExecution;

    fn exec(&self) -> Option<ExecutionId> {
        Some(self.exec)
    }

    fn output_exec(output: &Self::Output) -> Option<ExecutionId> {
        Some(output.exec_id)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { exec, actor } = self;
        on_driver(file, move |runtime| {
            let exec = super::driver::live_attempt(runtime, exec)?;
            runtime.resume_workflow(exec, &actor)
        })
        .await
    }
}

/// The legal hold of a run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetLegalHold {
    pub exec: ExecutionId,
    pub reason: String,
    pub hold_until: Option<Timestamp>,
    pub actor: String,
}

impl Forward for SetLegalHold {
    type Output = LegalHoldOutcome;

    fn exec(&self) -> Option<ExecutionId> {
        Some(self.exec)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            exec,
            reason,
            hold_until,
            actor,
        } = self;
        on_driver(file, move |runtime| {
            runtime.set_legal_hold(exec, &reason, hold_until, &actor)
        })
        .await
    }
}

/// The release of the legal hold of a run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReleaseLegalHold {
    pub exec: ExecutionId,
}

impl Forward for ReleaseLegalHold {
    type Output = LegalHoldOutcome;

    fn exec(&self) -> Option<ExecutionId> {
        Some(self.exec)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { exec } = self;
        on_driver(file, move |runtime| runtime.release_legal_hold(exec)).await
    }
}

// ── Holds of a queue and of an activity type ─────────────────────────────────

/// The hold of the activity tasks of a queue.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PauseQueue {
    pub queue: String,
    pub reason: String,
    pub actor: String,
}

impl Forward for PauseQueue {
    type Output = PauseOutcome;
    const CREATES_FILE: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            queue,
            reason,
            actor,
        } = self;
        on_driver(file, move |runtime| {
            runtime.pause_queue(&queue, &reason, &actor)
        })
        .await
    }
}

/// The release of the hold of a queue.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResumeQueue {
    pub queue: String,
    pub actor: String,
}

impl Forward for ResumeQueue {
    type Output = ResumeOutcome;
    const CREATES_FILE: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { queue, actor } = self;
        on_driver(file, move |runtime| runtime.resume_queue(&queue, &actor)).await
    }
}

/// The hold of the tasks of an activity type.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PauseActivity {
    pub activity: String,
    pub reason: String,
    pub paused_by: String,
}

impl Forward for PauseActivity {
    type Output = ActivityPauseOutcome;
    const CREATES_FILE: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            activity,
            reason,
            paused_by,
        } = self;
        on_driver(file, move |runtime| {
            runtime.pause_activity(&activity, &reason, &paused_by)
        })
        .await
    }
}

/// The release of the hold of an activity type.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResumeActivity {
    pub activity: String,
}

impl Forward for ResumeActivity {
    type Output = ActivityResumeOutcome;
    const CREATES_FILE: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { activity } = self;
        on_driver(file, move |runtime| runtime.resume_activity(&activity)).await
    }
}

/// The weight of a fairness key of a queue.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetFairnessWeight {
    pub queue: String,
    pub key: String,
    pub weight: f64,
    pub actor: String,
}

impl Forward for SetFairnessWeight {
    type Output = FairnessWeight;

    /// A missing slot file holds no task of the key. The answer is the
    /// row that the set stores.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(FairnessWeight {
            queue_name: self.queue.clone(),
            fairness_key: self.key.clone(),
            weight: self.weight,
            updated_by: self.actor.clone(),
            updated_at: Timestamp::now(),
        })
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            queue,
            key,
            weight,
            actor,
        } = self;
        on_driver(file, move |runtime| {
            runtime.set_fairness_weight(&queue, &key, weight, &actor)
        })
        .await
    }
}

/// The removal of the weight override of a fairness key. The answer says
/// whether an override went.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClearFairnessWeight {
    pub queue: String,
    pub key: String,
}

impl Forward for ClearFairnessWeight {
    type Output = bool;

    /// A missing slot file holds no override, so no override goes.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(false)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { queue, key } = self;
        on_driver(file, move |runtime| {
            runtime.clear_fairness_weight(&queue, &key)
        })
        .await
    }
}

/// The priority of one task, as `PATCH /tasks/{id}` sets it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetTaskPriority {
    pub task_id: String,
    pub priority: autumn_harvest::types::Priority,
}

impl Forward for SetTaskPriority {
    type Output = autumn_harvest_sqlite::TaskPriorityWrite;

    /// A missing slot file holds no task.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(autumn_harvest_sqlite::TaskPriorityWrite::Missing)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { task_id, priority } = self;
        on_driver(file, move |runtime| {
            runtime.set_task_priority(&task_id, priority)
        })
        .await
    }
}

// ── Build routing ────────────────────────────────────────────────────────────

/// The base build of a queue. A write on a missing slot file creates it, so
/// a run that starts there later reads the policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetBuildPolicy {
    pub queue: String,
    pub build: String,
    pub deployment: Option<String>,
    pub ramp_id: uuid::Uuid,
}

impl Forward for SetBuildPolicy {
    type Output = BuildPolicy;
    const CREATES_FILE: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            queue,
            build,
            deployment,
            ramp_id,
        } = self;
        on_driver(file, move |runtime| {
            runtime.set_build_policy(&queue, &build, deployment.as_deref(), ramp_id)
        })
        .await
    }
}

/// The ramp of the new starts of a queue to a target build.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetBuildRamp {
    pub queue: String,
    pub target: String,
    pub percent: i32,
    pub ramp_id: uuid::Uuid,
}

impl Forward for SetBuildRamp {
    type Output = BuildPolicy;
    const CREATES_FILE: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            queue,
            target,
            percent,
            ramp_id,
        } = self;
        on_driver(file, move |runtime| {
            runtime.set_build_ramp(&queue, &target, percent, ramp_id)
        })
        .await
    }
}

/// The end of the ramp of a queue. The answer is `None` when the queue has
/// no policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClearBuildRamp {
    pub queue: String,
}

impl Forward for ClearBuildRamp {
    type Output = Option<BuildPolicy>;
    const CREATES_FILE: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { queue } = self;
        on_driver(file, move |runtime| runtime.clear_build_ramp(&queue)).await
    }
}

/// The ramp guard clear of one ramp step. The answer is `true` when this
/// write cleared the ramp.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AbortBuildRamp {
    pub queue: String,
    pub base: String,
    pub target: String,
    /// The step that the verdict judged: the `updated_at` of the policy.
    pub step: Timestamp,
}

impl Forward for AbortBuildRamp {
    type Output = bool;

    /// A file that does not exist holds no ramp to clear.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(false)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            queue,
            base,
            target,
            step,
        } = self;
        on_driver(file, move |runtime| {
            runtime.abort_build_ramp(&queue, &base, &target, step)
        })
        .await
    }
}

/// A compat pair: a worker of `build` may run the runs of `with`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeclareBuildCompat {
    pub build: String,
    pub with: String,
}

impl Forward for DeclareBuildCompat {
    type Output = BuildCompatEntry;
    const CREATES_FILE: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { build, with } = self;
        on_driver(file, move |runtime| {
            runtime.declare_build_compat(&build, &with)
        })
        .await
    }
}

/// The revoke of a compat pair. The answer says whether a pair went.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RevokeBuildCompat {
    pub build: String,
    pub with: String,
}

impl Forward for RevokeBuildCompat {
    type Output = bool;
    const CREATES_FILE: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { build, with } = self;
        on_driver(file, move |runtime| {
            runtime.revoke_build_compat(&build, &with)
        })
        .await
    }
}

// ── Activity tasks and external tokens ───────────────────────────────────────

/// A retry-now of a backing-off task of a run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryActivityNow {
    pub exec: ExecutionId,
    pub task: uuid::Uuid,
}

impl Forward for RetryActivityNow {
    type Output = RetryActivityNowOutcome;

    fn exec(&self) -> Option<ExecutionId> {
        Some(self.exec)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { exec, task } = self;
        on_driver(file, move |runtime| runtime.retry_activity_now(exec, task)).await
    }
}

/// A fail-now of a running task of a run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailActivityNow {
    pub exec: ExecutionId,
    pub task: uuid::Uuid,
    pub reason: Option<String>,
}

impl Forward for FailActivityNow {
    type Output = ForceFailActivityOutcome;

    fn exec(&self) -> Option<ExecutionId> {
        Some(self.exec)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { exec, task, reason } = self;
        on_driver(file, move |runtime| {
            runtime.fail_activity_now(exec, task, reason.as_deref())
        })
        .await
    }
}

/// How a caller settles an external token.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "settle", rename_all = "snake_case")]
pub enum Settle {
    Complete { output: Value },
    Fail { error: String, retryable: bool },
}

/// The settle of an external token.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SettleExternal {
    pub token: ExternalActivityToken,
    pub settle: Settle,
}

/// The answer of a [`SettleExternal`]: whether this call settled the
/// token, the state of the token after it, and the run of the token.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Settled {
    pub done: bool,
    pub state: Option<String>,
    pub exec: Option<ExecutionId>,
}

impl Settled {
    /// The state of the token after the call.
    pub fn state(&self) -> Option<ExternalTaskState> {
        self.state.as_deref().and_then(ExternalTaskState::from_name)
    }
}

/// The run of the external token `token`, so an erasure of the run finds
/// the inbox row of its settle.
pub(super) fn token_exec(
    runtime: &SqliteRuntime,
    token: ExternalActivityToken,
) -> Result<Option<ExecutionId>, SqliteError> {
    let filter = ExternalHandoffFilter::new().token(token).limit(1);
    Ok(runtime
        .stored_external_handoffs(&filter)?
        .first()
        .map(|handoff| handoff.execution_id))
}

impl Forward for SettleExternal {
    type Output = Settled;
    const PAYLOAD: &'static [&'static str] = &["/write/settle/output"];

    fn reach(&self) -> Reach {
        Reach::Token(self.token)
    }

    fn output_exec(output: &Self::Output) -> Option<ExecutionId> {
        output.exec
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { token, settle } = self;
        on_driver(file, move |runtime| {
            let settled = match settle {
                Settle::Complete { output } => runtime.complete_external(token, output)?,
                Settle::Fail { error, retryable } => {
                    runtime.fail_external(token, error, retryable)?
                }
            };
            let state = runtime.external_task_state(token)?;
            Ok(Settled {
                done: settled,
                state: state.map(|state| state.as_str().to_owned()),
                exec: token_exec(runtime, token)?,
            })
        })
        .await
    }
}

/// A heartbeat of an external token: it moves the deadline of a `PENDING`
/// token by `extend_by` seconds, or by the window of its handoff.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BeatExternal {
    pub token: ExternalActivityToken,
    pub extend_by: Option<u64>,
}

/// The answer of a [`BeatExternal`]: `None` when the deadline moved, else
/// the state of a token that left `PENDING` first.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Beat {
    pub terminal: Option<String>,
}

impl Beat {
    /// The state of a token that left `PENDING` first.
    pub fn terminal(&self) -> Option<ExternalTaskState> {
        self.terminal
            .as_deref()
            .and_then(ExternalTaskState::from_name)
    }
}

/// Extend the deadline of a `PENDING` token, as the Postgres heartbeat
/// does. A settled token answers its state.
fn beat(
    runtime: &mut SqliteRuntime,
    token: ExternalActivityToken,
    extend_by: Option<u64>,
) -> Result<Option<ExternalTaskState>, SqliteError> {
    match runtime.external_task_state(token)? {
        None => return Err(SqliteError::ExternalTaskNotFound(token)),
        Some(ExternalTaskState::Pending) => {}
        Some(state) => return Ok(Some(state)),
    }
    let window = match extend_by {
        Some(secs) => std::time::Duration::from_secs(secs),
        None => runtime.external_schedule_to_close(token)?,
    };
    match runtime.extend_external_deadline(token, window) {
        Ok(()) => Ok(None),
        Err(SqliteError::ExternalTaskNotPending { state, .. }) => Ok(Some(state)),
        // An ended run cancels its token. The stored state then answers.
        Err(error @ SqliteError::WorkflowNotRunning { .. }) => {
            match runtime.external_task_state(token)? {
                Some(state) if state != ExternalTaskState::Pending => Ok(Some(state)),
                _ => Err(error),
            }
        }
        Err(error) => Err(error),
    }
}

impl Forward for BeatExternal {
    type Output = Beat;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { token, extend_by } = self;
        on_driver(file, move |runtime| {
            let terminal = beat(runtime, token, extend_by)?;
            Ok(Beat {
                terminal: terminal.map(|state| state.as_str().to_owned()),
            })
        })
        .await
    }
}

// ── Pacing overrides and rate limits ─────────────────────────────────────────

/// The pacing override of the start throttle of a workflow type.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetThrottleOverride {
    pub workflow_name: String,
    pub pacing: ThrottleOverride,
}

impl Forward for SetThrottleOverride {
    type Output = ThrottleBucket;
    const CREATES_FILE: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            workflow_name,
            pacing,
        } = self;
        on_driver(file, move |runtime| {
            runtime.set_throttle_override(&workflow_name, pacing)
        })
        .await
    }
}

/// The removal of the pacing override of a start throttle. The answer is
/// the bucket, or `None` when the type has no bucket.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClearThrottleOverride {
    pub workflow_name: String,
}

impl Forward for ClearThrottleOverride {
    type Output = Option<ThrottleBucket>;

    /// A missing slot file holds no bucket.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(None)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { workflow_name } = self;
        on_driver(file, move |runtime| {
            runtime.clear_throttle_override(&workflow_name)
        })
        .await
    }
}

/// The baseline of a rate-limit bucket.
///
/// The route answers a store refusal with its own `503` body and a failed
/// audit row. So the answer holds that refusal as text, and only a failed
/// call of the inbox is an error.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetRateLimit {
    pub key: String,
    pub refill_rate: f64,
    pub burst: f64,
}

impl Forward for SetRateLimit {
    type Output = Result<(), String>;
    const CREATES_FILE: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            key,
            refill_rate,
            burst,
        } = self;
        file.run(move |runtime| {
            runtime
                .set_rate_limit(&key, refill_rate, burst)
                .map_err(|error| error.to_string())
        })
        .await
    }
}

/// The pacing override of the bucket of an activity rate limit. `declared`
/// is the declared rate and burst, which seed a missing bucket.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SetRateLimitOverride {
    pub key: String,
    pub declared: (f64, f64),
    pub refill_rate: Option<f64>,
    pub burst: Option<f64>,
    pub expires_at: Timestamp,
}

impl Forward for SetRateLimitOverride {
    type Output = (f64, f64);
    const CREATES_FILE: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            key,
            declared,
            refill_rate,
            burst,
            expires_at,
        } = self;
        let pacing = RatePacing {
            refill_rate,
            burst,
            expires_at,
        };
        on_driver(file, move |runtime| {
            runtime.set_rate_limit_override(&key, declared, pacing)
        })
        .await
    }
}

/// The removal of the pacing override of an activity bucket. The answer
/// is the stored baseline, or `None` when the bucket does not exist.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClearRateLimitOverride {
    pub key: String,
}

impl Forward for ClearRateLimitOverride {
    type Output = Option<(f64, f64)>;

    /// A missing slot file holds no bucket.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(None)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { key } = self;
        on_driver(file, move |runtime| runtime.clear_rate_limit_override(&key)).await
    }
}

// ── Circuit breakers ─────────────────────────────────────────────────────────

/// A read of the circuit breakers, which live in the memory of the driver.
/// `activity` names one breaker, and `None` reads each one.
///
/// The answer holds each snapshot in its JSON form, the body of the route.
/// A name with no breaker answers no snapshot.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadCircuits {
    pub activity: Option<String>,
}

/// The JSON form of each snapshot of `snapshots`.
fn snapshot_values<T: Serialize>(
    snapshots: impl IntoIterator<Item = T>,
) -> Result<Vec<Value>, HarvestSqliteError> {
    snapshots
        .into_iter()
        .map(|snapshot| {
            serde_json::to_value(snapshot).map_err(|error| HarvestSqliteError::Remote {
                status: 500,
                message: format!("a circuit snapshot has no JSON form: {error}"),
            })
        })
        .collect()
}

impl Forward for ReadCircuits {
    type Output = Vec<Value>;
    const READ: bool = true;

    /// A file that does not exist has no driver, so it has no breaker.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(Vec::new())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { activity } = self;
        let breakers = file.run(|runtime| runtime.circuit_breakers()).await?;
        let now = std::time::Instant::now();
        activity.map_or_else(
            || snapshot_values(breakers.list(now)),
            |name| snapshot_values(breakers.snapshot(&name, now)),
        )
    }
}

/// An operator force of the breaker of an activity: open, or closed. The
/// answer is the snapshot after the force, or `None` for an activity with
/// no breaker.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForceCircuit {
    pub activity: String,
    pub open: bool,
}

impl Forward for ForceCircuit {
    type Output = Option<Value>;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { activity, open } = self;
        let snapshot = file
            .run(move |runtime| runtime.force_circuit(&activity, open))
            .await?;
        Ok(snapshot_values(snapshot)?.pop())
    }
}

// ── Admission gates and calendars ────────────────────────────────────────────

/// The create of an admission gate. The scope is in its stored form, which
/// the route checked.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateGate {
    pub scope_kind: String,
    pub scope_value: Option<String>,
    pub reason: String,
    pub message: Option<String>,
    pub actor: String,
    pub expires_at: Option<Timestamp>,
}

impl Forward for CreateGate {
    type Output = AdmissionGateView;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self {
            scope_kind,
            scope_value,
            reason,
            message,
            actor,
            expires_at,
        } = self;
        let scope = GateScope::from_db(&scope_kind, scope_value.as_deref()).ok_or_else(|| {
            SqliteError::InvalidGate(format!("unknown scope_kind '{scope_kind}'"))
        })?;
        let gate = on_driver(file, move |runtime| {
            runtime.create_admission_gate(&scope, &reason, message.as_deref(), &actor, expires_at)
        })
        .await?;
        Ok(AdmissionGateView::from(gate))
    }
}

/// The lift of an admission gate. The answer says whether a live gate was
/// lifted.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LiftGate {
    pub id: uuid::Uuid,
    pub actor: String,
}

impl Forward for LiftGate {
    type Output = bool;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { id, actor } = self;
        on_driver(file, move |runtime| runtime.lift_admission_gate(id, &actor)).await
    }
}

/// The task queue of the schedule of a workflow type, read in a file that
/// another host drives.
///
/// Slot mode keeps each workflow schedule in the default slot file. A
/// completion trigger with no queue takes the queue of the schedule of its
/// target, as a Postgres trigger reads it on the default shard. With
/// ownership on, another host can own that file, so the read goes to it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduleQueue {
    pub workflow_name: String,
}

impl Forward for ScheduleQueue {
    type Output = Option<String>;
    const READ: bool = true;

    /// A file that does not exist has no schedule row.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(None)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { workflow_name } = self;
        file.read(move |reader| reader.schedule_queue(&workflow_name))
            .await
    }
}

/// The create of a custom calendar.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateCalendar {
    pub name: String,
    pub description: Option<String>,
}

impl Forward for CreateCalendar {
    type Output = CalendarRow;
    const CREATES_FILE: bool = true;

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { name, description } = self;
        on_driver(file, move |runtime| {
            runtime.create_calendar(&name, description.as_deref())
        })
        .await
    }
}

/// The new excluded dates of a calendar.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplaceCalendar {
    pub name: String,
    pub dates: Vec<jiff::civil::Date>,
}

impl Forward for ReplaceCalendar {
    type Output = ();

    /// A missing slot file holds no schedule that reads the dates.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(())
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { name, dates } = self;
        on_driver(file, move |runtime| {
            runtime.replace_calendar_exclusions(&name, &dates)
        })
        .await
    }
}

/// The delete of a custom calendar.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteCalendar {
    pub name: String,
}

impl Forward for DeleteCalendar {
    type Output = ();

    /// A missing slot file holds no calendar. It answers as a file without
    /// the calendar does, so the route still finds a calendar that no file
    /// holds.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Err(HarvestSqliteError::Sqlite(SqliteError::CalendarNotFound(
            self.name.clone(),
        )))
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { name } = self;
        on_driver(file, move |runtime| runtime.delete_calendar(&name)).await
    }
}

/// The check of a calendar replace: whether the file lacks the calendar.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LacksCalendar {
    pub name: String,
}

impl Forward for LacksCalendar {
    type Output = bool;
    const READ: bool = true;

    /// A missing slot file holds no schedule, so a replace skips it, as it
    /// skips a missing slot file of this host.
    fn absent(&self) -> Result<Self::Output, HarvestSqliteError> {
        Ok(false)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { name } = self;
        let found = file.read(move |reader| reader.calendar(&name)).await?;
        Ok(found.is_none())
    }
}

// ── Answers that a route renders on the driver ───────────────────────────────

/// The HTTP answer of a refusal, in a form that crosses the inbox.
///
/// Some routes answer a refusal with a body of their own, or write its text
/// to the audit row. The driver renders such a refusal, and the front
/// answers the same status and body. An `AutumnError` keeps its status, its
/// text, its field errors and its problem kind. The front builds the error
/// again, so the error filters of the app see it, as on the driver process.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "form", rename_all = "snake_case")]
pub enum Rendered {
    /// An `AutumnError`. An older build sends no `details` and no `kind`.
    Problem {
        status: u16,
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<HashMap<String, Vec<String>>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kind: Option<ProblemKind>,
    },
    /// A JSON body.
    Body { status: u16, body: Value },
}

/// A problem type that an `AutumnError` names apart from its status.
///
/// The problem type and the code of the body follow the status, except
/// for these kinds. A front builds the error of the same kind again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProblemKind {
    Conflict,
    Gone,
    QueryTimeout,
}

impl ProblemKind {
    /// The kind of the problem code `code`, such as `autumn.gone`.
    fn of_code(code: &str) -> Option<Self> {
        match code.strip_prefix("autumn.")? {
            "conflict" => Some(Self::Conflict),
            "gone" => Some(Self::Gone),
            "query_timeout" => Some(Self::QueryTimeout),
            _ => None,
        }
    }

    /// The kind of the problem type URI `uri`. Its last path segment names
    /// the code, as `autumn-web` derives it.
    fn of_type(uri: &str) -> Option<Self> {
        let slug = uri.rsplit('/').next().unwrap_or(uri);
        Self::of_code(&format!("autumn.{}", slug.replace('-', "_")))
    }
}

impl Rendered {
    /// The wire form of `error`.
    pub fn of_error(error: &AutumnError) -> Self {
        Self::Problem {
            status: error.status().as_u16(),
            message: error.message(),
            details: error.details().cloned(),
            kind: ProblemKind::of_code(&error.code()),
        }
    }

    /// The wire form of `response`. A body that is not JSON reads as
    /// `null`. Each route that renders here answers JSON.
    pub async fn of(response: Response) -> Self {
        let status = response.status().as_u16();
        if let Some(info) = response.extensions().get::<AutumnErrorInfo>() {
            return Self::Problem {
                status,
                message: info.message.clone(),
                details: info.details.clone(),
                kind: info.problem_type.and_then(ProblemKind::of_type),
            };
        }
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or(Value::Null);
        Self::Body { status, body }
    }

    /// The error of this answer. A body keeps its status, and its JSON is
    /// the text.
    pub fn into_error(self) -> AutumnError {
        match self {
            Self::Problem {
                status,
                message,
                details,
                kind,
            } => rebuilt(status, message, details, kind),
            Self::Body { status, body } => problem(status, body.to_string()),
        }
    }
}

impl IntoResponse for Rendered {
    fn into_response(self) -> Response {
        match self {
            Self::Problem { .. } => self.into_error().into_response(),
            Self::Body { status, body } => shed_answer(status, &body)
                .unwrap_or_else(|| (status_of(status), Json(body)).into_response()),
        }
    }
}

/// The whole `429` of a load shed refusal that crossed the inbox, or
/// `None` for another body. The wire form keeps no header, so this puts
/// `Retry-After` back from the body.
fn shed_answer(status: u16, body: &Value) -> Option<Response> {
    if status != StatusCode::TOO_MANY_REQUESTS.as_u16() || body["error"] != "load shed" {
        return None;
    }
    let queue = body["queue"].as_str()?;
    let age = body["oldest_pending_age_secs"].as_u64()?;
    let retry = body["retry_after_secs"].as_u64()?;
    Some(crate::api::load_shed_response(queue, age, retry))
}

/// The `AutumnError` of a rendered problem.
///
/// Field errors make a validation error, as `AutumnError::validation`
/// makes it on the driver. A kind makes the error of that kind. Each one
/// then takes the status of the driver, so the body is that of the driver.
fn rebuilt(
    status: u16,
    message: String,
    details: Option<HashMap<String, Vec<String>>>,
    kind: Option<ProblemKind>,
) -> AutumnError {
    let error = match (details, kind) {
        (Some(details), _) => AutumnError::validation(details),
        (None, Some(ProblemKind::Conflict)) => AutumnError::conflict_msg(message),
        (None, Some(ProblemKind::Gone)) => AutumnError::gone_msg(message),
        (None, Some(ProblemKind::QueryTimeout)) => AutumnError::query_timeout(message),
        (None, None) => return problem(status, message),
    };
    error.with_status(status_of(status))
}

/// The status `status`, or `500` for a number that is not a status.
fn status_of(status: u16) -> StatusCode {
    StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
}

/// The error with `status` and `message`. The problem type of an
/// `AutumnError` follows its status, so the body is that of the driver.
fn problem(status: u16, message: String) -> AutumnError {
    AutumnError::service_unavailable_msg(message).with_status(status_of(status))
}

/// A refusal that the driver renders, with the summary of its audit row.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Refused {
    pub summary: String,
    pub answer: Rendered,
}

impl Refused {
    /// The wire form of the audit summary and the answer of a route.
    pub async fn render((summary, response): (String, Response)) -> Self {
        Self {
            summary,
            answer: Rendered::of(response).await,
        }
    }

    /// The audit summary and the answer, as the route writes them.
    pub fn into_parts(self) -> (String, Response) {
        (self.summary, self.answer.into_response())
    }
}

/// One field of a tri-state patch on the wire.
///
/// Serde reads an absent field and a JSON `null` alike. So the wire form
/// names each of the three states.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", content = "value", rename_all = "snake_case")]
pub enum Tri<T> {
    /// The field is absent: keep the stored value.
    Keep,
    /// The field is `null`: clear the stored value.
    Clear,
    /// The field has a value.
    Set(T),
}

impl<T> Tri<T> {
    /// The wire form of the tri-state field `field`.
    #[allow(clippy::option_option)]
    pub fn of(field: Option<Option<T>>) -> Self {
        match field {
            None => Self::Keep,
            Some(None) => Self::Clear,
            Some(Some(value)) => Self::Set(value),
        }
    }

    /// The tri-state field of this wire form.
    #[allow(clippy::option_option)]
    pub fn into_field(self) -> Option<Option<T>> {
        match self {
            Self::Keep => None,
            Self::Clear => Some(None),
            Self::Set(value) => Some(Some(value)),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use autumn_web::error::AutumnError;
    use autumn_web::reexports::axum;
    use axum::http::StatusCode;
    use axum::response::{IntoResponse, Response};
    use serde_json::Value;

    use super::Rendered;

    /// The status and the JSON body of `response`.
    async fn body_of(response: Response) -> (u16, Value) {
        let status = response.status().as_u16();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("a body");
        (status, serde_json::from_slice(&bytes).expect("a JSON body"))
    }

    /// `rendered` after a trip across the inbox.
    fn across(rendered: &Rendered) -> Rendered {
        serde_json::from_str(&serde_json::to_string(rendered).unwrap()).unwrap()
    }

    /// The error number `index`: field details, a problem type of its own,
    /// or neither.
    fn error(index: usize) -> AutumnError {
        let details = HashMap::from([
            ("resource".to_owned(), vec!["history_bytes".to_owned()]),
            ("limit".to_owned(), vec!["10".to_owned()]),
        ]);
        match index {
            0 => AutumnError::validation(details).with_status(StatusCode::TOO_MANY_REQUESTS),
            1 => AutumnError::query_timeout("the statement ran too long"),
            2 => AutumnError::conflict_msg("a run holds the key"),
            3 => AutumnError::gone_msg("the run is archived"),
            _ => AutumnError::not_found_msg("no such run"),
        }
    }

    /// A front answers the problem body of the driver: its code, its type,
    /// its title and its field errors. Each wire form keeps them.
    #[tokio::test]
    async fn a_rendered_refusal_keeps_the_problem_body_of_the_driver() {
        for index in 0..5 {
            let driver = body_of(error(index).into_response()).await;
            let rendered = across(&Rendered::of(error(index).into_response()).await);
            assert_eq!(
                body_of(rendered.clone().into_response()).await,
                driver,
                "the response of error {index}"
            );
            assert_eq!(
                body_of(rendered.into_error().into_response()).await,
                driver,
                "the error of error {index}"
            );
            let of_error = across(&Rendered::of_error(&error(index)));
            assert_eq!(
                body_of(of_error.into_response()).await,
                driver,
                "the error form of error {index}"
            );
        }
    }

    /// A load shed refusal crosses the inbox with its body. The front
    /// answers the `Retry-After` header of the driver too, so a caller of
    /// a forwarded fork or rerun gets the retry guidance.
    #[tokio::test]
    async fn a_rendered_load_shed_refusal_keeps_its_retry_after() {
        let driver = crate::api::load_shed_response("default", 120, 7);
        let rendered = across(&Rendered::of(driver).await);
        let response = rendered.into_response();
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()),
            Some("7")
        );
        let (status, body) = body_of(response).await;
        assert_eq!(status, 429);
        assert_eq!(body["error"], "load shed");
        assert_eq!(body["queue"], "default");
        assert_eq!(body["retry_after_secs"], 7);
    }
}
