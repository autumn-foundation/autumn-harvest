//! Decision cycles that run on another process of a fleet.
//!
//! A Postgres worker claims only the workflow tasks of the queues that it
//! polls. A `SQLite` runtime with a served queue list decides only the runs
//! of those queues. See
//! [`SqliteRuntime::set_decision_market`](crate::SqliteRuntime::set_decision_market).
//! Each other run goes to the task market of the fleet as one decision:
//!
//! 1. A drive of the run publishes a [`RemoteDecision`]. It holds the
//!    history, the planned signal events and the tail seq: the largest
//!    `seq` of the stored history. Each payload is sealed, as
//!    [`remote_wire`](crate::remote_wire) describes.
//! 2. A serving process runs the cycle with the core executor, through
//!    [`decide_remote`](crate::SqliteRuntime::decide_remote). It posts a
//!    [`RemoteVerdict`] with the outcome and the command batch. A claim of
//!    a run with a concurrency key first waits for a slot of the key, see
//!    [`admit_remote_decision`](crate::SqliteRuntime::admit_remote_decision).
//! 3. [`apply_remote_decision`](crate::SqliteRuntime::apply_remote_decision)
//!    settles the batch as a local cycle would. It does so only when the
//!    tail seq and the planned events of the run still match the decision.
//!    Otherwise it discards the verdict, and the next drive publishes a
//!    fresh decision.
//!
//! A local activity runs its body only once the driver admits it. An
//! inline cycle commits the batch of a local activity under the history
//! caps, and only then runs the body. So the market splits the same steps
//! over two decisions:
//!
//! 1. The decider runs no body of a fresh local activity. The driver
//!    settles the batch with the caps, as an inline cycle does. A batch at
//!    a cap fails the run, and no body runs.
//! 2. The batch committed the schedule, so the driver admits the body. Its
//!    next decision names the activity in
//!    [`RemoteDecision::admitted_local`]. The decider runs the attempts of
//!    that activity only. The settle appends the attempts under the caps
//!    of the batch, as the attempts of an inline cycle commit.
//!
//! The admission also holds the room of those caps. So the decider stops
//! at the attempt whose commit reaches a cap, and no next attempt runs.
//!
//! A run has one decision at a time. A drive never replaces a published
//! decision, because its claimant can run a local activity. A verdict with
//! local attempts settles also after later input or a pause. The later
//! input waits for the next decision, as on Postgres.
//!
//! A decision waits until its verdict commits. A settle that fails, or a
//! verdict of a paused run, keeps the decision, and the same verdict comes
//! again. A restarted driver adopts the decision of a claimed or posted
//! market row, see
//! [`adopt_remote_decision`](crate::SqliteRuntime::adopt_remote_decision).
//!
//! The write fence of the file guards each commit of the settle, so a
//! driver that lost its slot commits nothing.
//!
//! The serving process opens the payloads of a decision in memory only,
//! and it seals each command payload of its verdict. So the control
//! database holds the same envelopes that the file holds.

use std::collections::HashMap;
use std::time::Duration;

use autumn_harvest::context::LoserCancelReason;
use autumn_harvest::error::NonDeterministicDetails;
use autumn_harvest::event::SideEffectKind;
use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::{
    ActivityExecId, ExecutionId, ExternalActivityToken, ExternalAwaitId, ExternalCancelId,
    ExternalSignalId, ExternalTarget, ParentClosePolicy, SessionId, TimerId, UpdateId,
    WorkflowCommand, WorkflowLogLevel, WorkflowOutcome,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::remote_task::RemoteKey;

/// The prefix of the market task id of a decision.
const DECISION_PREFIX: &str = "decision:";

/// How often a serving process writes a sign of life to the claim of the
/// decision that it decides.
///
/// A driver cuts a claimed decision with no sign of life for
/// [`SqliteRuntime::remote_decision_stalled`](crate::SqliteRuntime::remote_decision_stalled).
/// That window is twice the budget, and the budget is at least 60 seconds.
/// So a driver sees at least 24 beats in each window.
pub const DECISION_BEAT_INTERVAL: Duration = Duration::from_secs(5);

/// The wire revision of the decisions and the verdicts of this build.
///
/// A later build that adds a verdict field that its driver must read bumps
/// it. Revision 1 carries the frozen runs, the frozen trigger targets and
/// target types, the body admission, the slot admission and the build of
/// the decider. A verdict of a build before revision 1 has none of them,
/// and it reads as revision 0.
///
/// A driver publishes each decision with the revision that it needs, see
/// [`RemoteDecision::min_revision`]. The market claim of a decider skips a
/// row that needs a later revision. A verdict below that revision whose
/// local body did not run never settles, see
/// [`RemoteVerdict::settles_under`]. So a decider of an older build never
/// makes the driver read its own registry for a value that the decider
/// had to freeze.
pub const DECIDER_REVISION: u32 = 1;

/// One decision cycle that the market hands to a serving process.
///
/// It holds what the core executor needs. The serving process does not
/// read the file of the run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteDecision {
    /// The market id of this decision. Each publish of a new tail gets a
    /// new id.
    pub decision_id: String,
    /// The run of the decision.
    pub exec_id: ExecutionId,
    /// The workflow type of the run.
    pub workflow_name: String,
    /// The business workflow id of the run.
    pub workflow_id: String,
    /// The queue of the run.
    pub queue: String,
    /// The input of the run, sealed under the column rule.
    pub input: Value,
    /// The stored history of the run, oldest first. Each event is sealed
    /// under the event rule, as the file stores it.
    pub history: Vec<Value>,
    /// The planned signal and timer events of the cycle, sealed as the
    /// history. They follow the stored history.
    pub ingest: Vec<Value>,
    /// The largest `seq` of the stored history.
    pub tail_seq: i64,
    /// A pending cancel request.
    pub cancel_reason: Option<String>,
    /// The parent run, if any.
    pub parent: Option<ExecutionId>,
    /// The cycle clock in epoch milliseconds.
    pub now: i64,
    /// The run timeout in milliseconds, if any.
    pub execution_timeout_ms: Option<i64>,
    /// The run deadline in epoch milliseconds, if any. The context of the
    /// cycle reports it.
    pub deadline_at: Option<i64>,
    /// The first deadline of the run in epoch milliseconds, if any. That is
    /// the run deadline or the chain deadline. No local attempt of the
    /// decision starts past it, as no inline attempt does. A publish from an
    /// older process has none, see [`Self::attempt_deadline`].
    #[serde(default)]
    pub first_deadline_at: Option<i64>,
    /// The sealed cell of the ambient context headers of the run. `None`
    /// for a run with no headers.
    #[serde(default)]
    pub context_headers: Option<Value>,
    /// The shard id that the context reports.
    pub context_shard: i64,
    /// When the driver published the decision, in epoch milliseconds.
    pub published_at: i64,
    /// The worker builds that may decide the run: its build and each build
    /// that a compat pair names for it. `None` for a run that any build
    /// runs. A publish from an older process has none.
    #[serde(default)]
    pub builds: Option<Vec<String>>,
    /// The workflow task budget of the driver in milliseconds. `Some(0)`
    /// turns the budget off. The decider bounds the poll of the body with
    /// it, so one configuration governs each decision of the run. A publish
    /// from an older process has none, see [`Self::task_budget`].
    #[serde(default)]
    pub task_budget_ms: Option<u64>,
    /// Whether the driver admits each local body, see
    /// [`Self::admitted_local`]. A publish from an older process has
    /// `false`. The decider then runs the first local activity of the
    /// batch, as that process expects.
    #[serde(default)]
    pub admits_locals: bool,
    /// The local activity whose schedule the driver committed, and whose
    /// body this decision runs. `None` when no body is admitted.
    #[serde(default)]
    pub admitted_local: Option<AdmittedLocal>,
    /// The completion triggers of the type of the run, as the file stores
    /// them. The decider freezes the type of each target from its own
    /// registry, see [`FrozenTarget`]. A publish from an older process has
    /// none.
    #[serde(default)]
    pub triggers: Vec<autumn_harvest::completion_trigger::CompletionTriggerView>,
    /// Whether a claim of this decision waits for a slot of the concurrency
    /// key of its run, see
    /// [`SqliteRuntime::admit_remote_decision`](crate::SqliteRuntime::admit_remote_decision).
    /// The claimant decides only after the driver admits the claim. A
    /// publish from an older process has `false`. A claim of a decision
    /// with an admitted local body waits too, see [`Self::needs_admission`].
    #[serde(default)]
    pub slot_admission: bool,
    /// The priority, the fairness key and its weight of the run, from its
    /// file. The market claims by them, as a Postgres claim orders workflow
    /// tasks. A publish from an older process has the default order.
    #[serde(default)]
    pub claim_order: crate::fairness::ClaimOrder,
    /// The lowest wire revision of a decider whose verdict the driver
    /// settles, see [`DECIDER_REVISION`]. The market claim of a decider of
    /// a lower revision skips the row. A publish from an older process has
    /// 0, so each decider may claim it.
    #[serde(default)]
    pub min_revision: u32,
}

/// The answer of the driver to a claim of a decision that waits for its
/// admission, see [`RemoteDecision::needs_admission`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecisionAdmit {
    /// The decision holds a slot of its key. Its claimant decides it.
    Admitted,
    /// The key has no free slot. The driver drops the decision, so the
    /// market deletes its row. The run publishes again once a slot frees.
    Full,
    /// The decision no longer waits. The market deletes its row. A hold
    /// of the queue of a keyed run drops the decision and answers this too.
    /// The run publishes again after the release.
    Gone,
    /// The queue of the run is held, and the claim waits for the admission
    /// of a local body only. The driver keeps the decision, and the market
    /// keeps the row with no admission.
    ///
    /// A decider of an older build reads no body admission, so it can run
    /// the body at once. Its verdict then waits for the release, as the
    /// verdict of a paused run waits. A claim that waits gets no
    /// admission. At the grace of the market it goes back to `PENDING`,
    /// and the next sync withdraws the row and drops the decision.
    Held,
}

/// A local activity whose body a decision runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmittedLocal {
    /// The activity of the `RunLocalActivity` command.
    pub activity_id: ActivityExecId,
    /// The room of the caps at the publish. A decider of this build runs
    /// one attempt for each decision and reads no room. The settle of the
    /// attempt checks the caps of the stored history. A decider of an
    /// older build stops at the attempt that reaches this room.
    pub room: crate::history_cap::CapRoom,
}

impl RemoteDecision {
    /// The market id of a decision of `exec` at `tail_seq`.
    #[must_use]
    pub fn id_of(exec: ExecutionId, tail_seq: i64) -> String {
        format!(
            "{DECISION_PREFIX}{exec}:{tail_seq}:{}",
            uuid::Uuid::new_v4()
        )
    }

    /// The deadline past which no local attempt of this decision starts, in
    /// epoch milliseconds.
    ///
    /// It is the first deadline of the run. A publish from an older process
    /// carries only the run deadline, so that deadline applies. It does not
    /// bound a body that started: a pause can move the deadline in force.
    #[must_use]
    pub const fn attempt_deadline(&self) -> Option<i64> {
        match self.first_deadline_at {
            Some(at) => Some(at),
            None => self.deadline_at,
        }
    }

    /// The workflow task budget of this decision. The outer `None` means
    /// that an older process published it, so the decider applies its own
    /// budget. The inner `None` means that the driver turned the budget off.
    #[must_use]
    pub const fn task_budget(&self) -> Option<Option<Duration>> {
        match self.task_budget_ms {
            Some(0) => Some(None),
            Some(ms) => Some(Some(Duration::from_millis(ms))),
            None => None,
        }
    }

    /// Whether the decider may run the body of the local activity
    /// `activity_id`. A publish from an older process admits each body.
    #[must_use]
    pub fn admits_local(&self, activity_id: ActivityExecId) -> bool {
        !self.admits_locals
            || self
                .admitted_local
                .is_some_and(|admitted| admitted.activity_id == activity_id)
    }

    /// Whether a claim of this decision waits for its admission by the
    /// driver, see
    /// [`SqliteRuntime::admit_remote_decision`](crate::SqliteRuntime::admit_remote_decision).
    ///
    /// A claim of a keyed run waits for a slot of its key. A claim that
    /// carries an admitted local body waits too. A queue hold placed after
    /// the publish then refuses the admission, so no body runs in the hold.
    /// A decision with neither runs no body, and its claimant decides it at
    /// once.
    #[must_use]
    pub const fn needs_admission(&self) -> bool {
        self.slot_admission || (self.admits_locals && self.admitted_local.is_some())
    }

    /// Whether `task_id` names a decision.
    #[must_use]
    pub fn is_decision_id(task_id: &str) -> bool {
        task_id.starts_with(DECISION_PREFIX)
    }

    /// The fence of this decision. A decision has one attempt only.
    #[must_use]
    pub fn key(&self) -> RemoteKey {
        RemoteKey {
            task_id: self.decision_id.clone(),
            attempt: 0,
            reclaims: 0,
        }
    }
}

/// The posted outcome of one remote decision.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RemoteVerdict {
    /// The market id of the decision.
    pub decision_id: String,
    /// The run of the decision.
    pub exec_id: ExecutionId,
    /// The tail seq that the decision read.
    pub tail_seq: i64,
    /// The worker id of the serving process.
    pub worker_id: String,
    /// The outcome of the cycle and its command batch.
    pub cycle: WireCycle,
    /// The wire revision of the decider, see [`DECIDER_REVISION`]. A
    /// verdict of an older process has 0.
    #[serde(default)]
    pub revision: u32,
    /// The worker build of the decider. The settle checks it against the
    /// compat pairs of now, so a pair that an operator revoked after the
    /// claim applies. A verdict of an older process has none.
    #[serde(default)]
    pub build: String,
}

impl RemoteVerdict {
    /// Whether the driver may settle this verdict of a decision that needs
    /// `min_revision`, for a run that the builds `allowed` may run. `None`
    /// lets each build run it.
    ///
    /// A verdict whose local body ran always settles. That body must never
    /// run again. Any other verdict settles only when its decider meets the
    /// revision and its build may run the run now. Else the driver drops
    /// the decision, and the next drive publishes a fresh one, as a
    /// Postgres workflow task waits for a compatible worker.
    #[must_use]
    pub fn settles_under(&self, min_revision: u32, allowed: Option<&[String]>) -> bool {
        (self.cycle.ran_a_local_body() || self.cycle.seal_failed)
            || (self.revision >= min_revision
                && allowed.is_none_or(|builds| builds.contains(&self.build)))
    }
}

/// One decided cycle, in a form that crosses a process.
///
/// The serving process does each step that reads a type registration or
/// runs user code. So a driver settles the cycle with no registration of
/// its own. The verdict carries the frozen defaults of each new activity
/// and the recorded attempts of a local activity.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireCycle {
    /// How the cycle ended.
    pub outcome: WireOutcome,
    /// The commands that the executor drained after a final outcome.
    pub pending: Vec<WireCommand>,
    /// The defaults that the serving process resolved for each scheduled
    /// activity that it registers. A verdict of an older process has none.
    #[serde(default)]
    pub frozen: Vec<FrozenActivity>,
    /// The attempts of the local activity of the batch, which the serving
    /// process ran. `None` when the batch runs no local activity.
    #[serde(default)]
    pub local: Option<RecordedLocal>,
    /// The budget in milliseconds that the body of the cycle passed. The
    /// decider then dropped the body, so the cycle holds no command. The
    /// outcome is a task failure, so an older driver changes nothing in
    /// the run. `None` for a body that ended within its budget.
    #[serde(default)]
    pub cut_ms: Option<u64>,
    /// The type of each run that the cycle starts: a child, or the
    /// successor of a cross-type continue-as-new. The serving process
    /// froze each type that it registers. A verdict of an older process
    /// has none.
    #[serde(default)]
    pub runs: Vec<FrozenRun>,
    /// The quota of the type of the run, as the serving process registers
    /// it. The settle stores it on the run. Each remote start of the run then
    /// reads its LLM budget under these caps. A verdict of an older process
    /// has none.
    #[serde(default)]
    pub run_quota: Option<FrozenRunQuota>,
    /// Whether a local body of this cycle ran and the cycle did not seal or
    /// open. See [`Self::unsealed`]. A verdict of an older process has
    /// `false`.
    #[serde(default)]
    pub seal_failed: bool,
    /// The target of each completion trigger of the run for each close
    /// that the settle can seal, as the serving process registers its
    /// type. A pending cancel or a deadline can seal another state than
    /// the outcome, so one trigger can have a target for each close. The
    /// likeliest close comes last for each trigger: a driver of an older
    /// build keeps only the last one. A verdict of an older process has
    /// none.
    #[serde(default)]
    pub targets: Vec<FrozenTarget>,
    /// The policy of each target type of the triggers that the decision
    /// held, as the serving process registers it, with no state. The
    /// driver reads it for a fire that no target of [`Self::targets`]
    /// matches, see [`FrozenTargetType`]. A cut and a failed task carry it
    /// too, because each can close the run. A verdict of an older process
    /// has none.
    #[serde(default)]
    pub target_types: Vec<FrozenTargetType>,
}

/// The target of one completion trigger, as the deciding process
/// registers its type.
///
/// A terminal outcome of a remote cycle fires the triggers of the run. The
/// driver may not register a target type, or it may hold an older one. So
/// the decider plans each fire with its own schema, and freezes the type
/// of the target. The fire and the outbox relay of the driver read it
/// first, see `frozen_or`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FrozenTarget {
    /// The trigger of the fire.
    pub trigger_id: uuid::Uuid,
    /// The target type that the decider froze.
    pub workflow_name: String,
    /// The terminal state that the decider planned the fire for. A close
    /// in another state reads no frozen target.
    pub state: autumn_harvest::completion_trigger::TerminalState,
    /// The error that the decider planned the fire with. `None` for a
    /// completed run. A close with another error reads no frozen target,
    /// because the frozen keys come from the input of this error.
    #[serde(default)]
    pub error: Option<String>,
    /// The input schema of the target type. `None` for a type with no
    /// schema.
    #[serde(default)]
    pub input_schema: Option<Value>,
    /// The frozen type of the target run, with the keys of the planned
    /// input. `None` when the plan of the decider starts no target.
    #[serde(default)]
    pub run: Option<FrozenRun>,
}

/// The policy of one target type, as the deciding process registers it.
///
/// A [`FrozenTarget`] holds for one planned close only. The settle can
/// seal a close that the decider did not plan, such as a history cap
/// failure. A trigger can also fire for a state that no planned close
/// reaches. So the decider also freezes each registered target type of
/// the held triggers, with no state and no input. The driver then resolves
/// the keys of its own input with the key expressions of this type. So a
/// target never starts with no quota key, no concurrency limit and no run
/// timeout when the decider registers its type.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FrozenTargetType {
    /// The policy of the type, with no resolved key and no input digest.
    pub policy: FrozenRun,
    /// The concurrency key expression. `None` for a type with no limit.
    #[serde(default)]
    pub concurrency_key_expr: Option<String>,
    /// The quota key expression. `None` for a type whose quota uses no
    /// key, or a type with no quota.
    #[serde(default)]
    pub quota_key_expr: Option<String>,
    /// Whether the type batches its starts. Its keys then resolve against
    /// the first payload of the input array.
    #[serde(default)]
    pub batch: bool,
    /// The input schema of the type. `None` for a type with no schema.
    #[serde(default)]
    pub input_schema: Option<Value>,
}

/// The quota of the type of a run, as the deciding process registers it.
///
/// The driver may not register the type, or it may hold an older policy.
/// So the run keeps the quota of its decider, and a remote start reads the
/// LLM caps from it, see `frozen_or`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenRunQuota {
    /// The caps of the quota. `None` for a type with no quota.
    pub quota: Option<FrozenQuota>,
}

/// The type of a run that a remote cycle starts, as the deciding process
/// registers it.
///
/// A child start and a cross-type continue-as-new read the type of the
/// new run. The driver may not register that type, so the verdict carries
/// it. The start then takes these values first, see `frozen_or`.
///
/// The admission keys come resolved, so the driver needs no key
/// expression. A field that a later build adds takes `#[serde(default)]`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FrozenRun {
    /// The child of a child start. `None` for the successor of a
    /// continue-as-new.
    pub child_id: Option<ExecutionId>,
    /// The workflow type of the new run.
    pub workflow_name: String,
    /// The run timeout, in milliseconds.
    #[serde(default)]
    pub execution_timeout_ms: Option<u64>,
    /// The chain cap, in milliseconds.
    #[serde(default)]
    pub chain_execution_timeout_ms: Option<u64>,
    /// The workflow retry policy.
    #[serde(default)]
    pub retry_policy: Option<RetryPolicy>,
    /// The SLA, in milliseconds.
    #[serde(default)]
    pub sla_ms: Option<u64>,
    /// The declared input cap.
    #[serde(default)]
    pub max_input_bytes: Option<u64>,
    /// The resolved concurrency key of the input.
    #[serde(default)]
    pub concurrency_key: Option<String>,
    /// The resolved quota key of the input.
    #[serde(default)]
    pub quota_key: Option<String>,
    /// The caps of the quota of the type.
    #[serde(default)]
    pub quota: Option<FrozenQuota>,
    /// The refusal of a quota key over its cap. The start then fails with
    /// it, as an inline start fails. `None` for a key that the cap admits.
    #[serde(default)]
    pub quota_key_refusal: Option<FrozenKeyRefusal>,
    /// The team owner of the type. An `owner` admission gate matches it.
    #[serde(default)]
    pub owner: Option<String>,
    /// The concurrency limit of the type, with no key expression. The key
    /// of the run comes resolved in [`Self::concurrency_key`].
    #[serde(default)]
    pub concurrency: Option<FrozenConcurrency>,
    /// The digest of the input whose keys this type holds, see
    /// [`input_digest`]. A run of an older process has none.
    ///
    /// A plain digest of a low-entropy input yields to a guess. So the
    /// digest takes the rule of the input that it sits next to. A sealed
    /// verdict holds it under the event rule, see
    /// [`WireCycle::payloads_mut`]. An outbox row holds it under the column
    /// rule. Only a serving process opens it, in memory. An open digest is
    /// a JSON string.
    #[serde(default)]
    pub input_digest: Option<Value>,
}

/// The lowercase hex SHA-256 of the JSON text of `input`.
///
/// A JSON map keeps its keys in sorted order, so two equal inputs give one
/// digest. A digest that does not match only sends the start to the
/// registry of the driver. So it never admits a start under foreign keys.
#[must_use]
pub fn input_digest(input: &Value) -> String {
    use sha2::{Digest, Sha256};
    use std::fmt::Write as _;
    let text = serde_json::to_vec(input).unwrap_or_default();
    Sha256::digest(&text)
        .iter()
        .fold(String::with_capacity(64), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}

/// The limit and the conflict rule of a concurrency policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenConcurrency {
    /// The cap of the open runs of the key.
    pub limit: u32,
    /// What a start does when the key is full.
    pub on_conflict: autumn_harvest::concurrency::ConcurrencyOnConflict,
}

impl FrozenRun {
    /// The admission part of this type.
    #[must_use]
    pub fn admission(&self) -> FrozenAdmission {
        FrozenAdmission {
            max_input_bytes: self.max_input_bytes,
            concurrency_key: self.concurrency_key.clone(),
            quota_key: self.quota_key.clone(),
            quota: self.quota,
            quota_key_refusal: self.quota_key_refusal,
            concurrency: self.concurrency,
        }
    }

    /// Whether this type holds the keys of `input`.
    ///
    /// The keys come resolved from the input that the decider planned. An
    /// operator can change the mapping of a trigger before the settle, and
    /// the driver then plans another input. The keys of the old input must
    /// never admit the new one. So the caller resolves the keys of `input`
    /// again, with the key expressions of its own registry. The other
    /// frozen values still apply. A type with no digest matches no input.
    ///
    /// A sealed digest matches no input. So a digest that the caller did not
    /// open never admits a start under foreign keys.
    #[must_use]
    pub fn planned_for(&self, input: &Value) -> bool {
        self.input_digest.as_ref().and_then(Value::as_str) == Some(input_digest(input).as_str())
    }

    /// This type with its digest mapped by `codec`, such as a seal or an
    /// open of the column rule. A type with no digest stays as it is.
    ///
    /// # Errors
    ///
    /// Returns the error of `codec`.
    pub fn map_digest(
        &self,
        codec: impl FnOnce(&Value) -> autumn_harvest::error::HarvestResult<Value>,
    ) -> autumn_harvest::error::HarvestResult<Self> {
        let mut run = self.clone();
        if let Some(digest) = run.input_digest.as_mut() {
            *digest = codec(digest)?;
        }
        Ok(run)
    }

    /// The digest of this type, for the seal and the open of a verdict.
    const fn digest_mut(&mut self) -> Option<&mut Value> {
        self.input_digest.as_mut()
    }
}

/// The refusal of a resolved quota key over its cap.
///
/// The deciding process resolves the key from its own registry. The driver
/// may lack the type, or hold an older policy with no quota. So the verdict
/// carries the refusal, and the start fails with the error of the decider.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenKeyRefusal {
    /// The byte length of the resolved key.
    pub observed_bytes: u64,
    /// The cap of the key, in bytes.
    pub cap_bytes: u64,
}

/// The admission part of a [`FrozenRun`].
///
/// It holds the input cap, the resolved keys, the quota caps and the
/// concurrency limit. A cross-slot child carries it to its target file. The
/// file of the parent resolves it, as a Postgres parent shard resolves the
/// spec of a cross-shard child.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenAdmission {
    /// The declared input cap.
    #[serde(default)]
    pub max_input_bytes: Option<u64>,
    /// The resolved concurrency key of the input.
    #[serde(default)]
    pub concurrency_key: Option<String>,
    /// The resolved quota key of the input.
    #[serde(default)]
    pub quota_key: Option<String>,
    /// The caps of the quota of the type.
    #[serde(default)]
    pub quota: Option<FrozenQuota>,
    /// The refusal of a quota key over its cap, see [`FrozenRun`].
    #[serde(default)]
    pub quota_key_refusal: Option<FrozenKeyRefusal>,
    /// The concurrency limit of the type, see [`FrozenRun::concurrency`].
    #[serde(default)]
    pub concurrency: Option<FrozenConcurrency>,
}

/// The caps of a quota policy, with no key expression. The key of the run
/// comes resolved in [`FrozenRun::quota_key`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrozenQuota {
    /// The cap of the open runs of the key.
    pub max_active_executions: Option<u32>,
    /// The cap of the history bytes of the key.
    pub max_history_bytes: Option<u64>,
    /// The cap of the dead letters of the key.
    pub max_dead_letters: Option<u32>,
    /// The cap of the LLM tokens of one run.
    pub max_run_llm_tokens: Option<u64>,
    /// The cap of the LLM cost of one run, in millionths.
    pub max_run_llm_cost_usd_micros: Option<u64>,
    /// The cap of the LLM tokens of the key in the window.
    pub max_tenant_llm_tokens: Option<u64>,
    /// The cap of the LLM cost of the key in the window, in millionths.
    pub max_tenant_llm_cost_usd_micros: Option<u64>,
    /// The window of the key caps, in seconds.
    pub tenant_llm_window_secs: u32,
}

impl FrozenQuota {
    /// The caps of `policy`.
    #[must_use]
    pub const fn of(policy: &autumn_harvest::quota::QuotaPolicy) -> Self {
        Self {
            max_active_executions: policy.max_active_executions,
            max_history_bytes: policy.max_history_bytes,
            max_dead_letters: policy.max_dead_letters,
            max_run_llm_tokens: policy.max_run_llm_tokens,
            max_run_llm_cost_usd_micros: policy.max_run_llm_cost_usd_micros,
            max_tenant_llm_tokens: policy.max_tenant_llm_tokens,
            max_tenant_llm_cost_usd_micros: policy.max_tenant_llm_cost_usd_micros,
            tenant_llm_window_secs: policy.tenant_llm_window_secs,
        }
    }

    /// A quota policy with these caps. Its key expression is empty: the
    /// key of the run comes resolved.
    #[must_use]
    pub const fn thawed(self) -> autumn_harvest::quota::QuotaPolicy {
        autumn_harvest::quota::QuotaPolicy {
            key_expr: "",
            max_active_executions: self.max_active_executions,
            max_history_bytes: self.max_history_bytes,
            max_dead_letters: self.max_dead_letters,
            max_run_llm_tokens: self.max_run_llm_tokens,
            max_run_llm_cost_usd_micros: self.max_run_llm_cost_usd_micros,
            max_tenant_llm_tokens: self.max_tenant_llm_tokens,
            max_tenant_llm_cost_usd_micros: self.max_tenant_llm_cost_usd_micros,
            tenant_llm_window_secs: self.tenant_llm_window_secs,
        }
    }
}

/// The defaults that a schedule freezes onto the task row of an activity.
///
/// The process that decides the cycle resolves them from its registry, as
/// a Postgres worker resolves them from its own. A driver writes them as
/// they are, so it needs no registration of the activity.
///
/// A field that a later build adds takes `#[serde(default)]`. A verdict of
/// an older process then still parses, with no value for that field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FrozenActivity {
    /// The activity of the `ScheduleActivity` command.
    pub activity_id: ActivityExecId,
    /// The attempt cap.
    pub max_attempts: u32,
    /// The whole retry policy as JSON, if any.
    pub retry_policy_json: Option<String>,
    /// The budget of one attempt, in milliseconds.
    pub start_to_close_ms: Option<i64>,
    /// The budget of all attempts, in milliseconds. The schedule anchors
    /// it at its own clock.
    pub schedule_to_close_ms: Option<i64>,
    /// The declared queue. A call with an empty queue takes it.
    pub default_queue: Option<String>,
    /// The heartbeat timeout, in milliseconds.
    pub heartbeat_timeout_ms: Option<i64>,
    /// The start budget, in milliseconds.
    pub schedule_to_start_ms: Option<i64>,
    /// The concurrency key.
    pub concurrency_key: Option<String>,
    /// The cap of the concurrency key.
    pub concurrency_cap: Option<u32>,
    /// The bucket key of the rate limit.
    pub rate_limit_key: Option<String>,
    /// The `requires` expression.
    pub required_capabilities: Option<String>,
    /// The declared rate and burst of the bucket of `rate_limit_key`. The
    /// schedule adds the bucket with them, as a registered activity adds it.
    #[serde(default)]
    pub rate_limit: Option<crate::dispatch::BucketRate>,
    /// The declared result cap. The task row stores it, and the finalize of
    /// a driver that does not register the activity reads it.
    #[serde(default)]
    pub max_result_bytes: Option<u64>,
}

/// The attempts of one local activity that a serving process ran.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedLocal {
    /// The activity of the `RunLocalActivity` command.
    pub activity_id: ActivityExecId,
    /// Each attempt that ran, oldest first.
    pub attempts: Vec<RecordedAttempt>,
}

/// One attempt of a local activity that a serving process ran.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedAttempt {
    /// The attempt number, from 1.
    pub attempt: u32,
    /// The output of the body, or its error text.
    pub result: Result<Value, String>,
    /// The LLM calls of a completed attempt.
    #[serde(default)]
    pub llm_calls: Vec<crate::remote_task::RemoteLlmCall>,
    /// The write ledger entries that a completed attempt staged. The settle
    /// stores them with the completion. A verdict of an older process has
    /// none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub staged_writes: Vec<autumn_harvest::write_ledger::WireStagedWrite>,
    /// `true` when the deadline of the decision cut the body, and not the
    /// own attempt budget of the activity. That deadline is frozen at the
    /// publish, and a pause can move the deadline in force past it. The
    /// settle then commits no attempt for the cut, and the next decision
    /// runs the body again. The decider of this crate runs the body on its
    /// own attempt budget, so it sends `false`. A verdict with no such key
    /// reads `false` too.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deadline_cut: bool,
}

impl WireCycle {
    /// Whether the serving process ran an attempt of a local activity for
    /// this cycle. Its side effect happened, so a settle keeps it where it
    /// can.
    #[must_use]
    pub fn ran_a_local_body(&self) -> bool {
        self.local
            .as_ref()
            .is_some_and(|local| !local.attempts.is_empty())
    }

    /// The wire form of `outcome` and `pending`.
    ///
    /// # Errors
    ///
    /// Returns the name of a command that has no wire form.
    pub fn of(outcome: WorkflowOutcome, pending: Vec<WorkflowCommand>) -> Result<Self, String> {
        Ok(Self {
            outcome: WireOutcome::of(outcome)?,
            pending: wire_commands(pending)?,
            frozen: Vec::new(),
            local: None,
            cut_ms: None,
            runs: Vec::new(),
            run_quota: None,
            seal_failed: false,
            targets: Vec::new(),
            target_types: Vec::new(),
        })
    }

    /// A cycle that failed before the executor ran, such as a workflow
    /// type that the serving process does not register.
    #[must_use]
    pub const fn task_failed(error: String) -> Self {
        Self {
            outcome: WireOutcome::TaskFailed { error },
            pending: Vec::new(),
            frozen: Vec::new(),
            local: None,
            cut_ms: None,
            runs: Vec::new(),
            run_quota: None,
            seal_failed: false,
            targets: Vec::new(),
            target_types: Vec::new(),
        }
    }

    /// The cycle of a decision whose local body ran, when a payload of the
    /// cycle does not seal or does not open. `error` names the failure.
    ///
    /// Each attempt keeps its number. Its output, its LLM calls and its
    /// staged writes go, so the cycle holds no payload. The settle fails the
    /// run with `error`. The Postgres worker fails the run when a local
    /// result does not encode. So no later decision runs the body again.
    #[must_use]
    pub fn unsealed(error: String, local: Option<RecordedLocal>) -> Self {
        let local = local.map(|local| RecordedLocal {
            activity_id: local.activity_id,
            attempts: local
                .attempts
                .into_iter()
                .map(|attempt| RecordedAttempt {
                    attempt: attempt.attempt,
                    result: Err(error.clone()),
                    llm_calls: Vec::new(),
                    staged_writes: Vec::new(),
                    deadline_cut: attempt.deadline_cut,
                })
                .collect(),
        });
        Self {
            local,
            seal_failed: true,
            ..Self::task_failed(error)
        }
    }

    /// The error of a cycle that [`unsealed`](Self::unsealed) gives. `None`
    /// for each other cycle.
    #[must_use]
    pub fn unsealed_error(&self) -> Option<&str> {
        match &self.outcome {
            WireOutcome::TaskFailed { error } if self.seal_failed => Some(error),
            _ => None,
        }
    }

    /// A cycle whose body passed the workflow task budget `budget`. The
    /// decider dropped the body, so the cycle holds no command.
    #[must_use]
    pub fn cut(budget: Duration) -> Self {
        Self {
            cut_ms: Some(u64::try_from(budget.as_millis()).unwrap_or(u64::MAX)),
            ..Self::task_failed(format!(
                "the workflow task passed its budget of {} seconds",
                budget.as_secs()
            ))
        }
    }

    /// The budget that the body of this cycle passed, if it passed one.
    #[must_use]
    pub const fn cut_budget(&self) -> Option<Duration> {
        match self.cut_ms {
            Some(ms) => Some(Duration::from_millis(ms)),
            None => None,
        }
    }

    /// Each payload of the outcome and of the commands, in a fixed order.
    ///
    /// These are the fields that the file stores as event payloads. A text
    /// that the file keeps in clear is not listed: an error text, a log
    /// line, the current details and the search attributes.
    ///
    /// The input digest of each frozen run and each frozen target is listed
    /// too. It comes from a payload of the cycle, so it takes the event rule
    /// of that payload.
    pub(crate) fn payloads_mut(&mut self) -> Vec<&mut Value> {
        let mut payloads = self.outcome.payloads_mut();
        for command in &mut self.pending {
            payloads.extend(command.payloads_mut());
        }
        // The file stores the output of a local attempt as an event
        // payload, and its error text in clear. A staged write value takes
        // the event rule too, as on the result of a remote attempt.
        if let Some(local) = &mut self.local {
            for attempt in &mut local.attempts {
                if let Ok(output) = attempt.result.as_mut() {
                    payloads.push(output);
                }
                payloads.extend(
                    attempt
                        .staged_writes
                        .iter_mut()
                        .flat_map(autumn_harvest::write_ledger::WireStagedWrite::values_mut),
                );
            }
        }
        let targets = self
            .targets
            .iter_mut()
            .filter_map(|target| target.run.as_mut());
        payloads.extend(
            self.runs
                .iter_mut()
                .chain(targets)
                .filter_map(FrozenRun::digest_mut),
        );
        payloads
    }

    /// Take the frozen defaults and the recorded local attempts of this
    /// cycle. [`into_core`](Self::into_core) drops them.
    #[must_use]
    pub fn take_recorded(&mut self) -> (Vec<FrozenActivity>, Option<RecordedLocal>) {
        (std::mem::take(&mut self.frozen), self.local.take())
    }

    /// Take the frozen type of each run that this cycle starts.
    /// [`into_core`](Self::into_core) drops them.
    #[must_use]
    pub fn take_runs(&mut self) -> Vec<FrozenRun> {
        std::mem::take(&mut self.runs)
    }

    /// Take the frozen target of each completion trigger of this cycle.
    /// [`into_core`](Self::into_core) drops them.
    #[must_use]
    pub fn take_targets(&mut self) -> Vec<FrozenTarget> {
        std::mem::take(&mut self.targets)
    }

    /// Take the frozen policy of each target type of this cycle.
    /// [`into_core`](Self::into_core) drops them.
    #[must_use]
    pub fn take_target_types(&mut self) -> Vec<FrozenTargetType> {
        std::mem::take(&mut self.target_types)
    }

    /// The core outcome and the pending commands.
    #[must_use]
    pub fn into_core(self) -> (WorkflowOutcome, Vec<WorkflowCommand>) {
        (
            self.outcome.into_core(),
            self.pending
                .into_iter()
                .map(WireCommand::into_core)
                .collect(),
        )
    }
}

/// The wire form of a [`WorkflowOutcome`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum WireOutcome {
    /// See [`WorkflowOutcome::Completed`].
    Completed {
        output: Value,
        unhandled_signals: std::collections::BTreeMap<String, u64>,
    },
    /// See [`WorkflowOutcome::Failed`].
    Failed {
        error: String,
        non_deterministic_details: Option<NonDeterministicDetails>,
        handler_panic: bool,
        unhandled_signals: std::collections::BTreeMap<String, u64>,
    },
    /// See [`WorkflowOutcome::Suspended`].
    Suspended { commands: Vec<WireCommand> },
    /// See [`WorkflowOutcome::TaskFailed`].
    TaskFailed { error: String },
    /// See [`WorkflowOutcome::ContinuedAsNew`].
    ContinuedAsNew {
        input: Value,
        new_workflow_type: Option<String>,
    },
}

impl WireOutcome {
    fn of(outcome: WorkflowOutcome) -> Result<Self, String> {
        Ok(match outcome {
            WorkflowOutcome::Completed {
                output,
                unhandled_signals,
            } => Self::Completed {
                output,
                unhandled_signals,
            },
            WorkflowOutcome::Failed {
                error,
                non_deterministic_details,
                handler_panic,
                unhandled_signals,
            } => Self::Failed {
                error,
                non_deterministic_details,
                handler_panic,
                unhandled_signals,
            },
            WorkflowOutcome::Suspended { commands } => Self::Suspended {
                commands: wire_commands(commands)?,
            },
            WorkflowOutcome::TaskFailed { error } => Self::TaskFailed { error },
            WorkflowOutcome::ContinuedAsNew {
                input,
                new_workflow_type,
            } => Self::ContinuedAsNew {
                input,
                new_workflow_type,
            },
        })
    }

    /// Each payload of this outcome. See [`WireCycle::payloads_mut`].
    fn payloads_mut(&mut self) -> Vec<&mut Value> {
        match self {
            Self::Completed { output, .. } => vec![output],
            Self::ContinuedAsNew { input, .. } => vec![input],
            Self::Suspended { commands } => commands
                .iter_mut()
                .flat_map(WireCommand::payloads_mut)
                .collect(),
            Self::Failed { .. } | Self::TaskFailed { .. } => Vec::new(),
        }
    }

    fn into_core(self) -> WorkflowOutcome {
        match self {
            Self::Completed {
                output,
                unhandled_signals,
            } => WorkflowOutcome::Completed {
                output,
                unhandled_signals,
            },
            Self::Failed {
                error,
                non_deterministic_details,
                handler_panic,
                unhandled_signals,
            } => WorkflowOutcome::Failed {
                error,
                non_deterministic_details,
                handler_panic,
                unhandled_signals,
            },
            Self::Suspended { commands } => WorkflowOutcome::Suspended {
                commands: commands.into_iter().map(WireCommand::into_core).collect(),
            },
            Self::TaskFailed { error } => WorkflowOutcome::TaskFailed { error },
            Self::ContinuedAsNew {
                input,
                new_workflow_type,
            } => WorkflowOutcome::ContinuedAsNew {
                input,
                new_workflow_type,
            },
        }
    }
}

fn wire_commands(commands: Vec<WorkflowCommand>) -> Result<Vec<WireCommand>, String> {
    commands.into_iter().map(WireCommand::of).collect()
}

/// The wire form of a [`LoserCancelReason`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WireLoserReason {
    /// See [`LoserCancelReason::RaceLoser`].
    RaceLoser,
    /// See [`LoserCancelReason::ScopeCancelled`].
    ScopeCancelled,
}

/// The wire form of a [`WorkflowCommand`].
///
/// The result senders stay on the serving process. The settle of a driver
/// never reads them, so the rebuilt command gets a closed sender.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type")]
#[allow(missing_docs)] // Each variant mirrors its `WorkflowCommand` twin.
pub enum WireCommand {
    ScheduleActivity {
        activity_id: ActivityExecId,
        name: String,
        input: Value,
        queue: String,
        retry_policy_override: Option<RetryPolicy>,
        start_to_close_override: Option<Duration>,
        session_id: Option<SessionId>,
        session_worker_id: Option<String>,
        schedule_to_start_override: Option<Duration>,
        result_writer: bool,
    },
    WaitForActivity {
        activity_id: ActivityExecId,
    },
    StartTimer {
        timer_id: TimerId,
        duration_secs: u64,
    },
    StartChildWorkflow {
        child_id: ExecutionId,
        workflow_name: String,
        input: Value,
    },
    RecordMarker {
        name: String,
        details: Value,
    },
    RecordSideEffect {
        kind: SideEffectKind,
        name: Option<String>,
        value: Value,
    },
    ScheduleExternalActivity {
        activity_id: ActivityExecId,
        token: ExternalActivityToken,
        name: String,
        input: Value,
        queue: String,
        schedule_to_close_secs: u64,
    },
    WaitForSignal {
        signal_name: String,
    },
    Complete {
        output: Value,
    },
    Fail {
        error: String,
    },
    ContinueAsNew {
        input: Value,
        new_workflow_type: Option<String>,
    },
    RunLocalActivity {
        activity_id: ActivityExecId,
        name: String,
        input: Value,
        start_to_close: Option<Duration>,
        retry_policy: Option<RetryPolicy>,
        already_scheduled: bool,
        failed_attempts: u32,
        last_error: Option<String>,
    },
    RecordUpdateResult {
        update_id: UpdateId,
        result: Result<Value, String>,
    },
    UpsertSearchAttributes {
        patch: HashMap<String, Option<Value>>,
    },
    SetCurrentDetails {
        value: String,
        explicit_clear: bool,
    },
    PublishProgress {
        seq: u64,
        chunk: Value,
    },
    PublishDurableProgress {
        offset: u64,
        chunk: Value,
    },
    RecordLog {
        seq: u64,
        level: WorkflowLogLevel,
        message: String,
    },
    SpawnDetachedChildWorkflow {
        child_id: ExecutionId,
        workflow_name: String,
        input: Value,
        parent_close_policy: ParentClosePolicy,
    },
    SignalExternalWorkflow {
        signal_id: ExternalSignalId,
        target: ExternalTarget,
        signal_name: String,
        payload: Value,
        already_requested: bool,
        idempotency_key: Option<String>,
    },
    RequestCancelExternalWorkflow {
        cancel_id: ExternalCancelId,
        target: ExternalTarget,
        already_requested: bool,
    },
    AwaitExternalWorkflow {
        await_id: ExternalAwaitId,
        target: ExecutionId,
        already_requested: bool,
    },
    CancelRaceLosers {
        reason: WireLoserReason,
        activities: Vec<ActivityExecId>,
        children: Vec<ExecutionId>,
        timers: Vec<TimerId>,
    },
    ArmTimer {
        timer_id: TimerId,
        duration_secs: u64,
        for_await: bool,
    },
    CancelTimer {
        timer_id: TimerId,
    },
    AcquireMutex {
        key: String,
    },
    ReleaseMutex {
        key: String,
        lock_seq: i64,
    },
}

impl WireCommand {
    /// The child, the type and the input of a child start, awaited or
    /// detached. `None` for any other command.
    #[must_use]
    pub fn child_start(&self) -> Option<(ExecutionId, &str, &Value)> {
        match self {
            Self::StartChildWorkflow {
                child_id,
                workflow_name,
                input,
            }
            | Self::SpawnDetachedChildWorkflow {
                child_id,
                workflow_name,
                input,
                ..
            } => Some((*child_id, workflow_name, input)),
            _ => None,
        }
    }

    /// Each payload of this command. See [`WireCycle::payloads_mut`].
    fn payloads_mut(&mut self) -> Vec<&mut Value> {
        match self {
            Self::ScheduleActivity { input, .. }
            | Self::StartChildWorkflow { input, .. }
            | Self::ScheduleExternalActivity { input, .. }
            | Self::ContinueAsNew { input, .. }
            | Self::RunLocalActivity { input, .. }
            | Self::SpawnDetachedChildWorkflow { input, .. } => vec![input],
            Self::RecordMarker { details, .. } => vec![details],
            Self::RecordSideEffect { value, .. } => vec![value],
            Self::Complete { output }
            | Self::RecordUpdateResult {
                result: Ok(output), ..
            } => vec![output],
            Self::PublishProgress { chunk, .. } | Self::PublishDurableProgress { chunk, .. } => {
                vec![chunk]
            }
            Self::SignalExternalWorkflow { payload, .. } => vec![payload],
            Self::WaitForActivity { .. }
            | Self::StartTimer { .. }
            | Self::WaitForSignal { .. }
            | Self::Fail { .. }
            | Self::RecordUpdateResult { result: Err(_), .. }
            | Self::UpsertSearchAttributes { .. }
            | Self::SetCurrentDetails { .. }
            | Self::RecordLog { .. }
            | Self::RequestCancelExternalWorkflow { .. }
            | Self::AwaitExternalWorkflow { .. }
            | Self::CancelRaceLosers { .. }
            | Self::ArmTimer { .. }
            | Self::CancelTimer { .. }
            | Self::AcquireMutex { .. }
            | Self::ReleaseMutex { .. } => Vec::new(),
        }
    }

    /// The wire form of `command`. It drops the result sender.
    ///
    /// # Errors
    ///
    /// Returns a message for a loser reason that this build does not know.
    #[allow(clippy::too_many_lines)] // one arm per `WorkflowCommand` variant
    pub fn of(command: WorkflowCommand) -> Result<Self, String> {
        Ok(match command {
            WorkflowCommand::ScheduleActivity {
                activity_id,
                name,
                input,
                queue,
                retry_policy_override,
                start_to_close_override,
                session_id,
                session_worker_id,
                schedule_to_start_override,
                result_writer,
                result_tx: _,
            } => Self::ScheduleActivity {
                activity_id,
                name,
                input,
                queue,
                retry_policy_override,
                start_to_close_override,
                session_id,
                session_worker_id,
                schedule_to_start_override,
                result_writer,
            },
            WorkflowCommand::WaitForActivity { activity_id, .. } => {
                Self::WaitForActivity { activity_id }
            }
            WorkflowCommand::StartTimer {
                timer_id,
                duration_secs,
                ..
            } => Self::StartTimer {
                timer_id,
                duration_secs,
            },
            WorkflowCommand::StartChildWorkflow {
                child_id,
                workflow_name,
                input,
                ..
            } => Self::StartChildWorkflow {
                child_id,
                workflow_name,
                input,
            },
            WorkflowCommand::RecordMarker { name, details } => Self::RecordMarker { name, details },
            WorkflowCommand::RecordSideEffect { kind, name, value } => {
                Self::RecordSideEffect { kind, name, value }
            }
            WorkflowCommand::ScheduleExternalActivity {
                activity_id,
                token,
                name,
                input,
                queue,
                schedule_to_close_secs,
                ..
            } => Self::ScheduleExternalActivity {
                activity_id,
                token,
                name,
                input,
                queue,
                schedule_to_close_secs,
            },
            WorkflowCommand::WaitForSignal { signal_name, .. } => {
                Self::WaitForSignal { signal_name }
            }
            WorkflowCommand::Complete { output } => Self::Complete { output },
            WorkflowCommand::Fail { error } => Self::Fail { error },
            WorkflowCommand::ContinueAsNew {
                input,
                new_workflow_type,
            } => Self::ContinueAsNew {
                input,
                new_workflow_type,
            },
            WorkflowCommand::RunLocalActivity {
                activity_id,
                name,
                input,
                start_to_close,
                retry_policy,
                already_scheduled,
                failed_attempts,
                last_error,
                ..
            } => Self::RunLocalActivity {
                activity_id,
                name,
                input,
                start_to_close,
                retry_policy,
                already_scheduled,
                failed_attempts,
                last_error,
            },
            WorkflowCommand::RecordUpdateResult { update_id, result } => {
                Self::RecordUpdateResult { update_id, result }
            }
            WorkflowCommand::UpsertSearchAttributes { patch } => {
                Self::UpsertSearchAttributes { patch }
            }
            WorkflowCommand::SetCurrentDetails {
                value,
                explicit_clear,
            } => Self::SetCurrentDetails {
                value,
                explicit_clear,
            },
            WorkflowCommand::PublishProgress { seq, chunk } => Self::PublishProgress { seq, chunk },
            WorkflowCommand::PublishDurableProgress { offset, chunk } => {
                Self::PublishDurableProgress { offset, chunk }
            }
            WorkflowCommand::RecordLog {
                seq,
                level,
                message,
            } => Self::RecordLog {
                seq,
                level,
                message,
            },
            WorkflowCommand::SpawnDetachedChildWorkflow {
                child_id,
                workflow_name,
                input,
                parent_close_policy,
            } => Self::SpawnDetachedChildWorkflow {
                child_id,
                workflow_name,
                input,
                parent_close_policy,
            },
            WorkflowCommand::SignalExternalWorkflow {
                signal_id,
                target,
                signal_name,
                payload,
                already_requested,
                idempotency_key,
                ..
            } => Self::SignalExternalWorkflow {
                signal_id,
                target,
                signal_name,
                payload,
                already_requested,
                idempotency_key,
            },
            WorkflowCommand::RequestCancelExternalWorkflow {
                cancel_id,
                target,
                already_requested,
                ..
            } => Self::RequestCancelExternalWorkflow {
                cancel_id,
                target,
                already_requested,
            },
            WorkflowCommand::AwaitExternalWorkflow {
                await_id,
                target,
                already_requested,
                ..
            } => Self::AwaitExternalWorkflow {
                await_id,
                target,
                already_requested,
            },
            WorkflowCommand::CancelRaceLosers {
                reason,
                activities,
                children,
                timers,
            } => Self::CancelRaceLosers {
                reason: match reason {
                    LoserCancelReason::RaceLoser => WireLoserReason::RaceLoser,
                    LoserCancelReason::ScopeCancelled => WireLoserReason::ScopeCancelled,
                    other => return Err(format!("no wire form for the loser reason {other:?}")),
                },
                activities,
                children,
                timers,
            },
            WorkflowCommand::ArmTimer {
                timer_id,
                duration_secs,
                for_await,
            } => Self::ArmTimer {
                timer_id,
                duration_secs,
                for_await,
            },
            WorkflowCommand::CancelTimer { timer_id } => Self::CancelTimer { timer_id },
            WorkflowCommand::AcquireMutex { key, .. } => Self::AcquireMutex { key },
            WorkflowCommand::ReleaseMutex { key, lock_seq } => Self::ReleaseMutex { key, lock_seq },
        })
    }

    /// The core command, with a closed result sender where it has one.
    #[must_use]
    #[allow(clippy::too_many_lines)] // one arm per `WorkflowCommand` variant
    pub fn into_core(self) -> WorkflowCommand {
        match self {
            Self::ScheduleActivity {
                activity_id,
                name,
                input,
                queue,
                retry_policy_override,
                start_to_close_override,
                session_id,
                session_worker_id,
                schedule_to_start_override,
                result_writer,
            } => WorkflowCommand::ScheduleActivity {
                activity_id,
                name,
                input,
                queue,
                retry_policy_override,
                start_to_close_override,
                session_id,
                session_worker_id,
                schedule_to_start_override,
                result_writer,
                result_tx: closed(),
            },
            Self::WaitForActivity { activity_id } => WorkflowCommand::WaitForActivity {
                activity_id,
                result_tx: closed(),
            },
            Self::StartTimer {
                timer_id,
                duration_secs,
            } => WorkflowCommand::StartTimer {
                timer_id,
                duration_secs,
                result_tx: closed(),
            },
            Self::StartChildWorkflow {
                child_id,
                workflow_name,
                input,
            } => WorkflowCommand::StartChildWorkflow {
                child_id,
                workflow_name,
                input,
                result_tx: closed(),
            },
            Self::RecordMarker { name, details } => WorkflowCommand::RecordMarker { name, details },
            Self::RecordSideEffect { kind, name, value } => {
                WorkflowCommand::RecordSideEffect { kind, name, value }
            }
            Self::ScheduleExternalActivity {
                activity_id,
                token,
                name,
                input,
                queue,
                schedule_to_close_secs,
            } => WorkflowCommand::ScheduleExternalActivity {
                activity_id,
                token,
                name,
                input,
                queue,
                schedule_to_close_secs,
                result_tx: closed(),
            },
            Self::WaitForSignal { signal_name } => WorkflowCommand::WaitForSignal {
                signal_name,
                result_tx: closed(),
            },
            Self::Complete { output } => WorkflowCommand::Complete { output },
            Self::Fail { error } => WorkflowCommand::Fail { error },
            Self::ContinueAsNew {
                input,
                new_workflow_type,
            } => WorkflowCommand::ContinueAsNew {
                input,
                new_workflow_type,
            },
            Self::RunLocalActivity {
                activity_id,
                name,
                input,
                start_to_close,
                retry_policy,
                already_scheduled,
                failed_attempts,
                last_error,
            } => WorkflowCommand::RunLocalActivity {
                activity_id,
                name,
                input,
                start_to_close,
                retry_policy,
                result_tx: closed(),
                already_scheduled,
                failed_attempts,
                last_error,
            },
            Self::RecordUpdateResult { update_id, result } => {
                WorkflowCommand::RecordUpdateResult { update_id, result }
            }
            Self::UpsertSearchAttributes { patch } => {
                WorkflowCommand::UpsertSearchAttributes { patch }
            }
            Self::SetCurrentDetails {
                value,
                explicit_clear,
            } => WorkflowCommand::SetCurrentDetails {
                value,
                explicit_clear,
            },
            Self::PublishProgress { seq, chunk } => WorkflowCommand::PublishProgress { seq, chunk },
            Self::PublishDurableProgress { offset, chunk } => {
                WorkflowCommand::PublishDurableProgress { offset, chunk }
            }
            Self::RecordLog {
                seq,
                level,
                message,
            } => WorkflowCommand::RecordLog {
                seq,
                level,
                message,
            },
            Self::SpawnDetachedChildWorkflow {
                child_id,
                workflow_name,
                input,
                parent_close_policy,
            } => WorkflowCommand::SpawnDetachedChildWorkflow {
                child_id,
                workflow_name,
                input,
                parent_close_policy,
            },
            Self::SignalExternalWorkflow {
                signal_id,
                target,
                signal_name,
                payload,
                already_requested,
                idempotency_key,
            } => WorkflowCommand::SignalExternalWorkflow {
                signal_id,
                target,
                signal_name,
                payload,
                result_tx: closed(),
                already_requested,
                idempotency_key,
            },
            Self::RequestCancelExternalWorkflow {
                cancel_id,
                target,
                already_requested,
            } => WorkflowCommand::RequestCancelExternalWorkflow {
                cancel_id,
                target,
                result_tx: closed(),
                already_requested,
            },
            Self::AwaitExternalWorkflow {
                await_id,
                target,
                already_requested,
            } => WorkflowCommand::AwaitExternalWorkflow {
                await_id,
                target,
                result_tx: closed(),
                already_requested,
            },
            Self::CancelRaceLosers {
                reason,
                activities,
                children,
                timers,
            } => WorkflowCommand::CancelRaceLosers {
                reason: match reason {
                    WireLoserReason::RaceLoser => LoserCancelReason::RaceLoser,
                    WireLoserReason::ScopeCancelled => LoserCancelReason::ScopeCancelled,
                },
                activities,
                children,
                timers,
            },
            Self::ArmTimer {
                timer_id,
                duration_secs,
                for_await,
            } => WorkflowCommand::ArmTimer {
                timer_id,
                duration_secs,
                for_await,
            },
            Self::CancelTimer { timer_id } => WorkflowCommand::CancelTimer { timer_id },
            Self::AcquireMutex { key } => WorkflowCommand::AcquireMutex {
                key,
                result_tx: closed(),
            },
            Self::ReleaseMutex { key, lock_seq } => WorkflowCommand::ReleaseMutex { key, lock_seq },
        }
    }
}

/// A result sender whose receiver is gone.
fn closed<T>() -> tokio::sync::oneshot::Sender<T> {
    tokio::sync::oneshot::channel().0
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A verdict of `revision` and `build` that ran no local body.
    fn verdict(revision: u32, build: &str) -> RemoteVerdict {
        RemoteVerdict {
            decision_id: "decision:x".to_owned(),
            exec_id: ExecutionId::new(),
            tail_seq: 1,
            worker_id: "w".to_owned(),
            cycle: WireCycle::task_failed("test".to_owned()),
            revision,
            build: build.to_owned(),
        }
    }

    /// The same verdict with one local attempt that ran.
    fn ran(mut verdict: RemoteVerdict) -> RemoteVerdict {
        verdict.cycle.local = Some(RecordedLocal {
            activity_id: ActivityExecId::new(),
            attempts: vec![RecordedAttempt {
                attempt: 1,
                result: Ok(Value::Null),
                llm_calls: Vec::new(),
                staged_writes: Vec::new(),
                deadline_cut: false,
            }],
        });
        verdict
    }

    #[test]
    fn a_verdict_below_the_revision_does_not_settle() {
        assert!(!verdict(0, "v2").settles_under(1, None));
        assert!(verdict(1, "v2").settles_under(1, None));
        assert!(verdict(2, "v2").settles_under(1, None));
        assert!(verdict(0, "").settles_under(0, None));
    }

    #[test]
    fn a_verdict_of_a_build_outside_the_allowed_builds_does_not_settle() {
        let allowed = ["v2".to_owned(), "v3".to_owned()];
        assert!(verdict(1, "v3").settles_under(1, Some(&allowed)));
        assert!(!verdict(1, "v1").settles_under(1, Some(&allowed)));
        assert!(!verdict(1, "").settles_under(1, Some(&allowed)));
    }

    #[test]
    fn a_verdict_whose_body_ran_always_settles() {
        let allowed = ["v2".to_owned()];
        assert!(ran(verdict(0, "v1")).settles_under(1, Some(&allowed)));
        let mut unsealed = verdict(0, "v1");
        unsealed.cycle.seal_failed = true;
        assert!(unsealed.settles_under(1, Some(&allowed)));
    }

    #[test]
    fn a_verdict_of_an_older_process_reads_revision_zero() {
        let mut old = serde_json::to_value(verdict(1, "v1")).unwrap();
        let fields = old.as_object_mut().unwrap();
        fields.remove("revision");
        fields.remove("build");
        let old: RemoteVerdict = serde_json::from_value(old).unwrap();
        assert_eq!((old.revision, old.build.as_str()), (0, ""));
    }
}
