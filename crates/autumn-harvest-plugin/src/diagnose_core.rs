//! The backend-neutral half of `GET /workflows/{id}/diagnose`.
//!
//! A backend reads a [`DiagnoseSnapshot`] of one run and implements
//! [`Liveness`] for its own worker model. [`finish`] then builds the facts,
//! runs the classifier, consults the replay only when it can change the
//! answer, and renders the response. So both backends share one verdict rule.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Debug;
use std::future::Future;
use std::time::Duration;

use autumn_harvest::circuit_breaker::CircuitSnapshot;
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest::stall_diagnosis::{
    BlockingCircuitPhase, ExternalHandoffFacts, NdBlockFacts, PendingActivityFacts,
    PendingChildFacts, PendingTimerFacts, WorkflowTaskFacts,
};

use crate::api::{
    OperatorPauseHolds, WorkflowAwaitablesResponse, decode_error_field, is_terminal_state,
    sort_reason_codes, task_intrinsic_impediment_reasons, task_is_activity_paused,
};

/// The terminal outcome echoed for an already-finished execution.
#[derive(Debug, serde::Serialize)]
pub struct TerminalOutcomeResponse {
    /// The terminal state (`COMPLETED`, `FAILED`, …).
    pub state: String,
    /// The recorded failure text, where the run failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// When the run reached its terminal state.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<jiff::Timestamp>,
}

/// Response of `GET /workflows/{id}/diagnose`.
#[derive(Debug, serde::Serialize)]
pub struct WorkflowDiagnoseResponse {
    /// The execution's id (echoed).
    pub execution_id: String,
    /// The business workflow id.
    pub workflow_id: String,
    /// The workflow type name.
    pub workflow_name: String,
    /// The execution's current state.
    pub state: String,
    /// The one-word triage verdict.
    pub health: autumn_harvest::stall_diagnosis::ExecutionHealth,
    /// The discriminated root cause. Absent for a terminal execution — there is
    /// nothing to diagnose, and `terminal_outcome` carries the answer instead.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blocked_on: Option<autumn_harvest::stall_diagnosis::BlockedOn>,
    /// A one-sentence, human-readable rendering of the verdict.
    pub summary: String,
    /// Age of the most recent recorded event, in seconds. Informational only — `health` is never
    /// derived from it, so a long durable sleep is never reported as a stall. `null` when the
    /// execution has no events.
    pub last_event_age_seconds: Option<f64>,
    /// Timestamp of the most recent recorded event.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_event_at: Option<jiff::Timestamp>,
    /// Present only for a terminal execution.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub terminal_outcome: Option<TerminalOutcomeResponse>,
    /// Every claim-time impediment that applies to the diagnosed activity, not
    /// just the single highest-precedence one carried by `blocked_on`.
    ///
    /// Sourced verbatim from the eligibility explainer's own pure
    /// [`task_intrinsic_impediment_reasons`], so the single-verdict and multi-reason surfaces can
    /// never drift apart. Empty for every non-activity verdict.
    pub contributing_reason_codes: Vec<String>,
    /// How the awaited-signal set was derived: `"replayed"`, `"history_only"`,
    /// or `"not_consulted"`. The last means a higher-precedence category
    /// already decided the verdict, so the replay drive was skipped.
    pub wait_set: String,
    /// Why the wait-set degraded to `history_only`, when it did.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_set_reason: Option<String>,
}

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
    /// Build routing -- part of the claim predicate, so part of whether any live worker can
    /// actually claim this row.
    pub required_build_id: Option<String>,
    /// Capability requirements -- likewise claim-time enforced.
    pub required_capabilities: Option<serde_json::Value>,
    /// Worker session membership. A session member is claimable ONLY by `sticky_worker_id`, and
    /// that pin never expires.
    pub session_id: Option<uuid::Uuid>,
    /// The pinned host recorded on the row.
    pub sticky_worker_id: Option<String>,
    /// The worker currently holding this row's claim, when it is held. Used to
    /// answer the CLAIMANT's own liveness for a `RUNNING` row -- a distinct
    /// question from whether the queue is claim-eligible right now.
    pub worker_id: Option<String>,
    /// Whether a claim parked the row until the labels of a worker change.
    /// A backend with no parked rows leaves it `false`.
    #[cfg_attr(
        not(feature = "sqlite"),
        expect(dead_code, reason = "only the SQLite liveness reads it")
    )]
    pub parked: bool,
    /// Whether another process runs the row through the task market of a
    /// SQLite slot fleet. Postgres leaves it `false`.
    #[cfg_attr(
        not(feature = "sqlite"),
        expect(dead_code, reason = "only the SQLite liveness reads it")
    )]
    pub remote: bool,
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
    /// Whether an operator hold on `queue_name` holds the row. Each backend
    /// holds both activity and workflow tasks under a queue hold.
    pub held_by_queue_pause: bool,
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

/// The two distinct ways `claim_task`'s rate-limit gate can refuse a key.
///
/// The gate is `EXISTS(bucket WHERE ... >= 1.0)`, which refuses a drained
/// bucket **and** a key with no bucket row at all. Those look identical to the
/// gate but are opposites to an operator: a drained bucket refills on its own,
/// a missing row never does. Collapsing them would put a permanent condition
/// behind a verdict whose summary promises automatic refill.
#[derive(Debug, Clone, Default)]
pub struct RateLimitGateStatus {
    /// Keys whose bucket row exists but is currently below one token.
    /// Transient — it refills.
    pub saturated: std::collections::HashSet<String>,
    /// Keys with **no bucket row at all**: auto-registration failed, the row
    /// was deleted, or startup skipped it as an invalid config. Permanent —
    /// the gate's `EXISTS` refuses it forever.
    pub missing: std::collections::HashSet<String>,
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
    /// The single instant that every deadline, age and backoff comparison uses.
    ///
    /// The reader captures it back-to-back with the breaker list. The
    /// `time_until_probe_secs` of a breaker is a duration from that instant.
    /// So a derived `cooldown_until` and `now` always agree, even for a
    /// breaker that has already cleared.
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

/// Sentinel `wait_set` value for the fast path. A category that outranks an
/// awaited signal fully decided the verdict, so the replay drive was skipped.
pub const WAIT_SET_NOT_CONSULTED: &str = "not_consulted";

/// The keys of the pending rows whose rate-limit bucket the reader must read.
///
/// A breaker-tracked activity enforces its rate limit at dispatch, not at
/// claim. So its bucket is never a claim-time impediment for it, and its key
/// is left out. The other direction depends on the build of an eligible peer.
/// [`Liveness::activity`] answers it per row, so that key stays in. The keys
/// are deduped, so a wide fan-out that shares one key binds one element.
pub fn rate_limit_keys_to_read(tasks: &[DiagnoseTask], breakers: &DiagnoseBreakers) -> Vec<String> {
    tasks
        .iter()
        .filter(|t| t.state == "PENDING")
        .filter(|t| !breakers.tracks(t.activity_name.as_deref()))
        .filter_map(|t| t.rate_limit_key.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// The concurrency keys of the pending rows, deduped.
pub fn concurrency_keys_to_read(tasks: &[DiagnoseTask]) -> Vec<String> {
    tasks
        .iter()
        .filter(|t| t.state == "PENDING")
        .filter_map(|t| t.concurrency_key.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Build the diagnosis response from a snapshot.
///
/// The backend reads the snapshot and supplies its worker model. `replay`
/// derives the wait set of the run. It runs only when the database facts
/// could not decide the verdict, and `replay_timeout` bounds it. `decoder`
/// decodes exactly the error that the response surfaces, and the outcome
/// merges into `decode_outcome`.
///
/// ## Replay is consulted only when it can change the answer
///
/// An awaited-but-unsent signal exists solely as a parked command inside the coroutine. No side
/// table can see it, so observing one requires the replay drive. That drive is comparatively
/// expensive, and an awaited signal ranks *below* pending activities, external handoffs and pending
/// children in the category ladder. So the drive runs **only** when the database-observable
/// categories could not decide the verdict. The run would then report `sleeping_timer` or
/// `no_pending_work`, the two verdicts an awaited signal outranks. The final verdict is identical
/// either way. The common triage path, a wedged pending activity, never pays for a replay.
pub async fn finish<L, F, Fut, E>(
    snapshot: DiagnoseSnapshot,
    liveness: &L,
    replay: F,
    replay_timeout: Duration,
    decoder: Option<&PayloadCodecs>,
    decode_outcome: &mut LossyDecodeOutcome,
) -> WorkflowDiagnoseResponse
where
    L: Liveness + Sync + ?Sized,
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<WorkflowAwaitablesResponse, E>> + Send,
    E: Debug + Send,
{
    use autumn_harvest::stall_diagnosis::{
        BlockedOn, DiagnosisInputs, classify_execution, summarize,
    };

    let DiagnoseSnapshot {
        run,
        report_started_at,
        last_event_at,
        now,
        tasks,
        workflow_task,
        external_handoffs,
        children,
        timers,
        paused_queues,
        paused_activities,
        breakers,
        rate_limit_gate,
        running_by_key,
    } = snapshot;
    let last_event_age_seconds = last_event_at.map(|ts| {
        std::time::Duration::try_from(report_started_at - ts).map_or(0.0, |d| d.as_secs_f64())
    });

    if is_terminal_state(&run.state) {
        return terminal_response(
            run,
            last_event_at,
            last_event_age_seconds,
            decoder,
            decode_outcome,
        );
    }

    let holds = OperatorHolds {
        queues: &paused_queues,
        activities: &paused_activities,
    };
    let activities: Vec<PendingActivityFacts> = tasks
        .iter()
        .map(|t| {
            activity_facts(
                t,
                liveness,
                &breakers,
                holds,
                &rate_limit_gate,
                &running_by_key,
                now,
            )
        })
        .collect();
    let workflow_task =
        workflow_task.map(|task| workflow_task_facts(task, liveness, &paused_queues));

    let mut inputs = DiagnosisInputs {
        is_terminal: false,
        is_paused: run.state == "PAUSED",
        pause_actor: run.pause_actor.clone(),
        paused_since: run.paused_at,
        activities,
        external_handoffs,
        children,
        awaited_signals: Vec::new(),
        timers,
        replay_waits: Vec::new(),
        workflow_task,
        // An nd-blocked run stays RUNNING with its workflow task re-pended at a backoff
        // `scheduled_at`, indefinitely. That row shape is an ordinary deferral, so without this
        // recorded fact a permanently wedged run reports `healthy_in_progress`. Terminal executions
        // returned above, and a PAUSED one is answered by the higher-ranked `paused` verdict, so a
        // stamped marker here is always a live block.
        nd_block: run.nd_block,
    };

    // ── Awaited-but-unsent signals, only when they could change the answer ──
    let db_verdict = classify_execution(&inputs, now);
    let replay_could_win = matches!(
        db_verdict.as_ref().map(BlockedOn::kind),
        Some("sleeping_timer" | "no_pending_work")
    );
    let (wait_set, wait_set_reason) = if replay_could_win {
        consult_replay(&mut inputs, &run.execution_id, replay, replay_timeout).await
    } else {
        (WAIT_SET_NOT_CONSULTED.to_string(), None)
    };

    let mut blocked_on = classify_execution(&inputs, now).unwrap_or(BlockedOn::NoPendingWork);
    *decode_outcome =
        decode_outcome.merged(decode_surfaced_activity_error(&mut blocked_on, decoder));
    let health = blocked_on.health();
    let summary = summarize(&blocked_on);
    let contributing_reason_codes = contributing_reasons_for(&inputs.activities, now);

    WorkflowDiagnoseResponse {
        execution_id: run.execution_id,
        workflow_id: run.workflow_id,
        workflow_name: run.workflow_name,
        state: run.state,
        health,
        blocked_on: Some(blocked_on),
        summary,
        last_event_age_seconds,
        last_event_at,
        terminal_outcome: None,
        contributing_reason_codes,
        wait_set,
        wait_set_reason,
    }
}

/// The response for a run that already reached a terminal state.
fn terminal_response(
    run: DiagnoseRun,
    last_event_at: Option<jiff::Timestamp>,
    last_event_age_seconds: Option<f64>,
    decoder: Option<&PayloadCodecs>,
    decode_outcome: &mut LossyDecodeOutcome,
) -> WorkflowDiagnoseResponse {
    WorkflowDiagnoseResponse {
        execution_id: run.execution_id,
        workflow_id: run.workflow_id,
        workflow_name: run.workflow_name,
        state: run.state.clone(),
        health: autumn_harvest::stall_diagnosis::ExecutionHealth::Terminal,
        blocked_on: None,
        summary: format!(
            "execution reached terminal state {} — nothing to diagnose",
            run.state
        ),
        last_event_age_seconds,
        last_event_at,
        terminal_outcome: Some(TerminalOutcomeResponse {
            state: run.state,
            // Decode the TEXT `error` exactly as the pending-activity path below decodes a task
            // row's `error`. On a codec-encrypting deployment a failed execution's error is a
            // serialized envelope. Returned verbatim, it would hand an admin ciphertext while
            // the decode audit recorded nothing.
            error: run.error.map(|mut error| {
                if let Some(codecs) = decoder {
                    *decode_outcome = decode_outcome.merged(decode_error_field(codecs, &mut error));
                }
                error
            }),
            completed_at: run.completed_at,
        }),
        contributing_reason_codes: Vec::new(),
        wait_set: WAIT_SET_NOT_CONSULTED.to_string(),
        wait_set_reason: None,
    }
}

/// Run the replay under its deadline and fold its wait set into the inputs.
///
/// Returns the `wait_set` and `wait_set_reason` of the response.
async fn consult_replay<F, Fut, E>(
    inputs: &mut autumn_harvest::stall_diagnosis::DiagnosisInputs,
    exec_id: &str,
    replay: F,
    replay_timeout: Duration,
) -> (String, Option<String>)
where
    F: FnOnce() -> Fut + Send,
    Fut: Future<Output = Result<WorkflowAwaitablesResponse, E>> + Send,
    E: Debug + Send,
{
    // Deadline the whole replay. The Postgres `build_awaitables_report` inflates offloaded
    // payloads per event OUTSIDE the query timeout. So on a long history with a remote
    // `PayloadStore` it can run for minutes. The degrade path below is the right answer when it
    // does.
    match tokio::time::timeout(replay_timeout, replay()).await {
        Ok(Ok(report)) => apply_replay_report(inputs, report),
        Ok(Err(error)) => {
            // Degrade, never fail: this is a triage endpoint. Without the
            // replay the verdict simply falls back to what the side tables
            // can see, and the caller is told the wait set is unavailable.
            tracing::warn!(
                %exec_id,
                ?error,
                "diagnose: awaited-signal replay unavailable; \
                 serving the database-only verdict"
            );
            (
                "history_only".to_string(),
                Some("wait_set_unavailable".to_string()),
            )
        }
        Err(_elapsed) => {
            tracing::warn!(
                %exec_id,
                "diagnose: awaited-signal replay exceeded the query timeout; \
                 serving the database-only verdict"
            );
            (
                "history_only".to_string(),
                Some("wait_set_timed_out".to_string()),
            )
        }
    }
}

/// The operator holds that a claim refuses.
#[derive(Clone, Copy)]
struct OperatorHolds<'a> {
    /// The queues that an operator holds.
    queues: &'a HashSet<String>,
    /// The activity types that an operator holds.
    activities: &'a HashSet<String>,
}

/// The classifier facts of one activity task row.
fn activity_facts<L: Liveness + ?Sized>(
    t: &DiagnoseTask,
    liveness: &L,
    breakers: &DiagnoseBreakers,
    holds: OperatorHolds<'_>,
    rate_limit_gate: &RateLimitGateStatus,
    running_by_key: &HashMap<(String, String), i64>,
    now: jiff::Timestamp,
) -> PendingActivityFacts {
    let queue_paused = holds.queues.contains(&t.queue_name);
    // Shares the eligibility explainer's own predicate, so the two surfaces cannot drift on
    // what "held" means.
    let activity_paused =
        task_is_activity_paused(&t.task_type, t.activity_name.as_deref(), holds.activities);
    let has_cb = breakers.tracks(t.activity_name.as_deref());
    // One call answers every worker question of the row. It says whether
    // anything alive can claim the row. It also says whether the local
    // in-process breaker is the one that will actually gate its dispatch.
    let live = liveness.activity(t, has_cb);
    // The breaker registry is in-process, so its phase describes only
    // THIS replica. Treat it as the verdict only when the local worker
    // is the sole worker that could claim the row. Otherwise a peer
    // whose breaker is closed can still dispatch it, and a fleet-wide
    // `activity_circuit_open`/`stalled` would be a false positive.
    let snapshot = if live.local_breaker_authoritative {
        t.activity_name
            .as_ref()
            .and_then(|name| breakers.phases.get(name))
    } else {
        None
    };
    let (circuit_phase, circuit_cooldown_until) = match snapshot.map(|s| s.state) {
        Some("open") => (
            Some(BlockingCircuitPhase::Open),
            snapshot
                .and_then(|s| s.time_until_probe_secs)
                // See the doc of `DiagnoseSnapshot::now`.
                .and_then(|secs| self::circuit_cooldown_until(now, secs)),
        ),
        Some("half_open") => (Some(BlockingCircuitPhase::HalfOpen), None),
        _ => (None, None),
    };
    // Authoritative, straight from the registry's own flag. It is NEVER inferred from
    // whether `circuit_cooldown_until` could be computed. A policy cooldown outside the
    // representable range of `jiff` ALSO makes `circuit_cooldown_until` return `None`. That
    // happens for a breaker that was tripped organically. Without the flag, it would be
    // indistinguishable from a genuinely operator-forced one.
    let circuit_forced_open = snapshot.is_some_and(|s| s.forced_open);
    // Whether the local tracked/untracked fact about this activity's breaker is trustworthy
    // for THIS row's own eligible workers. The liveness answers it per task, because
    // eligibility, and so build agreement, is per task.
    let gate_applies = live.rate_limit_gate_applies;
    let concurrency_saturated = match (t.concurrency_key.as_ref(), t.concurrency_cap) {
        (Some(key), Some(cap)) => {
            running_by_key
                .get(&(key.clone(), t.task_type.clone()))
                .copied()
                .unwrap_or(0)
                >= i64::from(cap)
        }
        _ => false,
    };
    PendingActivityFacts {
        activity_name: t.activity_name.clone(),
        queue: t.queue_name.clone(),
        task_state: t.state.clone(),
        attempt: t.attempt,
        // RAW on purpose (decode exactly what is surfaced). Classification only needs the
        // error's PRESENCE: it is the failure-evidence discriminator between
        // `activity_retrying` and `activity_deferred`. At most one row's error ever reaches
        // the response, on the winning `ActivityRetrying`. Decoding here would decrypt
        // every losing row's error and write a `payload.decode_read` audit row for data the
        // caller never sees. The winner is decoded after `classify_execution` picks it.
        last_error: t.error.clone(),
        scheduled_at: t.scheduled_at,
        rate_limit_key: t.rate_limit_key.clone(),
        concurrency_key: t.concurrency_key.clone(),
        queue_paused,
        activity_paused,
        has_live_worker: live.has_live_worker,
        claimant_is_live: live.claimant_is_live,
        circuit_phase,
        circuit_cooldown_until,
        circuit_forced_open,
        rate_limit_saturated: gate_applies
            && t.rate_limit_key
                .as_ref()
                .is_some_and(|k| rate_limit_gate.saturated.contains(k)),
        // A key with NO bucket row is refused by the gate's `EXISTS`
        // forever, so it is a stall rather than a refilling deferral.
        rate_limit_bucket_missing: gate_applies
            && t.rate_limit_key
                .as_ref()
                .is_some_and(|k| rate_limit_gate.missing.contains(k)),
        concurrency_saturated,
    }
}

/// The classifier facts of the workflow task row.
fn workflow_task_facts<L: Liveness + ?Sized>(
    task: DiagnoseWorkflowTask,
    liveness: &L,
    paused_queues: &HashSet<String>,
) -> WorkflowTaskFacts {
    let live = liveness.workflow_task(&task);
    WorkflowTaskFacts {
        has_worker: task.worker_id.is_some(),
        queue_paused: task.held_by_queue_pause && paused_queues.contains(&task.queue_name),
        has_live_worker: live.has_live_worker,
        claimant_is_live: live.claimant_is_live,
        state: task.state,
        queue_name: task.queue_name,
        scheduled_at: task.scheduled_at,
        created_at: task.created_at,
        timer_fires_at: task.timer_fires_at,
    }
}

/// Fold a replayed wait set into the classifier inputs.
///
/// Returns the `wait_set` and `wait_set_reason` of the response.
fn apply_replay_report(
    inputs: &mut autumn_harvest::stall_diagnosis::DiagnosisInputs,
    report: WorkflowAwaitablesResponse,
) -> (String, Option<String>) {
    use autumn_harvest::awaitables::AwaitableKind;
    use autumn_harvest::stall_diagnosis::{AwaitedSignalFacts, ReplayWaitFacts};

    // The replay can answer `terminal` if the run reached a terminal state
    // between the earlier load and this replay. That is a real TOCTOU. But
    // this response has already committed to a non-terminal verdict. So
    // surface it as an unavailable wait set, not a fourth vocabulary value
    // the contract does not document.
    let wait_set = if report.wait_set == "terminal" {
        (
            "history_only".to_string(),
            Some("execution_went_terminal".to_string()),
        )
    } else {
        (report.wait_set, report.wait_set_reason)
    };
    inputs.awaited_signals = report
        .awaitables
        .iter()
        .filter(|a| a.kind == AwaitableKind::Signal)
        .filter_map(|a| {
            a.name.clone().map(|signal_name| AwaitedSignalFacts {
                signal_name,
                since: a.since,
            })
        })
        .collect();
    // Every OTHER kind replay can name. Signals have their own, more specific verdict
    // above. The rest leave no row in any side table this endpoint reads, so replay is
    // the ONLY source that can see them. They are a command-less `ctx.await_condition`
    // park, a durable mutex acquire, an admitted update awaiting its handler, and a
    // parked external-workflow operation. If they were dropped, a run legitimately
    // parked on any of them would report the alarming `no_pending_work`/`stalled`.
    //
    // Recorded/command order is deterministic, so taking them in
    // order keeps the verdict stable call to call. The classifier
    // consults them BELOW every side-table cause, so they can only
    // ever replace a false lost-task verdict.
    inputs.replay_waits = report
        .awaitables
        .iter()
        .filter(|a| a.kind != AwaitableKind::Signal)
        .map(|a| ReplayWaitFacts {
            wait_kind: a.kind.as_str().to_string(),
            name: a.name.clone(),
            since: a.since,
        })
        .collect();
    wait_set
}

/// May this process's circuit-breaker snapshot be reported as THE answer for a
/// task whose eligible workers are `eligible_ids`?
///
/// The registry is deliberately **in-process and per-shard**
/// (`circuit_breaker.rs`). Every worker process constructs its own via
/// `HandlerRegistry::new`, and no table backs it. The breaker that gates a
/// dispatch belongs to whichever worker claims the task
/// (`process_activity_task`). A multi-replica fleet therefore has N
/// independent breakers for one activity, and this API replica can only see
/// its own.
///
/// So the local phase is authoritative only when the local worker is the
/// **sole** worker that could claim the row. Otherwise a peer whose breaker is
/// closed can still dispatch it. Reporting `activity_circuit_open` / `stalled`
/// would then be a false positive on the flagship stall verdict. That is the
/// worst outcome for a triage tool. The same principle keeps a self-healing
/// sticky lease out of `task_has_eligible_worker`.
///
/// The cost is a deliberate false *negative*. A genuinely fleet-wide outage
/// (every replica open) is not reported as `activity_circuit_open`, and the
/// run degrades to the next-ranked verdict instead. That is the safe direction
/// for a stall verdict. `GET /admin/circuits` remains the per-replica surface
/// that shows each breaker's real phase.
pub fn local_circuit_snapshot_is_authoritative(
    eligible_ids: &[&str],
    local_worker_id: Option<&str>,
) -> bool {
    match (eligible_ids, local_worker_id) {
        ([only], Some(local)) => *only == local,
        _ => false,
    }
}

/// Decode the one activity error this response actually surfaces.
///
/// `PendingActivityFacts::last_error` is carried RAW on purpose. The classifier only needs the
/// error's *presence*: it is the failure-evidence discriminator between `activity_retrying` and
/// `activity_deferred`. At most one row's error ever reaches the caller, on the winning
/// [`BlockedOn::ActivityRetrying`]. Decoding every row up front would decrypt a losing row's error.
/// It would also write a `payload.decode_read` audit record for data the caller never sees. That
/// breaks the "decode exactly what is surfaced" contract.
///
/// Returns the outcome to merge into the request's decode accumulator. A
/// non-retrying verdict, an absent error, or an inactive decoder yields the
/// empty outcome and leaves the audit row untouched.
pub fn decode_surfaced_activity_error(
    blocked_on: &mut autumn_harvest::stall_diagnosis::BlockedOn,
    decoder: Option<&PayloadCodecs>,
) -> LossyDecodeOutcome {
    let (
        Some(codecs),
        autumn_harvest::stall_diagnosis::BlockedOn::ActivityRetrying {
            last_error: Some(error),
            ..
        },
    ) = (decoder, blocked_on)
    else {
        return LossyDecodeOutcome::default();
    };
    decode_error_field(codecs, error)
}

/// Every claim-time impediment holding ANY of this execution's activity rows.
///
/// Deliberately a UNION across all rows rather than the single row `blocked_on`
/// names. `blocked_on` is one triage verdict chosen by precedence. So a
/// higher-ranked sibling would otherwise HIDE a lower-ranked one. Take a
/// fan-out where slot A sits on a paused queue (rank 6) and slot B has no live
/// poller (rank 5). The `no_live_worker` condition holds but would appear
/// nowhere in the response. The union makes the endpoint's "surfaced 100% of
/// the time it holds" guarantee true. It also makes the runbook's promise
/// literally correct: a task both rate-limited AND on a paused queue "shows
/// both".
///
/// Delegates to the eligibility explainer's own pure [`task_intrinsic_impediment_reasons`] so this
/// list and `blocked_on` can never drift apart in how an impediment is named.
///
/// A row enters the `phases` map only when
/// [`autumn_harvest::stall_diagnosis::activity_circuit_currently_blocks`] says its breaker still
/// blocks dispatch. An organically-tripped breaker whose cooldown clears by the row's own effective
/// dispatch instant no longer blocks. Its `circuit_open` reason must not appear once the headline
/// verdict stops reporting it.
pub fn contributing_reasons_for(
    activities: &[autumn_harvest::stall_diagnosis::PendingActivityFacts],
    now: jiff::Timestamp,
) -> Vec<String> {
    // Derived from the FACTS, never from the raw in-process snapshot. A phase reaches a fact only
    // when the local breaker is authoritative for that row
    // (`local_circuit_snapshot_is_authoritative`). The raw map would put `circuit_open` next to a
    // `healthy` headline whenever a peer replica could still dispatch the task. The held-row
    // liveness split below avoids the same disagreement.
    let phases: std::collections::HashMap<String, &'static str> = activities
        .iter()
        .filter_map(|f| {
            let name = f.activity_name.clone()?;
            let phase = match f.circuit_phase? {
                autumn_harvest::stall_diagnosis::BlockingCircuitPhase::Open => "open",
                autumn_harvest::stall_diagnosis::BlockingCircuitPhase::HalfOpen => "half_open",
                _ => return None,
            };
            if !autumn_harvest::stall_diagnosis::activity_circuit_currently_blocks(f, now) {
                return None;
            }
            Some((name, phase))
        })
        .collect();
    let mut reasons: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for facts in activities {
        // Worker liveness is a property of the fleet, not a claim-time *task* gate, so the shared
        // helper does not model it. But it is the one cause that never self-heals. It is equally
        // real for a claimed row whose fleet has gone (a poison-pill orphan).
        //
        // WHICH liveness question applies depends on the row's state, and must
        // match `classify_pending_activity` exactly or the reason codes
        // contradict the headline verdict:
        //   * a PENDING row asks "can any worker CLAIM this?" (Active only), and
        //   * a HELD row asks "is its own recorded CLAIMANT alive?" (Active OR
        //     Draining). A gracefully-shutting-down worker claims nothing new
        //     but IS finishing exactly this row.
        // Without the split, a row held by a live draining claimant reports
        // `healthy` yet carries `no_live_worker`. And an orphan held by a dead
        // claimant OMITS it whenever a live Active peer covers the queue. That
        // is the one case the reason exists to surface.
        let held = facts.task_state != "PENDING";
        let worker_alive = if held {
            facts.claimant_is_live.unwrap_or(facts.has_live_worker)
        } else {
            facts.has_live_worker
        };
        if !worker_alive {
            reasons.insert("no_live_worker".to_string());
        }
        // Every remaining reason is a CLAIM-time gate, so none of them applies
        // to a row a worker already holds. Reporting them for a claimed row
        // would put `queue_paused` next to `health: healthy` for work that is
        // actively running.
        if held {
            continue;
        }
        // The classifier already resolved which impediments hold, so the
        // saturation sets handed to the shared helper are this row's own
        // answers.
        // A MISSING bucket row is folded in here on purpose. The headline
        // verdict distinguishes permanence, but the reason code names *which
        // gate* refuses the row. That gate is the rate-limit gate either way.
        // Omitting it would leave a task blocked solely by a missing bucket
        // with an empty reason set.
        let mut saturated_rate_limits = std::collections::HashSet::new();
        if (facts.rate_limit_saturated || facts.rate_limit_bucket_missing)
            && let Some(key) = facts.rate_limit_key.as_ref()
        {
            saturated_rate_limits.insert(key.clone());
        }
        reasons.extend(task_intrinsic_impediment_reasons(
            facts.activity_name.as_deref(),
            facts.rate_limit_key.as_deref(),
            // `rate_limit_saturated` is already false for a breaker-tracked activity (dispatch-time
            // enforcement). So the suppression flag is redundant here, and `false` keeps the two
            // paths consistent.
            false,
            &saturated_rate_limits,
            facts.concurrency_saturated,
            &phases,
            OperatorPauseHolds {
                queue: facts.queue_paused,
                activity: facts.activity_paused,
            },
        ));
    }
    let mut reasons: Vec<String> = reasons.into_iter().collect();
    sort_reason_codes(&mut reasons);
    reasons
}

/// Absolute `cooldown_until` instant for an open circuit breaker.
///
/// [`autumn_harvest::circuit_breaker::CircuitSnapshot`] reports the remaining
/// cooldown as *fractional seconds* (`time_until_probe_secs`), not an absolute
/// timestamp, so the endpoint derives one. Every failure mode resolves to
/// `None`, never a panic or a wrapped instant. The modes are a NaN, negative
/// or huge value (`try_from_secs_f64`), a duration outside the range of
/// `jiff::SignedDuration` (`try_from`), and an overflowing instant
/// (`checked_add`). A missing
/// `cooldown_until` is already the documented shape for a force-opened
/// breaker, so `None` is never a lie.
pub fn circuit_cooldown_until(now: jiff::Timestamp, secs: f64) -> Option<jiff::Timestamp> {
    let std_dur = std::time::Duration::try_from_secs_f64(secs).ok()?;
    let delta = jiff::SignedDuration::try_from(std_dur).ok()?;
    now.checked_add(delta).ok()
}

#[cfg(test)]
mod tests;
