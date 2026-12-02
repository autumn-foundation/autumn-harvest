//! The workflow diagnosis route and its eligibility checks.

use super::awaitables::build_awaitables_report;
use super::db_access::{db_conn_for_execution, load_execution, resolve_shard_best_effort};
use super::decode::{audit_decoded_read, decode_error_field, extension_session, read_path_decoder};
use super::eligibility::{
    OperatorPauseHolds, sort_reason_codes, task_intrinsic_impediment_reasons,
    task_is_activity_paused,
};
use super::errors::map_error;
use super::list_filters::MAX_EXTERNAL_HANDOFF_LIMIT;
use super::parsing::parse_execution_id;
use super::state::HarvestApiState;
use super::workflow_detail::is_terminal_state;
use autumn_harvest::audit::TARGET_WORKFLOW;
use autumn_harvest::error::{HarvestError, database_error};
use autumn_harvest::external_task;
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest::queue;
use autumn_harvest::schema::{
    harvest_events, harvest_task_queue, harvest_task_queue_ext, harvest_timers,
    harvest_workflow_executions,
};
use autumn_harvest::time::sql::SqlTimestamp;
use autumn_harvest::types::ExecutionId;
use autumn_harvest::workers::WorkerRow;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::Path;
use axum::{Extension, Json};
use diesel::{ExpressionMethods, OptionalExtension, QueryDsl};
use diesel_async::RunQueryDsl;

// ── Per-execution stall diagnosis (issue #809) ────────────────────────────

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
    /// Age of the most recent recorded event, in seconds. Informational only —
    /// `health` is never derived from it, so a long durable sleep is never
    /// reported as a stall (AC4). `null` when the execution has no events.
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
    /// [`task_intrinsic_impediment_reasons`] (issue #611), so the single-verdict
    /// and multi-reason surfaces can never drift apart. Empty for every
    /// non-activity verdict.
    pub contributing_reason_codes: Vec<String>,
    /// How the awaited-signal set was derived: `"replayed"`, `"history_only"`,
    /// or `"not_consulted"`. The last means a higher-precedence category
    /// already decided the verdict, so the replay drive was skipped.
    pub wait_set: String,
    /// Why the wait-set degraded to `history_only`, when it did.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wait_set_reason: Option<String>,
}

/// Sentinel `wait_set` value for the fast path. A category that outranks an
/// awaited signal fully decided the verdict, so the replay drive was skipped.
const WAIT_SET_NOT_CONSULTED: &str = "not_consulted";

/// The column tuple [`build_diagnosis_report`]'s narrow task projection loads.
type DiagnoseTaskRow = (
    String,                    // state
    Option<String>,            // activity_name
    String,                    // queue_name
    i32,                       // attempt
    Option<String>,            // error
    SqlTimestamp,              // scheduled_at
    Option<String>,            // rate_limit_key
    Option<String>,            // concurrency_key
    Option<i32>,               // concurrency_cap
    String,                    // task_type
    Option<String>,            // required_build_id
    Option<serde_json::Value>, // required_capabilities
    Option<uuid::Uuid>,        // session_id
    Option<String>,            // sticky_worker_id
    Option<String>,            // worker_id
);

/// The run's own workflow-task row, with the claim requirements its liveness
/// answer depends on.
type WorkflowTaskRow = (
    String,                    // state
    Option<String>,            // worker_id
    String,                    // queue_name
    SqlTimestamp,              // scheduled_at
    Option<String>,            // required_build_id
    Option<serde_json::Value>, // required_capabilities
    Option<uuid::Uuid>,        // session_id
    Option<String>,            // sticky_worker_id
    // `harvest_task_queue.created_at` is `Nullable<Timestamptz>` (issue
    // #501: pre-upgrade rows have none). This stays `Option` for that
    // reason, even though every row this endpoint's own writes produce
    // sets it.
    Option<SqlTimestamp>, // created_at
    // Issue #1402: the timer-provenance marker `is_the_missed_timer_wake`
    // checks. `scheduled_at` alone can stop proving ownership: a
    // queue-pause resume credit, an orphan reclaim, or a capability-miss
    // release can each drift it.
    Option<SqlTimestamp>, // timer_fires_at
);

/// The narrow task-queue projection [`build_diagnosis_report`] reads.
///
/// Deliberately not `TaskQueueItem`: that model carries five jsonb payload
/// columns this report never touches. Loading them on a wide fan-out of large
/// activity inputs would move hundreds of megabytes to answer a triage
/// question.
struct DiagnoseTask {
    state: String,
    activity_name: Option<String>,
    queue_name: String,
    attempt: i32,
    error: Option<String>,
    scheduled_at: jiff::Timestamp,
    rate_limit_key: Option<String>,
    concurrency_key: Option<String>,
    concurrency_cap: Option<i32>,
    task_type: String,
    /// Build routing (issue #171/#604) -- part of the claim predicate, so part
    /// of whether any live worker can actually claim this row.
    required_build_id: Option<String>,
    /// Capability requirements (issue #804) -- likewise claim-time enforced.
    required_capabilities: Option<serde_json::Value>,
    /// Worker session membership (issue #606). A session member is claimable
    /// ONLY by `sticky_worker_id`, and that pin never expires.
    session_id: Option<uuid::Uuid>,
    /// The pinned host recorded on the row.
    sticky_worker_id: Option<String>,
    /// The worker currently holding this row's claim, when it is held. Used to
    /// answer the CLAIMANT's own liveness for a `RUNNING` row -- a distinct
    /// question from whether the queue is claim-eligible right now.
    worker_id: Option<String>,
}

/// The claim-time requirements of one task row.
///
/// Bundled so [`task_has_eligible_worker`] can mirror `claim_task`'s predicate
/// dimension-for-dimension without an unreadable positional argument list.
#[derive(Default, Clone, Copy)]
pub(super) struct TaskClaimRequirements<'a> {
    pub(super) queue_name: &'a str,
    /// Build routing (issue #171/#604).
    pub(super) required_build_id: Option<&'a str>,
    /// Capability requirements (issue #804).
    pub(super) required_capabilities: Option<&'a serde_json::Value>,
    /// `true` when `required_capabilities` came from **this process's** registry
    /// rather than the row's own snapshot, so it describes only workers running
    /// this build. See [`registry_fallback_binds`].
    pub(super) capabilities_from_registry_fallback: bool,
    /// Worker sessions (issue #606): the row belongs to a session, so it is
    /// claimable ONLY by the host in `sticky_worker_id`, with no expiry.
    pub(super) is_session_member: bool,
    /// The recorded pinned host. Load-bearing here only for a session member;
    /// an ordinary sticky lease is deliberately not modelled (see below).
    pub(super) sticky_worker_id: Option<&'a str>,
}

impl TaskClaimRequirements<'_> {
    /// The session clause of `claim_task_query`, verbatim:
    /// `session_id IS NULL OR sticky_worker_id = $1`.
    ///
    /// A session member whose row carries no `sticky_worker_id` matches no
    /// worker at all -- `sticky_worker_id = $1` can never hold against NULL.
    fn session_admits(&self, worker_id: &str) -> bool {
        !self.is_session_member || self.sticky_worker_id == Some(worker_id)
    }
}

/// Whether the worker currently HOLDING a task row is still alive.
///
/// A held row's progress question is not "can this queue be claimed right
/// now?" but "is the claimant still running it?". `Worker::run` transitions a
/// worker to `Draining` BEFORE awaiting `drain_in_flight`. So an activity on a
/// gracefully-shutting-down worker is still legitimately progressing.
///
/// This therefore reuses the canonical #774 predicate verbatim (which admits
/// `Active` OR `Draining`), deliberately NOT the Active-only
/// [`worker_can_claim_now`] that answers claim eligibility for PENDING rows.
///
/// Returns `None` when the row records no claimant, so the classifier can fall
/// back to queue coverage rather than infer a stall from missing data.
fn claimant_is_live(
    workers: &[WorkerRow],
    claimant: Option<&str>,
    queue_name: &str,
    shard_id: i32,
) -> Option<bool> {
    let claimant = claimant?;
    Some(workers.iter().any(|w| {
        w.worker.worker_id == claimant
            && crate::queue_coverage::worker_covers_queue(w, queue_name, shard_id)
    }))
}

/// Can this worker claim a NEW task right now?
///
/// Deliberately stricter than [`crate::queue_coverage::worker_covers_queue`].
/// That predicate (issue #774) counts `Active` **or** `Draining`. It is the
/// right answer to the deploy-oriented "is anything still attached to this
/// queue?". It is the wrong answer to "can anything claim this row?".
/// `Worker::run` leaves `run_poll_loop` **before** it transitions to
/// `Draining`, and then only waits for in-flight work. So a draining worker
/// claims no new task for the whole drain window. A long drain would
/// otherwise read as healthy progress on a queue nothing can pick up.
///
/// Queue/shard coverage itself still goes through the canonical #774
/// predicate. So this surface and `GET /admin/queue-coverage` can never
/// disagree about what a worker is attached to. Only the liveness half is
/// narrowed.
fn worker_can_claim_now(worker: &WorkerRow, queue_name: &str, shard_id: i32) -> bool {
    crate::queue_coverage::worker_covers_queue(worker, queue_name, shard_id)
        && worker.worker.status == autumn_harvest::workers::WorkerStatus::Active.as_str()
}

/// The capability requirements `claim_task` will enforce for this row, plus
/// where they came from.
///
/// The row's own `required_capabilities` snapshot is authoritative when
/// present. `claim_task_query` short-circuits its ineligible-activities gate
/// on `required_capabilities IS NOT NULL`, so the snapshot gates the claim.
/// The registry must never override it, since it may have changed since the
/// row was enqueued. A snapshotted requirement is enforced **row-side**, so
/// it applies to every worker regardless of build.
///
/// When the snapshot is **absent** the gate is NOT skipped. `claim_task`
/// rejects any worker whose `ineligible_activities` list contains this row's
/// `activity_name`. That list is computed **on each worker**, from **that
/// worker's own** registry (`Worker::new`). Reading an absent snapshot as "no
/// requirements" would report `healthy_in_progress` for a task no live worker
/// can claim (issue #809). But the local registry describes only the build of
/// *this* process. So the fallback is per-worker evidence, and callers must
/// consult [`registry_fallback_binds`] before rejecting anyone on it.
///
/// Mirrors `queue::apply_activity_requirements` (the shard-health coverage
/// backfill) and the eligibility explainer's own resolution (issue #611), so
/// all three surfaces answer the capability question identically.
pub(super) fn resolve_required_capabilities<'a>(
    row_capabilities: Option<&'a serde_json::Value>,
    activity_name: Option<&str>,
    registered: &'a std::collections::HashMap<String, serde_json::Value>,
) -> ResolvedCapabilities<'a> {
    row_capabilities.map_or_else(
        || ResolvedCapabilities {
            requirements: activity_name.and_then(|name| registered.get(name)),
            from_registry_fallback: activity_name.is_some_and(|name| registered.contains_key(name)),
        },
        |snapshot| ResolvedCapabilities {
            requirements: Some(snapshot),
            from_registry_fallback: false,
        },
    )
}

/// The outcome of [`resolve_required_capabilities`].
#[derive(Debug, Clone, Copy)]
pub(super) struct ResolvedCapabilities<'a> {
    /// The requirements to enforce, if any.
    pub(super) requirements: Option<&'a serde_json::Value>,
    /// `true` when they came from **this process's** registry rather than the
    /// row's own snapshot, so they describe only workers running this build.
    pub(super) from_registry_fallback: bool,
}

/// May a registry-derived capability requirement be used to REJECT this worker?
///
/// Only when the worker runs the same build this process does. `claim_task`'s
/// NULL-snapshot gate is `NOT (activity_name = ANY($6))`, and `$6` is the
/// claiming worker's **own** `ineligible_activities`, built in `Worker::new`
/// from **its own** registry's `ActivityInfo::requires`. Those requirements
/// differ by build during a rolling deployment. An old-build worker whose
/// handler declares nothing has an empty ineligible list and IS admitted. That
/// holds even when this replica's newer handler demands a label that worker
/// lacks.
/// Rejecting it on the local requirement would produce a false
/// `activity_no_worker` -- the flagship stall verdict, and the worst error a
/// triage tool can make.
///
/// Build identity is the only fleet-visible evidence of a shared build, so
/// equality of the advertised `build_id` is the discriminator. Two consequences
/// are deliberate:
///
/// - A deployment that configures **no** build ids has `""` everywhere. Build
///   routing is opt-in (issue #171) and off by default. So every worker
///   compares equal and the fallback binds exactly as it did before. Such a
///   deployment has no build signal at all, which is a pre-existing consequence
///   of not configuring one.
/// - The local build can be **unknown**: an API-only replica, or a co-located
///   worker that has not registered its row yet. It then resolves to `""`. So
///   the fallback binds for workers that also advertise no build (the
///   no-build-routing case above) and not for any worker that does. A
///   deployment that advertises builds therefore never has an unidentified
///   replica reject a worker on a requirement it cannot attribute.
///
/// The residual: a rolling deploy in a deployment with **no** build ids is
/// invisible here. So the false positive this guards against can still occur
/// there. Configuring `WorkerConfig::build_id` (issue #171) is what makes a
/// build skew observable at all.
pub(super) fn registry_fallback_binds(worker_build_id: &str, local_build_id: &str) -> bool {
    worker_build_id == local_build_id
}

/// This process's build identity, read from the co-located worker's own
/// advertised row.
///
/// The local worker registered with `WorkerConfig::build_id`, i.e. the build
/// running in this very process -- the same build whose registry backs
/// [`resolve_required_capabilities`]'s fallback. Empty when there is no
/// co-located worker (an API-only replica) or it has not registered yet, which
/// [`registry_fallback_binds`] treats as "no build identity configured".
pub(super) fn local_build_id_from_workers(
    workers: &[WorkerRow],
    local_worker_id: Option<&str>,
) -> String {
    local_worker_id
        .and_then(|local| workers.iter().find(|w| w.worker.worker_id == local))
        .map(|w| w.worker.build_id.clone())
        .unwrap_or_default()
}

/// Can ANY single live worker actually claim this task?
///
/// Queue coverage alone is not the claim predicate. `queue::claim_task` also
/// enforces three more rules. The first is the task's `required_build_id`: an
/// exact or `harvest_build_compat` match, never an empty `build_id`. The second
/// is its `required_capabilities`, the same Exact/In label match. The third is
/// its **session pin**.
///
/// So a task on a well-covered queue can still be permanently unclaimable.
/// No poller may run the right build, advertise the right labels, or *be* the
/// session's pinned host. This endpoint must report that as a stall, not
/// healthy progress.
///
/// Every dimension is checked against the **same** worker, exactly as the
/// stranded-work sampler does (`worker.rs`). Two workers that each satisfy one
/// of a build and a label do not cover a task that needs both. A peer that
/// satisfies everything except being the pinned host does not cover a session
/// member.
///
/// # What is deliberately NOT modelled
///
/// An **ordinary sticky lease** (issue #235). Its claim clause is
/// `sticky_worker_id IS NULL OR sticky_worker_id = $1 OR sticky_until IS NULL
/// OR sticky_until <= NOW()`. So it releases to the whole fleet the moment
/// `sticky_until` passes. A dead owner makes the row unclaimable only until
/// that instant. Reporting a self-healing, seconds-long condition as
/// `activity_no_worker`/`stalled` would be a false positive on the flagship
/// verdict. That is the worst outcome for a triage tool. So an unexpired lease
/// is ignored and the transient over-optimism is accepted. A **session** pin
/// has no such expiry, which is exactly why it IS modelled.
/// `GET /admin/queues/{queue}/eligibility` (issue #611) remains the per-worker
/// surface that reports `sticky_owned_by_other_worker`.
///
/// Unparseable `required_capabilities` fall back to the other dimensions, not
/// to a stall. So a value this endpoint cannot read can never fabricate a
/// false `no_worker` verdict.
pub(super) fn task_has_eligible_worker(
    workers: &[WorkerRow],
    shard_id: i32,
    reqs: TaskClaimRequirements<'_>,
    compat_set: &autumn_harvest::build_routing::BuildCompatibilitySet,
    local_build_id: &str,
) -> bool {
    !eligible_worker_ids(workers, shard_id, reqs, compat_set, local_build_id).is_empty()
}

/// WHICH workers could claim this task — the identities behind
/// [`task_has_eligible_worker`]'s boolean.
///
/// The in-process circuit registry describes exactly one worker's breaker. So
/// the endpoint must know whether that worker is the only one that could pick
/// this row up. Only then does it treat the local phase as the answer (see
/// [`local_circuit_snapshot_is_authoritative`]).
pub(super) fn eligible_worker_ids<'a>(
    workers: &'a [WorkerRow],
    shard_id: i32,
    reqs: TaskClaimRequirements<'_>,
    compat_set: &autumn_harvest::build_routing::BuildCompatibilitySet,
    local_build_id: &str,
) -> Vec<&'a str> {
    let requirements = reqs.required_capabilities.and_then(|caps| {
        serde_json::from_value::<Vec<autumn_harvest::eligibility::Requirement>>(caps.clone()).ok()
    });

    workers
        .iter()
        .filter(|w| {
            if !reqs.session_admits(&w.worker.worker_id) {
                return false;
            }
            if !worker_can_claim_now(w, reqs.queue_name, shard_id) {
                return false;
            }
            if !compat_set.is_eligible(&w.worker.build_id, reqs.required_build_id) {
                return false;
            }
            // A requirement recovered from THIS process's registry describes
            // only workers running THIS build; `claim_task` asks each worker's
            // own registry instead. Rejecting a different-build worker on it
            // would fabricate `activity_no_worker` for a row that claim admits.
            if reqs.capabilities_from_registry_fallback
                && !registry_fallback_binds(&w.worker.build_id, local_build_id)
            {
                return true;
            }
            requirements.as_ref().is_none_or(|parsed| {
                let labels = autumn_harvest::payload_codec::string_valued_labels(&w.worker.labels);
                autumn_harvest::eligibility::matches_requirements(parsed, &labels)
            })
        })
        .map(|w| w.worker.worker_id.as_str())
        .collect()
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
pub(super) fn local_circuit_snapshot_is_authoritative(
    eligible_ids: &[&str],
    local_worker_id: Option<&str>,
) -> bool {
    match (eligible_ids, local_worker_id) {
        ([only], Some(local)) => *only == local,
        _ => false,
    }
}

/// Is `local_build_id` shared by every worker in `eligible_ids`?
///
/// This check reuses [`registry_fallback_binds`] from the capability-registry
/// fallback. Like that fallback, the circuit-tracked-activity set is a
/// compile-time `#[activity(circuit_breaker = ...)]` declaration. It is
/// identical across every worker on the SAME build, but can differ on another.
/// So a local registry fact about an activity (tracked or not) holds for every
/// eligible worker only when none can run a different build.
///
/// `worker_build_ids` maps worker id -> advertised build id (issue #1190).
/// The caller builds it ONCE from the same `workers` slice that
/// [`eligible_worker_ids`] already scanned to produce `eligible_ids`. So a
/// worker's build lookup here is an O(1) map hit. A second O(workers) linear
/// scan per eligible id would make a wide fan-out with many eligible workers
/// quadratic in fleet size.
///
/// Vacuously `true` for an empty `eligible_ids` (issue #1190). With no
/// candidate worker, there is no OTHER build the local fact could disagree
/// with. So the "every worker agrees" claim holds trivially. That is the
/// standard reading of a universally-quantified statement over an empty set.
/// This matters for a reason distinct from the headline verdict. There,
/// `activity_no_worker` outranks the rate-limit verdicts regardless (issue
/// #809). But `contributing_reason_codes` is a union of every impediment, not
/// just the winner. A `rate_limit_exhausted` fact stays true even while no
/// worker exists yet to be refused. The bucket is still what would refuse a
/// worker the moment one appears. Returning `false` here would silently drop
/// that fact from the union. The only cause would be a failed worker-liveness
/// check unrelated to build agreement.
pub(super) fn every_eligible_worker_is_on_the_local_build(
    eligible_ids: &[&str],
    worker_build_ids: &std::collections::HashMap<&str, &str>,
    local_build_id: &str,
) -> bool {
    eligible_ids.iter().all(|id| {
        worker_build_ids
            .get(id)
            .is_some_and(|build_id| registry_fallback_binds(build_id, local_build_id))
    })
}

/// May `claim_task`'s rate-limit bucket be consulted as THE answer for this
/// task (issue #1190)?
///
/// A circuit-breaker-tracked activity enforces its rate limit at DISPATCH
/// rather than at claim (issue #369). So `locally_tracked`, read from THIS
/// process's own registry, decides whether the bucket is even a claim-time
/// impediment. But that registry is in-process, exactly like the breaker
/// phase itself ([`local_circuit_snapshot_is_authoritative`]). During a
/// rolling deploy an eligible peer on a DIFFERENT build may declare the
/// breaker differently. No cross-process registry settles which of them is
/// right (`CircuitBreakerRegistry` has no table backing it).
///
/// So the local tracked/untracked fact is trustworthy only when every
/// eligible worker shares this replica's build
/// ([`every_eligible_worker_is_on_the_local_build`]). When it does not, the
/// endpoint's direction-of-safety rule makes the answer `false`. That rule,
/// applied elsewhere too, assumes an unknown worker capable, never blocked.
/// NEITHER `activity_rate_limited` NOR `activity_rate_limit_bucket_missing`
/// is then reported for it. The same conservative bias keeps a genuinely
/// fleet-wide breaker outage from reporting `activity_circuit_open` off one
/// replica's snapshot.
///
/// `locally_tracked` short-circuits the build check entirely. When it is
/// `true` the answer is always `false`, whatever the build agreement. So the
/// bucket for a locally-tracked activity's key is never queried at all; see
/// the `rate_limit_keys` filter at this function's call site.
pub(super) fn rate_limit_gate_applies(
    locally_tracked: bool,
    eligible_ids: &[&str],
    worker_build_ids: &std::collections::HashMap<&str, &str>,
    local_build_id: &str,
) -> bool {
    !locally_tracked
        && every_eligible_worker_is_on_the_local_build(
            eligible_ids,
            worker_build_ids,
            local_build_id,
        )
}

/// Decode the one activity error this response actually surfaces (issue #608).
///
/// `PendingActivityFacts::last_error` is carried RAW on purpose. The classifier
/// only needs the error's *presence*: it is the failure-evidence discriminator
/// between `activity_retrying` and `activity_deferred`. At most one row's error
/// ever reaches the caller, on the winning [`BlockedOn::ActivityRetrying`].
/// Decoding every row up front would decrypt a losing row's error. It would
/// also write a `payload.decode_read` audit record for data the caller never
/// sees. That breaks the #608 "decode exactly what is surfaced" contract.
///
/// Returns the outcome to merge into the request's decode accumulator. A
/// non-retrying verdict, an absent error, or an inactive decoder yields the
/// empty outcome and leaves the audit row untouched.
pub(super) fn decode_surfaced_activity_error(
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

/// Builds the stall-diagnosis report for one execution (issue #809).
///
/// Correlates, in a single shard-local read, the five signals an operator would
/// otherwise gather from four separate endpoints:
///
/// - the pending work itself (`/stack`);
/// - per-queue worker liveness (`/workers/health`, `/admin/queue-coverage`);
/// - the in-process circuit registry (`/admin/circuits`);
/// - rate-limit and per-key concurrency saturation (`/admin/rate-limits`,
///   `/admin/concurrency`);
/// - the operator queue-pause table and the task row's own retry timing.
///
/// The pure [`autumn_harvest::stall_diagnosis::classify_execution`] collapses
/// them into one verdict.
///
/// ## Read-only by construction
///
/// No events are appended, no task-queue row is touched, no state is
/// recomputed, and no migration is involved. The circuit registry is consulted
/// through `list()` only — never `on_dispatch` / `on_result` / `force_*` — so
/// diagnosing cannot itself advance a breaker's phase. Safe to call repeatedly.
///
/// ## Shard-local
///
/// A single execution lives on a single shard, so the read routes O(1) from the
/// `ExecutionId` via `db_conn_for_execution`. There is no cross-shard fan-out.
///
/// ## Replay is consulted only when it can change the answer
///
/// An awaited-but-unsent signal exists solely as a parked command inside the
/// coroutine. No side table can see it, so observing one requires the #615
/// replay drive. That drive is comparatively expensive, and an awaited signal
/// ranks *below* pending activities, external handoffs and pending children in
/// the category ladder. So the drive runs **only** when the database-observable
/// categories could not decide the verdict. The run would then report
/// `sleeping_timer` or `no_pending_work`, the two verdicts an awaited signal
/// outranks. The final verdict is identical either way. The common triage
/// path, a wedged pending activity, never pays for a replay.
///
/// ## Payload-free
///
/// Names, ids, timestamps, queue/bucket keys and the task row's own error text
/// only. It never carries an activity input, signal payload or activity output.
/// The one exception is the task row's `error` text surfaced as
/// `ActivityRetrying.last_error`. It IS routed through read-path payload
/// decoding (issue #608), exactly as `/stack` routes the same column for its
/// own `last_failure`. Otherwise an admin would read plaintext there and a
/// ciphertext envelope here for the same column of the same row.
#[allow(clippy::too_many_lines)]
pub async fn build_diagnosis_report(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
    decoder: Option<&PayloadCodecs>,
    decode_outcome: &mut LossyDecodeOutcome,
) -> Result<WorkflowDiagnoseResponse, AutumnError> {
    use autumn_harvest::stall_diagnosis::{
        AwaitedSignalFacts, BlockedOn, BlockingCircuitPhase, DiagnosisInputs, ExecutionHealth,
        ExternalHandoffFacts, NdBlockFacts, PendingActivityFacts, PendingChildFacts,
        PendingTimerFacts, ReplayWaitFacts, WorkflowTaskFacts, classify_execution, summarize,
    };

    let exec_uuid = exec_id.as_uuid();
    let mut conn = db_conn_for_execution(api_state, exec_id).await?;
    let execution = match load_execution(&mut conn, exec_id).await {
        Ok(execution) => execution,
        Err(HarvestError::NotFound(_)) => {
            return Err(AutumnError::not_found_msg(format!(
                "workflow execution {exec_id} not found \
                 (classic DAG runs are not on the execution path)"
            )));
        }
        Err(err) => return Err(map_error(err)),
    };

    // This instant is reported, never compared. It backs only
    // `last_event_age_seconds` below, and the same field on the terminal
    // early return -- a display metric, not a deadline check. It may
    // therefore run slightly ahead of `now`, captured further down. `now`
    // (issue #1368) is the single instant every deadline, age and backoff
    // COMPARISON in this response is judged against.
    let report_started_at = jiff::Timestamp::now();

    let last_event_at: Option<jiff::Timestamp> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_uuid))
        .select(diesel::dsl::max(harvest_events::timestamp))
        .first::<Option<SqlTimestamp>>(&mut conn)
        .await
        .map_err(database_error)?
        .map(SqlTimestamp::to_jiff);
    let last_event_age_seconds = last_event_at.map(|ts| {
        std::time::Duration::try_from(report_started_at - ts).map_or(0.0, |d| d.as_secs_f64())
    });

    let is_terminal = is_terminal_state(&execution.state);
    if is_terminal {
        return Ok(WorkflowDiagnoseResponse {
            execution_id: exec_id.to_string(),
            workflow_id: execution.workflow_id.clone(),
            workflow_name: execution.workflow_name.clone(),
            state: execution.state.clone(),
            health: ExecutionHealth::Terminal,
            blocked_on: None,
            summary: format!(
                "execution reached terminal state {} — nothing to diagnose",
                execution.state
            ),
            last_event_age_seconds,
            last_event_at,
            terminal_outcome: Some(TerminalOutcomeResponse {
                state: execution.state,
                // Decode the TEXT `error` exactly as the pending-activity path
                // below decodes a task row's `error` (issue #608). On a
                // codec-encrypting deployment a failed execution's error is a
                // serialized envelope. Returned verbatim, it would hand an admin
                // ciphertext while the decode audit recorded nothing.
                error: execution.error.map(|mut error| {
                    if let Some(codecs) = decoder {
                        *decode_outcome =
                            decode_outcome.merged(decode_error_field(codecs, &mut error));
                    }
                    error
                }),
                completed_at: execution.completed_at,
            }),
            contributing_reason_codes: Vec::new(),
            wait_set: WAIT_SET_NOT_CONSULTED.to_string(),
            wait_set_reason: None,
        });
    }

    // Pending activity task rows. This mirrors `/stack`'s own pending-task
    // predicate and deterministic ordering. So the two surfaces always talk
    // about the same rows in the same order, and equal-precedence ties resolve
    // identically call to call.
    // A NARROW projection on purpose. `TaskQueueItem::as_select()` would drag
    // in five jsonb columns (`input`, `output`, `heartbeat_details`,
    // `retry_policy`, `trace_context`) that this report never reads. On a wide
    // fan-out of large activity inputs, the stalled shape this endpoint
    // diagnoses, they are hundreds of megabytes moved to answer a triage
    // question. The ten scalars below are everything the classifier consumes.
    //
    // Deliberately UNBOUNDED: the worst-of fold must see every row, or it can
    // miss the one wedged slot behind a healthy majority. A `LIMIT` would trade
    // a correctness guarantee for a cost the narrow projection already removed.
    let task_rows: Vec<DiagnoseTaskRow> = harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_uuid)))
        .filter(harvest_task_queue::task_type.eq("activity"))
        .filter(harvest_task_queue::state.eq_any(["PENDING", "CLAIMED", "RUNNING", "BACKOFF"]))
        .order((
            harvest_task_queue::scheduled_at.asc(),
            harvest_task_queue::id.asc(),
        ))
        .select((
            harvest_task_queue::state,
            harvest_task_queue::activity_name,
            harvest_task_queue::queue_name,
            harvest_task_queue::attempt,
            harvest_task_queue::error,
            harvest_task_queue::scheduled_at,
            harvest_task_queue_ext::rate_limit_key,
            harvest_task_queue::concurrency_key,
            harvest_task_queue_ext::concurrency_cap,
            harvest_task_queue::task_type,
            harvest_task_queue_ext::required_build_id,
            harvest_task_queue_ext::required_capabilities,
            // Worker sessions (issue #606): the claim predicate admits a
            // session member ONLY from `sticky_worker_id`, with no expiry. So a
            // session whose host is gone is a permanent stall.
            harvest_task_queue::session_id,
            harvest_task_queue::sticky_worker_id,
            // The CLAIMANT of a held row. A worker in graceful shutdown claims
            // nothing new but still finishes held work. So a `RUNNING` row's
            // liveness comes from its own claimant, not from queue-level claim
            // eligibility.
            harvest_task_queue::worker_id,
        ))
        .load::<DiagnoseTaskRow>(&mut conn)
        .await
        .map_err(database_error)?;
    let tasks: Vec<DiagnoseTask> = task_rows
        .into_iter()
        .map(
            |(
                state,
                activity_name,
                queue_name,
                attempt,
                error,
                scheduled_at,
                rate_limit_key,
                concurrency_key,
                concurrency_cap,
                task_type,
                required_build_id,
                required_capabilities,
                session_id,
                sticky_worker_id,
                worker_id,
            )| DiagnoseTask {
                state,
                activity_name,
                queue_name,
                attempt,
                error,
                scheduled_at: scheduled_at.to_jiff(),
                rate_limit_key,
                concurrency_key,
                concurrency_cap,
                task_type,
                required_build_id,
                required_capabilities,
                session_id,
                sticky_worker_id,
                worker_id,
            },
        )
        .collect();

    // The run's OWN workflow task row. A non-terminal run always has exactly
    // one. It is the only place where three states are visible. The handler
    // can be EXECUTING right now (`worker_id` held). The decision cycle can be
    // AWAITING DISPATCH (`PENDING`). Or the row can be genuinely PARKED, the
    // lost-task shape. Without it, a run whose handler is mid-flight falls
    // through every category below. It then reports the alarming
    // `no_pending_work`/`stalled`. The canonical case is a long local activity
    // (issue #98), which schedules no queue row at all.
    //
    // A separate single-row indexed lookup, not a wider query above. That
    // query's projection, ordering, and PENDING/`queues_in_play` partitioning
    // are all activity-shaped. One more cheap round trip is far safer than
    // threading a second task type through all of it.
    let workflow_task_row: Option<WorkflowTaskRow> = harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec_uuid)))
        .filter(harvest_task_queue::task_type.eq("workflow"))
        .filter(harvest_task_queue::state.eq_any(["PENDING", "CLAIMED", "RUNNING", "BACKOFF"]))
        .order(harvest_task_queue::id.asc())
        .select((
            harvest_task_queue::state,
            harvest_task_queue::worker_id,
            harvest_task_queue::queue_name,
            harvest_task_queue::scheduled_at,
            // Build routing applies to workflow tasks too: the claim
            // predicate's `required_build_id` clause has no task-type guard. So
            // its liveness answer needs the same eligibility check as an
            // activity row.
            harvest_task_queue_ext::required_build_id,
            harvest_task_queue_ext::required_capabilities,
            harvest_task_queue::session_id,
            harvest_task_queue::sticky_worker_id,
            // Issue #1191: the provenance fingerprint
            // `wake_source_repended_this_row` reads to settle what a
            // coincidental timer-`fires_at` match cannot.
            harvest_task_queue::created_at,
            // Issue #1402: survives a `scheduled_at` drift that
            // `created_at` alone cannot explain (a queue-pause resume
            // credit, an orphan reclaim, a capability-miss release).
            harvest_task_queue::timer_fires_at,
        ))
        .first::<WorkflowTaskRow>(&mut conn)
        .await
        .optional()
        .map_err(database_error)?;

    // ── Infra state for those rows (only what they actually reference) ──────
    let pending_tasks: Vec<&DiagnoseTask> = tasks.iter().filter(|t| t.state == "PENDING").collect();

    // Circuit-breaker phases. `list()` prunes each breaker's rolling window and
    // reads its phase but NEVER transitions it; only dispatch drives
    // Open→HalfOpen. So consulting it here cannot perturb enforcement. A
    // cooled-down breaker therefore still reads "open" until a real probe is
    // admitted — a deliberate, documented read-only conservatism.
    //
    // `now` is captured here, back-to-back with the `list()` call below, not
    // at the top of the function. `time_until_probe_secs` on the snapshot is
    // a duration measured from THIS instant, so `cooldown_until` (derived
    // from it below) and `now` are always mutually consistent.
    //
    // Issue #1368: every comparison this response makes against
    // `cooldown_until` -- both `classify_execution` calls below included --
    // MUST use this same `now`, never an earlier one. PR #1365 fixed
    // `cooldown_until`'s own derivation this way, but left `classify_execution`
    // reading a `now` captured before the DB queries above ran. For an
    // ALREADY-CLEARED breaker
    // (`time_until_probe_secs == 0.0`), `cooldown_until` then pinned to
    // exactly this instant. That instant is always later than the stale
    // `now`, so the "already cleared" comparison could never succeed. One
    // `now`, used everywhere a comparison needs it, keeps that from
    // recurring.
    let now = jiff::Timestamp::now();
    let (cb_phase, cb_tracked): (
        std::collections::HashMap<String, autumn_harvest::circuit_breaker::CircuitSnapshot>,
        Vec<String>,
    ) = api_state.runtime().ok().map_or_else(
        || (std::collections::HashMap::new(), Vec::new()),
        |runtime| {
            let breakers = runtime.registry().circuit_breakers();
            let tracked = breakers.tracked_activity_names().to_vec();
            let phases = breakers
                .list(std::time::Instant::now())
                .into_iter()
                .map(|snap| (snap.activity_name.clone(), snap))
                .collect();
            (phases, tracked)
        },
    );

    // This process's own worker, when one is co-located. The breaker registry
    // above belongs to exactly this worker. So its phase is only ever the
    // answer for a task nothing else could claim; see
    // `local_circuit_snapshot_is_authoritative`. `None` on an API-only replica:
    // nothing drives that registry, so it describes no dispatcher at all.
    let local_worker_id: Option<String> = api_state
        .runtime()
        .ok()
        .and_then(|runtime| runtime.worker_id);

    // Registered capability requirements, keyed by activity name (issue #804).
    // Needed because a legacy or manually enqueued row can carry NULL
    // `required_capabilities` while `claim_task`'s ineligible-activities gate
    // still enforces the registered handler's `requires` -- see
    // `effective_required_capabilities`. Empty when no runtime is installed,
    // which degrades to today's snapshot-only answer rather than fabricating a
    // stall.
    let activity_requirements: std::collections::HashMap<String, serde_json::Value> = api_state
        .runtime()
        .ok()
        .map(|runtime| runtime.registry().activity_requirements_json())
        .unwrap_or_default();

    // Rate-limit saturation. A circuit-breaker-tracked activity enforces its
    // rate limit at DISPATCH rather than at claim (issue #369). So its bucket
    // is never a claim-time impediment for it. `rate_limit_gate_applies`
    // (issue #1190) short-circuits to `false` on `locally_tracked` alone, with
    // no build check. So a locally-tracked activity's key never surfaces,
    // whatever the builds of its eligible workers. Filtering it out here
    // (issue #1190) therefore loses no coverage. It also avoids sending a
    // large, unfiltered fan-out of dynamic bucket keys to Postgres, for
    // lookups that the per-task gate discards unconditionally anyway. Only
    // the OTHER direction depends on a peer's build: untracked here, but
    // possibly tracked on an eligible peer's different build. That is a
    // per-task question, resolved once eligibility is known below. That
    // activity's key IS still included here.
    let rate_limit_keys: Vec<String> = pending_tasks
        .iter()
        .filter(|t| {
            !t.activity_name
                .as_ref()
                .is_some_and(|name| cb_tracked.contains(name))
        })
        .filter_map(|t| t.rate_limit_key.clone())
        // Deduped so a wide fan-out sharing one key binds a 1-element array
        // rather than one entry per task row.
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let rate_limit_gate = rate_limit_gate_status(&mut conn, &rate_limit_keys).await?;

    // Per-key concurrency, counted exactly as `claim_task` counts it: scoped by
    // (concurrency_key, task_type) over RUNNING rows with a worker.
    let concurrency_keys: Vec<String> = pending_tasks
        .iter()
        .filter_map(|t| t.concurrency_key.clone())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let running_by_key = running_counts_for_concurrency_keys(&mut conn, &concurrency_keys).await?;

    // Operator queue pauses (issue #619). Propagates on failure rather than
    // defaulting to "nothing is held". This endpoint exists to answer "why is
    // nothing happening?". Swallowing the read would answer it with a
    // confident, wrong "nothing is holding this queue".
    let paused_queues: std::collections::HashSet<String> =
        autumn_harvest::queue_pause::paused_queue_names(&mut conn)
            .await
            .map_err(map_error)?
            .into_iter()
            .collect();

    // Operator ACTIVITY pauses (issue #807), the per-activity-type sibling of
    // the read above. Load-bearing for the same reason. `claim_task`'s
    // `paused_activities` anti-join rejects a held activity type on EVERY
    // queue on the shard. Without this, a paused activity on a well-covered
    // queue would fall through to `healthy_in_progress`, a confident wrong
    // answer. Deliberately unfiltered by queue, matching that CTE.
    let paused_activities: std::collections::HashSet<String> =
        autumn_harvest::activity_pause::paused_activity_names(&mut conn)
            .await
            .map_err(map_error)?
            .into_iter()
            .collect();

    // Worker eligibility inputs. Queue coverage goes through the SAME
    // predicate `GET /admin/queue-coverage` uses (issue #774). So the two
    // surfaces can never disagree about whether a queue has a live poller,
    // the exact drift that bit `shard_health` in #1150. But coverage alone is
    // NOT the claim predicate. `task_has_eligible_worker` also applies each
    // row's own `required_build_id` and `required_capabilities` against the
    // SAME worker. So a task no live poller can claim is reported as a stall,
    // not as healthy progress.
    //
    // Evaluated for EVERY loaded row, not just the PENDING ones. A claimed
    // (`RUNNING`) row also needs a truthful liveness answer: if its fleet is
    // gone, it is an orphan, not healthy work. Includes the workflow task's
    // OWN row. Its liveness answer separates "about to be claimed" from the
    // workflow-task analogue of AC3's flagship no-live-worker stall.
    let (live_workers, compat_set) = if tasks.is_empty() && workflow_task_row.is_none() {
        (
            Vec::new(),
            autumn_harvest::build_routing::BuildCompatibilitySet::new(),
        )
    } else {
        let stale_threshold = api_state.worker_stale_threshold();
        let workers =
            crate::queue_coverage::fetch_potentially_live_workers(&mut conn, stale_threshold)
                .await
                .map_err(map_error)?;
        // Cross-build declarations: a worker on a NEWER build that declared
        // itself compatible still covers a task assigned an older build
        // (issue #171). On load failure fall back to an empty set.
        // Exact-match and legacy-worker rules still apply, exactly as the
        // stranded-work sampler degrades.
        let compat = autumn_harvest::build_routing::load_compat_set(&mut conn)
            .await
            .unwrap_or_default();
        (workers, compat)
    };
    // This process's build identity, read from the co-located worker's own
    // advertised row. It scopes the registry capability fallback. A
    // requirement recovered from THIS registry describes only workers running
    // THIS build, and `claim_task` asks each worker's own registry instead
    // (see [`registry_fallback_binds`]). `None` for an API-only replica.
    let local_build_id = local_build_id_from_workers(&live_workers, local_worker_id.as_deref());
    // Worker id -> advertised build id, built ONCE for the
    // `rate_limit_gate_applies` call of every task (issue #1190). It replaces a
    // re-scan of `live_workers` per eligible id per task. See
    // `every_eligible_worker_is_on_the_local_build`.
    let worker_build_ids: std::collections::HashMap<&str, &str> = live_workers
        .iter()
        .map(|w| (w.worker.worker_id.as_str(), w.worker.build_id.as_str()))
        .collect();
    // The row's OWN recorded shard, not `exec_id.shard()`. A pre-sharding (or
    // `ExecutionId::new()`) id carries the `ShardId::UNENCODED` sentinel
    // (0xFFFF), which the router resolves to the default shard. But a worker
    // registers `shard_assignments` with its real shard number. So a
    // comparison against the raw sentinel would match no worker. It would
    // report a false `activity_no_worker` for a perfectly covered queue.
    // `harvest_workflow_executions.shard_id` is the same value the worker
    // itself is registered against, so the two always agree.
    let shard_id = execution.shard_id;

    let activities: Vec<PendingActivityFacts> = tasks
        .iter()
        .map(|t| {
            let queue_paused = paused_queues.contains(&t.queue_name);
            // Shares the eligibility explainer's own predicate (issue #807), so
            // the two surfaces cannot drift on what "held" means.
            let activity_paused = task_is_activity_paused(
                &t.task_type,
                t.activity_name.as_deref(),
                &paused_activities,
            );
            let has_cb = t
                .activity_name
                .as_ref()
                .is_some_and(|name| cb_tracked.contains(name));
            // WHICH workers could claim this row. Computed once: it answers
            // both "is anything alive for this task?" and "is our own
            // in-process breaker the one that will actually gate its dispatch?".
            let capabilities = resolve_required_capabilities(
                t.required_capabilities.as_ref(),
                t.activity_name.as_deref(),
                &activity_requirements,
            );
            let eligible_ids = eligible_worker_ids(
                &live_workers,
                shard_id,
                TaskClaimRequirements {
                    queue_name: &t.queue_name,
                    required_build_id: t.required_build_id.as_deref(),
                    required_capabilities: capabilities.requirements,
                    capabilities_from_registry_fallback: capabilities.from_registry_fallback,
                    is_session_member: t.session_id.is_some(),
                    sticky_worker_id: t.sticky_worker_id.as_deref(),
                },
                &compat_set,
                &local_build_id,
            );
            // The breaker registry is in-process, so its phase describes only
            // THIS replica. Treat it as the verdict only when the local worker
            // is the sole worker that could claim the row. Otherwise a peer
            // whose breaker is closed can still dispatch it, and a fleet-wide
            // `activity_circuit_open`/`stalled` would be a false positive.
            let snapshot = if local_circuit_snapshot_is_authoritative(
                &eligible_ids,
                local_worker_id.as_deref(),
            ) {
                t.activity_name.as_ref().and_then(|name| cb_phase.get(name))
            } else {
                None
            };
            let (circuit_phase, circuit_cooldown_until) = match snapshot.map(|s| s.state) {
                Some("open") => (
                    Some(BlockingCircuitPhase::Open),
                    snapshot
                        .and_then(|s| s.time_until_probe_secs)
                        // See the comment where `now` is captured above
                        // (issue #1193; issue #1368).
                        .and_then(|secs| circuit_cooldown_until(now, secs)),
                ),
                Some("half_open") => (Some(BlockingCircuitPhase::HalfOpen), None),
                _ => (None, None),
            };
            // Authoritative, straight from the registry's own flag. It is NEVER
            // inferred from whether `circuit_cooldown_until` could be computed
            // (issue #1193). A policy cooldown outside the representable range
            // of `jiff` ALSO makes `circuit_cooldown_until` return `None`.
            // That happens for a breaker that was tripped organically. Without
            // the flag, it would be indistinguishable from a genuinely
            // operator-forced one.
            let circuit_forced_open = snapshot.is_some_and(|s| s.forced_open);
            // Whether the local tracked/untracked fact about this activity's
            // breaker is trustworthy for THIS row's own eligible workers (see
            // `rate_limit_gate_applies`, issue #1190). Computed per task,
            // because eligibility, and so build agreement, is per task.
            let gate_applies =
                rate_limit_gate_applies(has_cb, &eligible_ids, &worker_build_ids, &local_build_id);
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
                // RAW on purpose (issue #608: decode exactly what is surfaced).
                // Classification only needs the error's PRESENCE: it is the
                // failure-evidence discriminator between `activity_retrying`
                // and `activity_deferred`. At most one row's error ever reaches
                // the response, on the winning `ActivityRetrying`. Decoding here
                // would decrypt every losing row's error and write a
                // `payload.decode_read` audit row for data the caller never
                // sees. The winner is decoded after `classify_execution` picks
                // it.
                last_error: t.error.clone(),
                scheduled_at: t.scheduled_at,
                rate_limit_key: t.rate_limit_key.clone(),
                concurrency_key: t.concurrency_key.clone(),
                queue_paused,
                activity_paused,
                has_live_worker: !eligible_ids.is_empty(),
                claimant_is_live: claimant_is_live(
                    &live_workers,
                    t.worker_id.as_deref(),
                    &t.queue_name,
                    shard_id,
                ),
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
        })
        .collect();

    // ── The remaining database-observable categories ───────────────────────
    let handoff_filters = external_task::ExternalHandoffFilters {
        states: vec!["PENDING".to_string()],
        execution_id: Some(exec_id),
        limit: MAX_EXTERNAL_HANDOFF_LIMIT,
        ..external_task::ExternalHandoffFilters::default()
    };
    let external_handoffs: Vec<ExternalHandoffFacts> =
        external_task::list_external_handoffs(&mut conn, &handoff_filters)
            .await
            .map_err(map_error)?
            .into_iter()
            .map(|row| ExternalHandoffFacts {
                token: row.token.to_string(),
                activity_name: Some(row.activity_name),
            })
            .collect();

    // AWAITED children only. A DETACHED child (issue #347) keeps `parent_id`
    // but carries a non-null `parent_close_policy`. The engine uses exactly
    // that discriminator (`worker.rs`'s `is_detached_child`): such a child
    // does NOT wake its parent on completion or failure. So the parent is
    // never waiting on a fire-and-forget child. Counting it would report a
    // healthy `pending_child` for a parent genuinely parked elsewhere. That
    // masks an awaited signal or condition, which only the replay drive,
    // ranked BELOW children, can see. It even masks a lost workflow task as
    // healthy for as long as the detached child runs.
    let children: Vec<PendingChildFacts> = harvest_workflow_executions::table
        .filter(harvest_workflow_executions::parent_id.eq(Some(exec_uuid)))
        .filter(harvest_workflow_executions::parent_close_policy.is_null())
        .filter(harvest_workflow_executions::state.ne_all([
            "COMPLETED",
            "FAILED",
            "CANCELLED",
            "TIMED_OUT",
            "CONTINUED_AS_NEW",
            "TERMINATED",
        ]))
        .order(harvest_workflow_executions::id.asc())
        .select((
            harvest_workflow_executions::id,
            harvest_workflow_executions::state,
        ))
        .load::<(uuid::Uuid, String)>(&mut conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .map(|(child_exec_id, child_state)| PendingChildFacts {
            child_exec_id: child_exec_id.to_string(),
            child_state,
        })
        .collect();

    let timers: Vec<PendingTimerFacts> = harvest_timers::table
        .filter(harvest_timers::workflow_exec_id.eq(exec_uuid))
        .filter(harvest_timers::fired.eq(false))
        .select(harvest_timers::fires_at)
        .load::<SqlTimestamp>(&mut conn)
        .await
        .map_err(database_error)?
        .into_iter()
        .map(|fires_at| PendingTimerFacts {
            fires_at: fires_at.to_jiff(),
        })
        .collect();

    let workflow_task = workflow_task_row.map(
        |(
            state,
            worker_id,
            queue_name,
            scheduled_at,
            required_build_id,
            required_capabilities,
            session_id,
            sticky_worker_id,
            created_at,
            timer_fires_at,
        )| {
            WorkflowTaskFacts {
                has_worker: worker_id.is_some(),
                queue_paused: paused_queues.contains(&queue_name),
                has_live_worker: task_has_eligible_worker(
                    &live_workers,
                    shard_id,
                    TaskClaimRequirements {
                        queue_name: &queue_name,
                        required_build_id: required_build_id.as_deref(),
                        // Deliberately NOT backfilled from the registry, unlike
                        // the activity site. `task_type != 'activity'` guards
                        // the ineligible-activities gate of `claim_task`. So
                        // only its own snapshot gates a workflow task.
                        required_capabilities: required_capabilities.as_ref(),
                        capabilities_from_registry_fallback: false,
                        is_session_member: session_id.is_some(),
                        sticky_worker_id: sticky_worker_id.as_deref(),
                    },
                    &compat_set,
                    &local_build_id,
                ),
                claimant_is_live: claimant_is_live(
                    &live_workers,
                    worker_id.as_deref(),
                    &queue_name,
                    shard_id,
                ),
                state,
                queue_name,
                scheduled_at: scheduled_at.to_jiff(),
                created_at: created_at.map(SqlTimestamp::to_jiff),
                timer_fires_at: timer_fires_at.map(SqlTimestamp::to_jiff),
            }
        },
    );

    // The connection is released before any replay drive: user workflow code is
    // never driven while a pool slot is held (the #612 discipline).
    drop(conn);

    let mut inputs = DiagnosisInputs {
        is_terminal: false,
        is_paused: execution.state == "PAUSED",
        pause_actor: execution.pause_actor.clone(),
        paused_since: execution.paused_at,
        activities,
        external_handoffs,
        children,
        awaited_signals: Vec::new(),
        timers,
        replay_waits: Vec::new(),
        workflow_task,
        // Issue #603: an nd-blocked run stays RUNNING with its workflow task
        // re-pended at a backoff `scheduled_at`, indefinitely. That row shape is
        // an ordinary deferral, so without this recorded fact a permanently
        // wedged run reports `healthy_in_progress`. Terminal executions returned
        // above, and a PAUSED one is answered by the higher-ranked `paused`
        // verdict, so a stamped marker here is always a live block.
        nd_block: execution.nd_blocked_at.map(|blocked_at| NdBlockFacts {
            blocked_at,
            reason: execution.nd_block_reason.clone(),
            block_count: execution.nd_block_count,
        }),
    };

    // ── Awaited-but-unsent signals, only when they could change the answer ──
    let mut wait_set = WAIT_SET_NOT_CONSULTED.to_string();
    let mut wait_set_reason = None;
    let db_verdict = classify_execution(&inputs, now);
    let replay_could_win = matches!(
        db_verdict.as_ref().map(BlockedOn::kind),
        Some("sleeping_timer" | "no_pending_work")
    );
    if replay_could_win {
        // Deadline the whole replay. `build_awaitables_report` inflates
        // offloaded payloads per event (issue #524) OUTSIDE the query timeout.
        // So on a long history with a remote `PayloadStore` it can run for
        // minutes. The degrade path below is the right answer when it does.
        let replay = tokio::time::timeout(
            api_state.query_timeout(),
            build_awaitables_report(api_state, exec_id),
        )
        .await;
        match replay {
            Ok(Ok(report)) => {
                // `build_awaitables_report` can answer `terminal` if the run
                // reached a terminal state between the earlier load and this
                // replay. That is a real TOCTOU. But this response has already
                // committed to a non-terminal verdict. So surface it as an
                // unavailable wait set, not a fourth vocabulary value the
                // contract does not document.
                if report.wait_set == "terminal" {
                    wait_set = "history_only".to_string();
                    wait_set_reason = Some("execution_went_terminal".to_string());
                } else {
                    wait_set = report.wait_set;
                    wait_set_reason = report.wait_set_reason;
                }
                inputs.awaited_signals = report
                    .awaitables
                    .iter()
                    .filter(|a| a.kind == autumn_harvest::awaitables::AwaitableKind::Signal)
                    .filter_map(|a| {
                        a.name.clone().map(|signal_name| AwaitedSignalFacts {
                            signal_name,
                            since: a.since,
                        })
                    })
                    .collect();
                // Every OTHER kind replay can name. Signals have their own,
                // more specific verdict above. The rest leave no row in any
                // side table this endpoint reads, so replay is the ONLY source
                // that can see them. They are a command-less
                // `ctx.await_condition` park, a durable mutex acquire (#691), an
                // admitted update awaiting its handler, and a parked
                // external-workflow operation (#492/#757/#751).
                // If they were dropped, a run legitimately parked on any of
                // them would report the alarming `no_pending_work`/`stalled`.
                //
                // Recorded/command order is deterministic, so taking them in
                // order keeps the verdict stable call to call. The classifier
                // consults them BELOW every side-table cause, so they can only
                // ever replace a false lost-task verdict.
                inputs.replay_waits = report
                    .awaitables
                    .iter()
                    .filter(|a| a.kind != autumn_harvest::awaitables::AwaitableKind::Signal)
                    .map(|a| ReplayWaitFacts {
                        wait_kind: a.kind.as_str().to_string(),
                        name: a.name.clone(),
                        since: a.since,
                    })
                    .collect();
            }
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
                wait_set = "history_only".to_string();
                wait_set_reason = Some("wait_set_unavailable".to_string());
            }
            Err(_elapsed) => {
                tracing::warn!(
                    %exec_id,
                    "diagnose: awaited-signal replay exceeded the query timeout; \
                     serving the database-only verdict"
                );
                wait_set = "history_only".to_string();
                wait_set_reason = Some("wait_set_timed_out".to_string());
            }
        }
    }

    let mut blocked_on = classify_execution(&inputs, now).unwrap_or(BlockedOn::NoPendingWork);
    *decode_outcome =
        decode_outcome.merged(decode_surfaced_activity_error(&mut blocked_on, decoder));
    let health = blocked_on.health();
    let summary = summarize(&blocked_on);
    let contributing_reason_codes = contributing_reasons_for(&inputs.activities, now);

    Ok(WorkflowDiagnoseResponse {
        execution_id: exec_id.to_string(),
        workflow_id: execution.workflow_id,
        workflow_name: execution.workflow_name,
        state: execution.state,
        health,
        blocked_on: Some(blocked_on),
        summary,
        last_event_age_seconds,
        last_event_at,
        terminal_outcome: None,
        contributing_reason_codes,
        wait_set,
        wait_set_reason,
    })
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
/// Delegates to the eligibility explainer's own pure
/// [`task_intrinsic_impediment_reasons`] (issue #611) so this list and
/// `blocked_on` can never drift apart in how an impediment is named.
///
/// A row enters the `phases` map only when
/// [`autumn_harvest::stall_diagnosis::activity_circuit_currently_blocks`]
/// says its breaker still blocks dispatch (issue #1371). An
/// organically-tripped breaker whose cooldown clears by the row's own
/// effective dispatch instant no longer blocks. Its `circuit_open` reason
/// must not appear once the headline verdict stops reporting it.
pub(super) fn contributing_reasons_for(
    activities: &[autumn_harvest::stall_diagnosis::PendingActivityFacts],
    now: jiff::Timestamp,
) -> Vec<String> {
    // Derived from the FACTS, never from the raw in-process snapshot. A phase
    // reaches a fact only when the local breaker is authoritative for that row
    // (`local_circuit_snapshot_is_authoritative`). The raw map would put
    // `circuit_open` next to a `healthy` headline whenever a peer replica
    // could still dispatch the task. That is the same two-surfaces-disagree
    // bug the held-row liveness split fixed below.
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
        // Worker liveness is a property of the fleet, not a claim-time *task*
        // gate, so the shared helper does not model it. But it is the one cause
        // that never self-heals. It is equally real for a claimed row whose
        // fleet has gone (a poison-pill orphan, issue #367).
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
            // `rate_limit_saturated` is already false for a breaker-tracked
            // activity (dispatch-time enforcement, issue #369). So the
            // suppression flag is redundant here, and `false` keeps the two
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
pub(super) fn circuit_cooldown_until(now: jiff::Timestamp, secs: f64) -> Option<jiff::Timestamp> {
    let std_dur = std::time::Duration::try_from_secs_f64(secs).ok()?;
    let delta = jiff::SignedDuration::try_from(std_dur).ok()?;
    now.checked_add(delta).ok()
}

/// The two distinct ways `claim_task`'s rate-limit gate can refuse a key.
///
/// The gate is `EXISTS(bucket WHERE ... >= 1.0)`, which refuses a drained
/// bucket **and** a key with no bucket row at all. Those look identical to the
/// gate but are opposites to an operator: a drained bucket refills on its own,
/// a missing row never does. Collapsing them would put a permanent condition
/// behind a verdict whose summary promises automatic refill.
#[derive(Debug, Default)]
struct RateLimitGateStatus {
    /// Keys whose bucket row exists but is currently below one token.
    /// Transient — it refills.
    saturated: std::collections::HashSet<String>,
    /// Keys with **no bucket row at all**: auto-registration failed, the row
    /// was deleted, or startup skipped it as an invalid config. Permanent —
    /// the gate's `EXISTS` refuses it forever.
    missing: std::collections::HashSet<String>,
}

/// `claim_task`'s rate-limit gate, decomposed, with the *reason* preserved.
///
/// A key this reports as refused is exactly a key the claim query would
/// refuse. The reason is kept, not flattened.
///
/// One query: it asks which rows exist and, for each, whether the canonical
/// refill expression currently admits it. A key absent from the result has no
/// row (`missing`); a key present but not admissible is drained (`saturated`).
async fn rate_limit_gate_status(
    conn: &mut diesel_async::AsyncPgConnection,
    keys: &[String],
) -> Result<RateLimitGateStatus, AutumnError> {
    #[derive(diesel::QueryableByName)]
    struct KeyRow {
        #[diesel(sql_type = diesel::sql_types::Text)]
        key: String,
        #[diesel(sql_type = diesel::sql_types::Bool)]
        admissible: bool,
    }

    if keys.is_empty() {
        return Ok(RateLimitGateStatus::default());
    }
    // Mirrors the gate's own refill expression exactly, so the two can never
    // disagree about whether a present bucket admits a claim. It reuses
    // `queue::effective_available_tokens_expr` (issue #945), not a
    // hand-copied literal. So a live TTL'd operator override is honored here
    // too. Otherwise, after an operator raised or lowered a limit through the
    // pacing-override endpoints, this diagnostic would keep its old answer.
    // That is the diagnostic-vs-gate divergence the doc comment above rules
    // out.
    let effective_tokens = queue::effective_available_tokens_expr("harvest_rate_limit_buckets");
    let rows: Vec<KeyRow> = diesel::sql_query(format!(
        "SELECT key, ({effective_tokens} >= 1.0) AS admissible \
         FROM harvest_rate_limit_buckets \
         WHERE key = ANY($1)"
    ))
    .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(keys)
    .load(conn)
    .await
    .map_err(database_error)?;

    let mut status = RateLimitGateStatus::default();
    let present: std::collections::HashMap<String, bool> =
        rows.into_iter().map(|r| (r.key, r.admissible)).collect();
    for key in keys {
        match present.get(key) {
            // Present and admissible: not an impediment at all.
            Some(true) => {}
            Some(false) => {
                status.saturated.insert(key.clone());
            }
            None => {
                status.missing.insert(key.clone());
            }
        }
    }
    Ok(status)
}

/// `RUNNING` task counts per `(concurrency_key, task_type)`.
///
/// Shaped exactly like `claim_task`'s own cap subquery: `state = 'RUNNING'`
/// and `worker_id IS NOT NULL`, grouped by key *and* task type. So a key this
/// reports as at-cap is exactly a key the claim query would defer.
async fn running_counts_for_concurrency_keys(
    conn: &mut diesel_async::AsyncPgConnection,
    keys: &[String],
) -> Result<std::collections::HashMap<(String, String), i64>, AutumnError> {
    #[derive(diesel::QueryableByName)]
    struct ConcurrencyRow {
        #[diesel(sql_type = diesel::sql_types::Text)]
        key: String,
        #[diesel(sql_type = diesel::sql_types::Text)]
        task_type: String,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        running_count: i64,
    }

    if keys.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let rows: Vec<ConcurrencyRow> = diesel::sql_query(
        "SELECT concurrency_key AS key, task_type, COUNT(*) AS running_count \
         FROM harvest_task_queue \
         WHERE state = 'RUNNING' \
           AND concurrency_key = ANY($1) \
           AND worker_id IS NOT NULL \
         GROUP BY concurrency_key, task_type",
    )
    .bind::<diesel::sql_types::Array<diesel::sql_types::Text>, _>(keys)
    .load(conn)
    .await
    .map_err(database_error)?;
    Ok(rows
        .into_iter()
        .map(|r| ((r.key, r.task_type), r.running_count))
        .collect())
}

/// `GET /workflows/{id}/diagnose` — why is this execution not progressing?
///
/// Per-execution stall diagnosis (issue #809): the root-cause complement to
/// issue #486's fleet-wide "which runs look stalled?" discovery. Returns one
/// triage `health` verdict plus a discriminated `blocked_on` cause. It
/// correlates pending work with per-queue worker liveness, circuit-breaker
/// phase, rate-limit and concurrency saturation, operator queue pauses, and
/// task-queue retry timing. That is the four-endpoint correlation an operator
/// does by hand today.
///
/// Admin-gated, matching the eligibility and `/awaitables` triage endpoints.
/// The response names queue, bucket and concurrency keys, which can embed
/// tenant identifiers, and the fleet's worker-coverage state.
///
/// Read-only: appends no events, mutates no task-queue row, adds no migration.
pub(super) async fn get_workflow_diagnose(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> Result<Json<WorkflowDiagnoseResponse>, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    // Read-path payload decoding (issue #608). This report is payload-free
    // EXCEPT for the task row's `error` text. `/stack` already decodes it for
    // its own `last_failure`. Without this, an admin would see plaintext there
    // and a ciphertext envelope here, for the same column of the same row.
    let decoder = read_path_decoder(&api_state, extension_session(maybe_session)).await;
    let mut outcome = LossyDecodeOutcome::default();
    let report =
        build_diagnosis_report(&api_state, exec_id, decoder.as_ref(), &mut outcome).await?;
    if decoder.is_some() {
        // No live connection is held here — `build_diagnosis_report` drops its
        // own before returning — so the pool-acquiring branch is safe.
        audit_decoded_read(
            &api_state,
            None,
            &headers,
            TARGET_WORKFLOW,
            Some(&exec_id.to_string()),
            "GET /workflows/{id}/diagnose",
            // The row's own residence, not the id's origin (issue #1317).
            resolve_shard_best_effort(&api_state, exec_id).await,
            outcome,
            None,
        )
        .await;
    }
    Ok(Json(report))
}
