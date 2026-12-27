//! The workflow diagnosis route and its eligibility checks.
//!
//! This module reads the Postgres facts of one run and answers the worker
//! questions from the worker table. The neutral [`finish`] builds the verdict.

use super::awaitables::build_awaitables_report;
use super::db_access::{db_conn_for_execution, load_execution, resolve_shard_best_effort};
use super::decode::{audit_decoded_read, extension_session, read_path_decoder};
use super::errors::map_error;
use super::list_filters::MAX_EXTERNAL_HANDOFF_LIMIT;
use super::parsing::parse_execution_id;
use super::state::HarvestApiState;
use super::workflow_detail::is_terminal_state;
use crate::diagnose_core::WorkflowDiagnoseResponse;
use crate::diagnose_core::{
    DiagnoseBreakers, DiagnoseRun, DiagnoseSnapshot, DiagnoseTask, DiagnoseWorkflowTask, Liveness,
    RateLimitGateStatus, TaskLiveness, WorkflowTaskLiveness, concurrency_keys_to_read, finish,
    local_circuit_snapshot_is_authoritative, rate_limit_keys_to_read,
};
use autumn_harvest::audit::TARGET_WORKFLOW;
use autumn_harvest::error::{HarvestError, database_error};
use autumn_harvest::external_task;
use autumn_harvest::payload_codec::{LossyDecodeOutcome, PayloadCodecs};
use autumn_harvest::queue;
use autumn_harvest::schema::{
    harvest_events, harvest_task_queue, harvest_task_queue_ext, harvest_timers,
    harvest_workflow_executions,
};
use autumn_harvest::stall_diagnosis::{
    ExternalHandoffFacts, NdBlockFacts, PendingChildFacts, PendingTimerFacts,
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

// ── Per-execution stall diagnosis ────────────────────────────

/// The column tuple [`build_diagnosis_report`]'s narrow task projection loads.
///
/// Deliberately not `TaskQueueItem`: that model carries five jsonb payload
/// columns this report never touches. Loading them on a wide fan-out of large
/// activity inputs would move hundreds of megabytes to answer a triage
/// question.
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
    // `harvest_task_queue.created_at` is `Nullable<Timestamptz>`, because pre-upgrade rows have
    // none. This stays `Option` for that reason, even though every current write sets it.
    Option<SqlTimestamp>, // created_at
    // The timer-provenance marker `is_the_missed_timer_wake` checks. `scheduled_at` alone can stop
    // proving ownership: a queue-pause resume credit, an orphan reclaim, or a capability-miss
    // release can each drift it.
    Option<SqlTimestamp>, // timer_fires_at
);

/// The claim-time requirements of one task row.
///
/// Bundled so [`task_has_eligible_worker`] can mirror `claim_task`'s predicate
/// dimension-for-dimension without an unreadable positional argument list.
#[derive(Default, Clone, Copy)]
pub(super) struct TaskClaimRequirements<'a> {
    pub(super) queue_name: &'a str,
    /// Build routing.
    pub(super) required_build_id: Option<&'a str>,
    /// Capability requirements.
    pub(super) required_capabilities: Option<&'a serde_json::Value>,
    /// `true` when `required_capabilities` came from **this process's** registry
    /// rather than the row's own snapshot, so it describes only workers running
    /// this build. See [`registry_fallback_binds`].
    pub(super) capabilities_from_registry_fallback: bool,
    /// Worker sessions: the row belongs to a session, so it is claimable ONLY by the host in
    /// `sticky_worker_id`, with no expiry.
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
/// This therefore reuses the canonical predicate verbatim (which admits `Active` OR `Draining`),
/// deliberately NOT the Active-only [`worker_can_claim_now`] that answers claim eligibility for
/// PENDING rows.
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
/// Deliberately stricter than [`crate::queue_coverage::worker_covers_queue`]. That predicate counts
/// `Active` **or** `Draining`. It is the right answer to the deploy-oriented "is anything still
/// attached to this queue?". It is the wrong answer to "can anything claim this row?".
/// `Worker::run` leaves `run_poll_loop` **before** it transitions to `Draining`, and then only
/// waits for in-flight work. So a draining worker claims no new task for the whole drain window. A
/// long drain would otherwise read as healthy progress on a queue nothing can pick up.
///
/// Queue/shard coverage itself still goes through the canonical predicate. So this surface and `GET
/// /admin/queue-coverage` can never disagree about what a worker is attached to. Only the liveness
/// half is narrowed.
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
/// When the snapshot is **absent** the gate is NOT skipped. `claim_task` rejects any worker whose
/// `ineligible_activities` list contains this row's `activity_name`. That list is computed **on
/// each worker**, from **that worker's own** registry (`Worker::new`). Reading an absent snapshot
/// as "no requirements" would report `healthy_in_progress` for a task no live worker can claim. But
/// the local registry describes only the build of *this* process. So the fallback is per-worker
/// evidence, and callers must consult [`registry_fallback_binds`] before rejecting anyone on it.
///
/// Mirrors `queue::apply_activity_requirements` (the shard-health coverage backfill) and the
/// eligibility explainer's own resolution, so all three surfaces answer the capability question
/// identically.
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
/// lacks. Rejecting it on the local requirement would produce a false
/// `activity_no_worker` -- the flagship stall verdict, and the worst error a
/// triage tool can make.
///
/// Build identity is the only fleet-visible evidence of a shared build, so
/// equality of the advertised `build_id` is the discriminator. Two consequences
/// are deliberate:
///
/// - A deployment that configures **no** build ids has `""` everywhere. Build
///   routing is opt-in and off by default. So every worker compares equal and
///   the fallback always binds. Such a deployment has no build signal at all,
///   which is a consequence of not configuring one.
/// - The local build can be **unknown**: an API-only replica, or a co-located
///   worker that has not registered its row yet. It then resolves to `""`. So
///   the fallback binds for workers that also advertise no build (the
///   no-build-routing case above) and not for any worker that does. A
///   deployment that advertises builds therefore never has an unidentified
///   replica reject a worker on a requirement it cannot attribute.
///
/// The residual: a rolling deploy in a deployment with **no** build ids is invisible here. So the
/// false positive this guards against can still occur there. Configuring `WorkerConfig::build_id`
/// is what makes a build skew observable at all.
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
/// An **ordinary sticky lease**. Its claim clause is `sticky_worker_id IS NULL OR sticky_worker_id
/// = $1 OR sticky_until IS NULL OR sticky_until <= NOW()`. So it releases to the whole fleet the
/// moment `sticky_until` passes. A dead owner makes the row unclaimable only until that instant.
/// Reporting a self-healing, seconds-long condition as `activity_no_worker`/`stalled` would be a
/// false positive on the flagship verdict. That is the worst outcome for a triage tool. So an
/// unexpired lease is ignored and the transient over-optimism is accepted. A **session** pin has no
/// such expiry, which is exactly why it IS modelled. `GET /admin/queues/{queue}/eligibility`
/// remains the per-worker surface that reports `sticky_owned_by_other_worker`.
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

/// Is `local_build_id` shared by every worker in `eligible_ids`?
///
/// This check reuses [`registry_fallback_binds`] from the capability-registry fallback. Like that
/// fallback, the circuit-tracked-activity set is a compile-time `#[activity(circuit_breaker =
/// ...)]` declaration. It is identical across every worker on the SAME build, but can differ on
/// another. So a local registry fact about an activity (tracked or not) holds for every eligible
/// worker only when none can run a different build.
///
/// `worker_build_ids` maps worker id -> advertised build id. The caller builds it ONCE from the
/// same `workers` slice that [`eligible_worker_ids`] already scanned to produce `eligible_ids`. So
/// a worker's build lookup here is an O(1) map hit. A second O(workers) linear scan per eligible id
/// would make a wide fan-out with many eligible workers quadratic in fleet size.
///
/// Vacuously `true` for an empty `eligible_ids`. With no candidate worker, there is no OTHER build
/// the local fact could disagree with. So the "every worker agrees" claim holds trivially. That is
/// the standard reading of a universally-quantified statement over an empty set. This matters for a
/// reason distinct from the headline verdict. There, `activity_no_worker` outranks the rate-limit
/// verdicts regardless. But `contributing_reason_codes` is a union of every impediment, not just
/// the winner. A `rate_limit_exhausted` fact stays true even while no worker exists yet to be
/// refused. The bucket is still what would refuse a worker the moment one appears. Returning
/// `false` here would silently drop that fact from the union. The only cause would be a failed
/// worker-liveness check unrelated to build agreement.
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

/// May `claim_task`'s rate-limit bucket be consulted as THE answer for this task?
///
/// A circuit-breaker-tracked activity enforces its rate limit at DISPATCH rather than at claim. So
/// `locally_tracked`, read from THIS process's own registry, decides whether the bucket is even a
/// claim-time impediment. But that registry is in-process, exactly like the breaker phase itself
/// ([`local_circuit_snapshot_is_authoritative`]). During a rolling deploy an eligible peer on a
/// DIFFERENT build may declare the breaker differently. No cross-process registry settles which of
/// them is right (`CircuitBreakerRegistry` has no table backing it).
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

/// The worker model of a Postgres deployment.
///
/// It answers each worker question of a row from the worker table, the build
/// compatibility set and the registry of this process. It computes the set of
/// eligible workers once per row.
struct PgLiveness<'a> {
    /// The potentially-live workers, read once per report.
    workers: &'a [WorkerRow],
    /// Worker id -> advertised build id, built ONCE for the `rate_limit_gate_applies` call of
    /// every task. It replaces a re-scan of `workers` per eligible id per task. See
    /// `every_eligible_worker_is_on_the_local_build`.
    worker_build_ids: std::collections::HashMap<&'a str, &'a str>,
    /// Cross-build declarations of the fleet.
    compat_set: autumn_harvest::build_routing::BuildCompatibilitySet,
    /// This process's build identity, read from the co-located worker's own
    /// advertised row. It scopes the registry capability fallback. A
    /// requirement recovered from THIS registry describes only workers running
    /// THIS build, and `claim_task` asks each worker's own registry instead
    /// (see [`registry_fallback_binds`]). Empty for an API-only replica.
    local_build_id: String,
    /// This process's own worker, when one is co-located. The breaker registry
    /// belongs to exactly this worker. So its phase is only ever the answer
    /// for a task nothing else could claim; see
    /// `local_circuit_snapshot_is_authoritative`. `None` on an API-only
    /// replica: nothing drives that registry, so it describes no dispatcher.
    local_worker_id: Option<String>,
    /// Registered capability requirements, keyed by activity name. See
    /// [`resolve_required_capabilities`].
    activity_requirements: std::collections::HashMap<String, serde_json::Value>,
    /// The row's OWN recorded shard, not `exec_id.shard()`. A pre-sharding (or
    /// `ExecutionId::new()`) id carries the `ShardId::UNENCODED` sentinel
    /// (0xFFFF), which the router resolves to the default shard. But a worker
    /// registers `shard_assignments` with its real shard number. So a
    /// comparison against the raw sentinel would match no worker. It would
    /// report a false `activity_no_worker` for a perfectly covered queue.
    /// `harvest_workflow_executions.shard_id` is the same value the worker
    /// itself is registered against, so the two always agree.
    shard_id: i32,
}

impl<'a> PgLiveness<'a> {
    /// The worker model over `workers`.
    fn new(
        workers: &'a [WorkerRow],
        compat_set: autumn_harvest::build_routing::BuildCompatibilitySet,
        local_worker_id: Option<String>,
        activity_requirements: std::collections::HashMap<String, serde_json::Value>,
        shard_id: i32,
    ) -> Self {
        let local_build_id = local_build_id_from_workers(workers, local_worker_id.as_deref());
        let worker_build_ids = workers
            .iter()
            .map(|w| (w.worker.worker_id.as_str(), w.worker.build_id.as_str()))
            .collect();
        Self {
            workers,
            worker_build_ids,
            compat_set,
            local_build_id,
            local_worker_id,
            activity_requirements,
            shard_id,
        }
    }
}

impl Liveness for PgLiveness<'_> {
    fn activity(&self, t: &DiagnoseTask, locally_tracked: bool) -> TaskLiveness {
        // WHICH workers could claim this row. Computed once: it answers
        // both "is anything alive for this task?" and "is the local
        // in-process breaker the one that will actually gate its dispatch?".
        let capabilities = resolve_required_capabilities(
            t.required_capabilities.as_ref(),
            t.activity_name.as_deref(),
            &self.activity_requirements,
        );
        let eligible_ids = eligible_worker_ids(
            self.workers,
            self.shard_id,
            TaskClaimRequirements {
                queue_name: &t.queue_name,
                required_build_id: t.required_build_id.as_deref(),
                required_capabilities: capabilities.requirements,
                capabilities_from_registry_fallback: capabilities.from_registry_fallback,
                is_session_member: t.session_id.is_some(),
                sticky_worker_id: t.sticky_worker_id.as_deref(),
            },
            &self.compat_set,
            &self.local_build_id,
        );
        TaskLiveness {
            has_live_worker: !eligible_ids.is_empty(),
            claimant_is_live: claimant_is_live(
                self.workers,
                t.worker_id.as_deref(),
                &t.queue_name,
                self.shard_id,
            ),
            local_breaker_authoritative: local_circuit_snapshot_is_authoritative(
                &eligible_ids,
                self.local_worker_id.as_deref(),
            ),
            // Computed per task, because eligibility, and so build agreement, is per task.
            rate_limit_gate_applies: rate_limit_gate_applies(
                locally_tracked,
                &eligible_ids,
                &self.worker_build_ids,
                &self.local_build_id,
            ),
        }
    }

    fn workflow_task(&self, task: &DiagnoseWorkflowTask) -> WorkflowTaskLiveness {
        WorkflowTaskLiveness {
            has_live_worker: task_has_eligible_worker(
                self.workers,
                self.shard_id,
                TaskClaimRequirements {
                    queue_name: &task.queue_name,
                    required_build_id: task.required_build_id.as_deref(),
                    // Deliberately NOT backfilled from the registry, unlike
                    // the activity site. `task_type != 'activity'` guards
                    // the ineligible-activities gate of `claim_task`. So
                    // only its own snapshot gates a workflow task.
                    required_capabilities: task.required_capabilities.as_ref(),
                    capabilities_from_registry_fallback: false,
                    is_session_member: task.session_id.is_some(),
                    sticky_worker_id: task.sticky_worker_id.as_deref(),
                },
                &self.compat_set,
                &self.local_build_id,
            ),
            claimant_is_live: claimant_is_live(
                self.workers,
                task.worker_id.as_deref(),
                &task.queue_name,
                self.shard_id,
            ),
        }
    }
}

/// Builds the stall-diagnosis report for one execution.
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
/// This function reads them into a [`DiagnoseSnapshot`]. [`PgLiveness`]
/// answers the worker questions. The neutral [`finish`] collapses them, through
/// the pure [`autumn_harvest::stall_diagnosis::classify_execution`], into one
/// verdict.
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
/// [`finish`] drives [`build_awaitables_report`] only when the database facts
/// cannot decide the verdict. Its doc gives the argument.
///
/// ## Payload-free
///
/// Names, ids, timestamps, queue/bucket keys and the task row's own error text only. It never
/// carries an activity input, signal payload or activity output. The one exception is the task
/// row's `error` text surfaced as `ActivityRetrying.last_error`. It IS routed through read-path
/// payload decoding, exactly as `/stack` routes the same column for its own `last_failure`.
/// Otherwise an admin would read plaintext there and a ciphertext envelope here for the same column
/// of the same row.
#[allow(clippy::too_many_lines)]
pub async fn build_diagnosis_report(
    api_state: &HarvestApiState,
    exec_id: ExecutionId,
    decoder: Option<&PayloadCodecs>,
    decode_outcome: &mut LossyDecodeOutcome,
) -> Result<WorkflowDiagnoseResponse, AutumnError> {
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

    // This instant is reported, never compared. It backs only `last_event_age_seconds` below, and
    // the same field on the terminal early return -- a display metric, not a deadline check. It may
    // therefore run slightly ahead of `now`, captured further down. `now` is the single instant
    // every deadline, age and backoff COMPARISON in this response is judged against.
    let report_started_at = jiff::Timestamp::now();

    let last_event_at: Option<jiff::Timestamp> = harvest_events::table
        .filter(harvest_events::workflow_exec_id.eq(exec_uuid))
        .select(diesel::dsl::max(harvest_events::timestamp))
        .first::<Option<SqlTimestamp>>(&mut conn)
        .await
        .map_err(database_error)?
        .map(SqlTimestamp::to_jiff);

    let shard_id = execution.shard_id;
    let mut snapshot = DiagnoseSnapshot::new(
        DiagnoseRun {
            execution_id: exec_id.to_string(),
            workflow_id: execution.workflow_id,
            workflow_name: execution.workflow_name,
            state: execution.state,
            error: execution.error,
            completed_at: execution.completed_at,
            pause_actor: execution.pause_actor,
            paused_at: execution.paused_at,
            nd_block: execution.nd_blocked_at.map(|blocked_at| NdBlockFacts {
                blocked_at,
                reason: execution.nd_block_reason,
                block_count: execution.nd_block_count,
            }),
        },
        report_started_at,
        last_event_at,
    );
    let replay = || build_awaitables_report(api_state, exec_id);

    if is_terminal_state(&snapshot.run.state) {
        // A terminal run reads no other fact, so no worker answers it.
        let idle = PgLiveness::new(
            &[],
            autumn_harvest::build_routing::BuildCompatibilitySet::new(),
            None,
            std::collections::HashMap::new(),
            shard_id,
        );
        return Ok(finish(
            snapshot,
            &idle,
            replay,
            api_state.query_timeout(),
            decoder,
            decode_outcome,
        )
        .await);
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
            // Worker sessions: the claim predicate admits a session member ONLY from
            // `sticky_worker_id`, with no expiry. So a session whose host is gone is a permanent
            // stall.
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
    snapshot.tasks = task_rows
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
                // Postgres parks no row. A capability miss releases the claim instead.
                parked: false,
                remote: false,
            },
        )
        .collect();

    // The run's OWN workflow task row. A non-terminal run always has exactly one. It is the only
    // place where three states are visible. The handler can be EXECUTING right now (`worker_id`
    // held). The decision cycle can be AWAITING DISPATCH (`PENDING`). Or the row can be genuinely
    // PARKED, the lost-task shape. Without it, a run whose handler is mid-flight falls through
    // every category below. It then reports the alarming `no_pending_work`/`stalled`. The canonical
    // case is a long local activity, which schedules no queue row at all.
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
            // The provenance fingerprint `wake_source_repended_this_row` reads to settle what a
            // coincidental timer-`fires_at` match cannot.
            harvest_task_queue::created_at,
            // Survives a `scheduled_at` drift that `created_at` alone cannot explain (a queue-pause
            // resume credit, an orphan reclaim, a capability-miss release).
            harvest_task_queue::timer_fires_at,
        ))
        .first::<WorkflowTaskRow>(&mut conn)
        .await
        .optional()
        .map_err(database_error)?;
    snapshot.workflow_task = workflow_task_row.map(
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
        )| DiagnoseWorkflowTask {
            state,
            worker_id,
            queue_name,
            scheduled_at: scheduled_at.to_jiff(),
            required_build_id,
            required_capabilities,
            session_id,
            sticky_worker_id,
            created_at: created_at.map(SqlTimestamp::to_jiff),
            timer_fires_at: timer_fires_at.map(SqlTimestamp::to_jiff),
            // A queue hold holds the workflow tasks of the queue too.
            held_by_queue_pause: true,
        },
    );

    // ── Infra state for those rows (only what they actually reference) ──────

    // Circuit-breaker phases. `list()` prunes each breaker's rolling window and reads its phase but
    // NEVER transitions it; only dispatch drives Open→HalfOpen. So consulting it here cannot
    // perturb enforcement. A cooled-down breaker therefore still reads "open" until a real probe is
    // admitted — a deliberate, documented read-only conservatism.
    //
    // `now` is captured here, back-to-back with the `list()` call below, not at the top of the
    // function. `time_until_probe_secs` on the snapshot is a duration measured from THIS instant,
    // so `cooldown_until` (derived from it in `finish`) and `now` are always mutually consistent.
    //
    // Every comparison this response makes against `cooldown_until` -- both `classify_execution`
    // calls in `finish` included -- MUST use this same `now`, never an earlier one. For an
    // ALREADY-CLEARED breaker (`time_until_probe_secs == 0.0`), `cooldown_until` is exactly this
    // instant. An earlier `now` always precedes it, so the "already cleared" comparison could never
    // succeed.
    snapshot.now = jiff::Timestamp::now();
    snapshot.breakers =
        api_state
            .runtime()
            .ok()
            .map_or_else(DiagnoseBreakers::default, |runtime| {
                let breakers = runtime.registry().circuit_breakers();
                let tracked = breakers.tracked_activity_names().to_vec();
                let phases = breakers
                    .list(std::time::Instant::now())
                    .into_iter()
                    .map(|snap| (snap.activity_name.clone(), snap))
                    .collect();
                DiagnoseBreakers { phases, tracked }
            });

    // This process's own worker, when one is co-located. See `PgLiveness::local_worker_id`.
    let local_worker_id: Option<String> = api_state
        .runtime()
        .ok()
        .and_then(|runtime| runtime.worker_id);

    // Registered capability requirements, keyed by activity name. Needed because a legacy or
    // manually enqueued row can carry NULL `required_capabilities` while `claim_task`'s
    // ineligible-activities gate still enforces the registered handler's `requires` -- see
    // `effective_required_capabilities`. Empty when no runtime is installed, which degrades to the
    // snapshot-only answer rather than fabricating a stall.
    let activity_requirements: std::collections::HashMap<String, serde_json::Value> = api_state
        .runtime()
        .ok()
        .map(|runtime| runtime.registry().activity_requirements_json())
        .unwrap_or_default();

    // Rate-limit saturation. A circuit-breaker-tracked activity enforces its rate limit at DISPATCH
    // rather than at claim. So its bucket is never a claim-time impediment for it.
    // `rate_limit_gate_applies` short-circuits to `false` on `locally_tracked` alone, with no build
    // check. So a locally-tracked activity's key never surfaces, whatever the builds of its
    // eligible workers. Filtering it out here therefore loses no coverage. It also avoids sending a
    // large, unfiltered fan-out of dynamic bucket keys to Postgres, for lookups that the per-task
    // gate discards unconditionally anyway. Only the OTHER direction depends on a peer's build:
    // untracked here, but possibly tracked on an eligible peer's different build. That is a
    // per-task question, resolved once eligibility is known in `finish`. That activity's key IS
    // still included here.
    let rate_limit_keys = rate_limit_keys_to_read(&snapshot.tasks, &snapshot.breakers);
    snapshot.rate_limit_gate = rate_limit_gate_status(&mut conn, &rate_limit_keys).await?;

    // Per-key concurrency, counted exactly as `claim_task` counts it: scoped by
    // (concurrency_key, task_type) over RUNNING rows with a worker.
    let concurrency_keys = concurrency_keys_to_read(&snapshot.tasks);
    snapshot.running_by_key =
        running_counts_for_concurrency_keys(&mut conn, &concurrency_keys).await?;

    // Operator queue pauses. Propagates on failure rather than defaulting to "nothing is held".
    // This endpoint exists to answer "why is nothing happening?". Swallowing the read would answer
    // it with a confident, wrong "nothing is holding this queue".
    snapshot.paused_queues = autumn_harvest::queue_pause::paused_queue_names(&mut conn)
        .await
        .map_err(map_error)?
        .into_iter()
        .collect();

    // Operator ACTIVITY pauses, the per-activity-type sibling of the read above. Load-bearing for
    // the same reason. `claim_task`'s `paused_activities` anti-join rejects a held activity type on
    // EVERY queue on the shard. Without this, a paused activity on a well-covered queue would fall
    // through to `healthy_in_progress`, a confident wrong answer. Deliberately unfiltered by queue,
    // matching that CTE.
    snapshot.paused_activities = autumn_harvest::activity_pause::paused_activity_names(&mut conn)
        .await
        .map_err(map_error)?
        .into_iter()
        .collect();

    // Worker eligibility inputs. Queue coverage goes through the SAME predicate `GET
    // /admin/queue-coverage` uses. So the two surfaces can never disagree about whether a queue has
    // a live poller. But coverage alone is NOT the claim predicate. `task_has_eligible_worker` also
    // applies each row's own `required_build_id` and `required_capabilities` against the SAME
    // worker. So a task no live poller can claim is reported as a stall, not as healthy progress.
    //
    // Evaluated for EVERY loaded row, not just the PENDING ones. A claimed (`RUNNING`) row also
    // needs a truthful liveness answer: if its fleet is gone, it is an orphan, not healthy work.
    // Includes the workflow task's OWN row. Its liveness answer separates "about to be claimed"
    // from the workflow-task analogue of the flagship no-live-worker stall.
    let (live_workers, compat_set) =
        if snapshot.tasks.is_empty() && snapshot.workflow_task.is_none() {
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
            // Cross-build declarations: a worker on a NEWER build that declared itself compatible
            // still covers a task assigned an older build. On load failure fall back to an empty
            // set. Exact-match and legacy-worker rules still apply, exactly as the stranded-work
            // sampler degrades.
            let compat = autumn_harvest::build_routing::load_compat_set(&mut conn)
                .await
                .unwrap_or_default();
            (workers, compat)
        };

    // ── The remaining database-observable categories ───────────────────────
    let handoff_filters = external_task::ExternalHandoffFilters {
        states: vec!["PENDING".to_string()],
        execution_id: Some(exec_id),
        limit: MAX_EXTERNAL_HANDOFF_LIMIT,
        ..external_task::ExternalHandoffFilters::default()
    };
    snapshot.external_handoffs = external_task::list_external_handoffs(&mut conn, &handoff_filters)
        .await
        .map_err(map_error)?
        .into_iter()
        .map(|row| ExternalHandoffFacts {
            token: row.token.to_string(),
            activity_name: Some(row.activity_name),
        })
        .collect();

    // AWAITED children only. A DETACHED child keeps `parent_id` but carries a non-null
    // `parent_close_policy`. The engine uses exactly that discriminator (`worker.rs`'s
    // `is_detached_child`): such a child does NOT wake its parent on completion or failure. So the
    // parent is never waiting on a fire-and-forget child. Counting it would report a healthy
    // `pending_child` for a parent genuinely parked elsewhere. That masks an awaited signal or
    // condition, which only the replay drive, ranked BELOW children, can see. It even masks a lost
    // workflow task as healthy for as long as the detached child runs.
    snapshot.children = harvest_workflow_executions::table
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

    snapshot.timers = harvest_timers::table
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

    // The connection is released before any replay drive: user workflow code is never driven while
    // a pool slot is held (the pool-slot discipline).
    drop(conn);

    let liveness = PgLiveness::new(
        &live_workers,
        compat_set,
        local_worker_id,
        activity_requirements,
        shard_id,
    );
    Ok(finish(
        snapshot,
        &liveness,
        replay,
        api_state.query_timeout(),
        decoder,
        decode_outcome,
    )
    .await)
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
    // Mirrors the gate's own refill expression exactly, so the two can never disagree about whether
    // a present bucket admits a claim. It reuses `queue::effective_available_tokens_expr`, not a
    // hand-copied literal. So a live TTL'd operator override is honored here too. Otherwise, after
    // an operator raised or lowered a limit through the pacing-override endpoints, this diagnostic
    // would keep its old answer. That is the diagnostic-vs-gate divergence the doc comment above
    // rules out.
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
/// Per-execution stall diagnosis: the root-cause complement to the fleet-wide "which runs look
/// stalled?" discovery. Returns one triage `health` verdict plus a discriminated `blocked_on`
/// cause. It correlates pending work with per-queue worker liveness, circuit-breaker phase,
/// rate-limit and concurrency saturation, operator queue pauses, and task-queue retry timing. An
/// operator would otherwise do that four-endpoint correlation by hand.
///
/// Admin-gated, matching the eligibility and `/awaitables` triage endpoints. The response names
/// queue, bucket and concurrency keys, which can embed tenant identifiers, and the fleet's
/// worker-coverage state.
///
/// Read-only: appends no events, mutates no task-queue row, adds no migration.
pub(super) async fn get_workflow_diagnose(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    maybe_session: Option<Extension<Session>>,
) -> Result<Json<WorkflowDiagnoseResponse>, AutumnError> {
    let exec_id = parse_execution_id(&id)?;
    // Read-path payload decoding. This report is payload-free EXCEPT for the task row's `error`
    // text. `/stack` already decodes it for its own `last_failure`. Without this, an admin would
    // see plaintext there and a ciphertext envelope here, for the same column of the same row.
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
            // The row's own residence, not the id's origin.
            resolve_shard_best_effort(&api_state, exec_id).await,
            outcome,
            None,
        )
        .await;
    }
    Ok(Json(report))
}
