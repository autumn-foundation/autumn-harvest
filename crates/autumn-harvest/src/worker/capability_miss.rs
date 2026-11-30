//! Capability-miss decisions: budgets, backoff, fleet evidence and resolution.

use super::registry::HandlerRegistry;
use super::strikes::count_to_attempt;
use crate::context::WorkflowCommand;
use crate::executor::WorkflowOutcome;
use crate::models::TaskQueueItem;
use crate::queue;
use diesel_async::AsyncPgConnection;
use std::time::Duration;

/// Stable, greppable prefix on the terminal error recorded when a task is
/// escalated after exhausting its capability-miss redelivery budget (issue
/// #804).
///
/// Operators alert on this string to tell "no live worker in the fleet has
/// this handler" apart from an ordinary application failure.
pub const NO_CAPABLE_WORKER_PREFIX: &str = "no_capable_worker:";

/// Base delay before the first capability-miss redelivery (issue #804).
const CAPABILITY_MISS_BACKOFF_BASE_SECS: u64 = 1;

/// Ceiling on the capability-miss redelivery delay (issue #804).
///
/// Much smaller than the ND-block cap (300s) on purpose. A capability miss
/// should resolve within one rolling-deploy pod flip. Every second of backoff
/// adds latency to a task that a live peer could already run.
const CAPABILITY_MISS_BACKOFF_CAP_SECS: u64 = 30;

/// Which claim-time handler lookup missed.
///
/// This names the *handler kind*. It feeds the escalation reason string and
/// the structured log line. It is NOT the metric label. The `task_type` label
/// carries the owning task row's own kind, bounded by the DB CHECK
/// constraint. That kind differs here for a local-activity or
/// activity-scheduling miss, because both are raised while a workflow task is
/// processed (issue #804).
///
/// Exactly two values, ever — `task_type` on
/// [`crate::telemetry::METRIC_TASK_CAPABILITY_MISS`] must stay bounded per
/// ADR-0001 §7. The *name* of the missing handler is deliberately never a
/// label: it is read from the database and is not bounded by this worker's
/// registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapabilityMissKind {
    /// A workflow task whose `workflow_name` is not in this worker's registry.
    Workflow,
    /// An activity task whose `activity_name` is not in this worker's registry.
    Activity,
}

impl CapabilityMissKind {
    /// The bounded metric-label value for this kind.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Workflow => "workflow",
            Self::Activity => "activity",
        }
    }
}

/// What to do with a claimed task this worker has no handler for (issue #804).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapabilityMissAction {
    /// Release the claim back to `PENDING` so a capable peer can claim it.
    Release,
    /// The redelivery budget is exhausted — fall through to the existing
    /// terminal-failure path with a `no_capable_worker:` reason.
    Escalate,
}

/// Multiplier turning the distinct-worker budget into an **absolute** ceiling on
/// total capability-miss releases for one task (issue #804).
///
/// The primary bound counts *distinct* incapable workers. That stops a single
/// worker from consuming the whole budget by winning the claim race again and
/// again. But a fleet smaller than the budget can never grow the distinct set
/// past its own size. So the distinct bound alone would let a lone incapable
/// worker bounce a task forever, against the AC3 rule "release is bounded".
/// This multiplier supplies that termination guarantee.
///
/// It is generous on purpose. To reach it *while a capable peer is live*, that
/// peer must lose the claim race `budget * MULTIPLIER` consecutive times. That
/// is 2⁻⁵⁰ for the default budget against an even two-worker split. So it
/// practically never fires when a capable worker exists. A genuinely
/// capability-less fleet still terminates in bounded time, at the 30 s backoff
/// cap, and does not bounce forever.
pub const CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER: i32 = 10;

/// How long a worker may go without a heartbeat before the fleet treats it as
/// dead.
///
/// `2 × heartbeat_interval`, with a 1 s floor for sub-second intervals and a
/// one-year cap so an absurd configured interval cannot overflow the
/// `jiff::SignedDuration` arithmetic downstream. The doubling happens *before*
/// rounding to whole seconds so a fractional interval (e.g. 1500 ms → 3 s, not
/// 2 s) keeps the documented window.
///
/// Extracted so the three subsystems that ask "is this worker alive?" cannot
/// drift apart on the answer. They are the poison-pill orphan reclaimer (#367),
/// the broken-worker-session scanner (#606), and the capability-miss fleet
/// lookup (#804).
#[must_use]
pub fn worker_stale_secs(heartbeat_interval: Duration) -> i64 {
    let doubled = heartbeat_interval.saturating_mul(2);
    i64::try_from(doubled.as_secs())
        .unwrap_or(crate::poison_pill::MAX_WORKER_STALE_SECS)
        .saturating_add(i64::from(doubled.subsec_nanos() > 0))
        .clamp(1, crate::poison_pill::MAX_WORKER_STALE_SECS)
}

/// The slowest `worker_heartbeat_interval` a peer may be configured with and
/// still be seen as alive by another worker's capability-miss fleet lookup
/// (issue #804).
///
/// This is a *fleet-wide* contract, not a per-worker one. It exists because
/// nothing in `harvest_workers` records a worker's own cadence. A reader
/// has only `last_heartbeat_at`. So it cannot ask "is this row fresh *for the
/// worker that wrote it*". Naming the ceiling lets a single window be safe for
/// every peer. [`crate::builder::HarvestBuilder::try_build`] warns a worker
/// configured past it, so the assumption is visible, not silent.
pub const MAX_SUPPORTED_HEARTBEAT_INTERVAL_FOR_FLEET_LIVENESS: Duration = Duration::from_secs(60);

/// Floor on the liveness window used by the capability-miss fleet lookup
/// (issue #804).
///
/// [`worker_stale_secs`] answers "is a worker alive?" from the configured
/// cadence of *this* worker. That is correct for the two subsystems that ask it
/// about **themselves and their own tasks**. The poison-pill reclaimer (#367)
/// and the broken-session scanner (#606) both compare a window they chose
/// against rows they may judge. The capability-miss lookup asks a different
/// question: could some **other** worker still run this? There, the window of
/// the claimant would judge every peer by the cadence of the claimant. A worker
/// that heartbeats every second queries a two-second window. It then drops a
/// live peer on the **default** five-second cadence. That is a default-config
/// hazard, not an exotic one. With that peer gone, the narrowed fleet holds
/// only the incapable claimant. [`fleet_capability_evidence`] then reports
/// [`FleetCapabilityEvidence::AllLiveWorkersMissed`]. The configured-total
/// bound then terminally fails the execution while a capable peer is polling
/// the queue.
///
/// The floor is `2 ×` [`MAX_SUPPORTED_HEARTBEAT_INTERVAL_FOR_FLEET_LIVENESS`].
/// So it covers any peer at or under the supported cadence, whatever the
/// claimant's own interval. It is applied with `max` and does not replace the
/// computed window. The result is never *narrower* than before. So this can
/// only retain more peers, and no fleet that escalated correctly can begin to
/// escalate spuriously.
///
/// Retaining a worker that is genuinely gone is the safe direction, and it is
/// bounded. A stale row that is not in `capability_miss_workers` holds the
/// evidence at [`FleetCapabilityEvidence::CapablePeerMayExist`]. That withholds
/// **both** evidence-derived bounds. They are the distinct bound (gated on
/// `!CapablePeerMayExist`) and the configured-total bound (gated on
/// `AllLiveWorkersMissed`). The **ungated** bounds stay in force: the absolute
/// `10 ×` release ceiling, the `i32::MAX` storage ceiling, the zero-budget
/// fail-fast, and the session-pinned carve-out. AC3 therefore still holds, but
/// through the ceiling alone. So that ceiling, not `max_redeliveries`, bounds
/// the delay that this floor can impose. The cost is a delayed escalation. The
/// cost of the opposite error is the execution. Issue #804 makes the same trade
/// everywhere for unprovable coverage: release for longer, never fail sooner.
pub const CAPABILITY_MISS_MIN_FLEET_STALE_SECS: i64 = 120;

/// The liveness window the capability-miss fleet lookup must use.
///
/// [`worker_stale_secs`] widened by [`CAPABILITY_MISS_MIN_FLEET_STALE_SECS`], so
/// a fast-heartbeating claimant cannot conclude that a slower, healthy peer is
/// dead. It is a distinct function on purpose, not a change to
/// `worker_stale_secs`. The poison-pill reclaimer and the broken-session scanner
/// judge rows they own with a window they chose. Widening theirs would delay
/// orphan recovery for no benefit. Only the peer question needs the floor.
#[must_use]
pub fn capability_miss_fleet_stale_secs(heartbeat_interval: Duration) -> i64 {
    worker_stale_secs(heartbeat_interval).max(CAPABILITY_MISS_MIN_FLEET_STALE_SECS)
}

/// The redelivery budget as an `i32`, clamped for the persisted counter's type.
///
/// `max_redeliveries` is a `u32` but `capability_misses` is a Postgres `INT`, so
/// a budget above `i32::MAX` can never be reached; clamp rather than wrap.
/// Shared by [`capability_miss_decision`] and [`EscalationCause::resolve`] so
/// the decision and the reason it reports can never disagree about which bound
/// was crossed.
pub(super) const fn capability_miss_budget(max_redeliveries: u32) -> i32 {
    if max_redeliveries > i32::MAX.cast_unsigned() {
        i32::MAX
    } else {
        max_redeliveries.cast_signed()
    }
}

/// Decide whether a capability miss releases the task for a peer or escalates
/// to the terminal-failure path (issue #804).
///
/// Two bounds, both must hold to release:
///
/// * `distinct_workers_after` — how many **distinct** workers will have missed
///   this task after recording this one. This is the primary budget. A repeat
///   miss by a worker already in the set does not move it. So no single
///   incapable worker can exhaust the budget by winning the claim race again
///   and again. The released task is eligible to every worker again, and the
///   claim query has no capability filter.
/// * `misses_after_increment` — the total-release value the UPDATE would
///   persist to `harvest_task_queue.capability_misses`, so the **first** miss on
///   a task arrives here as `1`. Bounded by
///   [`CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER`] × the budget, which is what
///   terminates a fleet too small to ever grow the distinct set to the budget.
///
/// The budget is a **count of permitted redeliveries**, not a threshold to
/// reach. `max_redeliveries = N` allows exactly `N` distinct-worker releases
/// and escalates on the `N + 1`th. So escalation fires at `>`, not `>=`. This
/// differs on purpose from the `>=` shape of
/// [`crate::poison_pill::quarantine_decision`]. That knob is named
/// `poison_pill_threshold` ("reach it and act"). This one is named for the
/// number of redeliveries it grants. Under `>=`, a budget of 5 would permit
/// only four releases. [`no_capable_worker_reason`] would then misreport the
/// count that it names in the terminal error.
///
/// `max_redeliveries == 0` escalates on the first miss — the documented
/// rollback switch that restores the pre-#804 "fail terminally on first claim
/// by an incapable worker" behaviour. Note this is the *opposite* sentinel to
/// `poison_pill_threshold`'s `0` (which disables quarantine): "max
/// redeliveries = 0" literally means no redeliveries are allowed.
///
/// **Storage ceiling.** A value of `i32::MAX` always escalates, whatever the
/// budget. `capability_misses` is a Postgres `INT`. Rust saturating arithmetic
/// differs from Postgres here. `i32::saturating_add` clamps, but
/// `capability_misses + 1` at `2147483647` raises `integer out of range` and
/// aborts the statement. So a release at the ceiling would issue an UPDATE that
/// can only fail. The task would stay `RUNNING` and owned by a *live* worker.
/// The poison-pill orphan reclaimer skips such a row on purpose, because it
/// only reclaims rows whose worker has no live heartbeat. The invariant is
/// stated on the value about to be persisted, not on the budget: **never let
/// the column reach `i32::MAX`**. Then `+ 1` is always representable, however
/// the counter got there. Organically it never does: 2^31 releases at the
/// 30 s backoff cap take roughly two thousand years. But an operator, a
/// backfill or a test seed can write the column.
#[must_use]
pub const fn capability_miss_decision(
    distinct_workers_after: i32,
    misses_after_increment: i32,
    max_redeliveries: u32,
    evidence: FleetCapabilityEvidence,
) -> CapabilityMissAction {
    if max_redeliveries == 0 {
        return CapabilityMissAction::Escalate;
    }
    if misses_after_increment == i32::MAX {
        // See "Storage ceiling" above. Persisting this would make the next
        // `+ 1` unrepresentable in the column. So storage exhausts the budget,
        // whatever its configured value.
        return CapabilityMissAction::Escalate;
    }
    let budget = capability_miss_budget(max_redeliveries);
    // PRIMARY bound: distinct incapable workers, GATED ON FLEET EVIDENCE.
    //
    // A repeat miss by a worker already known to be incapable does not move
    // this number. So no single worker can consume the budget by winning the
    // claim race repeatedly (issue #804). But the count alone still has no
    // relationship to the live fleet. Take a rollout with `budget + 1` old pods
    // and one new capable pod. It can hand `budget + 1` distinct old worker ids
    // to this check while the capable pod is live and polling. The terminal failure
    // would then assert the exact opposite of the truth.
    //
    // So the budget may only terminate the task once the registry agrees that
    // no live worker on the queue is still unaccounted for. While a live worker
    // has never missed it, that worker may be capable, and this bound is
    // withheld. The absolute ceiling below remains the backstop. It keeps AC3's
    // "bounded release" true even when coverage is unreachable.
    if distinct_workers_after > budget
        && !matches!(evidence, FleetCapabilityEvidence::CapablePeerMayExist)
    {
        return CapabilityMissAction::Escalate;
    }
    // CONFIGURED TOTAL bound. The registry can confirm that every live eligible
    // worker on this queue has already missed the task. Then the distinct set
    // cannot grow from the fleet as it stands. So the distinct bound is
    // unreachable for any fleet SMALLER than the budget. With one incapable
    // worker and the default budget of 5, `distinct_after` is pinned at 1
    // forever. Left to the absolute ceiling alone, that permits 50 releases
    // and escalates on the 51st claim, roughly 23 minutes at the backoff cap. Then
    // `capability_miss_max_redeliveries` is not a *maximum* for the common
    // small deployment, and the issue's own bound ("with zero capable workers,
    // escalate within <= N") fails.
    //
    // Gated on `AllLiveWorkersMissed` SPECIFICALLY, not merely
    // `!CapablePeerMayExist`. On `Unavailable` this bound would fire after
    // `budget` releases that may all have been won by the SAME worker. That is
    // exactly the hazard the distinct bound exists to prevent: one incapable
    // worker exhausting the budget by winning the claim race over and over.
    // The distinct bound may fire on `Unavailable` because `budget + 1`
    // distinct workers is strong evidence on its own. This one may not, because
    // its evidence comes entirely from the registry. A fleet the registry cannot
    // describe therefore keeps the absolute ceiling as its only bound. That is
    // the "release for longer, never fail sooner" direction that issue #804
    // chooses for unprovable coverage.
    if matches!(evidence, FleetCapabilityEvidence::AllLiveWorkersMissed)
        && misses_after_increment > budget
    {
        return CapabilityMissAction::Escalate;
    }
    // ABSOLUTE bound: total releases. Backstop for the two evidence states the
    // bound above deliberately withholds itself from, so AC3's "bounded release"
    // stays true even when fleet coverage is unprovable.
    if misses_after_increment > budget.saturating_mul(CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER) {
        return CapabilityMissAction::Escalate;
    }
    CapabilityMissAction::Release
}

/// Capped exponential backoff before a capability-missed task becomes
/// claimable again: `1s * 2^count`, capped at 30s (issue #804).
///
/// `misses_before_this_release` is the task's persisted `capability_misses`
/// *before* this release increments it, so the first release waits 1s.
///
/// The backoff exists to stop the releasing worker from immediately
/// re-claiming its own release in a hot loop; it is not a fairness mechanism.
/// Thin wrapper over [`crate::policy::compute_retry_delay`] (1-based
/// `attempt`), mirroring [`nd_block_backoff`].
///
/// [`nd_block_backoff`]: super::strikes::nd_block_backoff
#[must_use]
pub fn capability_miss_backoff(misses_before_this_release: i32) -> Duration {
    crate::policy::compute_retry_delay(
        Duration::from_secs(CAPABILITY_MISS_BACKOFF_BASE_SECS),
        2.0,
        Duration::from_secs(CAPABILITY_MISS_BACKOFF_CAP_SECS),
        count_to_attempt(misses_before_this_release),
    )
}

/// Marker inside the escalation reason for a task that was **never releasable**
/// because it is hard-pinned to a worker session (issue #606).
///
/// The two escalations have genuinely different causes and therefore different
/// fixes, so they must be tellable apart in the execution's `error` column.
/// Greppable alongside [`NO_CAPABLE_WORKER_PREFIX`], which both variants keep.
pub const SESSION_PINNED_ESCALATION_MARKER: &str = "pinned to worker session";

/// Marker inside the escalation reason for a task that was **never releasable**
/// because redelivery is disabled (`capability_miss_max_redeliveries = 0`).
///
/// Greppable alongside [`NO_CAPABLE_WORKER_PREFIX`], which every variant keeps.
pub const ZERO_BUDGET_ESCALATION_MARKER: &str = "capability-miss redelivery is disabled";

/// What the worker registry says about whether a **capable peer could still
/// claim this task** (issue #804).
///
/// The task's `capability_miss_workers` array records workers that have
/// demonstrably no handler for it. On its own, that is evidence only about
/// the workers that won a claim race, never about the fleet. So a fixed
/// redelivery budget cannot tell "six incapable pods and nothing else" from
/// "six incapable pods plus the new capable one". It would terminally fail the
/// task in both cases once `budget + 1` distinct workers had claimed it. This
/// enum is the missing half. It compares the miss set against the workers that
/// are actually **live on the task's queue**.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FleetCapabilityEvidence {
    /// Every live worker advertising this queue has now missed this task, so
    /// "no live worker on this queue has the handler" is a *conclusion*.
    AllLiveWorkersMissed,
    /// At least one live worker advertising this queue has never missed this
    /// task. It may well be capable and has only lost the claim races so far.
    /// The distinct-worker budget must **not** escalate while this holds.
    CapablePeerMayExist,
    /// The registry returned no usable answer, so no conclusion is available in
    /// either direction and the configured budget is the only bound left.
    ///
    /// Detected self-referentially. The worker that just claimed the task is by
    /// definition live and polling this queue. If the registry does not list
    /// it, the registry is not describing this fleet. Causes include disabled
    /// heartbeats, a queue advertised under a different name, or a stale window
    /// shorter than the heartbeat interval. Trusting a set that cannot even see the
    /// claimant would let a misconfigured registry suppress escalation forever.
    Unavailable,
}

/// Narrow a queue's live workers to those that could actually **claim this
/// task** (issue #804).
///
/// Advertising the queue is only `claim_task`'s first gate. It also rejects a
/// worker whose build is not compatible with the task's `required_build_id`
/// (#171) and one whose labels do not satisfy its `required_capabilities`
/// (#522). A worker that fails either can never win the claim, so it can never
/// enter `capability_miss_workers`. Left in the live set, it would make
/// [`fleet_capability_evidence`] answer
/// [`FleetCapabilityEvidence::CapablePeerMayExist`] *permanently*. That
/// withholds the configured distinct-worker budget. The far larger `10x` total
/// ceiling is then the only bound on a task no live worker can run.
///
/// The two predicates are `BuildCompatibilitySet::is_eligible` and
/// `eligibility::matches_requirements`. The #522 stranded-demand sampler uses
/// the same helpers for the same "could this worker claim it?" question, so the
/// two answers cannot drift.
///
/// **Unparseable `required_capabilities` keeps the worker.** An exclusion on an
/// unreadable value would shrink the live set toward empty. That fabricates an
/// `AllLiveWorkersMissed` conclusion and escalates a task a capable peer could
/// still run. The failure direction is deliberately "release for longer", never
/// "fail sooner", matching the sampler's own no-false-positive rule.
#[must_use]
pub fn claim_eligible_workers(
    live: &[crate::workers::LiveWorker],
    compat: &crate::build_routing::BuildCompatibilitySet,
    required_build_id: Option<&str>,
    required_capabilities: Option<&serde_json::Value>,
) -> Vec<String> {
    // Parsed once, not per worker: the requirement list is a property of the
    // task. `None` here covers both "no requirement" and "unreadable", which
    // this function treats identically on purpose (see the doc comment).
    let reqs = required_capabilities.and_then(|caps| {
        serde_json::from_value::<Vec<crate::eligibility::Requirement>>(caps.clone()).ok()
    });
    live.iter()
        .filter(|w| {
            if !compat.is_eligible(&w.build_id, required_build_id) {
                return false;
            }
            reqs.as_ref().is_none_or(|reqs| {
                let labels = crate::payload_codec::string_valued_labels(&w.labels);
                crate::eligibility::matches_requirements(reqs, &labels)
            })
        })
        .map(|w| w.worker_id.clone())
        .collect()
}

/// Narrow the live fleet to the workers that could actually win this task's
/// claim, tolerating an unreadable compatibility table (issue #804).
///
/// `compat` is `None` when [`crate::build_routing::load_compat_set`] failed.
/// That is **not** the same as an empty set, and the difference is the whole
/// point of this wrapper.
/// [`crate::build_routing::BuildCompatibilitySet::is_eligible`] answers `false`
/// for any worker whose build differs from the requirement, unless a
/// declaration says otherwise. So to degrade a failed read to `default()` does
/// not lose information. It *asserts the opposite of what is known*. It
/// silently drops every cross-build peer that `claim_task` would still admit
/// through `harvest_build_compat` (#171).
///
/// The consequence is not cosmetic. The narrowed fleet then contains only the
/// incapable claimer, and [`fleet_capability_evidence`] fabricates
/// [`FleetCapabilityEvidence::AllLiveWorkersMissed`].
/// [`capability_miss_decision`]'s configured-total bound then escalates at
/// `budget + 1`. One transient `SELECT` failure becomes a terminally failed
/// execution while a live, eligible, capable peer was polling the queue.
///
/// So an unreadable table suppresses the **build** axis only, by asking
/// [`claim_eligible_workers`] to evaluate no build requirement at all
/// (`is_eligible(_, None)` is unconditionally `true`). The #522 label axis is
/// still readable from the worker rows themselves and stays enforced. So this
/// gives back exactly the narrowing that became unknowable, and no more.
///
/// This is the same doctrine the unparseable-`required_capabilities` case
/// already follows inside [`claim_eligible_workers`] ("an unreadable
/// requirement falls back to keeping the worker"). It is also the direction
/// issue #804 chooses for unprovable coverage: release for longer, never fail
/// sooner. Retaining a worker that turns out to be genuinely ineligible costs
/// at most a delay to the absolute ceiling. Dropping a capable one costs the
/// execution.
#[must_use]
pub fn narrow_live_fleet(
    live: &[crate::workers::LiveWorker],
    compat: Option<&crate::build_routing::BuildCompatibilitySet>,
    required_build_id: Option<&str>,
    required_capabilities: Option<&serde_json::Value>,
) -> Vec<String> {
    let unreadable = crate::build_routing::BuildCompatibilitySet::new();
    // Apply the build requirement only if the declarations that decide it
    // were readable. `and` yields the requirement when `compat` is `Some`, and
    // `None` otherwise. `is_eligible(_, None)` is unconditionally `true`. So an
    // unreadable table narrows on labels alone, rather than asserting that
    // cross-build peers are ineligible.
    let build_requirement = compat.and(required_build_id);
    claim_eligible_workers(
        live,
        compat.unwrap_or(&unreadable),
        build_requirement,
        required_capabilities,
    )
}

/// Classify the live fleet against the workers already known to lack this
/// task's handler (issue #804).
///
/// `miss_workers` is the **post-increment** set. It includes `claiming_worker`,
/// which has just proven it has no handler. The question is about the fleet as
/// it stands *after* this miss.
#[must_use]
pub fn fleet_capability_evidence(
    live_workers: &[String],
    miss_workers: &[String],
    claiming_worker: &str,
) -> FleetCapabilityEvidence {
    let every_live_worker_missed = live_workers
        .iter()
        .all(|live| miss_workers.iter().any(|missed| missed == live));
    if !every_live_worker_missed {
        // An untried live peer wins over the claimant-absent check below.
        // `Unavailable` is detected self-referentially, so it says nothing
        // about whether the REST of the set is readable. Take a claimant whose
        // registration failed, or whose heartbeats went stale while it kept
        // polling. It yields `Unavailable` from a registry that is otherwise
        // readable. That registry may name a live peer that has never missed
        // this task.
        //
        // The distinct bound may fire on `Unavailable` because `budget + 1`
        // distinct missers is strong evidence *on its own*, independent of the
        // registry. That holds when the registry says nothing. It breaks here,
        // where the registry names an untried peer. Escalation would then
        // terminally fail a task while a worker that may hold the handler is
        // live and polling. That is the rollout failure mode of the distinct
        // bound, reached through the `Unavailable` door.
        return FleetCapabilityEvidence::CapablePeerMayExist;
    }
    if !live_workers.iter().any(|w| w == claiming_worker) {
        // Includes the empty-set case: a registry that cannot see the worker
        // currently holding the claim cannot be used to reason about peers.
        // Reached only when nobody live is untried, so the distinct bound on
        // `Unavailable` still has nothing to yield to.
        return FleetCapabilityEvidence::Unavailable;
    }
    FleetCapabilityEvidence::AllLiveWorkersMissed
}

/// Why a capability miss escalated instead of being released (issue #804).
///
/// Resolved from the inputs already available to [`no_capable_worker_reason`],
/// so naming the four cases costs no extra plumbing at the call site. It makes
/// the match exhaustive, so a future fifth escalation branch cannot silently
/// inherit another branch's wording. Inherited wording made the session-pinned
/// and zero-budget cases claim a budget they never spent. It also made the
/// release-ceiling case claim the fleet-wide conclusion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EscalationCause {
    /// The configured `max_redeliveries` budget was exhausted, and the registry
    /// raised no objection. Only this case supports the fleet-wide conclusion.
    ///
    /// Two ways lead here, one per budget-bearing bound of
    /// [`capability_miss_decision`]. In the first, `max_redeliveries + 1`
    /// **distinct** workers each missed the task. In the second, the registry
    /// confirms that every live eligible worker has already missed it, so the
    /// distinct set can no longer grow. Then `max_redeliveries + 1` total
    /// releases suffice. The second makes the knob a real maximum for a fleet
    /// smaller than the budget, where the distinct count is pinned below it
    /// forever.
    BudgetExhausted {
        /// Redeliveries that actually **completed** (the persisted counter),
        /// on the same basis as [`ReleaseCeilingExhausted::completed_releases`].
        ///
        /// Carried rather than derived from `max_redeliveries` because the two
        /// coincide only in the canonical shape where each worker misses once.
        /// Under [`FleetCapabilityEvidence::Unavailable`], a repeat miss grows
        /// this counter without moving `distinct_after`. The configured TOTAL
        /// bound is gated off there. So releases can run far past the budget
        /// before a fresh distinct worker trips the distinct bound.
        completed_releases: i32,
        /// How many distinct workers those completed releases were spread
        /// across (the persisted array's length, on the same basis).
        released_workers: i32,
        /// `true` when the live fleet on this queue was enumerated and every
        /// member of it had missed the task
        /// ([`FleetCapabilityEvidence::AllLiveWorkersMissed`]). The conclusion
        /// is then substantiated rather than assumed. `false` means the
        /// registry gave no usable answer
        /// ([`FleetCapabilityEvidence::Unavailable`]) and the budget alone
        /// bounded the release. The reason string must say that out loud.
        fleet_confirmed: bool,
    },
    /// The absolute release ceiling
    /// ([`CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER`] × budget) tripped while the
    /// distinct-misser set stayed within budget. So the releases were
    /// concentrated in **fewer** workers than the budget allows. The fleet as a
    /// whole was never shown to lack the handler.
    ///
    /// Also covers the non-organic storage ceiling
    /// ([`capability_miss_decision`]'s `i32::MAX` guard) when the distinct set
    /// is within budget. The named `10 ×` bound is then not literally the one
    /// that tripped, but `releases` reports the real value, which is what triage
    /// acts on.
    ReleaseCeilingExhausted {
        /// Redeliveries that actually **completed** (the persisted counter).
        /// The escalating claim is not one of them. The escalation branch never
        /// runs the release UPDATE. Counting it would overstate the record by
        /// one in the very string an operator uses to reconstruct events.
        completed_releases: i32,
        /// How many distinct workers those completed releases were spread
        /// across (the persisted array's length, on the same basis).
        released_workers: i32,
        /// `true` when a live worker on this queue had still never missed the
        /// task ([`FleetCapabilityEvidence::CapablePeerMayExist`]). Then the
        /// ceiling, not the fleet, ended the retries. That changes the
        /// operator's next step, so the reason string branches on it.
        capable_peer_may_exist: bool,
    },
    /// Redelivery is disabled, so the task was failed on its first claim by a
    /// single incapable worker, having been offered to no peer at all.
    ZeroBudgetFailFast,
    /// The task is hard-pinned to one host and could never reach a peer,
    /// whatever the budget says.
    SessionPinned(uuid::Uuid),
}

impl EscalationCause {
    /// Names the cause of an escalation from the inputs of the decision.
    ///
    /// The pin outranks the config. A session-pinned task escalates on the
    /// first miss even with a generous budget, so raising the budget off `0`
    /// cannot help it. Naming the config there would hand the operator a fix
    /// that is a guaranteed no-op.
    ///
    /// The two remaining branches mirror the two bounds of
    /// [`capability_miss_decision`] in the same order and with the same clamped
    /// budget. So the reason always names the bound that actually tripped.
    pub(super) const fn resolve(
        max_redeliveries: u32,
        session_id: Option<uuid::Uuid>,
        escalation: CapabilityMissEscalation,
    ) -> Self {
        let fleet_blocks_budget = matches!(
            escalation.evidence,
            FleetCapabilityEvidence::CapablePeerMayExist
        );
        match session_id {
            Some(session) => Self::SessionPinned(session),
            None if max_redeliveries == 0 => Self::ZeroBudgetFailFast,
            None if !fleet_blocks_budget
                && escalation.distinct_after > capability_miss_budget(max_redeliveries) =>
            {
                Self::BudgetExhausted {
                    completed_releases: escalation.completed_releases,
                    released_workers: escalation.released_workers,
                    fleet_confirmed: matches!(
                        escalation.evidence,
                        FleetCapabilityEvidence::AllLiveWorkersMissed
                    ),
                }
            }
            // The configured TOTAL bound. It mirrors the third branch of
            // `capability_miss_decision` exactly, with the same clamped budget
            // and the same `AllLiveWorkersMissed` gate. So a small fleet that
            // exhausts the budget by total releases reports that budget, not the
            // ceiling's wording. `completed_releases` is the persisted counter
            // before this claim, so `+ 1` is the value the decision compared.
            None if matches!(
                escalation.evidence,
                FleetCapabilityEvidence::AllLiveWorkersMissed
            ) && escalation.completed_releases.saturating_add(1)
                > capability_miss_budget(max_redeliveries) =>
            {
                Self::BudgetExhausted {
                    completed_releases: escalation.completed_releases,
                    released_workers: escalation.released_workers,
                    fleet_confirmed: true,
                }
            }
            None => Self::ReleaseCeilingExhausted {
                completed_releases: escalation.completed_releases,
                released_workers: escalation.released_workers,
                capable_peer_may_exist: fleet_blocks_budget,
            },
        }
    }

    /// The `outcome` label value this cause records on
    /// [`crate::telemetry::METRIC_TASK_CAPABILITY_MISS`].
    ///
    /// The split is by **operator conclusion**, not by cause count. The first
    /// two causes both actually offered the task around the queue, with backoff
    /// between each release. So both support "no live worker on this queue
    /// registers the handler" strongly enough to page. The page-severity
    /// `harvest_no_capable_worker` rule exists to assert that conclusion.
    ///
    /// `ReleaseCeilingExhausted` pages despite its weaker evidence. It pages
    /// because the executions are being failed either way, and under-paging is the worse
    /// error for the outage #804 exists to surface. With the configured total
    /// bound in place, it is reachable only on the two evidence states that
    /// bound withholds itself from. One is a live worker that never missed the
    /// task (`CapablePeerMayExist`). The other is a registry that could not be
    /// read (`Unavailable`) with no more distinct incapable workers than the
    /// budget. Under `Unavailable` the fleet's actual size is not knowable, so
    /// the distinct set is all this can say. So it means
    /// *"bounded by the ceiling because the fleet could not be concluded about"*
    /// rather than *"small fleet"*. Its alternative reading (a capable peer kept
    /// losing the claim race) requires losing `10 × budget` consecutive races
    /// across ~25 minutes of backoff. That is not a realistic steady state. The
    /// reason string states both readings so triage is not misled either way.
    ///
    /// The other two escalate on the FIRST claim after zero releases. A capable
    /// worker may be live and idle on the queue the whole time. They share one
    /// value because they share that conclusion and the recovery: reset the
    /// named executions. The reason string on the execution row tells the two
    /// apart during triage.
    pub(super) const fn outcome_label(self) -> &'static str {
        match self {
            Self::BudgetExhausted { .. } | Self::ReleaseCeilingExhausted { .. } => {
                crate::telemetry::CAPABILITY_MISS_OUTCOME_ESCALATED
            }
            Self::ZeroBudgetFailFast | Self::SessionPinned(_) => {
                crate::telemetry::CAPABILITY_MISS_OUTCOME_ESCALATED_NEVER_OFFERED
            }
        }
    }
}

/// Everything an escalation needs in order to name the bound that actually
/// tripped and report it truthfully (issue #804).
///
/// Bundled so [`no_capable_worker_reason`] and [`EscalationCause::resolve`]
/// cannot be handed the `i32`s in the wrong order. It also keeps the *decision*
/// input and the *reported* counts visibly distinct. They are deliberately on
/// different bases:
///
/// - `distinct_after` is **post-increment**: this claim is itself evidence that
///   the claiming worker lacks the handler, so the decision must count it.
/// - `completed_releases` / `released_workers` are **as persisted**. The
///   escalation branch never runs the release UPDATE. So the durable record has
///   one fewer release (and possibly one fewer distinct worker) than the
///   decision saw. Reporting the decision's numbers as history would tell an
///   operator who reconstructs the incident about a redelivery that never
///   happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CapabilityMissEscalation {
    /// Distinct workers known to lack the handler **including this claim** —
    /// the value the escalation decision was made on.
    pub distinct_after: i32,
    /// Redeliveries that actually completed (the row's persisted
    /// `capability_misses`, before this claim).
    pub completed_releases: i32,
    /// Distinct workers that actually released (the persisted
    /// `capability_miss_workers` length, before this claim).
    pub released_workers: i32,
    /// What the worker registry says about a capable peer still being live.
    pub evidence: FleetCapabilityEvidence,
}

/// Build the escalation report from the **persisted** row plus the resolution
/// that decided to escalate (issue #804).
///
/// A separate function makes the one rule that is easy to get wrong at the call
/// site testable in isolation. The escalation branch never runs the release
/// UPDATE. So `resolution.total_after` (and a freshly-appended distinct worker)
/// describe a release that **did not happen**. Reporting them would overstate
/// the durable record by one in the exact string an operator uses to
/// reconstruct the incident. The decision input (`distinct_after`) is carried
/// through unchanged, because the decision genuinely was made on it.
#[must_use]
pub fn escalation_from_persisted(
    persisted_misses: i32,
    persisted_miss_workers: usize,
    resolution: &CapabilityMissResolution,
) -> CapabilityMissEscalation {
    CapabilityMissEscalation {
        distinct_after: resolution.distinct_after,
        completed_releases: persisted_misses,
        released_workers: i32::try_from(persisted_miss_workers).unwrap_or(i32::MAX),
        evidence: resolution.evidence,
    }
}

/// Build the terminal error recorded when a capability miss escalates
/// (issue #804).
///
/// Prefixed with [`NO_CAPABLE_WORKER_PREFIX`], so the "this task could not reach
/// a worker that has its handler" case is greppable and alertable. It is also
/// distinct from an ordinary application failure. Every variant keeps that
/// prefix. The runbook's recovery sweep matches it over
/// `GET /workflows?state=FAILED`. The recovery action (re-start or reset the
/// run) is the same for all four.
///
/// Four variants, because the branches have different causes and therefore
/// different operator fixes. The distinction is load-bearing rather than
/// cosmetic: **only the first supports the unqualified fleet-wide conclusion.**
///
/// - **Budget exhausted** — `max_redeliveries + 1` *distinct* workers each
///   missed the task, so "no live worker on this queue has the handler" is a
///   supported conclusion. Fix: deploy the handler or roll the fleet forward.
/// - **Release ceiling** — the absolute
///   [`CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER`] × budget bound tripped while
///   the distinct-misser set stayed *within* budget. So the releases were
///   concentrated in fewer workers than the budget allows. This bound
///   terminates a fleet smaller than the budget (a single incapable worker
///   bouncing its own release). It is the ONLY bound such a fleet can trip.
///   Two readings, both named in the reason: those few workers genuinely lack
///   the handler, or a capable peer lost every one of the claim races. Fix:
///   check the named workers first, then the fleet.
/// - **Zero budget** (`max_redeliveries == 0`) — redelivery is disabled (the
///   pre-#804 fail-fast behaviour). So a single incapable worker failed the
///   task on its first claim, after **zero** releases. Exactly one worker
///   demonstrated it lacks the handler. A capable peer may well exist and never
///   have been asked. Fix: raise the knob off `0`.
/// - **Session-pinned** (`session_id: Some(_)`) — the task escalated on the
///   **first** miss. The claim gate
///   (`session_id IS NULL OR sticky_worker_id = $1`) can only ever return it to
///   the same host (see [`capability_miss_releasable`]). Fix: go to the pinned
///   host, not the fleet.
///
/// In the latter two the task was released zero times. So naming
/// `max_redeliveries` would state a release count that never happened, and the
/// fleet-wide clause may be outright false. That matters operationally. The
/// runbook's first triage step is `GET /admin/workflow-types/reachability`. In
/// both cases it can report `in_use` and flatly contradict the reason. That
/// strands whoever holds the page on a missing deploy that does not exist.
#[must_use]
pub fn no_capable_worker_reason(
    detail: &str,
    max_redeliveries: u32,
    session_id: Option<uuid::Uuid>,
    escalation: CapabilityMissEscalation,
) -> String {
    match EscalationCause::resolve(max_redeliveries, session_id, escalation) {
        EscalationCause::BudgetExhausted {
            completed_releases,
            released_workers,
            fleet_confirmed,
        } => {
            let basis = if fleet_confirmed {
                "every worker with a live heartbeat here has now missed it, so no live worker on \
                 this queue has the handler"
            } else {
                "the worker registry could not be used to confirm the live fleet (the claiming \
                 worker is not listed against this queue — check worker heartbeats and the queue \
                 names workers advertise), so the configured budget alone bounded the release and \
                 a capable worker may still exist"
            };
            // The REAL release count, not `max_redeliveries`. The two coincide
            // only in the canonical shape where each worker misses exactly once.
            // Under `Unavailable` evidence, a repeat miss grows the release
            // count without moving `distinct_after`. The configured TOTAL bound
            // is gated off there. So five workers can spend twenty releases
            // before a sixth distinct worker trips this bound. Naming the budget
            // there understates the durable record fourfold, in the exact string
            // an operator reconstructs the incident from.
            //
            // The knob still has to appear, because raising it is the fix. It
            // appears as its own labelled value, not in the position that reads
            // as a release count.
            format!(
                "{NO_CAPABLE_WORKER_PREFIX} {detail} (escalated after {completed_releases} \
                 capability-miss redeliveries across {released_workers} distinct worker(s); \
                 capability_miss_max_redeliveries = {max_redeliveries}; {basis})"
            )
        }
        EscalationCause::ReleaseCeilingExhausted {
            completed_releases,
            released_workers,
            capable_peer_may_exist,
        } => {
            let basis = if capable_peer_may_exist {
                "a live worker on this queue never missed this task, so it may well have the \
                 handler and simply lost every claim race — check whether it is saturated, \
                 draining, advertising a stale queue list, or ineligible for this activity's \
                 registered capability requirements before concluding the handler is missing"
            } else {
                "fewer distinct workers missed this task than the budget allows, so either those \
                 workers lack the handler or a capable peer lost every claim race — check the \
                 workers that missed it before concluding the whole queue lacks the handler"
            };
            // The ceiling that actually tripped, computed with the SAME clamped,
            // saturating expression `capability_miss_decision` compares against,
            // so the printed bound cannot drift from the enforced one. Do not
            // print `10x capability_miss_max_redeliveries = 5`. That equation is
            // false, and off by the whole multiplier. An operator who sizes the
            // knob from it concludes the fleet gave up after 5 releases when 51
            // had been spent.
            let ceiling = capability_miss_budget(max_redeliveries)
                .saturating_mul(CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER);
            format!(
                "{NO_CAPABLE_WORKER_PREFIX} {detail} (escalated after {completed_releases} \
                 capability-miss redeliveries spread across only {released_workers} distinct \
                 worker(s), hitting the absolute release ceiling of {ceiling} releases \
                 ({CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER}x capability_miss_max_redeliveries \
                 ({max_redeliveries})); {basis})"
            )
        }
        EscalationCause::ZeroBudgetFailFast => format!(
            "{NO_CAPABLE_WORKER_PREFIX} {detail} (escalated immediately after 0 redeliveries: \
             {ZERO_BUDGET_ESCALATION_MARKER} (capability_miss_max_redeliveries = 0), so this task \
             was failed on its first claim by an incapable worker and was never offered to a peer; \
             a capable worker may exist on this queue)"
        ),
        EscalationCause::SessionPinned(session) => format!(
            "{NO_CAPABLE_WORKER_PREFIX} {detail} (escalated immediately after 0 redeliveries: \
             task is {SESSION_PINNED_ESCALATION_MARKER} {session} and can only ever run on that \
             host, so it cannot be released to a capable peer; the pinned host does not register \
             the handler)"
        ),
    }
}

/// Scan `commands` for the first one whose **persistence** resolves a handler
/// this worker does not register (issue #804), returning `(kind, name)`.
///
/// This is the pre-pass that runs in `process_workflow_task` *ahead of the
/// terminal telemetry*, mirroring the three in-transaction checks:
///
/// | Command | Persist site | Registry |
/// |---|---|---|
/// | `ScheduleActivity` | `persist_scheduled_activities` | `activities` |
/// | `StartChildWorkflow` | `persist_all_started_child_workflows`, `persist_child_timeout_race` | `workflows` |
/// | `SpawnDetachedChildWorkflow` | `create_detached_child_executions` | `workflows` |
///
/// Those checks stay in place as the authoritative all-or-nothing guard inside
/// the transaction. This pre-pass detects the miss *before*
/// `record_workflow_completed` / `harvest.workflow.terminal` (#519) are emitted.
/// Without it, every capability-miss redelivery of a terminal decision rolls
/// the transaction back. It still leaves a spurious
/// `terminal{outcome="completed"}` increment behind for an execution that is
/// still `RUNNING`. The success-rate SLO would count one logical run many times.
///
/// `RunLocalActivity` is deliberately **absent**. It is resolved during
/// *execution*, already ahead of the telemetry, and that site is replay-aware.
/// A local activity whose result is already recorded replays without touching
/// the registry at all. Flagging it here would release a task that this worker
/// could have replayed perfectly well.
///
/// The match is **exhaustive with no wildcard arm** on purpose. A new
/// `WorkflowCommand` variant is a compile error here until someone decides
/// whether persisting it needs a registered handler. This is the same
/// coverage-guard pattern as `WorkerConfigView::from_worker_config` (#695) and
/// `ShardRouter::parts` (#697).
pub(super) fn first_persist_capability_miss(
    registry: &HandlerRegistry,
    commands: &[WorkflowCommand],
) -> Option<(&'static str, String)> {
    for cmd in commands {
        match cmd {
            WorkflowCommand::ScheduleActivity { name, .. } => {
                if !registry.activities.contains_key(name.as_str()) {
                    return Some((CapabilityMissKind::Activity.as_str(), name.clone()));
                }
            }
            WorkflowCommand::StartChildWorkflow { workflow_name, .. }
            | WorkflowCommand::SpawnDetachedChildWorkflow { workflow_name, .. } => {
                if !registry.workflows.contains_key(workflow_name.as_str()) {
                    return Some((CapabilityMissKind::Workflow.as_str(), workflow_name.clone()));
                }
            }
            // Every remaining variant persists without resolving a handler.
            // `RunLocalActivity` is checked at execution time instead (see the
            // doc comment above); the rest are bookkeeping, waits, timers,
            // external-workflow verbs, mutex ops, or terminal markers.
            WorkflowCommand::WaitForActivity { .. }
            | WorkflowCommand::StartTimer { .. }
            | WorkflowCommand::RecordMarker { .. }
            | WorkflowCommand::RecordSideEffect { .. }
            | WorkflowCommand::ScheduleExternalActivity { .. }
            | WorkflowCommand::WaitForSignal { .. }
            | WorkflowCommand::Complete { .. }
            | WorkflowCommand::Fail { .. }
            | WorkflowCommand::ContinueAsNew { .. }
            | WorkflowCommand::RunLocalActivity { .. }
            | WorkflowCommand::RecordUpdateResult { .. }
            | WorkflowCommand::UpsertSearchAttributes { .. }
            | WorkflowCommand::SetCurrentDetails { .. }
            | WorkflowCommand::PublishProgress { .. }
            | WorkflowCommand::PublishDurableProgress { .. }
            | WorkflowCommand::RecordLog { .. }
            | WorkflowCommand::SignalExternalWorkflow { .. }
            | WorkflowCommand::RequestCancelExternalWorkflow { .. }
            | WorkflowCommand::AwaitExternalWorkflow { .. }
            | WorkflowCommand::CancelRaceLosers { .. }
            | WorkflowCommand::ArmTimer { .. }
            | WorkflowCommand::CancelTimer { .. }
            | WorkflowCommand::AcquireMutex { .. }
            | WorkflowCommand::ReleaseMutex { .. } => {}
        }
    }
    None
}

/// The cross-type continue-as-new target this worker cannot dispatch, if the
/// cycle's outcome is a continuation into an unregistered type (issue #804).
///
/// Companion to [`first_persist_capability_miss`], and separate from it for a
/// mechanical reason. `drive_workflow` `swap_remove`s the `ContinueAsNew`
/// command out of the command list and returns it as the *outcome*. So the
/// command-scanning pre-pass never sees it. Issue #803's cross-type
/// continuation (`ctx.continue_as_new_as`) resolves the TARGET type's handler.
/// So an unregistered target is the same blameless fleet condition that every
/// other #804 site releases for. The canonical case is a rolling deploy where
/// the old pod runs the source phase and only the new peer registers the
/// target phase.
/// Without this, `resolve_continue_as_new_verdict` (issue #1409) resolves
/// the unregistered target into a `RootFailure` verdict. That verdict's
/// write funnels into `persist_workflow_failure`, terminally failing the
/// predecessor by a worker that simply arrived first.
///
/// **Only the unregistered case.** `classify_continue_as_new_target` rejects a
/// target for five other reasons, and none of them is about this worker:
///
/// - **Blank target.** It is a config error. Releasing would loop the task
///   around a fleet where no peer can help. An empty name would also reach the
///   `harvest.task.capability_miss` labels as a phantom workflow.
/// - **Registered DAG target.** It is excluded here by construction, not by a
///   second condition. A unified DAG's shadow `WorkflowInfo` lives in
///   `registry.workflows` (issue #256), so `contains_key` already returns true.
///   The target falls through to #803's terminal
///   "trigger it with `POST /dags/{name}/trigger`" rejection. That is a scope
///   decision, identical on every worker.
/// - **Cross-shard routing, an unrepresentable successor deadline, and a
///   `(target, workflow_id)` slot already held.** All resolve after this,
///   inside `check_continue_as_new_type`. All are fleet-invariant: every peer
///   would reach the same verdict. So releasing could only burn the budget and
///   then escalate with a `no_capable_worker:` reason that misdescribes the
///   fault.
pub(super) fn continue_as_new_target_capability_miss(
    registry: &HandlerRegistry,
    outcome: &WorkflowOutcome,
) -> Option<(&'static str, String)> {
    let WorkflowOutcome::ContinuedAsNew {
        new_workflow_type: Some(target),
        ..
    } = outcome
    else {
        return None;
    };
    if target.trim().is_empty() || registry.workflows.contains_key(target.as_str()) {
        return None;
    }
    Some((CapabilityMissKind::Workflow.as_str(), target.clone()))
}

/// The first local activity in this cycle's commands whose handler this worker
/// does not register (issue #804).
///
/// The inline local-activity arm of `process_workflow_task` commits five things
/// before it reaches the registry lookup in `run_local_activity_inline`. They
/// are search-attribute patches, the `current_details` breadcrumb, durable
/// workflow logs (#790), ephemeral progress notifications (#791), and any early
/// mutex release (#691). A miss is *releasable*. Without this check, an
/// incapable worker pays for all five and then hands the task on. The next
/// worker redoes them, up to once per redelivery.
///
/// None of those five is *corrupted* by the repeat. Logs carry a deterministic
/// `seq` and insert `ON CONFLICT DO NOTHING`, so a re-drive is a no-op.
/// Attribute and breadcrumb writes are last-write-wins. A repeated mutex
/// release is fenced to zero rows. Progress frames do re-fire, but they are
/// declared ephemeral and at-least-once, with a `seq` that clients dedup on.
/// Every other re-drive trigger (#494 timeout, #782 panic containment, #603
/// ND-block) already re-runs the same frontier through the same commits. So
/// this check is not needed for correctness. It saves work: an incapable
/// worker discovers that it cannot run the batch *before* it does work that a
/// capable peer will redo.
///
/// Checks **every** `RunLocalActivity` in the batch, not just the first.
/// [`extract_run_local_activity`] keeps the *last* one, so a first-only check
/// would wave through exactly the command about to run. A batch this worker
/// cannot finish is one it should not start, whichever command the extractor
/// picks. The extras it flags are ones a later re-drive of the same batch
/// would reach anyway.
///
/// [`extract_run_local_activity`]: super::extract::extract_run_local_activity
pub(super) fn missing_local_activity_handler<'a>(
    registry: &HandlerRegistry,
    commands: &'a [WorkflowCommand],
) -> Option<&'a str> {
    commands.iter().find_map(|cmd| match cmd {
        WorkflowCommand::RunLocalActivity { name, .. }
            if !registry.activities.contains_key(name.as_str()) =>
        {
            Some(name.as_str())
        }
        _ => None,
    })
}

/// Should this task be released for a capable peer at all, or escalated
/// immediately regardless of the redelivery budget (issue #804)?
///
/// A task hard-pinned to a **worker session** (issue #606) exists so that it
/// runs on one specific host that holds machine-local state. The claim gate
/// (`session_id IS NULL OR sticky_worker_id = $1`) never hands it to a peer.
/// Releasing it would bounce it back to the same incapable host until the
/// budget drained. That wastes the whole window on a premise ("a capable peer
/// may claim this") that is false by construction. Escalate immediately
/// instead, so the operator sees the real condition without the delay.
#[must_use]
pub const fn capability_miss_releasable(session_id: Option<uuid::Uuid>) -> bool {
    session_id.is_none()
}

/// Outcome of [`resolve_capability_miss`] (issue #804).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CapabilityMissResolution {
    /// Release the claim for a peer, or escalate to terminal failure.
    pub action: CapabilityMissAction,
    /// Value the release UPDATE will persist to `capability_misses`.
    pub total_after: i32,
    /// How many distinct workers will have missed this task afterwards. Equal
    /// to `distinct_before` when this worker had already missed it.
    pub distinct_after: i32,
    /// `true` when this worker is not yet in the task's distinct-miss set, so
    /// the release must append it.
    pub worker_is_new: bool,
    /// Completed releases recorded against the current frontier **before** this
    /// claim — the number an escalation must report.
    ///
    /// Carried here rather than re-read off the task row (issue #804). A peer's
    /// re-registration can invalidate its own stale entry on this row
    /// mid-dispatch (`queue::invalidate_capability_miss_evidence_for_worker`).
    /// The claim-time snapshot may then name a worker the decision no longer
    /// counted. Reporting from the same values the decision consumed keeps the
    /// reporting contract true: every number in an escalation reason is the one
    /// that actually acted.
    pub misses_before: i32,
    /// Distinct workers recorded against the current frontier **before** this
    /// claim. Same provenance as [`Self::misses_before`].
    pub distinct_before: usize,
    /// What the worker registry said about a capable peer still being live
    /// (issue #804). Carried out of the resolution so the escalation reason can
    /// report the same evidence the decision was made on.
    pub evidence: FleetCapabilityEvidence,
}

/// The capability-miss counters the release-vs-escalate decision must be made
/// on (issue #804).
///
/// The claim-time snapshot is **not** unconditionally current. One dispatch can
/// resolve several local-activity frontiers inline, and each resolution resets
/// the counters. They describe the frontier the run is stuck at. So misses
/// recorded against a handler the run has moved past are stale by
/// construction. A decision on a snapshot taken before such a reset charges a
/// prior frontier's spend to a frontier no peer has ever been offered. It
/// terminally fails a run the fleet can still finish.
///
/// Rather than re-read the row, the caller reports whether **this dispatch**
/// committed a reset. That is exact, not advisory, and the two cases are
/// exhaustive:
///
/// * `reset_committed` — the reset ran in the *same transaction* as the
///   frontier-resolving append (see `local_activity::append_frontier_resolution`), so the row
///   was written to `(0, [])`. A rolled-back transaction leaves the flag clear.
/// * otherwise — nothing in this dispatch touched those columns, so the
///   snapshot is still exactly what the row holds.
///
/// The `reset_committed` branch is exact and infallible, and deliberately so.
/// Never substitute a *fabricated* clean frontier when a DB re-read fails.
/// That fabrication bypasses the storage-ceiling guard. So a row already at
/// `i32::MAX` would be released, and the `capability_misses + 1` in the
/// release statement would raise `integer out of range`. That strands a
/// `RUNNING` row under a live worker that orphan reclamation skips. An
/// in-memory fact about this dispatch has no such failure mode, so it stays
/// the first branch.
///
/// # The snapshot is not authoritative on its own
///
/// This function is the *fallback* half of the decision input, not the whole of
/// it: see [`current_frontier_miss_state`], which re-reads the row first.
/// Ownership-guarded writers cannot write these columns between the claim and
/// the miss. A concurrent poison-pill reclaim changes `worker_id` and turns the
/// release into a `0 rows affected` no-op.
/// `queue::invalidate_capability_miss_evidence_for_worker` breaks that invariant
/// on purpose. It must reach a row under an active claim, because that is the
/// row whose decision stale evidence poisons.
///
/// # AC3 (bounded) still holds per task, not just per frontier
///
/// Keying by frontier means the absolute ceiling
/// (`CAPABILITY_MISS_TOTAL_BUDGET_MULTIPLIER`) counts per frontier rather than
/// per task. So it is worth stating why the release loop is still bounded.
///
/// A frontier is a pure function of the recorded history. With no new events
/// and no park, the replay is deterministic and lands on the SAME handler. So
/// two dispatches cannot oscillate between frontiers on their own. The frontier
/// moves only when history grows: an ingested timer fire or signal, or an
/// activity or local-activity terminal. Each of those appends an event that is
/// consumed once and never re-appended. So the history hard cap bounds the
/// number of frontiers a single task can present.
/// `reset_capability_misses_after_inline_progress` makes the same argument for
/// the inline-progress reset. The total release count is therefore bounded by
/// (frontiers × ceiling). No frontier can release forever, which is the
/// property AC3 actually asks for.
#[must_use]
pub(super) fn frontier_miss_state(
    task: &TaskQueueItem,
    reset_committed: bool,
    frontier: &str,
) -> (i32, Vec<String>) {
    if reset_committed {
        return (0, Vec::new());
    }
    // The snapshot's counters are evidence about the frontier the row RECORDS,
    // which is not necessarily the one this dispatch is missing (issue #804).
    // `prepare_workflow_task_with_cache` can ingest a
    // timer fire or a pending signal ahead of the capability gate. That moves
    // the replay onto a branch that needs a different handler, with no park and
    // no inline progress to reset anything. Charging the old frontier's spend
    // to a frontier no peer has ever been offered terminally fails a run the
    // fleet can still finish. So a mismatch reads as a fresh budget. A `None`
    // key (nothing recorded yet) is a mismatch too, which is the safe
    // direction. This mirrors the SQL in `read_capability_miss_state_query`,
    // which applies the identical rule to the authoritative read.
    if task.capability_miss_handler.as_deref() != Some(frontier) {
        return (0, Vec::new());
    }
    (task.capability_misses, task.capability_miss_workers.clone())
}

/// The capability-miss counters to decide on, refreshed from the row
/// (issue #804).
///
/// A worker's claim-time snapshot can be stale by the time it decides.
/// `queue::invalidate_capability_miss_evidence_for_worker` runs when
/// a worker registers and is deliberately **not** ownership-guarded. So a pod
/// restarting onto a capable build clears its stale entry from rows other
/// workers are mid-dispatch on. Deciding on the snapshot then reads that pod as
/// still incapable *and* the registry reports it live. That is
/// `AllLiveWorkersMissed`, the terminal failure the invalidation exists to
/// prevent, reintroduced through the back door.
///
/// So the row is re-read, and the three outcomes are kept **distinct** rather
/// than collapsed onto one pair of counters (issue #804). See
/// [`CurrentMissState`] for why each one decides differently.
///
/// The read is unconditional, including when this dispatch committed a frontier
/// reset. The counters are then an exact in-memory fact no read can improve
/// on. The reset is a durable `capability_misses = 0, capability_miss_workers = '{}'`
/// write, so a successful read returns exactly those values. But the read also
/// answers a *second* question the in-memory fact cannot: whether this worker
/// still owns the claim. That question has no cheap local answer. The reset's
/// counters survive as the read-failure fallback, so the exact in-memory fact
/// is not lost. Only an ownership probe is gained, on a path that is rare by
/// construction.
pub(super) async fn current_frontier_miss_state(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    reset_committed: bool,
    frontier: &str,
) -> CurrentMissState {
    match queue::read_capability_miss_state(conn, task.id, worker_id, frontier).await {
        Ok(Some((misses, workers))) => CurrentMissState::Owned { misses, workers },
        Ok(None) => CurrentMissState::ClaimLost,
        Err(error) => {
            tracing::warn!(
                task_id = %task.id,
                error = %error,
                "failed to re-read capability-miss state; suppressing evidence-derived \
                 escalation and deciding on the claim-time snapshot"
            );
            let (misses, workers) = frontier_miss_state(task, reset_committed, frontier);
            CurrentMissState::Unreadable { misses, workers }
        }
    }
}

/// What re-reading the capability-miss counters found (issue #804).
///
/// The three cases decide differently. Collapsing any two of them
/// reintroduces a terminal failure that this issue exists to prevent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CurrentMissState {
    /// Fresh counters read from a row this worker still holds. Authoritative:
    /// invalidation only ever *removes* entries, so a fresher view can only
    /// weaken the fleet evidence, and weaker evidence can only bias toward
    /// releasing (AC1).
    Owned { misses: i32, workers: Vec<String> },
    /// The row is no longer `RUNNING` under this worker's claim — a poison-pill
    /// reclaim or an operator action took it.
    ///
    /// This is **positive evidence of a lost claim**, not merely an absence of
    /// fresh data, and the difference is the whole point. The release path is
    /// ownership-guarded (`worker_id = $2`, whose `0 rows affected` the caller
    /// already handles). The **escalation** path is not.
    /// `queue::fail_task` accepts any `PENDING` or `RUNNING` row regardless of
    /// `worker_id`, and `fail_task_and_execution` transitions the execution.
    /// So a stale dispatcher that decides `Escalate` here terminally fails a
    /// task another worker now owns. A zero-budget, session-pinned, or
    /// already-exhausted task reaches that on its very first miss. The caller
    /// must therefore return without making a terminal decision at all.
    ClaimLost,
    /// The row could not be read. The counters fall back to the claim-time
    /// snapshot, deliberately **not** a fabricated clean frontier. With a
    /// fabricated frontier, a row already at `i32::MAX` would be released. The
    /// release statement's `capability_misses + 1` would then raise
    /// `integer out of range`, stranding a `RUNNING` row under a live worker
    /// that orphan reclamation skips.
    ///
    /// But those counters may no longer match storage, because the
    /// re-registration invalidation is an unguarded concurrent writer. So the
    /// evidence they carry is only good enough for the **ungated** bounds. See
    /// [`MissEvidenceConfidence`].
    Unreadable { misses: i32, workers: Vec<String> },
}

impl CurrentMissState {
    /// The counters to decide on, or `None` when the claim is gone and no
    /// terminal decision may be made at all.
    pub(super) const fn decidable_counters(&self) -> Option<(i32, &[String])> {
        match self {
            Self::Owned { misses, workers } | Self::Unreadable { misses, workers } => {
                Some((*misses, workers.as_slice()))
            }
            Self::ClaimLost => None,
        }
    }
}

/// Whether the miss evidence the decision is about to weigh is known to be
/// current (issue #804).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissEvidenceConfidence {
    /// Read fresh from the owned row, and unchanged across the fleet read.
    Current,
    /// The row could not be re-read, or it changed while the fleet was being
    /// read. Either way the distinct set may name a worker that has since
    /// invalidated its own entry, so no fleet-wide conclusion may be drawn
    /// from it.
    PossiblyStale,
}

/// Compare the two miss-state reads that bracket the fleet read (issue #804).
///
/// The fleet read and the miss read are separate statements, so under `READ
/// COMMITTED` each gets its own snapshot and a registration can commit between
/// them. Neither ordering is safe on its own. Read the fleet first, and a
/// registration that lands in the gap leaves the peer *absent from the fleet*
/// but its evidence *already cleared*. The claimant is then the only live
/// worker and the only misser: `AllLiveWorkersMissed`. Read the miss state
/// first, and the same registration leaves the peer *present in the fleet*
/// with its evidence *still stale*. It reads as covered: `AllLiveWorkersMissed`
/// again. Both terminally fail a run while the capable peer is up.
///
/// So the miss state is read on **both** sides of the fleet read, and the two
/// must agree. Registration and invalidation commit atomically (see
/// `Worker::register_in_fleet`), and snapshots are monotonic in time. So any
/// commit that the fleet read could have seen is also visible to the second
/// miss read, which then differs from the first. Agreement therefore certifies
/// that no registration landed anywhere inside the bracket. The three reads
/// then describe one coherent world.
pub(super) fn miss_evidence_confidence(
    first: &CurrentMissState,
    second: &CurrentMissState,
) -> MissEvidenceConfidence {
    match (first, second) {
        (CurrentMissState::Owned { .. }, CurrentMissState::Owned { .. }) if first == second => {
            MissEvidenceConfidence::Current
        }
        _ => MissEvidenceConfidence::PossiblyStale,
    }
}

/// Resolve what to do about a capability miss on a claimed task (issue #804).
///
/// Pure decision function. `misses_before` is the persisted total-miss count
/// **before** this miss.
///
/// The claiming worker's id is load-bearing. The budget is consumed **per
/// distinct worker**, so a worker that has already missed this task can miss it
/// again for free. The backoff makes the task eligible to every worker again,
/// this one included. Without the id, one incapable worker could exhaust the
/// whole budget by winning the claim race repeatedly. That would terminally
/// fail a run while a capable peer is live.
///
/// Split out from the async dispatch path so the whole release-vs-escalate
/// policy is unit-testable with no database and no worker. That policy covers
/// both budget bounds, the session carve-out, and the `0`-budget fail-fast.
#[must_use]
pub fn resolve_capability_miss(
    distinct_workers_before: &[String],
    misses_before: i32,
    worker_id: &str,
    max_redeliveries: u32,
    session_id: Option<uuid::Uuid>,
    live_workers_on_queue: &[String],
) -> CapabilityMissResolution {
    resolve_capability_miss_with_confidence(
        distinct_workers_before,
        misses_before,
        worker_id,
        max_redeliveries,
        session_id,
        live_workers_on_queue,
        MissEvidenceConfidence::Current,
    )
}

/// [`resolve_capability_miss`], told whether the miss evidence it is weighing
/// is known to be current (issue #804).
///
/// `PossiblyStale` forces the fleet answer to
/// [`FleetCapabilityEvidence::CapablePeerMayExist`]. That is not a fudge but
/// the literal truth. The distinct set may name a peer that has since
/// re-registered onto a capable build and invalidated its own entry. So a
/// capable peer may indeed exist. That one substitution withholds exactly the
/// two **evidence-derived** bounds. They are the primary distinct bound (gated
/// on `!CapablePeerMayExist`) and the configured total bound (gated on
/// `AllLiveWorkersMissed`). Every **ungated** bound stays in force: the
/// absolute `10x` ceiling, the `i32::MAX` storage ceiling, the zero-budget
/// fail-fast, and the session-pinned carve-out. AC3's "bounded release"
/// therefore still holds under suppression. A permanently-unreadable row
/// terminates at the ceiling rather than releasing forever.
///
/// Suppressing the *distinct* bound as well as the total one is deliberate. Its
/// input is `capability_miss_workers`, which is the very array a re-registration
/// invalidates, so its length is precisely what goes stale.
#[must_use]
pub fn resolve_capability_miss_with_confidence(
    distinct_workers_before: &[String],
    misses_before: i32,
    worker_id: &str,
    max_redeliveries: u32,
    session_id: Option<uuid::Uuid>,
    live_workers_on_queue: &[String],
    confidence: MissEvidenceConfidence,
) -> CapabilityMissResolution {
    let total_after = misses_before.saturating_add(1);
    let worker_is_new = !distinct_workers_before.iter().any(|w| w == worker_id);
    let distinct_before = i32::try_from(distinct_workers_before.len()).unwrap_or(i32::MAX);
    let distinct_after = if worker_is_new {
        distinct_before.saturating_add(1)
    } else {
        distinct_before
    };
    // The miss set as it stands *after* this claim: the claiming worker has
    // just proven it lacks the handler, so fleet coverage must count it.
    let mut miss_after: Vec<String> = distinct_workers_before.to_vec();
    if worker_is_new {
        miss_after.push(worker_id.to_string());
    }
    let evidence = match confidence {
        MissEvidenceConfidence::Current => {
            fleet_capability_evidence(live_workers_on_queue, &miss_after, worker_id)
        }
        // The miss set may name an already-invalidated peer, so no fleet-wide
        // conclusion may be drawn from it. See the doc comment above for why
        // this single substitution is the exact suppression required.
        MissEvidenceConfidence::PossiblyStale => FleetCapabilityEvidence::CapablePeerMayExist,
    };
    if !capability_miss_releasable(session_id) {
        return CapabilityMissResolution {
            action: CapabilityMissAction::Escalate,
            total_after,
            distinct_after,
            worker_is_new,
            evidence,
            misses_before,
            distinct_before: distinct_workers_before.len(),
        };
    }
    CapabilityMissResolution {
        action: capability_miss_decision(distinct_after, total_after, max_redeliveries, evidence),
        total_after,
        distinct_after,
        worker_is_new,
        evidence,
        misses_before,
        distinct_before: distinct_workers_before.len(),
    }
}
