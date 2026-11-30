//! Capability-miss handling: release, escalation and the terminal write.

use super::activity_start::lock_workflow_execution_row_only;
use super::capability_miss::{
    CapabilityMissAction, CapabilityMissEscalation, CapabilityMissResolution, CurrentMissState,
    EscalationCause, MissEvidenceConfidence, capability_miss_backoff, current_frontier_miss_state,
    escalation_from_persisted, miss_evidence_confidence, narrow_live_fleet,
    no_capable_worker_reason, resolve_capability_miss_with_confidence,
};
use super::finalize::{
    PreloadedFailureHistory, fail_task_and_execution_with_history, preload_failure_history,
};
use super::task_dispatch::TaskDispatchOutcome;
use crate::error::{CapabilityMissPhase, HarvestError, HarvestResult};
use crate::models::TaskQueueItem;
use crate::{queue, store};
use diesel_async::{AsyncConnection, AsyncPgConnection};

/// The handler a claiming worker turned out not to register (issue #804).
///
/// It bundles what `HarvestError::HandlerNotRegistered` carries, so the
/// parts always travel together. Every diagnostic on the miss path needs
/// all of them: the reason string, the log fields, and the re-raised error.
/// Split argument lists are how they drift apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MissingHandler<'a> {
    /// `"workflow"` or `"activity"` — the registry that was consulted.
    pub kind: &'static str,
    /// The registered name the claiming worker looked up and did not find.
    pub name: &'a str,
    /// Where in the dispatch cycle the miss was detected. Decides whether the
    /// release may clear the issue #494 timeout strike.
    pub phase: CapabilityMissPhase,
}

impl MissingHandler<'_> {
    /// The human half of the escalation reason string.
    #[must_use]
    pub fn detail(&self) -> String {
        format!("no {} handler registered for '{}'", self.kind, self.name)
    }

    /// The durable identity of the frontier this miss is about (issue #804).
    ///
    /// `capability_misses` / `capability_miss_workers` describe **one**
    /// frontier. That is the position where the workflow is stuck, and so the
    /// single handler a claiming worker must register to move it. The row
    /// records it so that claim can be checked, not assumed.
    ///
    /// `kind` is included, not just `name`. The two registries are separate
    /// namespaces. So an activity and a workflow may legitimately share a name
    /// and are different frontiers.
    #[must_use]
    pub fn frontier_key(&self) -> String {
        format!("{}:{}", self.kind, self.name)
    }
}

/// The two knobs that govern the capability-miss path (issue #804).
///
/// They are bundled because they mean something only together. The budget
/// decides *how many* redeliveries are allowed. The liveness window decides
/// *whether the fleet may withhold that bound at all*. Threading them
/// separately invites a call site that passes one and defaults the other.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CapabilityMissPolicy {
    /// `WorkerConfig::capability_miss_max_redeliveries`.
    pub max_redeliveries: u32,
    /// Liveness window for the worker-fleet lookup that gates the redelivery
    /// budget.
    ///
    /// Build it with [`capability_miss_fleet_stale_secs`], not
    /// [`worker_stale_secs`]. This window is applied to *peers*. So it must
    /// carry the fleet-wide floor that keeps a slower-but-healthy peer visible
    /// to a fast-heartbeating claimant.
    ///
    /// [`capability_miss_fleet_stale_secs`]: super::capability_miss_fleet_stale_secs
    /// [`worker_stale_secs`]: super::worker_stale_secs
    pub worker_stale_secs: i64,
}

/// One coherent observation of the miss evidence and the live fleet
/// (issue #804).
///
/// The fleet read and the miss read are separate statements. So under
/// `READ COMMITTED`, a registration can commit between them, and **both**
/// orderings lose (see [`miss_evidence_confidence`]). Therefore the miss
/// state is read on both sides of the fleet read. The two must agree
/// before any evidence-derived bound may fire.
///
/// A hand-written copy of the sequence at the commit boundary can drop the
/// bracket. That reopens the registration race the bracket closes. So both
/// the decision and its revalidation take their `(fleet, confidence)` pair
/// from [`observe_miss_and_fleet`], and the two cannot drift apart.
struct BracketedMissObservation {
    before: CurrentMissState,
    after: CurrentMissState,
    live_workers: Vec<String>,
    confidence: MissEvidenceConfidence,
}

/// Reads the miss state of `frontier`, then the live fleet, then the miss
/// state again. See [`BracketedMissObservation`].
async fn observe_miss_and_fleet(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    policy: CapabilityMissPolicy,
    frontier_reset_committed: bool,
    frontier: &str,
) -> BracketedMissObservation {
    let before =
        current_frontier_miss_state(conn, task, worker_id, frontier_reset_committed, frontier)
            .await;
    // Fleet evidence for the distinct-worker bound (issue #804). See
    // `read_live_fleet_or_degrade` for why a failure here degrades to
    // an empty set instead of propagating.
    let live_workers = read_live_fleet_or_degrade(conn, task, policy.worker_stale_secs).await;
    let after =
        current_frontier_miss_state(conn, task, worker_id, frontier_reset_committed, frontier)
            .await;
    let confidence = miss_evidence_confidence(&before, &after);
    BracketedMissObservation {
        before,
        after,
        live_workers,
        confidence,
    }
}

/// Read the live worker fleet for `task`'s queue, degrading to an EMPTY set.
///
/// A registry failure must not propagate. That would turn a transient blip
/// into a dispatch error that leaves the row `RUNNING` under a live worker.
/// There the poison-pill reclaimer, which requires a dead heartbeat, cannot
/// see it. An empty set is the conservative direction. It cannot contain
/// the claiming worker, so [`fleet_capability_evidence`] reports
/// [`FleetCapabilityEvidence::Unavailable`]. That withholds the
/// registry-derived configured-total bound, which fires only on confirmed
/// [`AllLiveWorkersMissed`] evidence. The distinct bound
/// and the absolute ceiling stay in force, so AC3 still holds. It also
/// makes the escalation reason say out loud that the fleet was not
/// confirmed.
///
/// The asymmetry with the compatibility read below is deliberate. An empty
/// *fleet* is inert, because it concludes nothing about peers. An empty
/// *compatibility set* actively asserts that cross-build peers are
/// ineligible. Only the first is safe to reach by degrading.
///
/// Only ever called on the miss path, which is rare by construction, so the
/// happy path never pays for this query.
///
/// [`fleet_capability_evidence`]: super::fleet_capability_evidence
/// [`FleetCapabilityEvidence::Unavailable`]: super::FleetCapabilityEvidence::Unavailable
/// [`AllLiveWorkersMissed`]: super::FleetCapabilityEvidence::AllLiveWorkersMissed
async fn read_live_fleet_or_degrade(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_stale_secs: i64,
) -> Vec<String> {
    let live = match crate::workers::live_workers_on_queue(
        conn,
        &task.queue_name,
        worker_stale_secs,
    )
    .await
    {
        Ok(workers) => workers,
        Err(error) => {
            tracing::warn!(
                task_id = %task.id,
                queue = %task.queue_name,
                %error,
                "could not read the live worker fleet for a capability miss; falling back to \
                 the configured redelivery budget alone"
            );
            return Vec::new();
        }
    };

    // Narrow to workers that could actually claim THIS task (issue #804).
    // A build-incompatible or label-ineligible worker never wins
    // the claim, so it never joins `capability_miss_workers` and would
    // otherwise hold the evidence at `CapablePeerMayExist` forever.
    //
    // A compat-set read FAILURE is not evidence of incompatibility. An empty
    // set in its place asserts that every cross-build peer is ineligible and
    // fabricates `AllLiveWorkersMissed`. That terminally fails the execution
    // at `budget + 1` while a declared, capable peer was live.
    // `narrow_live_fleet` therefore suppresses the build
    // axis on failure and keeps the still-readable label axis.
    let compat = match crate::build_routing::load_compat_set(conn).await {
        Ok(compat) => Some(compat),
        Err(error) => {
            tracing::warn!(
                task_id = %task.id,
                queue = %task.queue_name,
                %error,
                "could not read the build-compatibility declarations for a capability miss; \
                 keeping cross-build peers in the live fleet rather than concluding they are \
                 ineligible"
            );
            None
        }
    };
    narrow_live_fleet(
        &live,
        compat.as_ref(),
        task.required_build_id.as_deref(),
        task.required_capabilities.as_ref(),
    )
}

/// Give back the per-activity rate-limit token this claim spent, when it spent
/// one (issue #804 x #332).
///
/// `claim_task` debits a token in its `rate_limit_debit` CTE for any task
/// with a `rate_limit_key` whose activity is **not** circuit-breaker
/// tracked. For a tracked activity, the debit waits until dispatch (#369),
/// and the claim skips it. A capability miss can only be the untracked
/// case. The tracked set derives from the activities this worker
/// registers, so an activity it does not register cannot be in it. So a
/// present `rate_limit_key` means this claim debited. The presence check
/// alone is the correct and drift-proof predicate, like the gate of
/// `claim_task` itself.
///
/// Keeping the token would charge real capacity to a dispatch that ran
/// nothing. That matters on a slow bucket. The capable peer waits out a
/// refill interval it should not have to. The incapable worker, whose
/// release backoff starts at one second, is well placed to take the next
/// minted token too. So a worker that cannot run a low-refill activity can
/// starve it.
///
/// A refund failure is logged, never propagated. The release itself is the
/// load-bearing action. Failing the dispatch over unreturned capacity would
/// strand the row `RUNNING` under a live worker. That is strictly worse
/// than the leak, because the poison-pill reclaimer only recovers rows
/// whose worker has stopped heartbeating.
///
/// # Why this is deliberately NOT gated on still owning the claim
///
/// The unconditional refund can look like an over-credit. Take a stale
/// dispatcher that resumes after `poison_pill::reclaim_orphaned_tasks`
/// re-pended its task. It seems to "refund the replacement claim's token",
/// letting an extra activity through. Tokens are fungible, so the only meaningful question is
/// the **balance**: outstanding debits must equal the number of activities that
/// ran or are running. Trace it with a burst-`T` bucket, where `A` is the stale
/// dispatcher and `B` the replacement:
///
/// | step                                   | bucket | running |
/// |----------------------------------------|--------|---------|
/// | `A` claims (debits)                    | `T-1`  | 0       |
/// | orphan reclaim re-pends — **no refund**| `T-1`  | 0       |
/// | `B` claims (debits) and runs           | `T-2`  | 1       |
/// | `A` resumes and refunds *here*         | `T-1`  | 1       |
///
/// `T-1` for one running activity is the correct balance. The refund does not
/// take capacity from `B`; it returns the debit `A` stranded, because
/// `requeue_orphan` re-pends the row without touching the bucket. Gating this
/// on ownership would stop at `T-2` — a permanent leak on a `refill_rate = 0`
/// bucket, and the direction that starves the capable peer.
///
/// The refund is safe to make unconditional because each claim-time debit
/// gets at most one refund. `claim_task` debits every rate-limited claim it
/// grants (bar the breaker-tracked ones, unreachable here — see above). Four
/// sites return a claim-time debit: this one and the three named below. Each
/// runs at most once per dispatch, and no two share a dispatch. No other
/// path — retry requeue, orphan reclaim, timeout, cancel — refunds, so a
/// second credit for one debit cannot arise.
///
/// A retry-budget deferral (issue #1793) also refunds a claim-time debit. It
/// runs only after the handler lookup succeeds, so it never shares a dispatch
/// with a capability miss.
///
/// A drain release of a task that never started (issue #1813) also refunds.
/// It ends the dispatch before the handler lookup, so it never shares a
/// dispatch with a capability miss either.
///
/// A drain release of an attempt whose handler was never polled (issue
/// #1813) also refunds. That debit is a claim-time one, or the dispatch-time
/// one of a breaker-tracked activity. The release ends the dispatch before
/// the result path, so it never shares a dispatch with a retry-budget
/// deferral or with the sites above.
///
/// Pinned by `stale_dispatcher_refund_leaves_one_debit_for_the_live_claim` in
/// `capability_miss_tests`, which drives the exact interleaving above and
/// asserts the middle column.
#[doc(hidden)]
pub async fn refund_capability_miss_rate_limit_token(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
) {
    let Some(key) = task.rate_limit_key.as_deref() else {
        return;
    };
    if let Err(error) = queue::refund_rate_limit_token(conn, key).await {
        tracing::warn!(
            task_id = %task.id,
            rate_limit_key = %key,
            %error,
            "failed to refund the rate-limit token for a capability miss; the activity did not \
             run, so this leaks one token of capacity until the bucket refills"
        );
    }
}

/// Release a claim taken by a worker with no handler for the task's type, or
/// escalate it once the redelivery budget is exhausted (issue #804).
///
/// Returns [`TaskDispatchOutcome::Released`] on a release. The task is back
/// at `PENDING` with a backoff, and the poll loop sees a clean no-op: the
/// worker did nothing wrong. A lost claim returns the same outcome and
/// writes nothing. On escalation it routes through the ordinary
/// terminal-failure path and returns the error. That path is
/// [`commit_terminal_failure_if_still_claimed`], which appends
/// `WorkflowFailed` and moves the task to the DLQ like any other terminal
/// failure. So the terminal contract does not change. Only its *reason*
/// string and the delay before reaching it change.
///
/// # Errors
///
/// Returns [`HarvestError::HandlerNotRegistered`] when the escalation
/// commits. Returns a database error when the release or the terminal write
/// fails.
// Issue #1243: the codec registry pushed this one past the pedantic
// limit. A struct for the existing parameters is a wider refactor than
// routing codecs warrants.
#[allow(clippy::too_many_arguments)]
pub(super) async fn handle_capability_miss(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    metrics: &dyn crate::telemetry::MetricsRecorder,
    missing: MissingHandler<'_>,
    policy: CapabilityMissPolicy,
    // Issue #804: whether this dispatch committed a frontier reset. See
    // `capability_miss::frontier_miss_state` for why this replaces a DB
    // re-read.
    frontier_reset_committed: bool,
    // Issue #1243: configured codecs, so this write encodes under the
    // same registry replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<TaskDispatchOutcome> {
    // Issue #804: give back the rate-limit token this claim spent. The refund
    // is unconditional, before the release-vs-escalate branch. The activity did
    // not run in EITHER case, so the capacity was charged to a dispatch that
    // did nothing.
    refund_capability_miss_rate_limit_token(conn, task).await;

    // The handler this dispatch is stuck on. The counters of the row are
    // evidence ABOUT it (issue #804). Newly ingested history can move the
    // replay onto a different branch between two dispatches of the same task.
    // Examples are a pending signal, a due timer, or an external delta. No
    // park or inline progress needs to happen in between. So the counters can
    // carry the missers of a prior frontier. This key makes them apply only to
    // the handler a claiming worker must actually register.
    let frontier = missing.frontier_key();

    // Issue #804: decide on the counters as they stand NOW, not on the
    // claim-time snapshot in `task`. This dispatch may have retired a
    // frontier. A re-registration of a peer may have invalidated its own
    // stale evidence on this very row.
    //
    // The miss state is read on BOTH sides of the fleet read, and the two must
    // agree before any evidence-derived bound may fire. See
    // `miss_evidence_confidence` for why neither ordering is safe on its own.
    let BracketedMissObservation {
        before: before_fleet,
        after: after_fleet,
        live_workers,
        confidence,
    } = observe_miss_and_fleet(
        conn,
        task,
        worker_id,
        policy,
        frontier_reset_committed,
        &frontier,
    )
    .await;

    // A lost claim is not a decision to make. The escalation write is not
    // ownership-guarded, so deciding here would let a stale dispatcher
    // terminally fail a task another worker now owns.
    // Either read observing the loss is enough — the claim does not come back.
    let (Some((misses_before, distinct_before)), Some(_)) = (
        before_fleet.decidable_counters(),
        after_fleet.decidable_counters(),
    ) else {
        tracing::debug!(
            task_id = %task.id,
            "capability-miss state re-read matched no owned row; the claim was already \
             taken, so this dispatch makes no decision about it"
        );
        // `Released`, not `Completed`: this worker observed nothing about the
        // execution, so it must not be treated as a clean dispatch (see
        // `TaskDispatchOutcome`).
        return Ok(TaskDispatchOutcome::Released {
            clears_timeout_strike: missing.phase.clears_workflow_timeout_strike(),
        });
    };
    let distinct_before = distinct_before.to_vec();
    let resolution = resolve_capability_miss_with_confidence(
        &distinct_before,
        misses_before,
        worker_id,
        policy.max_redeliveries,
        task.session_id,
        &live_workers,
        confidence,
    );

    let ctx = CapabilityMissCtx {
        task,
        worker_id,
        metrics,
        missing,
    };
    match resolution.action {
        CapabilityMissAction::Release => {
            release_capability_miss(
                conn,
                ctx,
                misses_before,
                policy.max_redeliveries,
                &resolution,
            )
            .await
        }
        CapabilityMissAction::Escalate => {
            match escalate_capability_miss(conn, ctx, policy, frontier_reset_committed, codecs)
                .await?
            {
                Some(outcome) => Ok(outcome),
                // Withdrawn at the commit boundary: the row must still leave the
                // hands of this worker. Otherwise it would sit `RUNNING` under a LIVE
                // worker, where the orphan reclaimer (which needs a dead heartbeat)
                // cannot see it.
                None => {
                    release_capability_miss(
                        conn,
                        ctx,
                        misses_before,
                        policy.max_redeliveries,
                        &resolution,
                    )
                    .await
                }
            }
        }
    }
}

/// The per-dispatch identity a capability-miss arm needs (issue #804).
///
/// Bundled so the release and escalation arms take the same four values in the
/// same order and neither drifts a positional argument past the other.
#[derive(Clone, Copy)]
struct CapabilityMissCtx<'a> {
    task: &'a TaskQueueItem,
    worker_id: &'a str,
    metrics: &'a dyn crate::telemetry::MetricsRecorder,
    missing: MissingHandler<'a>,
}

/// Return an incapable claim to the queue for a peer (issue #804, AC1/AC2).
///
/// Shared by the ordinary release arm and by an escalation withdrawn at the
/// commit boundary. So the two can never drift on the backoff, the
/// phase-gated counter handling, or the metric.
async fn release_capability_miss(
    conn: &mut AsyncPgConnection,
    ctx: CapabilityMissCtx<'_>,
    misses_before: i32,
    max_redeliveries: u32,
    resolution: &CapabilityMissResolution,
) -> HarvestResult<TaskDispatchOutcome> {
    let CapabilityMissCtx {
        task,
        worker_id,
        metrics,
        missing,
    } = ctx;
    {
        {
            // Back off before the next redelivery, so the dwell window outlasts a
            // pod flip. Without it, the same incapable worker would spend the budget
            // in milliseconds by re-claiming its own released row.
            // The backoff is applied against the DB clock inside the release
            // statement, so host/Postgres skew cannot swallow it.
            // Scaled off the CURRENT frontier's miss count (issue #804), not
            // the claim-time snapshot. A frontier the fleet has not been asked
            // about yet must start at the base delay. It must not inherit a
            // prior frontier's backoff.
            let delay = capability_miss_backoff(misses_before);
            // The phase governs both conditional clauses of the release.
            // Issue #367's `crash_strikes` may only be cleared by a dispatch
            // that ran the handler to a conclusion. `attempt` may only be
            // restored by one that never reached the handler at all. See
            // `CapabilityMissPhase::clears_crash_strikes` /
            // `::restores_dispatch_attempt`.
            // The returned cardinality is the one this `UPDATE` committed, not
            // the one `observe_miss_and_fleet` snapshotted -- a peer's
            // re-registration can invalidate an entry in between. See
            // `release_task_for_capability_miss`.
            let released = queue::release_task_for_capability_miss(
                conn,
                // A stuck-running requeue keeps `crash_strikes`, so only
                // `attempt` tells this claim from a later one (issue #1917).
                &queue::TaskClaim::new(task.id, worker_id, task.attempt),
                delay,
                missing.phase,
                // The claim epoch this dispatch holds. A poison-pill requeue
                // bumps it and lets the SAME worker re-claim, so `worker_id`
                // alone would also match that replacement claim.
                task.crash_strikes,
                // The frontier these counters are evidence about. A release
                // that lands on a DIFFERENT handler than the row records
                // restarts the count at 1. It does not inherit the prior
                // frontier's missers.
                &missing.frontier_key(),
            )
            .await?;
            let Some(durable_distinct_workers) = released else {
                // A concurrent poison-pill reclaim (or an operator action) took
                // the row out from under this claim. Nothing to do and nothing
                // to count: this claim no longer holds the row.
                tracing::debug!(
                    task_id = %task.id,
                    "capability-miss release matched no row; the claim was already taken"
                );
                // Still `Released`, not `Completed`: this worker observed
                // nothing about the execution, so it must not be treated as a
                // clean dispatch (see `TaskDispatchOutcome`).
                return Ok(TaskDispatchOutcome::Released {
                    clears_timeout_strike: missing.phase.clears_workflow_timeout_strike(),
                });
            };
            metrics.record_task_capability_miss(
                &task.queue_name,
                &task.task_type,
                crate::telemetry::CAPABILITY_MISS_OUTCOME_RELEASED,
            );
            tracing::info!(
                task_id = %task.id,
                queue = %task.queue_name,
                task_type = %task.task_type,
                handler_kind = missing.kind,
                handler = missing.name,
                capability_misses = resolution.total_after,
                distinct_incapable_workers =
                    reported_distinct_workers(resolution, Some(durable_distinct_workers)),
                fleet_evidence = ?resolution.evidence,
                worker_is_new_misser = resolution.worker_is_new,
                max_redeliveries,
                backoff_secs = delay.as_secs(),
                "released task for a capable peer: no handler registered on this worker"
            );
            Ok(TaskDispatchOutcome::Released {
                clears_timeout_strike: missing.phase.clears_workflow_timeout_strike(),
            })
        }
    }
}

/// Whether an escalation decided a moment ago still stands at the commit
/// boundary (issue #804).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EscalationRevalidation {
    /// Commit the terminal failure, reporting the carried **fresh** resolution.
    ///
    /// The initial decision and the revalidation can both say `Escalate` for
    /// *different* causes. A task past the absolute release ceiling escalates
    /// as `BudgetExhausted` while every live worker has missed it. It escalates
    /// as `ReleaseCeilingExhausted` once a never-tried capable peer appears.
    /// Reporting the obsolete cause would tell an operator no live worker
    /// registers the handler when one demonstrably does (issue #804). So the
    /// fresh resolution travels with the verdict. It derives the reason string,
    /// the metric label, and the log line.
    Stands(CapabilityMissResolution),
    /// Abandon it — the reason is `&'static str` so the log line and the test
    /// assert on the same value.
    Withdrawn(&'static str),
}

/// Decides whether an escalation still stands at the commit boundary.
///
/// A decision may become a terminal write only if this worker still holds
/// the claim *and* a re-run against freshly-read evidence reaches the same answer.
/// Both inputs are re-read immediately before this call, so `Stands`
/// means "no awaited read separates this conclusion from its commit".
///
/// Withdrawal is always safe. The row returns to the release path, which
/// is itself ownership-guarded and a no-op on a lost claim. The bounds of
/// AC3 are unaffected. The absolute ceiling and the storage ceiling are
/// re-evaluated on every redelivery. So a task that genuinely has no
/// capable worker still terminates.
pub(super) const fn revalidate_escalation(
    current: &CurrentMissState,
    fresh: Option<CapabilityMissResolution>,
) -> EscalationRevalidation {
    match current {
        // A row that changed hands must not be failed by the dispatcher that
        // lost it. This is the cheap, early half of that guard. The terminal
        // write itself re-checks ownership under the row's `FOR UPDATE` lock,
        // because an unlocked re-read only narrows the window.
        CurrentMissState::ClaimLost => EscalationRevalidation::Withdrawn("claim_lost"),
        _ => match fresh {
            Some(fresh) => match fresh.action {
                CapabilityMissAction::Escalate => EscalationRevalidation::Stands(fresh),
                // A capable peer went live, or its evidence was invalidated,
                // between the decision and here. Release rather than fail the
                // run it can serve.
                CapabilityMissAction::Release => {
                    EscalationRevalidation::Withdrawn("evidence_changed")
                }
            },
            // Unreachable in practice: `decidable_counters` returns `None` only
            // for `ClaimLost`, which the arm above already took. Withdrawing is
            // the safe direction for a state with no counters to re-decide from.
            None => EscalationRevalidation::Withdrawn("evidence_unavailable"),
        },
    }
}

/// Pay the escalation's expensive read, then re-validate it (issue #804).
///
/// The history load must not run *after* the last evidence check. It is an
/// awaited read whose cost grows with the history. So it would widen the
/// window in which a capable peer can go live unnoticed. That window must
/// stay "a few microseconds of in-memory work". The read is paid here
/// first. The committing call *consumes* the returned
/// [`PreloadedFailureHistory`]. So the ordering is a compile-time property,
/// not a comment that can drift.
///
/// Only then are the evidence and the fleet re-read and the same pure
/// decision re-run. A peer that re-registered during the history load
/// appears here as a cleared miss entry or as a newly-live capable worker.
/// Both flip the answer to `Release`.
async fn prepare_escalation_commit(
    conn: &mut AsyncPgConnection,
    ctx: CapabilityMissCtx<'_>,
    policy: CapabilityMissPolicy,
    frontier_reset_committed: bool,
) -> (PreloadedFailureHistory, EscalationRevalidation) {
    let CapabilityMissCtx {
        task,
        worker_id,
        missing,
        ..
    } = ctx;
    let frontier = missing.frontier_key();
    let preloaded = preload_failure_history(conn, task).await;
    let revalidation = revalidate_escalation_evidence(
        conn,
        EscalationEvidenceRecheck {
            task,
            worker_id,
            policy,
            frontier_reset_committed,
            frontier: &frontier,
        },
    )
    .await;
    (preloaded, revalidation)
}

/// The inputs the escalation's evidence re-decision needs, and nothing else.
///
/// It is deliberately narrower than [`CapabilityMissCtx`]. The re-decision
/// reads evidence, so it must not carry a metrics recorder, because a
/// re-read is not an emission point. It must not carry the missing-handler
/// *detail* either: that human-facing rendering is what was already decided
/// from. It does carry the frontier KEY, because that is not a rendering.
/// It is the identity the counters are evidence about. Without it the
/// re-read cannot tell whose missers it is looking at.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct EscalationEvidenceRecheck<'a> {
    /// The claim the dispatcher holds.
    pub task: &'a TaskQueueItem,
    /// The worker whose escalation is being re-decided.
    pub worker_id: &'a str,
    /// The configured budget and staleness policy.
    pub policy: CapabilityMissPolicy,
    /// Whether this dispatch already committed a frontier reset.
    pub frontier_reset_committed: bool,
    /// The frontier this miss is about (`{kind}:{name}`), so the re-read
    /// applies the row's counters only if they are evidence about THIS handler
    /// (issue #804).
    pub frontier: &'a str,
}

/// The escalation half of a terminal write: what to re-decide from, and how to
/// report the decision it lands on.
///
/// The two travel together on purpose. A re-decision that cannot change the
/// reported reason lets the boundary escalate for a fresh cause while paging
/// with the stale one. So the boundary never accepts one without the other.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct EscalationCommit<'a> {
    /// What to re-read and re-decide from, under the task lock.
    pub recheck: EscalationEvidenceRecheck<'a>,
    /// Renders the terminal reason for whatever resolution the re-decision
    /// lands on.
    pub derive_reason: &'a (dyn Fn(&CapabilityMissResolution) -> String + Send + Sync),
}

/// Re-decide an escalation from freshly-read evidence.
///
/// The pre-transaction check shares it with the authoritative re-check
/// inside the terminal transaction. The first check avoids opening a
/// transaction at all when the evidence has already moved. Sharing keeps
/// the two from drifting on how evidence is observed or how a verdict is
/// derived from it.
async fn revalidate_escalation_evidence(
    conn: &mut AsyncPgConnection,
    recheck: EscalationEvidenceRecheck<'_>,
) -> EscalationRevalidation {
    let EscalationEvidenceRecheck {
        task,
        worker_id,
        policy,
        frontier_reset_committed,
        frontier,
    } = recheck;
    // The revalidation uses the SAME bracketed observation the decision does
    // (issue #804). A single miss read here reintroduces the registration
    // race. A peer re-registering between that read and the fleet read is
    // still named in the miss array while already appearing live. That derives
    // `AllLiveWorkersMissed` and fails a run a capable worker could serve.
    let BracketedMissObservation {
        before,
        after,
        live_workers,
        confidence,
    } = observe_miss_and_fleet(
        conn,
        task,
        worker_id,
        policy,
        frontier_reset_committed,
        frontier,
    )
    .await;
    // Either read observing a lost claim is enough, because the claim does not
    // come back. So `before` decides and `after` only has to agree the claim
    // is held. Re-decide from the fresh reads and carry the WHOLE resolution,
    // not just its verdict. An escalation that still stands may now stand for
    // a different reason. The reason is what an operator is paged with
    // (issue #804).
    let fresh = match (before.decidable_counters(), after.decidable_counters()) {
        (Some((misses, distinct)), Some(_)) => Some(resolve_capability_miss_with_confidence(
            distinct,
            misses,
            worker_id,
            policy.max_redeliveries,
            task.session_id,
            &live_workers,
            confidence,
        )),
        // No owned row: `revalidate_escalation` withdraws on `ClaimLost`
        // regardless, so there is nothing to re-decide from.
        _ => None,
    };
    let observed = if matches!(after, CurrentMissState::ClaimLost) {
        &after
    } else {
        &before
    };
    revalidate_escalation(observed, fresh)
}

/// Which distinct-worker count a capability-miss log line may report
/// (issue #804).
///
/// The two branches have **opposite** correct answers, and it is easy to swap
/// them. A swapped release log reports the pre-claim count it must not use. A
/// swapped escalation log reports the post-claim count it must not use. Both go
/// through here so they cannot drift.
///
/// - `Some(durable)` — the release branch. The value is what the release
///   `UPDATE` itself returned, so it *is* the durable set, matching
///   `capability_misses` (also reported post-update) on the same line. It is
///   deliberately **not** `resolution.distinct_after`, which is derived from
///   the snapshot `observe_miss_and_fleet` read. A peer restarting onto a
///   capable build can `array_remove` an entry between that read and the
///   write. That leaves the snapshot one higher than the row.
/// - `None` — the escalation branch never runs that `UPDATE`, so the claimant
///   was never appended and there is no post-update count to report. The
///   persisted set is the pre-claim count, matching `completed_releases` and the
///   reason string on the same line.
///
/// The two sources also have different Rust types (`i32` vs `usize`), and
/// `tracing` accepts either, so a swap compiles silently. The
/// helper normalises to one type so the choice is a deliberate argument rather
/// than an incidental field name.
pub(super) fn reported_distinct_workers(
    resolution: &CapabilityMissResolution,
    released: Option<i32>,
) -> i64 {
    released.map_or_else(
        || i64::try_from(resolution.distinct_before).unwrap_or(i64::MAX),
        i64::from,
    )
}

/// Log an escalation withdrawn at the terminal write, naming why.
fn log_terminal_withdrawal(task: &TaskQueueItem, write: &TerminalWriteOutcome) {
    let reason = match write {
        TerminalWriteOutcome::ClaimLost => "claim_lost",
        TerminalWriteOutcome::EvidenceChanged(reason) => reason,
        TerminalWriteOutcome::Committed(_) => return,
    };
    tracing::info!(
        task_id = %task.id,
        queue = %task.queue_name,
        reason,
        "withdrew a capability-miss escalation at the terminal write; releasing instead"
    );
}

/// Renders an escalation's cause, reason string and metric label from one
/// resolution (issue #804). So the three can never tell an operator different
/// stories about the same escalation.
///
/// The *reported* counts are the persisted ones. The decision was made on the
/// post-increment distinct count, because this claim is evidence. But the
/// escalation branch never runs the release `UPDATE`. So no redelivery and no
/// distinct-worker append actually happened for this claim. The same rule
/// covers the log field.
struct EscalationReporter {
    detail: String,
    max_redeliveries: u32,
    session_id: Option<uuid::Uuid>,
}

impl EscalationReporter {
    fn escalation(resolution: &CapabilityMissResolution) -> CapabilityMissEscalation {
        escalation_from_persisted(
            resolution.misses_before,
            resolution.distinct_before,
            resolution,
        )
    }

    fn cause(&self, resolution: &CapabilityMissResolution) -> EscalationCause {
        EscalationCause::resolve(
            self.max_redeliveries,
            self.session_id,
            Self::escalation(resolution),
        )
    }

    fn reason(&self, resolution: &CapabilityMissResolution) -> String {
        no_capable_worker_reason(
            &self.detail,
            self.max_redeliveries,
            self.session_id,
            Self::escalation(resolution),
        )
    }
}

/// The log line for an escalation, keyed on the cause.
///
/// The message must match the branch, not just carry a field naming it. A
/// session-pinned escalation is NOT evidence that the queue has no capable
/// worker (see [`no_capable_worker_reason`]). Logging it as such sends
/// whoever reads logs after a page to look for a missing deploy that may
/// not exist.
const fn escalation_log_message(cause: EscalationCause) -> &'static str {
    match cause {
        EscalationCause::SessionPinned(_) => {
            "escalated task: pinned to a worker session whose host does not register the handler"
        }
        EscalationCause::ZeroBudgetFailFast => {
            "escalated task: capability-miss redelivery is disabled (capability_miss_max_redeliveries = 0), so the task was never offered to a peer"
        }
        EscalationCause::BudgetExhausted {
            fleet_confirmed: true,
            ..
        } => "escalated task: no capable worker on this queue registers the handler",
        EscalationCause::BudgetExhausted {
            fleet_confirmed: false,
            ..
        } => {
            "escalated task: the redelivery budget was exhausted, but the worker registry could not confirm the live fleet (this worker is not listed against this queue); a capable worker may still exist"
        }
        EscalationCause::ReleaseCeilingExhausted {
            capable_peer_may_exist: false,
            ..
        } => {
            "escalated task: hit the absolute capability-miss release ceiling with fewer distinct workers than the budget allows; check the workers that missed it before concluding the queue lacks the handler"
        }
        EscalationCause::ReleaseCeilingExhausted {
            capable_peer_may_exist: true,
            ..
        } => {
            "escalated task: hit the absolute capability-miss release ceiling while a live worker on this queue had still never missed it; check whether that worker is saturated, draining, or advertising a stale queue list"
        }
    }
}

/// Whether the ownership-guarded terminal write actually committed (issue #804).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum TerminalWriteOutcome {
    /// The claim was still held under the row lock; the failure is durable.
    ///
    /// Carries the resolution the boundary actually decided from when an
    /// evidence re-check was attached (issue #804). So the caller's log reports
    /// the same story the persisted reason string tells.
    Committed(Option<CapabilityMissResolution>),
    /// The row changed hands. Nothing was written.
    ClaimLost,
    /// The claim was still held, but the capability-miss evidence moved under
    /// the lock. A peer re-registered and is no longer named as incapable. So
    /// the run this was about to fail terminally now has a worker that can
    /// serve it. Nothing was written (issue #804).
    EvidenceChanged(&'static str),
}

/// Fail the task and its execution **only if this worker still holds the
/// claim**, atomically (issue #804).
///
/// Three earlier guards narrow the window between an escalation's last
/// ownership check and its terminal write. They re-read the row
/// ([`current_frontier_miss_state`]), hoist the history load out of the way
/// ([`preload_failure_history`]), and re-validate the decision
/// ([`revalidate_escalation`]). None of them *closes* it. The check and the
/// write stay separate database operations. [`queue::fail_task`] accepts any
/// `PENDING`/`RUNNING` row regardless of `worker_id`. So a poison-pill reclaim
/// or an operator action landing in between still lets a stale dispatcher
/// terminally fail the **new** owner's task. It appends `WorkflowFailed` to a
/// run that a capable worker had just picked up.
///
/// This makes the check and the write one transaction. The lock on the
/// task row is held from the guard to the last write. A concurrent transfer
/// has three cases:
///
/// - It commits before the guard runs. The guard sees it, so nothing is
///   written.
/// - It holds the row lock while the guard runs. The guard skips the row,
///   so nothing is written. See [`queue::claim_still_held_for_update`] on
///   why the guard does not *wait*.
/// - It starts after the guard has the lock. It blocks until this
///   transaction commits, and then finds a row that is already terminal.
///
/// No interleaving lets the guard pass and the write land on the claim of
/// another worker.
///
/// **The claim, not just the worker.** The guard matches `crash_strikes` as
/// well as `worker_id`. `poison_pill::requeue_orphan` hands a
/// reclaimed row back to the pool with the *same* `worker_id` still eligible
/// to re-claim it. A `(state, worker_id)`-only guard would pass for the new
/// claim. This stale escalation would then terminally fail work that had
/// just been legitimately restarted.
///
/// **Event id.** The preloaded `next_event_id` is re-derived under the lock
/// on the execution row before it is used. It was read before this
/// transaction opened, and a parallel activity completion may have consumed
/// it. An append at a consumed id aborts the terminal transaction on
/// `UNIQUE(workflow_exec_id, event_id)` and strands the row `RUNNING` under a
/// live worker. The history hoist is preserved: the *full* history load stays
/// outside; only the indexed `MAX(event_id)` runs here.
///
/// **Lock order.** The execution row is locked first, then the task row.
/// That is the documented order of `harvest_task_queue`:
/// `enforce_activity_timeout`, `finalize_activity_completion`, and the write
/// path below all take execution → task. Taking the task row first would
/// invert against them. That risks an ABBA deadlock on exactly the terminal
/// path this guard protects.
///
/// **Evidence, not just ownership.** A peer re-registering clears itself from
/// the task's `capability_miss_workers` without touching `worker_id` or
/// `crash_strikes`, so the claim guard above is blind to it. The escalation
/// would still commit and terminally fail a run the newly-capable peer could
/// serve. When `recheck` is `Some`, the escalation is therefore re-decided
/// from evidence read *under the task lock*. That is the authoritative
/// decision. The pre-transaction check in
/// [`prepare_escalation_commit`] is kept as a cheap early exit, not as the
/// guarantee. Neither read takes a new lock. The miss state is the row
/// already held, and the fleet read is an unlocked `SELECT`. So the
/// re-read adds no new lock edge.
///
/// Honest scope: the *reason string* is still the one derived outside the
/// transaction. So an escalation that stands here, but for a subtly
/// different cause, is reported with the second-most-recent cause. That is
/// a diagnostic nuance, not a correctness gap. The metric label cannot move
/// between the two (see [`EscalationCause::outcome_label`]). This re-check
/// changes only *whether* the escalation stands at all.
///
/// `before_write` runs once, after the guard passes and before the write.
/// So the page-severity counter of a caller still fires when the write
/// itself fails transiently, the case that most needs the page. It never
/// fires for an escalation that was withdrawn.
///
/// # Errors
///
/// Returns an error when the owner fence fails, and propagates any database
/// error. The transaction rolls back, so a failed terminal write never leaves
/// a partially-failed run.
#[doc(hidden)]
// Issue #1243: the codec registry pushed this one past the pedantic
// limit. A struct for the existing parameters is a wider refactor than
// routing codecs warrants.
#[allow(clippy::too_many_arguments)]
pub async fn commit_terminal_failure_if_still_claimed<F>(
    conn: &mut AsyncPgConnection,
    task: &TaskQueueItem,
    worker_id: &str,
    error: &str,
    preloaded: PreloadedFailureHistory,
    escalation: Option<EscalationCommit<'_>>,
    before_write: F,
    // Issue #1243: configured codecs, so this write encodes under the
    // same registry replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<TerminalWriteOutcome>
where
    F: Fn(Option<&CapabilityMissResolution>) + Send + Sync,
{
    let error = error.to_string();
    Box::pin(
        conn.transaction::<TerminalWriteOutcome, HarvestError, _>(async |conn| {
            // Issue #2251: the owner fence comes first.
            crate::replication::assert_decision_fence(conn).await?;
            // Lock the execution row FIRST (the documented execution -> task
            // order) and re-derive the event id under that lock. The preloaded
            // id was read *before* this transaction opened. A parallel activity
            // completing in between has already consumed it. Appending at a
            // consumed id aborts the whole terminal transaction on
            // `UNIQUE(workflow_exec_id, event_id)`. That leaves the row
            // `RUNNING` under a LIVE incapable worker. The row is then
            // unclaimable, and invisible to orphan reclamation, which requires
            // a dead heartbeat (issue #804).
            //
            // This does not undo the history hoist. The hoist moved the *full*
            // `store::load_history` out of the window, whose cost grows with
            // the history. `next_event_id_for` is an indexed `MAX(event_id)`
            // whose cost does not. It takes the same execution-row lock, so it
            // replaces the explicit lock rather than adding a read.
            let preloaded = match preloaded {
                PreloadedFailureHistory::Loaded { exec_id, .. } => {
                    PreloadedFailureHistory::Loaded {
                        exec_id,
                        next_event_id: store::next_event_id_for(conn, exec_id).await?,
                    }
                }
                // Appends nothing, so there is no id to refresh -- but the
                // execution row is still locked first, for the ordering.
                other => {
                    if let Some(exec_id) = other.exec_id() {
                        lock_workflow_execution_row_only(conn, exec_id).await?;
                    }
                    other
                }
            };
            if !queue::claim_still_held_for_update(
                conn,
                task.id,
                worker_id,
                task.crash_strikes,
                task.attempt,
            )
            .await?
            {
                return Ok(TerminalWriteOutcome::ClaimLost);
            }
            // This worker holds the claim under the lock. Re-decide the escalation from
            // evidence read UNDER that lock. Ownership does not move when a
            // peer re-registers. So the guard above cannot see a peer that
            // cleared itself from `capability_miss_workers` between the
            // pre-transaction observation and this point.
            let fresh = match escalation {
                None => None,
                Some(escalation) => {
                    match revalidate_escalation_evidence(conn, escalation.recheck).await {
                        EscalationRevalidation::Withdrawn(reason) => {
                            return Ok(TerminalWriteOutcome::EvidenceChanged(reason));
                        }
                        EscalationRevalidation::Stands(fresh) => Some(fresh),
                    }
                }
            };
            // The escalation still stands, but possibly for a DIFFERENT cause
            // than the pre-transaction decision found. The operator is paged with
            // the cause. So derive the reason from the evidence this boundary
            // actually decided on, never from the older one (issue #804).
            let error = match (fresh.as_ref(), escalation.as_ref()) {
                (Some(fresh), Some(escalation)) => (escalation.derive_reason)(fresh),
                _ => error.clone(),
            };
            before_write(fresh.as_ref());
            fail_task_and_execution_with_history(conn, task, worker_id, &error, preloaded, codecs)
                .await?;
            Ok(TerminalWriteOutcome::Committed(fresh))
        }),
    )
    .await
}

/// Route an exhausted capability miss through the ordinary terminal-failure
/// path (issue #804).
///
/// Split out of [`handle_capability_miss`] to keep the release arm
/// readable next to the escalation arm. The release arm runs on every
/// ordinary redelivery. The escalation arm runs at most once per task.
///
/// Returns `Ok(None)` when the escalation is withdrawn at the commit boundary;
/// the caller then falls through to the release path.
///
/// # Errors
///
/// Returns [`HarvestError::HandlerNotRegistered`] when the terminal failure
/// commits. Returns the error of
/// [`commit_terminal_failure_if_still_claimed`] when the write fails.
async fn escalate_capability_miss(
    conn: &mut AsyncPgConnection,
    ctx: CapabilityMissCtx<'_>,
    policy: CapabilityMissPolicy,
    frontier_reset_committed: bool,
    // Issue #1243: configured codecs, so this write encodes under the
    // same registry replay decodes with.
    codecs: &crate::payload_codec::PayloadCodecs,
) -> HarvestResult<Option<TaskDispatchOutcome>> {
    let CapabilityMissCtx {
        task,
        worker_id,
        metrics,
        missing,
    } = ctx;
    let max_redeliveries = policy.max_redeliveries;
    // The identity the row's counters are evidence about.
    let frontier = missing.frontier_key();

    let (preloaded, revalidation) =
        prepare_escalation_commit(conn, ctx, policy, frontier_reset_committed).await;
    // The re-decided resolution, not the one from a moment ago. An escalation
    // that still stands may stand for a *different* cause now. The cause is
    // what the reason string, the metric label, and the log line report
    // (issue #804).
    let EscalationRevalidation::Stands(resolution) = revalidation else {
        let EscalationRevalidation::Withdrawn(why) = revalidation else {
            unreachable!("EscalationRevalidation has exactly two variants")
        };
        tracing::info!(
            task_id = %task.id,
            queue = %task.queue_name,
            reason = why,
            "withdrew a capability-miss escalation at the commit boundary; releasing instead"
        );
        return Ok(None);
    };

    // Resolve the cause ONCE. Derive the reason string, the metric label,
    // and the log line from it. Then the three never tell an operator
    // different stories about one escalation.
    //
    // The decision was made on the POST-increment distinct count, because this
    // claim is evidence. But the *reported* counts are the persisted ones. This
    // branch never runs the release UPDATE. So no redelivery and no
    // distinct-worker append actually happened for this claim. Reporting the
    // post-increment total here would tell an operator that N+1 redeliveries
    // occurred when only N did.
    let escalation = escalation_from_persisted(
        resolution.misses_before,
        resolution.distinct_before,
        &resolution,
    );
    let cause = EscalationCause::resolve(max_redeliveries, task.session_id, escalation);
    let reason = no_capable_worker_reason(
        &missing.detail(),
        max_redeliveries,
        task.session_id,
        escalation,
    );
    // The `before_write` closure below records the counter BEFORE the
    // terminal write, deliberately. The page-severity
    // `harvest_no_capable_worker` rule selects on this counter. The terminal
    // write can fail transiently, and that case most needs the page. A failed
    // `fail_task_and_execution` leaves the row `RUNNING` under a *live* worker.
    // There the poison-pill orphan reclaimer (which requires a dead heartbeat)
    // cannot see it. A metric after the `?` would silence the alert in exactly
    // that stranding case.
    //
    // The counter therefore reports the escalation *decision*, which is final
    // by the time it is emitted. A stranded row is re-claimed later and
    // escalates again, so the counter is at-least-once rather than
    // exactly-once — the right trade for a paging signal.
    //
    // The label is cause-specific: only budget exhaustion actually offered the
    // task around the queue, so only it may page the fleet-exhaustion rule.
    // See `EscalationCause::outcome_label`.
    // Derive the reported cause from whichever resolution the boundary
    // actually decided on. The pre-transaction and the in-transaction paths
    // both go through this one closure. So the reason string, the metric
    // label, and the log line can never disagree about the same escalation.
    let reporter = EscalationReporter {
        detail: missing.detail(),
        max_redeliveries,
        session_id: task.session_id,
    };
    let reason_of = |resolution: &CapabilityMissResolution| reporter.reason(resolution);
    let write = commit_terminal_failure_if_still_claimed(
        conn,
        task,
        worker_id,
        &reason,
        preloaded,
        // The authoritative evidence re-decision: read under the task lock,
        // so a peer that re-registered after the pre-transaction check
        // cannot be missed (issue #804).
        Some(EscalationCommit {
            recheck: EscalationEvidenceRecheck {
                task,
                worker_id,
                policy,
                frontier_reset_committed,
                frontier: &frontier,
            },
            derive_reason: &reason_of,
        }),
        |fresh| {
            let label = fresh.map_or_else(
                || cause.outcome_label(),
                |r| reporter.cause(r).outcome_label(),
            );
            metrics.record_task_capability_miss(&task.queue_name, &task.task_type, label);
        },
        codecs,
    )
    .await?;
    let (resolution, cause) = match write {
        TerminalWriteOutcome::Committed(fresh) => {
            let resolution = fresh.unwrap_or(resolution);
            (resolution, reporter.cause(&resolution))
        }
        TerminalWriteOutcome::ClaimLost | TerminalWriteOutcome::EvidenceChanged(_) => {
            log_terminal_withdrawal(task, &write);
            return Ok(None);
        }
    };
    let message = escalation_log_message(cause);
    tracing::error!(
        task_id = %task.id,
        queue = %task.queue_name,
        task_type = %task.task_type,
        handler_kind = missing.kind,
        handler = missing.name,
        completed_releases = resolution.misses_before,
        distinct_incapable_workers = reported_distinct_workers(&resolution, None),
        fleet_evidence = ?resolution.evidence,
        max_redeliveries,
        session_pinned = task.session_id.is_some(),
        session_id = ?task.session_id,
        outcome = cause.outcome_label(),
        "{message}"
    );
    Err(HarvestError::HandlerNotRegistered {
        kind: missing.kind,
        name: missing.name.to_owned(),
        phase: missing.phase,
    })
}
