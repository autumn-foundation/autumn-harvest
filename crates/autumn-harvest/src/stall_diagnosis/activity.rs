//! The classifier and precedence of one pending activity row.

use super::blocked_on::{BlockedOn, BlockingCircuitPhase};
use super::facts::PendingActivityFacts;
use jiff::Timestamp;

/// Does the activity's circuit breaker block dispatch right now?
///
/// `true` for a half-open breaker: a probe is admissible now.
///
/// `true` for an open breaker whose cooldown will not clear by the row's
/// effective dispatch instant (`max(now, scheduled_at)`).
///
/// `false` for a closed or absent breaker, and for an organically-tripped
/// open breaker whose cooldown clears by then.
/// `CircuitBreakerRegistry::on_dispatch` then admits the row's own next
/// attempt as the recovery probe, so nothing fast-fails it (issue #1193).
///
/// A forced-open breaker ignores its cooldown field and always blocks;
/// only `force-close` clears it (issue #1193).
///
/// Shared by [`classify_pending_activity`], [`activity_precedence_for_facts`]
/// and the diagnose endpoint's reason-code builder, so all three name the
/// same set of currently-blocking rows (issue #1371).
#[must_use]
pub fn activity_circuit_currently_blocks(facts: &PendingActivityFacts, now: Timestamp) -> bool {
    match facts.circuit_phase {
        None => false,
        Some(BlockingCircuitPhase::HalfOpen) => true,
        Some(BlockingCircuitPhase::Open) => {
            let effective_dispatch_instant = facts.scheduled_at.max(now);
            let organic_cooldown_clears_by_dispatch = !facts.circuit_forced_open
                && facts
                    .circuit_cooldown_until
                    .is_some_and(|deadline| effective_dispatch_instant >= deadline);
            !organic_cooldown_clears_by_dispatch
        }
    }
}

/// Rank a pending-activity verdict by how hard its impediment is to clear.
///
/// Higher wins. Used to pick the **worst** verdict across a fan-out so a single
/// stuck slot among nineteen healthy ones is never reported as healthy.
///
/// Non-activity verdicts rank `0`: this helper is only ever applied to the
/// output of [`classify_pending_activity`].
#[must_use]
pub const fn activity_precedence(blocked: &BlockedOn) -> u8 {
    match blocked {
        BlockedOn::ActivityQueuePaused { .. } => 11,
        // The narrower operator hold. It ranks just under the queue pause,
        // which is the broader lever: lifting this one alone still leaves a
        // queue-held row blocked. It ranks above everything below, because a
        // triaging operator must see a deliberate hold first.
        BlockedOn::ActivityPaused { .. } => 10,
        BlockedOn::ActivityNoWorker { .. } => 9,
        // Permanent, like the two above it: a bucket row that does not exist
        // never refills, so this outranks every self-healing gate below.
        BlockedOn::ActivityRateLimitBucketMissing { .. } => 8,
        // Issue #1193: the three observable circuit shapes are ranked by
        // health severity, not lumped into one tier. The fold in
        // `classify_execution` keeps the first max. So a same-rank tie between
        // two DIFFERENT healths picks the milder one by row order. That masks
        // a worse condition elsewhere in the fan-out.
        //
        // - FORCED-open (`Stalled`). It used to share a tier with organic-open.
        //   Both were `Stalled`, so the tie did not matter. Once they diverged
        //   (`Stalled` vs `Degraded`), a tie could mask the stall behind the
        //   self-healing one.
        // - ORGANIC-open (`Degraded`). It used to share a tier with `HalfOpen`.
        //   Then `HalfOpen` stayed `Healthy` and organic-open became
        //   `Degraded`. The same masking risk then applied the other way. A
        //   `HalfOpen` row ordered first could report the execution `healthy`.
        //   It did so even while another activity's organic trip headed toward
        //   a terminal, non-retryable failure.
        // - HALF-OPEN (`Healthy`): admits a probe now and closes on success, so
        //   it is the least severe of the three. It still ranks above the
        //   healthy self-healing gates below, which keeps the pre-#1193 order.
        //   That tie is only cosmetic, because every rank below is `Healthy`.
        BlockedOn::ActivityCircuitOpen {
            phase: BlockingCircuitPhase::Open,
            forced_open: true,
            ..
        } => 7,
        BlockedOn::ActivityCircuitOpen {
            phase: BlockingCircuitPhase::Open,
            forced_open: false,
            ..
        } => 6,
        BlockedOn::ActivityCircuitOpen { .. } => 5,
        BlockedOn::ActivityConcurrencyDeferred { .. } => 4,
        BlockedOn::ActivityRateLimited { .. } => 3,
        // A row with recorded failure evidence outranks a clean dispatcher
        // deferral: the failure is the more actionable of the two.
        BlockedOn::ActivityRetrying { .. } => 2,
        BlockedOn::ActivityDeferred { .. } => 1,
        _ => 0,
    }
}

/// Allocation-free precedence-only mirror of
/// `activity_precedence(&classify_pending_activity(facts, now))`.
///
/// The activity fold of `classify_execution` ranks every pending row to find
/// the single worst one. But `classify_pending_activity` clones
/// `activity_name`/`last_error`/etc. on most branches to build the full
/// `BlockedOn`. That work is wasted for every row except the winner.
///
/// This function walks the *identical* branch order and guard conditions. That
/// includes the `&& let Some(...)` guards: a flag set without its companion
/// field falls through to the next branch. It returns only the precedence
/// integer, with no `String` clone and no `BlockedOn` allocation. So a wide
/// fan-out is ranked in one allocation-free pass. The real `BlockedOn` is
/// built once, for the winning row only.
///
/// # Invariant
///
/// For every `facts`/`now` this MUST return the same value as
/// `activity_precedence(&classify_pending_activity(facts, now))`. Mirror any
/// change to the branch order or conditions of `classify_pending_activity`
/// here. The property test
/// `activity_precedence_for_facts_props::matches_classify_then_precedence`
/// keeps the two functions from drifting apart.
#[must_use]
pub(super) fn activity_precedence_for_facts(facts: &PendingActivityFacts, now: Timestamp) -> u8 {
    if facts.task_state != "PENDING" {
        return if facts.claimant_is_live.unwrap_or(facts.has_live_worker) {
            0 // HealthyInProgress
        } else {
            9 // ActivityNoWorker
        };
    }
    if facts.queue_paused {
        return 11; // ActivityQueuePaused
    }
    if facts.activity_paused && facts.activity_name.is_some() {
        return 10; // ActivityPaused
    }
    if !facts.has_live_worker {
        return 9; // ActivityNoWorker
    }
    if facts.rate_limit_bucket_missing && facts.rate_limit_key.is_some() {
        return 8; // ActivityRateLimitBucketMissing
    }
    // Uses `activity_circuit_currently_blocks` (issue #1193). A row whose
    // breaker no longer blocks by the effective dispatch instant is not a
    // circuit-open verdict. It falls through to the not-due-yet ranks below.
    if activity_circuit_currently_blocks(facts, now) && facts.activity_name.is_some() {
        // Issue #1193: the three circuit shapes are ranked by health severity
        // (forced > organic > half-open), mirroring `activity_precedence`. So
        // a same-rank tie between two DIFFERENTLY-healthed shapes can never
        // let the fold pick the milder one over a worse condition elsewhere
        // in the fan-out.
        return if facts.circuit_phase == Some(BlockingCircuitPhase::Open) {
            if facts.circuit_forced_open {
                7 // ActivityCircuitOpen (forced)
            } else {
                6 // ActivityCircuitOpen (organic)
            }
        } else {
            5 // ActivityCircuitOpen (half-open)
        };
    }
    if facts.scheduled_at > now {
        return if facts.last_error.is_some() {
            2 // ActivityRetrying
        } else {
            1 // ActivityDeferred
        };
    }
    if facts.concurrency_saturated && facts.concurrency_key.is_some() {
        return 4; // ActivityConcurrencyDeferred
    }
    if facts.rate_limit_saturated && facts.rate_limit_key.is_some() {
        return 3; // ActivityRateLimited
    }
    0 // HealthyInProgress
}

/// Classify a single pending activity task row.
///
/// A task a worker already holds (`RUNNING`) is
/// [`BlockedOn::HealthyInProgress`] while a live worker still polls its queue.
/// It *is* progressing, and no claim-time impediment applies to claimed work.
/// A claimed row with no live poller is an orphan, not healthy.
///
/// For a `PENDING` row the impediment ladder applies (see the module docs).
/// A row that is due, unimpeded and simply waiting for a free dispatch slot is
/// also `HealthyInProgress`.
#[must_use]
pub fn classify_pending_activity(facts: &PendingActivityFacts, now: Timestamp) -> BlockedOn {
    // A task a worker already holds is progressing, but only while that worker
    // is alive. A claimed row on a queue with no live poller is an orphan
    // (issue #367). The reclaimer heals it within a poll interval. The
    // exception is a whole fleet down for that queue, which is the flagship
    // `activity_no_worker` case. A healthy verdict there answers "fine"
    // forever for a run that can never move.
    if facts.task_state != "PENDING" {
        // The claimant's own liveness, NOT queue-level claim eligibility. A
        // worker in graceful shutdown is `Draining` and claims nothing new,
        // but it still finishes this row. The claim question would report
        // that progressing activity as stalled for the whole drain window.
        if facts.claimant_is_live.unwrap_or(facts.has_live_worker) {
            // Every impediment below is a *claim-time* gate; none of them
            // applies to work that has already been claimed.
            return BlockedOn::HealthyInProgress;
        }
        return BlockedOn::ActivityNoWorker {
            queue: facts.queue.clone(),
            activity_name: facts.activity_name.clone(),
        };
    }

    // 1. An operator holds the whole queue (issue #619). Deliberate, and the
    //    one impediment a triaging operator should see before anything else.
    if facts.queue_paused {
        return BlockedOn::ActivityQueuePaused {
            queue: facts.queue.clone(),
            activity_name: facts.activity_name.clone(),
        };
    }

    // 2. An operator holds this activity TYPE (issue #807). This is the
    //    narrower sibling of the queue pause above, and equally permanent. The
    //    `paused_activities` anti-join in `claim_task` rejects the row on every
    //    queue on the shard until the pause is lifted. The guard needs the
    //    name, because a pause is keyed by it. A row with no activity name
    //    cannot be held by one, so the fact is never reportable without it.
    if facts.activity_paused
        && let Some(name) = facts.activity_name.as_ref()
    {
        return BlockedOn::ActivityPaused {
            activity_name: name.clone(),
        };
    }

    // 3. Nothing polls this queue. This never self-heals, and it outranks retry
    //    backoff on purpose. A backing-off task on a pollerless queue never
    //    runs. A "retrying" verdict promises a retry that cannot happen.
    if !facts.has_live_worker {
        return BlockedOn::ActivityNoWorker {
            queue: facts.queue.clone(),
            activity_name: facts.activity_name.clone(),
        };
    }

    // 4. The rate-limit bucket row does not exist. Permanent: `claim_task`'s
    //    `EXISTS` gate refuses it forever and nothing refills a row that is not
    //    there. It sits above the not-due check for the same reason as
    //    `activity_no_worker`. A backing-off task with a missing bucket is not
    //    claimable when it becomes due. So `retrying` promises a retry that
    //    cannot happen. It sits above the transient gates below because none
    //    of them self-heal into this one.
    if facts.rate_limit_bucket_missing
        && let Some(key) = facts.rate_limit_key.as_ref()
    {
        return BlockedOn::ActivityRateLimitBucketMissing {
            key: key.clone(),
            activity_name: facts.activity_name.clone(),
        };
    }

    // 5. The breaker fast-fails dispatch. Only an activity the task row
    //    actually names can carry one, so an unnamed row can never reach
    //    here.
    //
    //    `activity_circuit_currently_blocks` (issue #1371) holds the
    //    exception. An organic trip whose cooldown clears by the row's own
    //    effective dispatch instant admits that row's own next attempt as
    //    the recovery probe. It does not fast-fail. Falling through then
    //    reports the same verdict a not-yet-due row gets. An already-due,
    //    otherwise-unimpeded row instead gets `HealthyInProgress`, exactly
    //    as if there were no breaker in the way. See that function's doc
    //    comment for the full rationale (issue #1193).
    if activity_circuit_currently_blocks(facts, now)
        && let (Some(phase), Some(name)) = (facts.circuit_phase, facts.activity_name.as_ref())
    {
        return BlockedOn::ActivityCircuitOpen {
            activity_name: name.clone(),
            // Preserved so a half-open breaker (recovering on its own) is
            // distinguishable from an operator-forced-open one; both carry no
            // cooldown, for opposite reasons.
            phase,
            // Authoritative origin, straight from the registry's own flag --
            // never inferred from `cooldown_until` (issue #1193). A forced-open
            // breaker's phase never leaves `Open`. So upstream construction
            // makes this `false` for `HalfOpen`. The `Open` check here enforces
            // it again.
            forced_open: phase == BlockingCircuitPhase::Open && facts.circuit_forced_open,
            // A forced-open breaker admits no probe on any timer, and a
            // half-open one admits its probe immediately: neither has a
            // meaningful future cooldown to advertise.
            cooldown_until: match phase {
                BlockingCircuitPhase::Open => facts.circuit_cooldown_until,
                BlockingCircuitPhase::HalfOpen => None,
            },
        };
    }

    // 6. Not due yet. The task has not reached the claim gates at all. A
    //    momentarily-saturated bucket or concurrency key says nothing about
    //    whether it will be free at `scheduled_at`. Such a verdict also drops
    //    `attempt`, `last_error` and `next_attempt_at`, the three fields an
    //    operator wants. The three non-self-healing gates above still outrank
    //    it, because a task waiting toward a queue nothing polls will never
    //    run at all.
    //
    //    A future `scheduled_at` alone does NOT mean "failed and retrying".
    //    The dispatcher also pushes a task forward with no failure at all.
    //    `queue::defer_rate_limited_task` (dispatch-time rate limiting, issue
    //    #699 / #369) even decrements the claim-time attempt back down. Its
    //    reason: "a rate-limit deferral is not an attempt". The
    //    session-capacity (#606) and capability-miss (#804) paths reuse the
    //    same clean continuation. An `activity_retrying` verdict there sends
    //    an operator hunting a failure that never happened. So the verdict
    //    turns on *failure evidence* — a recorded `error` — not on timing
    //    alone. A later deferral keeps the error column, because
    //    `CleanContinuationChangeset` does not clear it. So its presence
    //    proves an attempt failed, and its absence proves none ever did.
    if facts.scheduled_at > now {
        return if facts.last_error.is_some() {
            BlockedOn::ActivityRetrying {
                activity_name: facts.activity_name.clone(),
                attempt: facts.attempt,
                last_error: facts.last_error.clone(),
                next_attempt_at: Some(facts.scheduled_at),
            }
        } else {
            BlockedOn::ActivityDeferred {
                activity_name: facts.activity_name.clone(),
                next_attempt_at: facts.scheduled_at,
            }
        };
    }

    // 7. Per-key concurrency (issue #247): self-heals as siblings finish.
    if facts.concurrency_saturated
        && let Some(key) = facts.concurrency_key.as_ref()
    {
        return BlockedOn::ActivityConcurrencyDeferred {
            key: key.clone(),
            activity_name: facts.activity_name.clone(),
        };
    }

    // 8. Rate limit (issue #332/#699): self-heals on refill.
    if facts.rate_limit_saturated
        && let Some(key) = facts.rate_limit_key.as_ref()
    {
        return BlockedOn::ActivityRateLimited {
            key: key.clone(),
            activity_name: facts.activity_name.clone(),
        };
    }

    // Due, unimpeded, waiting only for a free dispatch slot.
    BlockedOn::HealthyInProgress
}
