//! The workflow task impediments and the missed-wake checks.

use super::blocked_on::BlockedOn;
use super::execution::TIMER_OVERDUE_GRACE_SECONDS;
use super::facts::{PendingTimerFacts, WorkflowTaskFacts};
use jiff::Timestamp;

/// The **hard** impediments on a workflow task row — the ones that stop it
/// being claimed at all.
///
/// Returns only [`BlockedOn::WorkflowQueuePaused`] and
/// [`BlockedOn::WorkflowNoWorker`]; a claimable row yields `None`. The ordinary
/// healthy-dispatch verdict is deliberately withheld so callers can consult
/// this *above* a side-table cause without masking it.
///
/// This matters because durable side-table waits do not advance on their own.
/// A timer fires only when a worker claims the owning workflow task and
/// `worker::ingest_due_timers_and_signals` runs. A workflow queue can be
/// operator-held (issue #619) or have no live poller. A run with a timer on
/// such a queue is not sleeping: it can never wake. The queue is then the
/// actionable cause.
///
/// Three row shapes, matching [`classify_workflow_task`]:
///   * **claimed** (`worker_id IS NOT NULL`) — a handler is executing, so no
///     *claim-time* gate applies; a pause cannot stop it. A claim left behind
///     by a crashed worker on a queue nothing polls is an orphan (issue #367),
///     not progress, and reports [`BlockedOn::WorkflowNoWorker`].
///   * **parked** (`RUNNING` with a NULL worker) — advances on a *wake*, not a
///     claim, so no claim-time gate applies and this returns `None`. That is
///     what keeps a parked run's side-table cause (a handoff, a child, a
///     signal, a sleeping timer) the answer.
///   * **`PENDING`** — awaiting a claim, so both gates apply. A pause outranks
///     missing coverage: it is deliberate, and lifting it is the fix.
#[must_use]
pub fn workflow_task_hard_impediment(facts: &WorkflowTaskFacts) -> Option<BlockedOn> {
    if facts.has_worker {
        // A stored claim only means progress while that worker is alive. Here
        // "alive" is the *claimant's* own liveness (`Active` OR `Draining`),
        // never claim eligibility. A decision cycle executing on a worker that
        // is winding down is still progressing.
        let claimant_live = facts.claimant_is_live.unwrap_or(facts.has_live_worker);
        return (!claimant_live).then(|| BlockedOn::WorkflowNoWorker {
            queue: facts.queue_name.clone(),
        });
    }
    if facts.state != "PENDING" {
        return None;
    }
    if facts.queue_paused {
        return Some(BlockedOn::WorkflowQueuePaused {
            queue: facts.queue_name.clone(),
        });
    }
    (!facts.has_live_worker).then(|| BlockedOn::WorkflowNoWorker {
        queue: facts.queue_name.clone(),
    })
}

/// Classify the run's OWN workflow task row.
///
/// Returns `None` when the row cannot explain the run's state, leaving the
/// caller's lost-task verdict ([`BlockedOn::NoPendingWork`]) standing.
///
/// This is a **fallback**, never a headline. A non-terminal run always has a
/// workflow task row. Read above the specific waits, it would mask every real
/// cause. It separates three states that the row makes plain but no other
/// table does:
///   * **claimed** (`worker_id IS NOT NULL`) — the handler is executing right
///     now, *provided the claimant's queue still has a live poller*. A decision
///     cycle can run a long local activity (issue #98, up to a minute by
///     default). It schedules no queue row of any kind. Without this check, a
///     healthy in-flight run reports `no_pending_work`. A claim left
///     behind by a crashed worker on a queue nothing polls is an orphan
///     (issue #367), not progress, and reports [`BlockedOn::WorkflowNoWorker`].
///   * **awaiting dispatch** (`PENDING`) — about to be claimed. Healthy when a
///     live worker polls the queue. With no live worker, it is the
///     workflow-task analogue of the flagship AC3 "no live worker" stall. With
///     the queue paused, it is [`BlockedOn::WorkflowQueuePaused`] (issue #619).
///     The dispatcher can defer a row on purpose: retry backoff, a rate-limit
///     or a capability-miss redelivery. Such a row is healthy once coverage is
///     established: it self-heals when its timestamp arrives.
///   * **parked** (`RUNNING` with a NULL worker) — advances on a *wake*, not a
///     claim, so a live worker proves nothing and this returns `None`. That is
///     exactly the lost-task shape, and its verdict is deliberately unchanged.
///
/// The hard impediments are shared with [`workflow_task_hard_impediment`], so
/// the fallback verdict and the timer-gating check can never disagree about
/// whether a row is claimable.
#[must_use]
pub fn classify_workflow_task(facts: &WorkflowTaskFacts) -> Option<BlockedOn> {
    if let Some(hard) = workflow_task_hard_impediment(facts) {
        return Some(hard);
    }
    // Claimed, on a covered queue: a handler is executing right now.
    if facts.has_worker {
        return Some(BlockedOn::HealthyInProgress);
    }
    // Parked: yield to the replay-wait / lost-task verdicts.
    if facts.state != "PENDING" {
        return None;
    }
    // PENDING, unheld and covered — either due (ordinary dispatch latency) or
    // deliberately deferred by the dispatcher. Both self-heal.
    Some(BlockedOn::HealthyInProgress)
}

/// Did the workflow task's *own* wake go missing?
///
/// A durable timer never fires on its own: it fires when a worker claims the
/// owning workflow task and `worker::ingest_due_timers_and_signals` runs. So an
/// unfired row past its deadline only proves a *wedge* when that timer is what
/// the workflow task is actually scheduled to wake for.
///
/// It usually is not. Every `*_park` persist path in `worker.rs` discards the
/// armed deadline (`_min_fires_at`) and parks the task on the awaited thing.
/// Those paths are `persist_signal_wait_park`, `persist_mutex_acquire_park`,
/// `persist_activity_wait_park`, `persist_scheduled_activities`,
/// `persist_all_started_child_workflows` and
/// `persist_scheduled_external_activity`. Only a call to
/// [`crate::queue::reschedule_task`] hands a timer ownership of the wake —
/// `persist_started_timer` and its mixed-signal/child-race siblings, never
/// a plain park. A timer armed
/// alongside any of the park paths above therefore goes overdue *as a
/// matter of course* while the wait runs. It fires on that wait's
/// completion wake instead — a healthy run, not a stall.
///
/// The distinguishing fact is the workflow task row itself:
///   * **claimed** — the handler is executing right now, so nothing was missed.
///   * **parked** (`RUNNING`, NULL worker) — some other wake owns this run; the
///     timer is a passenger and its overdue row is expected.
///   * **`PENDING`** — the row is due to be claimed at `scheduled_at`. Only
///     [`crate::queue::reschedule_task`] sets that to a deadline, so a
///     `PENDING` row whose own `scheduled_at` is past the grace window is
///     USUALLY a genuinely missed wake.
///
/// That last case is necessary but not sufficient (issue #1191).
/// `wake_workflow_task` also re-pends a PARKED row to this same `PENDING`
/// shape, on a signal, child, or external-handoff completion. It sets
/// `scheduled_at` to the wake instant, not to any timer's deadline.
/// Saturated workflow dispatch slots can age that row past the grace window
/// too. This function alone cannot then tell the two `PENDING` causes
/// apart. A caller that also holds candidate timers must additionally
/// check [`timer_owns_the_wake`] against each one. This function only
/// answers whether some wake was missed, not whether this specific timer's
/// wake was missed.
///
/// Absent facts (`None`) resolve to `true`, preserving the pre-gate behaviour
/// for callers that do not supply a workflow task row.
#[must_use]
pub fn workflow_wake_was_missed(task: Option<&WorkflowTaskFacts>, now: Timestamp) -> bool {
    let Some(task) = task else {
        return true;
    };
    if task.has_worker {
        return false;
    }
    if task.state != "PENDING" {
        return false;
    }
    (now - task.scheduled_at).as_secs() >= TIMER_OVERDUE_GRACE_SECONDS
}

/// Tolerance for matching the workflow task's `scheduled_at` against a
/// timer's `fires_at` (issue #1191).
///
/// `queue::reschedule_task` sets `scheduled_at` to the exact deadline it is
/// given, with no skew applied. `wake_workflow_task`'s re-pend backdates
/// `scheduled_at` from the wake instant instead
/// (`queue::IMMEDIATE_SCHEDULE_SKEW_ALLOWANCE`, 5 seconds) — an unrelated
/// timestamp. That skew is also 5 seconds. So this tolerance is kept
/// strictly smaller than it, not merely equal to it. An exact match still
/// passes. A wake-instant repend needs an armed timer within roughly a
/// `2 * TIMER_OWNERSHIP_TOLERANCE_SECONDS` window of the true wake instant
/// to be confused for one. That is an implausible coincidence, not a
/// structural one.
pub(super) const TIMER_OWNERSHIP_TOLERANCE_SECONDS: i64 = 2;

/// Does the timer at `fires_at` own the workflow task's current wake?
///
/// The proof [`workflow_wake_was_missed`] cannot give on its own. Task
/// state and `scheduled_at` are identical whether a timer or an unrelated
/// wake source re-pended the row. Only [`crate::queue::reschedule_task`]
/// sets `scheduled_at` to a timer's own deadline. A close match is
/// therefore evidence this timer set it. It is evidence only, not proof:
/// an unrelated wake instant sits `IMMEDIATE_SCHEDULE_SKEW_ALLOWANCE` (5s)
/// before `scheduled_at`. So an armed timer within roughly that same
/// window of that instant also passes this check (issue #1191).
/// [`wake_source_repended_this_row`] is the proof that closes that gap.
/// Callers MUST also consult it, never this function alone.
#[must_use]
pub(super) fn timer_owns_the_wake(scheduled_at: Timestamp, fires_at: Timestamp) -> bool {
    (scheduled_at - fires_at).as_secs().abs() <= TIMER_OWNERSHIP_TOLERANCE_SECONDS
}

/// How far NEGATIVE `created_at - scheduled_at` can go and still count as
/// "reset for redispatch," not a genuine timer deadline (issue #1191
/// review).
///
/// More than one production write path resets a workflow task row for a
/// fresh dispatch attempt. Each sets `created_at` and `scheduled_at`
/// from approximately the current instant, in one statement. Two
/// examples: `wake_workflow_task`'s `primary_repend_workflow_task_query`
/// (gap roughly 5s, `scheduled_at` backdated by
/// `queue::IMMEDIATE_SCHEDULE_SKEW_ALLOWANCE`). And
/// `release_suspended_workflow_claim_query` (gap roughly 0s, no
/// backdating at all). [`wake_source_repended_this_row`] does not try to
/// enumerate every such path's own backdating constant. A future one
/// could pick a different value again. It tests the one invariant every
/// one of them shares instead. A genuine timer-owned reschedule never
/// can: `created_at` lands at or after `scheduled_at`, not meaningfully
/// before it. This tolerance is the only slack given to that boundary,
/// purely for ordinary clock skew between the Rust host and the
/// Postgres server.
pub(super) const WAKE_REPEND_MIN_GAP_SECONDS: i64 = -2;

/// Did some OTHER re-pend or release path, not an armed timer, set this
/// row's current `scheduled_at` (issue #1191)?
///
/// `queue::reschedule_task` -- the one genuinely timer-owned path -- never
/// touches `created_at`. A genuinely timer-owned row's `created_at` is
/// therefore the row's ORIGINAL, untouched creation time. That time
/// always precedes `scheduled_at`: a timer's own `fires_at` is always
/// some positive duration after the row existed to arm it. So a
/// genuinely timer-owned row's gap is always meaningfully negative.
///
/// Every OTHER production path that resets a row for a fresh dispatch
/// attempt does the opposite. It resets `created_at` to approximately
/// the current instant. That lands at or after whatever it sets
/// `scheduled_at` to in the same statement, regardless of that path's
/// own backdating constant. So `created_at` at or after `scheduled_at`,
/// within [`WAKE_REPEND_MIN_GAP_SECONDS`]'s clock-skew slack, is direct
/// provenance evidence. It is not a coincidence that one of those paths
/// produced the row's current `PENDING` shape. It settles the case
/// [`timer_owns_the_wake`] cannot: a coincidental timestamp match
/// between an armed timer's `fires_at` and an unrelated repend instant.
///
/// A very short-lived genuine timer's own `created_at`-to-`scheduled_at`
/// gap CAN land inside this small negative slack (issue #1191 review).
/// This function alone cannot rule that out. It does not have to.
/// [`is_the_missed_timer_wake`] never calls it for an EXACT
/// `scheduled_at == fires_at` match. That is what a genuine
/// `queue::reschedule_task` write always produces, whatever the timer's
/// duration. This function still gets to veto a marker match, though.
/// See that function's own doc (issue #1402 review) for why the marker
/// alone is not exempted the way the exact match is.
///
/// A pre-`#501` legacy row has no `created_at` at all. `None` answers
/// `false` here -- no evidence either way. So [`is_the_missed_timer_wake`]
/// falls back to [`timer_owns_the_wake`] alone for it, as every caller
/// did before this check existed.
#[must_use]
pub(super) fn wake_source_repended_this_row(task: &WorkflowTaskFacts) -> bool {
    let Some(created_at) = task.created_at else {
        return false;
    };
    let gap_seconds = (created_at - task.scheduled_at).as_secs();
    gap_seconds >= WAKE_REPEND_MIN_GAP_SECONDS
}

/// Is this timer both overdue and the run's own missed wake (issue #1191,
/// widened by issue #1402)?
///
/// Split out of [`classify_execution`](super::classify_execution) to name the conditions together:
/// grace-window overdue and, when a workflow task is known, timer-owned.
///
/// "Timer-owned" is any of three, checked in this order:
///
/// 1. An EXACT match on `scheduled_at == fires_at`. `queue::reschedule_task`
///    writes `scheduled_at` from the identical value already stored in
///    `harvest_timers.fires_at`, so a genuine timer-owned row matches
///    EXACTLY, regardless of the timer's own duration. That exact match is
///    stronger evidence than [`wake_source_repended_this_row`]'s
///    `created_at` heuristic can ever contradict, so it is trusted
///    outright. A genuinely SHORT timer needs exactly this: its own
///    `created_at`-to-`scheduled_at` gap can otherwise land inside that
///    heuristic's small negative slack. Without this exact-match fast path
///    it would be vetoed as a false re-pend, rather than reported as the
///    missed wake it is.
/// 2. `task.timer_fires_at == Some(fires_at)`, cleared by
///    [`wake_source_repended_this_row`] (issue #1402). `reschedule_task`
///    is also the one writer of `timer_fires_at`, from that same value.
///    Unlike `scheduled_at`, nothing else ever moves it. A queue-pause
///    resume credit, an orphan reclaim, or a capability-miss release can
///    each drift `scheduled_at` an UNBOUNDED distance from `fires_at`
///    without changing the wake reason. That defeats both this match and
///    `timer_owns_the_wake`'s tolerance below. The preserved marker
///    survives that drift, so it is what proves the row is still this
///    timer's even once `scheduled_at` no longer says so. Still deferred
///    to `wake_source_repended_this_row`, same as the tolerance match
///    below. NOT exempted the way the exact match above is (issue #1402
///    review). An earlier draft of this fix exempted it too. That draft
///    reasoned the marker is written and cleared only by code that knows
///    about the column. The reasoning breaks during a mixed-version
///    rollout of this very column. An old-binary worker's repend for a
///    genuinely different wake reason does not know to clear a marker a
///    new-binary worker already wrote.
///    It still resets `created_at` alongside `scheduled_at`, the same
///    way every repend always has. `wake_source_repended_this_row`
///    catches that regardless of which binary version wrote it. It only
///    ever looks at the shape those writes leave behind, never at the
///    marker itself. Losing that protection costs a near-guaranteed
///    false `timer_overdue` on every rolling deploy of this column.
///    Keeping it costs a narrower false `sleeping_timer` instead. That
///    one is reachable only for a genuinely short timer that ALSO
///    survives a same-reason drift small enough to still land inside the
///    heuristic's slack. The narrower failure mode is the accepted one.
/// 3. A merely CLOSE match cleared by [`wake_source_repended_this_row`] --
///    never a close match alone (issue #1191 review). This is
///    [`timer_owns_the_wake`]'s tolerance: an unrelated timer landing near
///    a wake instant coincidentally, with no marker to settle it either
///    way.
#[must_use]
pub(super) fn is_the_missed_timer_wake(
    timer: &PendingTimerFacts,
    task: Option<&WorkflowTaskFacts>,
    now: Timestamp,
) -> bool {
    (now - timer.fires_at).as_secs() >= TIMER_OVERDUE_GRACE_SECONDS
        && task.is_none_or(|task| {
            task.scheduled_at == timer.fires_at
                || ((task.timer_fires_at == Some(timer.fires_at)
                    || timer_owns_the_wake(task.scheduled_at, timer.fires_at))
                    && !wake_source_repended_this_row(task))
        })
}
