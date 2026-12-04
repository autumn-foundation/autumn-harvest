//! The whole-execution classifier and its timer grace.

use super::activity::{activity_precedence_for_facts, classify_pending_activity};
use super::blocked_on::BlockedOn;
use super::facts::DiagnosisInputs;
use super::health::ExecutionHealth;
use super::is_the_missed_timer_wake;
use super::workflow_task::{
    classify_workflow_task, workflow_task_hard_impediment, workflow_wake_was_missed,
};
use jiff::Timestamp;

/// Collapse an execution's whole fact set into one root-cause verdict.
///
/// Returns `None` for a terminal execution — there is nothing to diagnose, and
/// the caller reports [`ExecutionHealth::Terminal`] with the terminal outcome
/// instead.
#[must_use]
pub fn classify_execution(inputs: &DiagnosisInputs, now: Timestamp) -> Option<BlockedOn> {
    // A terminal execution has nothing to diagnose, whatever stale rows linger.
    if inputs.is_terminal {
        return None;
    }

    // An operator deliberately parked this run; every downstream wait is a
    // consequence of that, not an independent cause.
    if inputs.is_paused {
        return Some(BlockedOn::Paused {
            actor: inputs.pause_actor.clone(),
            since: inputs.paused_since,
        });
    }

    // Replay detected non-determinism and the engine blocked the run (#603).
    // It re-pends the workflow task at a backoff `scheduled_at`. It repeats
    // INDEFINITELY until a compatible build is deployed. By row shape alone it
    // looks like an ordinary dispatcher deferral. Without this check, a
    // permanently wedged run reports `healthy_in_progress`.
    //
    // It ranks directly under `paused`, because it is the same *class* of
    // fact. The engine stamped an explicit state on the execution row. It is
    // not an inference from a liveness proxy or a timestamp. It outranks every
    // side-table cause, because the block re-fires on EVERY decision cycle.
    // The run is wedged whatever those rows do. Nothing is lost: a pending
    // activity's own impediments still reach the operator through
    // `contributing_reason_codes`. That is a union across rows, not the
    // winner's reasons.
    //
    // `paused` stays above it, mirroring the engine: an operator pause observed
    // under the row lock supersedes the block and re-parks instead.
    if let Some(nd) = inputs.nd_block.as_ref() {
        return Some(BlockedOn::NonDeterminismBlocked {
            since: nd.blocked_at,
            reason: nd.reason.clone(),
            block_count: nd.block_count,
        });
    }

    // The activity bucket: report the WORST verdict across every pending row so
    // one wedged slot in a fan-out is never masked by nineteen healthy ones.
    // `max_by_key` keeps the LAST maximum. So this explicit scan keeps the
    // FIRST row of an equal-ranked tie. That is deterministic, because the
    // caller orders rows deterministically.
    //
    // Ranking has two passes. The first finds the winning INDEX with
    // `activity_precedence_for_facts` only, with no `String` clone and no
    // `BlockedOn` allocation per candidate. The second builds the `BlockedOn`
    // via `classify_pending_activity` once, for the winning row only.
    let worst_activity_index = inputs.activities.iter().enumerate().fold(
        None::<(usize, u8)>,
        |worst: Option<(usize, u8)>, (idx, facts)| {
            let candidate_precedence = activity_precedence_for_facts(facts, now);
            match worst {
                Some((_, current_precedence)) if current_precedence >= candidate_precedence => {
                    worst
                }
                _ => Some((idx, candidate_precedence)),
            }
        },
    );
    if let Some((idx, _)) = worst_activity_index {
        let verdict = classify_pending_activity(&inputs.activities[idx], now);
        // Issue #1193: a `Degraded` activity verdict
        // promises "no human needed, this clears on its own (even if only
        // into a terminal failure)". The run's OWN workflow task can be
        // unclaimable AT ALL. The two shapes of `workflow_task_hard_impediment`
        // are an operator-paused queue and no live poller. Then the decision
        // cycle itself is frozen, which is strictly worse. Even the activities
        // that DO complete never become follow-up work or a terminal outcome.
        // So that cause replaces the milder activity cause.
        //
        // This applies to the `Degraded` verdict ONLY, on purpose. Every
        // other activity health (`Stalled`, `BlockedExternal`, `Healthy`)
        // keeps the activity-first order. The test
        // `wedged_activity_still_outranks_a_workflow_queue_impediment` pins it.
        // Widening this is a separate question that this issue does not touch.
        if verdict.health() == ExecutionHealth::Degraded
            && let Some(hard) = inputs
                .workflow_task
                .as_ref()
                .and_then(workflow_task_hard_impediment)
        {
            return Some(hard);
        }
        return Some(verdict);
    }

    // Category ladder below the activity bucket. It mirrors the `StallReason`
    // order of issue #486, so the discovery and root-cause surfaces agree
    // about which category wins. External handoffs sit directly under regular
    // activities, because they *are* the activity work, executed elsewhere.
    //
    // The overdue-timer check below sits UNDER the activity bucket and is gated
    // on [`workflow_wake_was_missed`]. Both guards exist for the same reason.
    // An unfired timer past its deadline is a wedge only when the workflow
    // task is scheduled to wake for that timer.
    //
    // Only a call to `queue::reschedule_task(task_id, fires_at)` hands a
    // timer that ownership. Six paths never call it: `persist_signal_wait_park`,
    // `persist_mutex_acquire_park`, `persist_activity_wait_park`,
    // `persist_scheduled_activities`, `persist_all_started_child_workflows`,
    // `persist_scheduled_external_activity`. Each discards the armed deadline
    // (`_min_fires_at`) instead, and parks the task on the thing being
    // awaited. So a timer armed alongside that wait goes overdue as a matter
    // of course. It fires on the wait's completion wake. A
    // `timer_overdue`/`stalled` verdict on such a healthy run is a false
    // positive. That is the one failure mode this endpoint must never have:
    // it sends an operator chasing a non-problem.
    //
    // The gate keys on the workflow task's OWN wake, so it covers every one of
    // those paths at once (pinned by the `overdue_timer_with_a_parked_task_*`
    // tests). The ordering guard stays, because the activity case needs it.
    // `persist_scheduled_activities` leaves the row PENDING at a *retry*
    // `scheduled_at`. The gate cannot tell that from a missed timer wake.
    // Pinned by `healthy_activity_alongside_an_overdue_timer_is_not_a_stall`.
    //
    // What survives both guards is USUALLY a hard fact. Timers fire only
    // when a worker claims the owning workflow task
    // (`worker::ingest_due_timers_and_signals`). There is no independent timer
    // scanner. So a PENDING task long past its own `scheduled_at`, with an
    // overdue timer, means the engine failed to act. That must outrank the
    // legitimate-looking waits below. Otherwise a signal-or-deadline race
    // (issue #476) with a missed deadline reports the healthy-looking
    // `awaiting_signal` instead of the wedge (pinned by
    // `overdue_timer_wins_when_the_workflow_wake_was_genuinely_missed`). This is
    // NOT the event-age heuristic AC4 forbids: a future deadline still reports
    // `sleeping_timer` however old the run is.
    //
    // "Usually", not always (issue #1191). `wake_workflow_task` re-pends a
    // PARKED row to this identical PENDING shape too, on a signal, child, or
    // external-handoff completion. It sets `scheduled_at` to the wake
    // instant, not to any timer's deadline. Saturated workflow dispatch
    // slots can age that row past the grace window too. So
    // `workflow_wake_was_missed` alone cannot tell the two causes apart.
    // Each overdue candidate is therefore also checked against
    // [`timer_owns_the_wake`]. Only a timer whose OWN deadline set
    // `scheduled_at` can win here. So this check can only narrow the match
    // established above; it can never widen it (pinned by
    // `overdue_timer_suppressed_when_a_different_wake_source_re_pended_the_task`).
    //
    // Issue #1402: `scheduled_at` is not the only source of that proof.
    // `queue_pause`'s resume credit, `poison_pill`'s orphan reclaim, and a
    // capability-miss release can each move `scheduled_at` an unbounded
    // distance from `fires_at` for the SAME wake reason. No different
    // wake source repended the row. Dispatch just stayed saturated (or
    // the queue stayed paused) long enough to drift it past both the
    // exact match and the tolerance. `timer_fires_at` survives that
    // drift, so [`is_the_missed_timer_wake`] also checks it. See that
    // function's doc comment for the full three-way match it runs.
    //
    // A durable side-table wait does not advance on its own: a timer fires only
    // when a worker claims the owning workflow task. A HARD impediment on that
    // task is an operator queue pause (issue #619) or no live poller. Then the
    // run cannot wake at all, whatever the side tables say. The verdict names
    // the queue that an operator must fix. Only the hard impediments move up
    // here. The ordinary healthy-dispatch verdict stays in the fallback below.
    // Otherwise it masks the more specific `sleeping_timer`.
    //
    // It ranks BELOW the activity bucket on purpose. A wedged activity names
    // the specific thing to fix, and this check above it would mask that
    // (pinned by `wedged_activity_still_outranks_a_workflow_queue_impediment`).
    // A rank ABOVE the handoff/child/signal categories is harmless by
    // construction. Each of those parks the workflow task, and a parked row
    // yields `None` from [`workflow_task_hard_impediment`] (pinned by
    // `parked_workflow_task_never_masks_a_sleeping_timer`).
    if let Some(hard) = inputs
        .workflow_task
        .as_ref()
        .and_then(workflow_task_hard_impediment)
    {
        return Some(hard);
    }

    if workflow_wake_was_missed(inputs.workflow_task.as_ref(), now)
        && let Some(overdue) = inputs
            .timers
            .iter()
            .filter(|timer| is_the_missed_timer_wake(timer, inputs.workflow_task.as_ref(), now))
            .min_by_key(|timer| timer.fires_at)
    {
        return Some(BlockedOn::TimerOverdue {
            fires_at: overdue.fires_at,
            overdue_by_seconds: (now - overdue.fires_at).as_secs(),
        });
    }

    if let Some(handoff) = inputs.external_handoffs.first() {
        return Some(BlockedOn::AwaitingExternalHandoff {
            token: handoff.token.clone(),
            activity_name: handoff.activity_name.clone(),
        });
    }
    if let Some(child) = inputs.children.first() {
        return Some(BlockedOn::PendingChild {
            child_exec_id: child.child_exec_id.clone(),
            child_state: child.child_state.clone(),
        });
    }
    if let Some(signal) = inputs.awaited_signals.first() {
        return Some(BlockedOn::AwaitingSignal {
            signal_name: signal.signal_name.clone(),
            since: signal.since,
        });
    }
    // The earliest deadline is the one that governs when the run wakes.
    if let Some(timer) = inputs.timers.iter().min_by_key(|timer| timer.fires_at) {
        return Some(BlockedOn::SleepingTimer {
            fires_at: timer.fires_at,
        });
    }

    // Below every side-table cause: the run's own workflow task row, then the
    // durable waits replay named that leave no side-table row at all. Both sit
    // here, not higher. So they can only replace a false `NoPendingWork`, and
    // never mask a more precise verdict above.
    //
    // The workflow task goes first, because a *claimed* row is the most
    // current fact. The handler is executing this instant, so any replay wait
    // is from the previous suspension. The two never actually compete: a
    // parked row — the shape a replay wait explains — yields `None` here.
    //
    // Its HARD impediments were already checked above the timer categories.
    // So the row is claimable here, and only the ordinary healthy-dispatch
    // verdict is left. Both sites go through [`workflow_task_hard_impediment`],
    // so they cannot disagree.
    if let Some(verdict) = inputs
        .workflow_task
        .as_ref()
        .and_then(classify_workflow_task)
    {
        return Some(verdict);
    }
    if let Some(wait) = inputs.replay_waits.first() {
        return Some(BlockedOn::AwaitingReplayWait {
            wait_kind: wait.wait_kind.clone(),
            name: wait.name.clone(),
            since: wait.since,
        });
    }

    Some(BlockedOn::NoPendingWork)
}

/// How far past its deadline an unfired durable timer must be before it counts
/// as a stall rather than ordinary scheduling latency.
///
/// A timer fires when a worker claims the owning workflow task, so a deadline
/// that passed moments ago is simply waiting on the next poll. This window is
/// an order of magnitude above a normal poll interval. So routine latency can
/// never read as a wedge. Anything past it means no worker claimed the task
/// across many poll cycles.
pub const TIMER_OVERDUE_GRACE_SECONDS: i64 = 60;
