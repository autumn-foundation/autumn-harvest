//! Due-run and catchup plans of a schedule.
//!
//! Nothing here needs a database, so the `SQLite` backend calls the same
//! plans as the Postgres scheduler.

use jiff::Timestamp;

use crate::policy::Schedule;

/// Prepare `schedule` for a walk of many slots. `None` never fires.
fn slot_walker(schedule: Option<&Schedule>) -> Option<super::SlotWalker> {
    schedule.map(super::SlotWalker::new)
}

/// The first slot of `schedule` after `reference`. `None` never fires.
fn next_run_after(schedule: Option<&Schedule>, reference: Timestamp) -> Option<Timestamp> {
    schedule.and_then(|schedule| super::next_fire_after(schedule, reference))
}

pub(crate) fn due_run_plan(
    schedule: Option<&Schedule>,
    first_due: Timestamp,
    now: Timestamp,
    catchup: bool,
) -> (Vec<Timestamp>, Option<Timestamp>) {
    if !catchup {
        // Anchor the next slot to first_due so jitter-induced latency does
        // not drift the schedule. For interval schedules, next = first_due +
        // period, not now + period. If the slot-anchored next is already past,
        // fall back to next_run_after(now). That keeps the non-catchup
        // skip-overdue-slots semantics for very late dispatchers. The SQLite
        // backend shares this rule (issue #2031).
        let next =
            schedule.and_then(|schedule| super::next_slot_after_fire(schedule, first_due, now));
        return (vec![first_due], next);
    }

    let mut created = Vec::with_capacity(1);
    let mut cursor = first_due;
    let walker = slot_walker(schedule);

    loop {
        if cursor > now {
            return (created, Some(cursor));
        }
        created.push(cursor);
        let Some(next) = walker.as_ref().and_then(|w| w.next_after(cursor)) else {
            return (created, None);
        };
        cursor = next;
    }
}

// ── Bounded catchup planning (issue #484) ────────────────────────────────────

/// Output of [`catchup_run_plan`].
pub struct CatchupPlan {
    /// Slots to actually dispatch, in chronological order.
    pub run_dates: Vec<Timestamp>,
    /// First slot strictly after `now` (the next scheduled `next_run_at`).
    pub next_run_at: Option<Timestamp>,
    /// Number of missed slots that were dropped by the catchup policy.
    ///
    /// Each dropped slot must be counted towards `harvest.schedule.skipped`
    /// with reason `"catchup_window_exceeded"`.  `SkipAll` and `Unbounded`
    /// never produce drops.
    pub dropped: u64,
}

/// Compute the set of fire slots and the dropped count given a [`CatchupPolicy`].
///
/// This is the policy-aware replacement for the internal `due_run_plan` helper.
/// The old function is preserved as a thin wrapper for backward-compat so that
/// its unit tests continue to serve as regression evidence.
///
/// `end_at` is the schedule's hard cut-off (issue #478). For the bounded
/// policies (`MostRecent`/`Window`) a slot is eligible only if it is strictly
/// before `end_at`. The planner then never selects a slot at/after `end_at`.
/// Such a slot would exhaust the schedule before the newest *valid* missed
/// slot fires (issue #484 / #2861). `SkipAll`/`Unbounded` leave `end_at` enforcement
/// to the dispatch loop, unchanged.
///
/// The bounded policies compute their result **without materializing every
/// missed slot**. Interval schedules use closed-form arithmetic, so a
/// high-frequency schedule down for a long period costs O(1), not O(n). Cron
/// schedules walk but retain only the slots the policy keeps (issue #484 /
/// #2859).
#[must_use]
pub fn catchup_run_plan(
    schedule: Option<&Schedule>,
    first_due: Timestamp,
    now: Timestamp,
    policy: crate::policy::CatchupPolicy,
    end_at: Option<Timestamp>,
) -> CatchupPlan {
    use crate::policy::CatchupPolicy;

    match policy {
        CatchupPolicy::SkipAll => {
            // Identical to due_run_plan(false): fire the first overdue slot,
            // anchor next to it (no drift), no drops recorded.
            let next = next_run_after(schedule, first_due)
                .filter(|&t| t > now)
                .or_else(|| next_run_after(schedule, now));
            CatchupPlan {
                run_dates: vec![first_due],
                next_run_at: next,
                dropped: 0,
            }
        }
        CatchupPolicy::Unbounded => {
            // Identical to due_run_plan(true): enumerate every missed slot.
            let (run_dates, next_run_at) = due_run_plan(schedule, first_due, now, true);
            CatchupPlan {
                run_dates,
                next_run_at,
                dropped: 0,
            }
        }
        CatchupPolicy::MostRecent => {
            let summary = eligible_slot_summary(schedule, first_due, now, end_at);
            let run_dates = summary.last_eligible.into_iter().collect::<Vec<_>>();
            let fired = run_dates.len() as u64;
            CatchupPlan {
                run_dates,
                next_run_at: summary.next_run_at,
                dropped: summary.eligible_count.saturating_sub(fired),
            }
        }
        CatchupPolicy::Window(window) => {
            let cutoff = catchup_window_cutoff(now, window);
            let summary = eligible_slot_summary(schedule, first_due, now, end_at);
            let run_dates = window_eligible_slots(schedule, first_due, now, end_at, cutoff);
            let fired = run_dates.len() as u64;
            // `summary.next_run_at` is the first slot strictly after `now`, for
            // interval (closed-form) and cron (forward walk) schedules alike. So
            // the whole bounded in-window set fires this tick and `next_run_at`
            // advances past `now`.
            CatchupPlan {
                run_dates,
                next_run_at: summary.next_run_at,
                dropped: summary.eligible_count.saturating_sub(fired),
            }
        }
    }
}

/// Returns the oldest slot time that a catch-up `window` still fires.
///
/// A window past the `chrono` range, `i64::MAX` milliseconds, gives `now`, as
/// `chrono::Duration::from_std` failed for it. A cutoff before the jiff range
/// gives `Timestamp::MIN`, so every missed slot is in the window, as in chrono.
pub(crate) fn catchup_window_cutoff(now: Timestamp, window: std::time::Duration) -> Timestamp {
    crate::time::from_std_bounded(window).map_or(now, |window| {
        now.checked_sub(window).unwrap_or(Timestamp::MIN)
    })
}

/// Summary of the eligible missed slots for a bounded catchup policy.
///
/// "Eligible" = a slot `s` with `first_due <= s <= now` and, when `end_at` is
/// set, `s < end_at`.
pub(crate) struct EligibleSummary {
    /// Total number of eligible missed slots.
    pub(crate) eligible_count: u64,
    /// The most recent eligible slot (`None` when there are none).
    pub(crate) last_eligible: Option<Timestamp>,
    /// The first scheduled slot strictly after `now` (the natural next run).
    /// Independent of `end_at`; the dispatch/budget logic handles exhaustion.
    pub(crate) next_run_at: Option<Timestamp>,
}

/// Extract a strictly-positive interval period as a `jiff::SignedDuration`.
pub(crate) fn interval_period(schedule: Option<&Schedule>) -> Option<jiff::SignedDuration> {
    match schedule {
        Some(Schedule::Interval(d)) => {
            let cd = jiff::SignedDuration::try_from(*d).ok()?;
            (cd > jiff::SignedDuration::ZERO).then_some(cd)
        }
        _ => None,
    }
}

/// Largest step index `k >= 0` such that `first_due + k*period` is eligible, i.e.
/// `<= now` and (when set) `< end_at`. Returns `None` when no slot is eligible.
pub(crate) fn last_eligible_step(span_now: i64, period: i64, end_span: Option<i64>) -> Option<i64> {
    if span_now < 0 {
        return None;
    }
    let k_now = span_now / period; // floor; largest k with k*period <= span_now
    let k = match end_span {
        // largest k with k*period < end_span  <=>  k*period <= end_span - 1
        Some(es) if es >= 1 => k_now.min((es - 1) / period),
        Some(_) => return None, // end_at <= first_due: nothing eligible
        None => k_now,
    };
    (k >= 0).then_some(k)
}

/// Compute the eligible-slot summary, using closed-form arithmetic for interval
/// schedules and a bounded walk for cron schedules.
pub(crate) fn eligible_slot_summary(
    schedule: Option<&Schedule>,
    first_due: Timestamp,
    now: Timestamp,
    end_at: Option<Timestamp>,
) -> EligibleSummary {
    if let Some(period) = interval_period(schedule)
        && let (Some(p), Some(span_now)) = (
            crate::time::num_nanoseconds(period),
            crate::time::num_nanoseconds(now - first_due),
        )
    {
        let end_span = end_at.and_then(|e| crate::time::num_nanoseconds(e - first_due));
        // Proceed with arithmetic only when end_at is unset or its offset fits in
        // nanoseconds; otherwise fall through to the walk path (avoids a wrong cap).
        if end_at.is_none() || end_span.is_some() {
            let next_run_at = (span_now >= 0)
                .then(|| first_due + jiff::SignedDuration::from_nanos((span_now / p + 1) * p));
            return last_eligible_step(span_now, p, end_span).map_or(
                EligibleSummary {
                    eligible_count: 0,
                    last_eligible: None,
                    next_run_at,
                },
                |k| EligibleSummary {
                    eligible_count: u64::try_from(k + 1).unwrap_or(0),
                    last_eligible: Some(first_due + jiff::SignedDuration::from_nanos(k * p)),
                    next_run_at,
                },
            );
        }
    }

    // Cron (or sub-second / overflowing interval): walk, retaining only the
    // count and the last eligible slot — never the full slot vector.
    //
    // The walk visits every missed occurrence up to `now`, so its cost is
    // O(missed occurrences), the same as the `Unbounded` policy. Cron
    // `MostRecent` cannot avoid it. `croner` exposes only a forward
    // `find_next_occurrence` (no reverse iterator). So only a forward walk from
    // `first_due` finds the most-recent slot at or before `now` and the exact
    // dropped count. A previous, capped version of this walk fired a *stale*
    // mid-backlog slot instead of the newest one (issue #484 / #3210). That
    // violated the policy contract, and correctness wins.
    // High-frequency schedules that need O(1) recovery planning should use an
    // `Interval` schedule (handled by the closed-form arithmetic above) rather
    // than a sub-minute cron expression.
    let mut cursor = first_due;
    let mut count: u64 = 0;
    let mut last_eligible = None;
    let walker = slot_walker(schedule);
    loop {
        if cursor > now {
            return EligibleSummary {
                eligible_count: count,
                last_eligible,
                next_run_at: Some(cursor),
            };
        }
        if end_at.is_none_or(|e| cursor < e) {
            count += 1;
            last_eligible = Some(cursor);
        }
        let Some(next) = walker.as_ref().and_then(|w| w.next_after(cursor)) else {
            return EligibleSummary {
                eligible_count: count,
                last_eligible,
                next_run_at: None,
            };
        };
        cursor = next;
    }
}

/// Collect the eligible slots within the catchup window `[cutoff, now]`
/// (and `< end_at`). The fired set is bounded by the operator-chosen window, so
/// materializing it is intentional; the dropped count is derived separately by
/// the caller from [`eligible_slot_summary`].
pub(crate) fn window_eligible_slots(
    schedule: Option<&Schedule>,
    first_due: Timestamp,
    now: Timestamp,
    end_at: Option<Timestamp>,
    cutoff: Timestamp,
) -> Vec<Timestamp> {
    if let Some(period) = interval_period(schedule)
        && let (Some(p), Some(span_now)) = (
            crate::time::num_nanoseconds(period),
            crate::time::num_nanoseconds(now - first_due),
        )
    {
        let end_span = end_at.and_then(|e| crate::time::num_nanoseconds(e - first_due));
        if end_at.is_none() || end_span.is_some() {
            let Some(k_hi) = last_eligible_step(span_now, p, end_span) else {
                return vec![];
            };
            // Smallest k with first_due + k*period >= cutoff.
            let k_lo = match crate::time::num_nanoseconds(cutoff - first_due) {
                Some(cs) if cs > 0 => (cs + p - 1) / p, // ceil
                _ => 0,
            };
            if k_lo > k_hi {
                return vec![];
            }
            return (k_lo..=k_hi)
                .map(|k| first_due + jiff::SignedDuration::from_nanos(k * p))
                .collect();
        }
    }

    // Cron fallback: walk and keep only the in-window, eligible slots. Jump
    // straight to the first occurrence at/after the window cutoff. A long
    // pre-window backlog is then not walked one slot at a time (issue #484 /
    // #3069). The operator-chosen window bounds the in-window set, so
    // collecting it is intentional. Using `cutoff - 1ns` makes the
    // jump inclusive of an occurrence landing exactly on the cutoff.
    let walker = slot_walker(schedule);
    let mut cursor = if cutoff > first_due {
        walker
            .as_ref()
            .and_then(|w| w.next_after(cutoff - jiff::SignedDuration::from_nanos(1)))
            .unwrap_or(first_due)
    } else {
        first_due
    };
    let mut slots = Vec::new();
    loop {
        if cursor > now {
            return slots;
        }
        if cursor >= cutoff && end_at.is_none_or(|e| cursor < e) {
            slots.push(cursor);
        }
        let Some(next) = walker.as_ref().and_then(|w| w.next_after(cursor)) else {
            return slots;
        };
        cursor = next;
    }
}
