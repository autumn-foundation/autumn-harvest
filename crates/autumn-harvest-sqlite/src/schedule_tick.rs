//! The decisions of one schedule tick.
//!
//! The functions here follow the order of the Postgres
//! `tick_one_workflow_schedule`. They read no table and write no row, so each
//! branch has a unit test. The fire loop of the runtime applies their
//! verdicts inside one transaction.
//!
//! The order starts with the catch-up plan, the jitter gate and the
//! calendar. The failure limit, `end_at`, `max_runs` and an empty plan come
//! next. Then come the overlap policy, one step per planned slot and the
//! finish.

use std::time::Duration;

use autumn_harvest::calendar::{apply_skip_policy, rebase_to_date, schedule_local_date};
use autumn_harvest::policy::{
    CatchupPolicy, OverlapPolicy, WorkflowSchedule, compute_jitter_offset,
};
use autumn_harvest::schedule_plan::catchup::{CatchupPlan, catchup_run_plan};
use autumn_harvest::schedule_plan::next_fire_after;
use autumn_harvest::schedule_plan::overlap::{
    ALLOW_ALL_MAX_STARTS_PER_TICK, OverlapAction, apply_overlap_policy,
};
use jiff::civil::Date;
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

/// The exclusions of the calendar of a schedule.
#[derive(Debug, Clone)]
pub struct Calendar {
    /// The calendar name.
    pub name: String,
    /// The excluded dates.
    pub excluded: Vec<Date>,
    /// `true` when the calendar also excludes each Saturday and Sunday.
    pub weekends: bool,
}

/// One due schedule as the tick reads it.
pub struct Tick<'a> {
    /// The jitter seed of the schedule.
    pub id: uuid::Uuid,
    /// The effective schedule.
    pub cfg: &'a WorkflowSchedule,
    /// The due slot.
    pub logical: Timestamp,
    /// The runs that the schedule has started.
    pub runs_started: u32,
    /// The failures in a row of the scheduled runs.
    pub failure_count: u32,
    /// The calendar of the schedule, if it names one.
    pub calendar: Option<&'a Calendar>,
    /// The time of the tick.
    pub now: Timestamp,
}

/// The verdict of a tick before any overlap check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Begin {
    /// The jittered fire time is later. The tick changes nothing.
    Wait {
        /// The jittered fire time.
        until: Timestamp,
    },
    /// The calendar suppresses the slot.
    CalendarSkip {
        /// The next slot.
        next: Option<Timestamp>,
        /// The context of the decision.
        detail: Value,
        /// The slots that the catch-up plan dropped.
        dropped: u64,
    },
    /// The failure limit is reached. The tick pauses the schedule.
    AutoPause,
    /// A bound ends the schedule before any fire.
    Exhaust {
        /// `end_at_reached` or `max_runs_exhausted`.
        reason: &'static str,
        /// The context of the decision.
        detail: Value,
    },
    /// The catch-up plan has no slot to fire.
    Empty {
        /// The next slot.
        next: Option<Timestamp>,
        /// The context of an `end_at_reached` decision, when `end_at`
        /// ends the schedule.
        exhausted: Option<Value>,
        /// The slots that the catch-up plan dropped.
        dropped: u64,
    },
    /// The planned slots can fire.
    Run(Run),
}

/// The slots that a tick can fire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Run {
    /// The first planned slot.
    pub logical: Timestamp,
    /// The planned slots, oldest first.
    pub slots: Vec<Timestamp>,
    /// The first slot after the plan.
    pub next_after_plan: Option<Timestamp>,
    /// The slots that the catch-up plan dropped.
    pub dropped: u64,
}

/// The catch-up policy that `schedule` resolves to.
#[must_use]
pub fn catchup_of(schedule: &WorkflowSchedule) -> CatchupPolicy {
    schedule.catchup_policy.unwrap_or(if schedule.catchup {
        CatchupPolicy::Unbounded
    } else {
        CatchupPolicy::SkipAll
    })
}

/// The jitter offset of the fire at `slot`, as a signed duration.
fn offset(id: uuid::Uuid, slot: Timestamp, jitter: Duration) -> SignedDuration {
    SignedDuration::try_from(compute_jitter_offset(id, slot, jitter)).unwrap_or_default()
}

/// The jittered fire time of the slot `slot`.
#[must_use]
pub fn fire_time(id: uuid::Uuid, slot: Timestamp, jitter: Duration) -> Timestamp {
    slot.checked_add(offset(id, slot, jitter))
        .unwrap_or(Timestamp::MAX)
}

/// The first slot of `cfg` after `at`.
fn next_after(cfg: &WorkflowSchedule, at: Timestamp) -> Option<Timestamp> {
    next_fire_after(&cfg.schedule, at)
}

/// The verdict of `tick` before the overlap check.
#[must_use]
pub fn begin(tick: &Tick<'_>) -> Begin {
    let cfg = tick.cfg;
    let policy = catchup_of(cfg);
    let catchup = policy.is_catchup_enabled();
    // An unbounded plan of a schedule that a bound already ends would list
    // every missed slot for nothing. Postgres skips the plan then too.
    let will_exhaust = matches!(policy, CatchupPolicy::Unbounded)
        && (cfg.end_at.is_some_and(|end| tick.logical >= end)
            || cfg
                .max_runs
                .is_some_and(|max| max > 0 && tick.runs_started >= max)
            || cfg
                .consecutive_failure_limit
                .is_some_and(|limit| limit > 0 && tick.failure_count >= limit));
    let plan = if will_exhaust {
        CatchupPlan {
            run_dates: Vec::new(),
            next_run_at: None,
            dropped: 0,
        }
    } else {
        catchup_run_plan(
            Some(&cfg.schedule),
            tick.logical,
            tick.now,
            policy,
            cfg.end_at,
        )
    };
    let logical = plan.run_dates.first().copied().unwrap_or(tick.logical);

    let until = fire_time(tick.id, logical, cfg.jitter);
    if tick.now < until {
        return Begin::Wait { until };
    }

    if let Some(calendar) = tick.calendar {
        let fire_date = schedule_local_date(logical, Some(&cfg.schedule));
        let kept = apply_skip_policy(
            fire_date,
            cfg.skip_policy,
            &calendar.excluded,
            calendar.weekends,
        );
        // A plan of many slots filters each slot in the dispatch loop.
        if kept.is_none() && plan.run_dates.len() <= 1 {
            let next = if catchup {
                next_after(cfg, logical)
            } else {
                next_after(cfg, tick.now)
            };
            return Begin::CalendarSkip {
                next,
                detail: json!({"calendar": calendar.name, "fire_date": fire_date}),
                dropped: plan.dropped,
            };
        }
    }

    if cfg
        .consecutive_failure_limit
        .is_some_and(|limit| limit > 0 && tick.failure_count >= limit)
    {
        return Begin::AutoPause;
    }

    if let Some(end_at) = cfg.end_at
        && logical >= end_at
    {
        return Begin::Exhaust {
            reason: "end_at_reached",
            detail: json!({"end_at": end_at, "logical_date": logical}),
        };
    }

    if let Some(max_runs) = cfg.max_runs
        && max_runs > 0
        && tick.runs_started >= max_runs
    {
        return Begin::Exhaust {
            reason: "max_runs_exhausted",
            detail: json!({"runs_started": tick.runs_started, "max_runs": max_runs}),
        };
    }

    if plan.run_dates.is_empty() {
        let next = plan.next_run_at;
        let exhausted = cfg
            .end_at
            .filter(|&end| next.is_none_or(|next| next >= end))
            .map(|end| {
                json!({
                    "end_at": end,
                    "next_run_after_plan": next,
                    "empty_catchup_plan": true,
                })
            });
        return Begin::Empty {
            next,
            exhausted,
            dropped: plan.dropped,
        };
    }

    Begin::Run(Run {
        logical,
        slots: plan.run_dates,
        next_after_plan: plan.next_run_at,
        dropped: plan.dropped,
    })
}

/// The verdict of the overlap policy for a tick at its run limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Overlap {
    /// The schedule has room, or ignores the limit.
    Proceed,
    /// The tick drops the slot.
    Drop {
        /// The reason code.
        reason: &'static str,
        /// The next slot.
        next: Option<Timestamp>,
        /// The context of the decision.
        detail: Value,
    },
    /// The tick keeps the slot for a later drain.
    Buffer {
        /// The new buffer.
        buffered: Vec<Timestamp>,
        /// The next slot.
        next: Option<Timestamp>,
        /// The context of the decision.
        detail: Value,
    },
    /// Cancel this many of the oldest runs, then fire.
    Cancel(u32),
    /// Terminate this many of the oldest runs, then fire.
    Terminate(u32),
}

/// The overlap verdict of `run` with `running` active runs.
#[must_use]
pub fn overlap(tick: &Tick<'_>, run: &Run, running: i64, buffered: &[Timestamp]) -> Overlap {
    let cfg = tick.cfg;
    let policy = cfg.overlap_policy;
    if policy == OverlapPolicy::AllowAll || running < i64::from(cfg.max_active_runs) {
        return Overlap::Proceed;
    }
    let catchup = catchup_of(cfg).is_catchup_enabled();
    let buffer_all_max = usize::try_from(cfg.buffer_all_max.max(1)).unwrap_or(usize::MAX);
    // The cleanup frees one slot past the run limit, as on Postgres.
    let needed =
        u32::try_from(running.saturating_sub(i64::from(cfg.max_active_runs)) + 1).unwrap_or(1);
    match apply_overlap_policy(policy, run.logical, buffered, buffer_all_max) {
        OverlapAction::Drop { reason } => {
            // Under catch-up, a slot at its run limit stays due for a retry.
            let next = if catchup && reason == "max_active_runs_reached" {
                Some(run.logical)
            } else {
                next_after(cfg, tick.now)
            };
            Overlap::Drop {
                reason,
                next,
                detail: json!({
                    "overlap_policy": policy.as_str(),
                    "running_runs": running,
                    "max_active_runs": cfg.max_active_runs,
                }),
            }
        }
        OverlapAction::Buffer { fire_time } => {
            let mut kept = buffered.to_vec();
            kept.push(fire_time);
            let next = if catchup {
                next_after(cfg, run.logical)
            } else {
                next_after(cfg, tick.now)
            };
            let detail = json!({
                "overlap_policy": policy.as_str(),
                "buffered_runs": kept.len(),
                "running_runs": running,
                "max_active_runs": cfg.max_active_runs,
            });
            Overlap::Buffer {
                buffered: kept,
                next,
                detail,
            }
        }
        OverlapAction::CancelAndProceed => Overlap::Cancel(needed),
        OverlapAction::TerminateAndProceed => Overlap::Terminate(needed),
        OverlapAction::Proceed => Overlap::Proceed,
    }
}

/// What the dispatch loop does with one planned slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// The calendar suppresses the slot. The loop goes on.
    Skip,
    /// The loop stops.
    Stop {
        /// The slot that stays due, if any.
        deferred: Option<Timestamp>,
        /// The jittered fire time of a slot that waits for its jitter.
        wait_until: Option<Timestamp>,
        /// A decision to record.
        decision: Option<(&'static str, Value)>,
    },
    /// The slot fires. The run is due at `effective`.
    Fire {
        /// The slot after the calendar.
        effective: Timestamp,
    },
}

/// The counts that the dispatch loop carries from slot to slot.
#[derive(Debug, Clone, Copy)]
pub struct Dispatch {
    /// The active runs after the overlap cleanup. `AllowAll` counts zero.
    pub running: i64,
    /// The slots that this tick has dispatched.
    pub dispatched: u32,
    /// The runs that the schedule had started before this tick.
    pub runs_started: u32,
}

/// The step of the planned slot `original`.
#[must_use]
pub fn step(tick: &Tick<'_>, original: Timestamp, counts: Dispatch) -> Step {
    let cfg = tick.cfg;
    let effective = match tick.calendar {
        Some(calendar) => {
            let date = schedule_local_date(original, Some(&cfg.schedule));
            let Some(adjusted) =
                apply_skip_policy(date, cfg.skip_policy, &calendar.excluded, calendar.weekends)
            else {
                return Step::Skip;
            };
            if adjusted == date {
                original
            } else {
                rebase_to_date(original, adjusted, Some(&cfg.schedule))
            }
        }
        None => original,
    };
    let stop = |deferred: Option<Timestamp>| Step::Stop {
        deferred,
        wait_until: None,
        decision: None,
    };

    let allow_all = cfg.overlap_policy == OverlapPolicy::AllowAll;
    let (at_limit, reason) = if allow_all {
        (
            counts.dispatched >= ALLOW_ALL_MAX_STARTS_PER_TICK,
            "allow_all_tick_limit",
        )
    } else {
        (
            counts.running + i64::from(counts.dispatched) >= i64::from(cfg.max_active_runs),
            "max_active_runs_reached",
        )
    };
    if at_limit {
        return Step::Stop {
            deferred: Some(original),
            wait_until: None,
            decision: Some((
                reason,
                json!({
                    "running_runs": (!allow_all).then_some(counts.running),
                    "dispatched_runs": counts.dispatched,
                    "max_active_runs": cfg.max_active_runs,
                    "deferred_slot": original,
                }),
            )),
        };
    }
    if let Some(end_at) = cfg.end_at
        && effective >= end_at
    {
        return stop((original >= end_at).then_some(original));
    }
    if let Some(max_runs) = cfg.max_runs
        && max_runs > 0
        && counts.runs_started.saturating_add(counts.dispatched) >= max_runs
    {
        return stop(Some(original));
    }
    let due = fire_time(tick.id, effective, cfg.jitter);
    if tick.now < due {
        return Step::Stop {
            deferred: Some(original),
            wait_until: Some(due),
            decision: None,
        };
    }
    if cfg.end_at.is_some_and(|end_at| due >= end_at) {
        return stop(None);
    }
    Step::Fire { effective }
}

/// The row values after a dispatch loop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Finish {
    /// The next slot. `None` when a bound ends the schedule.
    pub next: Option<Timestamp>,
    /// The runs that the schedule has started.
    pub runs_started: u32,
    /// The bound that ends the schedule now, with the context of its
    /// decision.
    pub exhausted: Option<(&'static str, Value)>,
}

/// The finish of a dispatch loop.
///
/// `deferred` is the slot that stays due. `last_fired` is the last planned
/// slot that the loop dispatched.
#[must_use]
pub fn finish(
    tick: &Tick<'_>,
    run: &Run,
    deferred: Option<Timestamp>,
    last_fired: Option<Timestamp>,
    dispatched: u32,
) -> Finish {
    let cfg = tick.cfg;
    let next = deferred.or_else(|| {
        if tick.calendar.is_some() {
            // A deferred business-day fire must not move the next slot
            // before the slot that it fired.
            last_fired
                .and_then(|slot| next_after(cfg, slot))
                .filter(|&at| at > tick.now)
                .or(run.next_after_plan)
        } else {
            run.next_after_plan
        }
    });
    let runs_started = tick.runs_started.saturating_add(dispatched);
    let max_runs_hit = cfg
        .max_runs
        .is_some_and(|max| max > 0 && runs_started >= max);
    let end_at_hit = cfg
        .end_at
        .is_some_and(|end| next.is_none_or(|at| at >= end));
    let exhausted = if max_runs_hit {
        Some((
            "max_runs_exhausted",
            json!({
                "runs_started": runs_started,
                "max_runs": cfg.max_runs,
                "exhausted_after_dispatch": true,
            }),
        ))
    } else if end_at_hit {
        Some((
            "end_at_reached",
            json!({"end_at": cfg.end_at, "effective_next_run_at": next}),
        ))
    } else {
        None
    };
    Finish {
        next: if exhausted.is_some() { None } else { next },
        runs_started,
        exhausted,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use autumn_harvest::policy::{
        CatchupPolicy, OverlapPolicy, Schedule, SkipPolicy, WorkflowSchedule,
    };
    use jiff::Timestamp;

    use super::{
        Begin, Calendar, Dispatch, Overlap, Run, Step, Tick, begin, finish, overlap, step,
    };

    /// 2026-01-01T00:00:00Z.
    const T0: i64 = 1_767_225_600_000;
    const MINUTE: i64 = 60_000;

    fn at(ms: i64) -> Timestamp {
        Timestamp::from_millisecond(ms).unwrap()
    }

    fn every_minute() -> WorkflowSchedule {
        WorkflowSchedule::new("tick", Schedule::Interval(Duration::from_secs(60)))
    }

    fn tick(cfg: &WorkflowSchedule, logical: i64, now: i64) -> Tick<'_> {
        Tick {
            id: uuid::Uuid::nil(),
            cfg,
            logical: at(logical),
            runs_started: 0,
            failure_count: 0,
            calendar: None,
            now: at(now),
        }
    }

    fn run_of(begin: Begin) -> Run {
        match begin {
            Begin::Run(run) => run,
            other => panic!("not a run: {other:?}"),
        }
    }

    #[test]
    fn a_jittered_slot_waits() {
        let cfg = every_minute().with_jitter(Duration::from_secs(30));
        let verdict = begin(&tick(&cfg, T0, T0));
        let Begin::Wait { until } = verdict else {
            panic!("{verdict:?}");
        };
        assert!(until > at(T0));
        assert!(matches!(begin(&tick(&cfg, T0, T0 + 30_000)), Begin::Run(_)));
    }

    #[test]
    fn a_calendar_skips_one_slot_but_not_a_plan_of_many() {
        let cal = Calendar {
            name: "c".to_string(),
            excluded: vec![jiff::civil::date(2026, 1, 1)],
            weekends: false,
        };
        let cfg = every_minute();
        let mut one = tick(&cfg, T0 + MINUTE, T0 + MINUTE);
        one.calendar = Some(&cal);
        assert!(matches!(begin(&one), Begin::CalendarSkip { .. }));

        let all = every_minute().with_catchup(true);
        let mut many = tick(&all, T0 + MINUTE, T0 + 3 * MINUTE);
        many.calendar = Some(&cal);
        let run = run_of(begin(&many));
        assert_eq!(run.slots.len(), 3);
        let counts = Dispatch {
            running: 0,
            dispatched: 0,
            runs_started: 0,
        };
        assert_eq!(step(&many, at(T0 + MINUTE), counts), Step::Skip);
    }

    #[test]
    fn the_failure_limit_pauses() {
        let cfg = every_minute().with_consecutive_failure_limit(2);
        let mut row = tick(&cfg, T0, T0);
        row.failure_count = 2;
        assert_eq!(begin(&row), Begin::AutoPause);
    }

    #[test]
    fn the_bounds_exhaust_before_a_fire() {
        let cfg = every_minute().with_end_at(at(T0));
        assert!(matches!(
            begin(&tick(&cfg, T0, T0)),
            Begin::Exhaust {
                reason: "end_at_reached",
                ..
            }
        ));
        let cfg = every_minute().with_max_runs(1);
        let mut row = tick(&cfg, T0, T0);
        row.runs_started = 1;
        assert!(matches!(
            begin(&row),
            Begin::Exhaust {
                reason: "max_runs_exhausted",
                ..
            }
        ));
    }

    #[test]
    fn skip_under_catchup_keeps_the_slot_due() {
        let cfg = every_minute().with_catchup(true);
        let row = tick(&cfg, T0, T0);
        let run = run_of(begin(&row));
        let Overlap::Drop { reason, next, .. } = overlap(&row, &run, 1, &[]) else {
            panic!("a drop");
        };
        assert_eq!(reason, "max_active_runs_reached");
        assert_eq!(next, Some(at(T0)));
    }

    #[test]
    fn a_buffer_moves_the_slot_on() {
        let cfg = every_minute().with_overlap_policy(OverlapPolicy::BufferOne);
        let row = tick(&cfg, T0, T0);
        let run = run_of(begin(&row));
        let Overlap::Buffer { buffered, next, .. } = overlap(&row, &run, 1, &[]) else {
            panic!("a buffer");
        };
        assert_eq!(buffered, vec![at(T0)]);
        assert_eq!(next, Some(at(T0 + MINUTE)));
        assert!(matches!(
            overlap(&row, &run, 1, &buffered),
            Overlap::Drop {
                reason: "buffered_slot_full",
                ..
            }
        ));
    }

    #[test]
    fn a_cleanup_frees_one_slot_past_the_limit() {
        let cfg = every_minute()
            .with_overlap_policy(OverlapPolicy::TerminateOther)
            .with_max_active_runs(2);
        let row = tick(&cfg, T0, T0);
        let run = run_of(begin(&row));
        assert_eq!(overlap(&row, &run, 3, &[]), Overlap::Terminate(2));
        let cfg = cfg.with_overlap_policy(OverlapPolicy::CancelOther);
        let row = tick(&cfg, T0, T0);
        assert_eq!(overlap(&row, &run, 2, &[]), Overlap::Cancel(1));
    }

    #[test]
    fn allow_all_stops_at_its_tick_limit() {
        let cfg = every_minute().with_overlap_policy(OverlapPolicy::AllowAll);
        let row = tick(&cfg, T0, T0);
        let counts = Dispatch {
            running: 0,
            dispatched: 100,
            runs_started: 0,
        };
        assert!(matches!(
            step(&row, at(T0), counts),
            Step::Stop {
                deferred: Some(_),
                decision: Some(("allow_all_tick_limit", _)),
                ..
            }
        ));
    }

    #[test]
    fn most_recent_plans_one_slot_and_counts_the_drops() {
        let cfg = every_minute().with_catchup_policy(CatchupPolicy::MostRecent);
        let run = run_of(begin(&tick(&cfg, T0 + MINUTE, T0 + 5 * MINUTE + 1)));
        assert_eq!(run.slots, vec![at(T0 + 5 * MINUTE)]);
        assert_eq!(run.dropped, 4);
    }

    #[test]
    fn the_finish_exhausts_after_the_last_run() {
        let cfg = every_minute().with_max_runs(1);
        let row = tick(&cfg, T0, T0);
        let run = run_of(begin(&row));
        let done = finish(&row, &run, None, Some(at(T0)), 1);
        assert_eq!(done.next, None);
        assert_eq!(done.runs_started, 1);
        assert_eq!(
            done.exhausted.map(|(reason, _)| reason),
            Some("max_runs_exhausted")
        );
    }

    #[test]
    fn a_next_business_day_slot_waits_for_its_day() {
        let cal = Calendar {
            name: "weekends-off".to_string(),
            excluded: Vec::new(),
            weekends: true,
        };
        let cfg = WorkflowSchedule::new("tick", Schedule::Cron("0 9 * * *".to_string()))
            .with_jitter(Duration::ZERO)
            .with_skip_policy(SkipPolicy::RunNextBusinessDay);
        // 2026-01-03 is a Saturday.
        let saturday = T0 + 2 * 24 * 60 * MINUTE + 9 * 60 * MINUTE;
        let mut row = tick(&cfg, saturday, saturday);
        row.calendar = Some(&cal);
        let counts = Dispatch {
            running: 0,
            dispatched: 0,
            runs_started: 0,
        };
        let Step::Stop {
            deferred,
            wait_until,
            ..
        } = step(&row, at(saturday), counts)
        else {
            panic!("the slot waits");
        };
        assert_eq!(deferred, Some(at(saturday)));
        assert_eq!(wait_until, Some(at(saturday + 2 * 24 * 60 * MINUTE)));
    }
}
