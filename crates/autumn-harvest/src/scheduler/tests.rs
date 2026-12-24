//! Unit tests of the scheduler module.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use jiff::Timestamp;

use crate::error::HarvestError;
use crate::execution::StartedWorkflowExecution;
use crate::info::DagInfo;
use crate::models::HarvestSchedule;
use crate::policy::{OverlapPolicy, Schedule, WorkflowSchedule};
use crate::schedule_patch::WorkflowSchedulePatch;
use crate::shard::{ShardRouter, ShardedDbPool};
use crate::types::{ExecutionId, ShardId};
#[cfg(not(feature = "unified-dag-execution"))]
use crate::worker::DbPool;
use crate::worker::HandlerRegistry;

use super::backfill::BackfillPlanError;
use super::backfill::DEFAULT_BACKFILL_MAX_COUNT;
use super::backfill::plan_backfill_timestamps;
use super::buffered_drain::buffered_drain_gated;
use super::cadence::next_run_after;
use super::cadence::schedule_expr;
use super::catchup::catchup_run_plan;
use super::catchup::catchup_window_cutoff;
use super::catchup::due_run_plan;
use super::catchup::eligible_slot_summary;
use super::catchup::last_eligible_step;
use super::catchup::window_eligible_slots;
use super::fire_id::ScheduledStartOutcome;
use super::fire_id::legacy_scheduled_workflow_id;
use super::fire_id::parse_schedule_from_expr;
use super::fire_id::scheduled_start_outcome;
use super::fire_id::scheduled_workflow_id;
use super::fire_id::scheduled_workflow_id_pub;
use super::fire_id::scheduled_workflow_reuse_policy;
use super::name_holder::NameHolder;
use super::name_holder::WorkflowNameHolder;
use super::name_holder::classify_workflow_name_holder;
use super::name_holder::const_str_eq;
use super::overdue::OverdueInputs;
use super::overdue::resolve_effective_fire_at_pure;
use super::overdue::schedule_overdue;
use super::overlap::OverlapAction;
use super::overlap::apply_overlap_policy;
use super::overlap::buffered_runs_to_json;
use super::overlap::parse_buffered_runs;
use super::registration::RegistrationOutcome;
use super::registration::record_registration_outcome;
use super::registration::registration_backoff_key;
use super::registration_backoff::REGISTRATION_BACKOFF_BASE;
use super::registration_backoff::REGISTRATION_BACKOFF_CAP;
use super::registration_backoff::ScheduleRegistrationBackoff;
use super::registration_backoff::registration_backoff_delay;
use super::routing::fired_by_a_peer;
use super::routing::peer_owned_dags;
use super::routing::pool_peer_owns;
use super::routing::pool_peers;
use super::routing::schedule_targets_shard;
use super::routing::scheduled_fire_encodes_shard;
use super::routing::scheduled_fire_exec_id;
use super::runtime::DEFAULT_SCHEDULER_TICK_INTERVAL;
use super::runtime::DagCatalog;
use super::runtime::RegisteredDag;
use super::runtime::SCHEDULER_TICK_INTERVAL;
#[cfg(not(feature = "unified-dag-execution"))]
use super::runtime::SchedulerMonitor;
use super::runtime::compile_dag_catalog;
use super::schedule_rows::dag_schedule_row_is_converged;
use super::schedule_rows::exhaustion_reconciliation_is_noop;
use super::schedule_rows::stored_schedule_input_matches;
use super::schedule_rows::workflow_schedule_row_is_converged;
use super::tick::scheduler_fence_key;
#[cfg(not(feature = "unified-dag-execution"))]
use super::tick::tick_once;
use super::update::merge_schedule_patch;

#[test]
fn catchup_window_cutoff_keeps_the_chrono_result_for_huge_windows() {
    let now = Timestamp::constant(1_700_000_000, 0);
    assert_eq!(
        catchup_window_cutoff(now, Duration::from_secs(60)),
        Timestamp::constant(1_699_999_940, 0)
    );
    // A window before year -9999 keeps every missed slot.
    assert_eq!(
        catchup_window_cutoff(now, Duration::from_secs(400_000_000_000)),
        Timestamp::MIN
    );
    // chrono refused a window past `i64::MAX` milliseconds and used zero.
    assert_eq!(
        catchup_window_cutoff(now, Duration::from_secs(i64::MAX as u64)),
        now
    );
}

/// Pins a hazard for a failed batched `calendar::load_exclusions_for_calendars`.
///
/// `load_schedule_overdue_aux_by_shard` (in `crates/autumn-harvest-plugin/src/api/schedule_create.rs`)
/// must avoid it. `exclude_weekends` is a pure name check
/// (`calendar_name == "weekends-off"`), independent of the exclusions query.
/// So an EMPTY `excluded` slice is **not** a safe stand-in for "the query
/// failed". It still lets a "weekends-off" calendar rebase a weekend slot
/// away from its raw anchor. The caller's failure handling exists to
/// prevent exactly that wedge-hiding (PR #1314). The caller treats a failed
/// batch as "skip calendar resolution for this shard" (`exclusions: None`).
/// It never treats it as "no exclusions" (`exclusions: Some(empty map)`).
/// This test pins why: with an empty `excluded` slice, the weekend flag
/// alone triggers a real rebase.
#[test]
fn resolve_effective_fire_at_pure_rebases_a_weekend_slot_from_the_weekend_flag_alone_even_with_empty_exclusions()
 {
    // 2026-06-13 is a fixed, independently-verified Saturday (not derived
    // from `Timestamp::now()`, so this test's outcome never depends on what day
    // it happens to run).
    let saturday = crate::time::utc_ymd_hms(2026, 6, 13, 12, 0, 0).unwrap();

    let rebased = resolve_effective_fire_at_pure(
        &[],  // empty exclusions -- what an "unwrap_or_default() on failure" would produce
        true, // exclude_weekends: true, i.e. calendar_name == "weekends-off"
        "run_next_business_day",
        Some("interval:3600"),
        Some(saturday),
    );

    assert!(
        rebased.is_some_and(|r| crate::time::utc_date(r) != crate::time::utc_date(saturday)),
        "empty exclusions + exclude_weekends=true must still rebase a weekend slot -- \
         proving a caller cannot treat a failed exclusions load as 'no exclusions' \
         without risking exactly this silent rebase, got {rebased:?}"
    );
}

// Issue #2332: the calendar tests the schedule's local date.
#[test]
fn resolve_effective_fire_at_pure_tests_the_schedule_local_date() {
    // Mon 5 Jan 2026 08:00 JST is Sun 4 Jan 23:00 UTC.
    let slot = crate::time::utc_ymd_hms(2026, 1, 4, 23, 0, 0).unwrap();
    let rebased = resolve_effective_fire_at_pure(
        &[],
        true,
        "run_next_business_day",
        Some("cron_tz:Asia/Tokyo:0 8 * * 1-5"),
        Some(slot),
    );
    assert_eq!(rebased, None, "a local weekday must not rebase");
}

/// A representative workflow-schedule row for `merge_schedule_patch` unit
/// tests (no database required).
fn merge_base_row() -> HarvestSchedule {
    let now = Timestamp::now();
    HarvestSchedule {
        id: uuid::Uuid::new_v4(),
        dag_name: None,
        schedule_expr: Some("interval:3600".to_string()),
        timezone: "UTC".to_string(),
        catchup: false,
        max_active_runs: 2,
        is_paused: false,
        last_run_at: None,
        next_run_at: Some(now + jiff::SignedDuration::from_secs(3600)),
        created_at: now,
        updated_at: now,
        workflow_name: Some("merge_wf".to_string()),
        workflow_input: Some(serde_json::json!({"env": "A"})),
        queue_name: Some("etl".to_string()),
        paused_at: None,
        paused_by: None,
        pause_reason: None,
        jitter_secs: 30,
        overlap_policy: "buffer_one".to_string(),
        buffered_runs: serde_json::json!([]),
        buffer_all_max: 7,
        calendar_name: Some("us-holidays".to_string()),
        skip_policy: "run_next_business_day".to_string(),
        fire_claim_token: None,
        fire_claimed_until: None,
        consecutive_failure_limit: Some(4),
        consecutive_failure_count: 0,
        auto_paused_at: None,
        end_at: Some(now + crate::time::days(30)),
        max_runs: Some(9),
        runs_started: 3,
        exhausted_at: None,
        exhausted_reason: None,
        catchup_policy: None,
        catchup_window_secs: None,
        last_catchup_dropped: 0,
        last_catchup_at: None,
        retry_policy: None,
    }
}

/// An empty patch round-trips every stored value (only-provided-fields-
/// change semantics: nothing provided, nothing changes).
#[test]
fn merge_schedule_patch_empty_patch_round_trips() {
    let row = merge_base_row();
    let merged = merge_schedule_patch(&row, &WorkflowSchedulePatch::default()).expect("merge");

    assert_eq!(merged.workflow_name, "merge_wf");
    assert_eq!(
        schedule_expr(Some(&merged.schedule)).as_deref(),
        Some("interval:3600"),
        "the stored expression must round-trip so next_run_at is preserved"
    );
    assert_eq!(merged.input, serde_json::json!({"env": "A"}));
    assert_eq!(merged.queue_name, "etl");
    assert!(!merged.catchup);
    assert_eq!(merged.max_active_runs, 2);
    assert_eq!(merged.jitter, Duration::from_secs(30));
    assert_eq!(merged.overlap_policy, OverlapPolicy::BufferOne);
    assert_eq!(merged.buffer_all_max, 7);
    assert_eq!(merged.calendar.as_deref(), Some("us-holidays"));
    assert_eq!(
        merged.skip_policy,
        crate::policy::SkipPolicy::RunNextBusinessDay
    );
    assert_eq!(merged.consecutive_failure_limit, Some(4));
    assert_eq!(merged.end_at, row.end_at);
    assert_eq!(merged.max_runs, Some(9));
    assert!(
        merged.catchup_policy.is_none(),
        "a NULL-policy row must stay legacy-bool, never converted to an explicit policy"
    );
    assert!(merged.retry_policy.is_none());
}

/// Provided fields override; everything else keeps the stored value.
#[test]
fn merge_schedule_patch_overrides_only_provided_fields() {
    let row = merge_base_row();
    let patch = WorkflowSchedulePatch {
        schedule: Some(Schedule::Cron("0 3 * * *".to_string())),
        input: Some(serde_json::json!({"env": "B"})),
        max_active_runs: Some(5),
        ..Default::default()
    };
    let merged = merge_schedule_patch(&row, &patch).expect("merge");

    assert_eq!(
        schedule_expr(Some(&merged.schedule)).as_deref(),
        Some("cron:0 3 * * *")
    );
    assert_eq!(merged.input, serde_json::json!({"env": "B"}));
    assert_eq!(merged.max_active_runs, 5);
    // Untouched fields keep the stored values.
    assert_eq!(merged.queue_name, "etl");
    assert_eq!(merged.overlap_policy, OverlapPolicy::BufferOne);
    assert_eq!(merged.calendar.as_deref(), Some("us-holidays"));
}

/// An explicit `jitter_secs: 0` on an interval schedule survives a patch
/// to a five-field cron (issue #1792). The stored row carries no
/// default-versus-explicit provenance, so the merge must not replace the
/// opt-out with the new cadence's 10 s default.
#[test]
fn merge_schedule_patch_cadence_change_keeps_explicit_zero_jitter() {
    let row = HarvestSchedule {
        schedule_expr: Some("interval:3600".to_string()),
        jitter_secs: 0,
        ..merge_base_row()
    };
    let patch = WorkflowSchedulePatch {
        schedule: Some(Schedule::Cron("0 3 * * *".to_string())),
        ..Default::default()
    };
    let merged = merge_schedule_patch(&row, &patch).expect("merge");
    assert_eq!(merged.jitter, Duration::ZERO);
}

/// A stored 10 s jitter on a five-field cron survives a patch to another
/// five-field cron, to a seconds-field cron and to an interval. The merge
/// never re-derives jitter from the new cadence (issue #1792).
#[test]
fn merge_schedule_patch_cadence_change_keeps_stored_jitter() {
    let row = HarvestSchedule {
        schedule_expr: Some("cron:0 3 * * *".to_string()),
        jitter_secs: 10,
        ..merge_base_row()
    };
    let merge_to = |schedule: Schedule| {
        let patch = WorkflowSchedulePatch {
            schedule: Some(schedule),
            ..Default::default()
        };
        merge_schedule_patch(&row, &patch).expect("merge").jitter
    };
    assert_eq!(
        merge_to(Schedule::Cron("0 4 * * *".to_string())),
        Duration::from_secs(10)
    );
    assert_eq!(
        merge_to(Schedule::Cron("*/5 * * * * *".to_string())),
        Duration::from_secs(10)
    );
    assert_eq!(
        merge_to(Schedule::Interval(Duration::from_secs(3600))),
        Duration::from_secs(10)
    );
}

/// A non-default stored jitter also stays across a cadence change.
#[test]
fn merge_schedule_patch_cadence_change_keeps_explicit_jitter() {
    let row = merge_base_row();
    let patch = WorkflowSchedulePatch {
        schedule: Some(Schedule::Cron("0 3 * * *".to_string())),
        ..Default::default()
    };
    let merged = merge_schedule_patch(&row, &patch).expect("merge");
    assert_eq!(merged.jitter, Duration::from_secs(30));
}

/// A patch that sets both the cadence and `jitter` applies the explicit
/// value, including an explicit zero (issue #1792).
#[test]
fn merge_schedule_patch_cadence_change_with_explicit_jitter_applies_it() {
    let row = HarvestSchedule {
        schedule_expr: Some("cron:0 3 * * *".to_string()),
        jitter_secs: 10,
        ..merge_base_row()
    };
    let merge_with = |schedule: Schedule, jitter: Duration| {
        let patch = WorkflowSchedulePatch {
            schedule: Some(schedule),
            jitter: Some(jitter),
            ..Default::default()
        };
        merge_schedule_patch(&row, &patch).expect("merge").jitter
    };
    assert_eq!(
        merge_with(
            Schedule::Interval(Duration::from_secs(60)),
            Duration::from_secs(5)
        ),
        Duration::from_secs(5)
    );
    assert_eq!(
        merge_with(Schedule::Cron("0 4 * * *".to_string()), Duration::ZERO),
        Duration::ZERO
    );
}

/// Tri-state fields: `Some(None)` clears, outer `None` preserves.
#[test]
fn merge_schedule_patch_tristate_clear_vs_absent() {
    let row = merge_base_row();
    let patch = WorkflowSchedulePatch {
        calendar: Some(None),
        end_at: Some(None),
        consecutive_failure_limit: Some(None),
        ..Default::default()
    };
    let merged = merge_schedule_patch(&row, &patch).expect("merge");
    assert!(merged.calendar.is_none(), "Some(None) must clear calendar");
    assert!(merged.end_at.is_none(), "Some(None) must clear end_at");
    assert!(merged.consecutive_failure_limit.is_none());
    // Absent tri-state fields are preserved.
    assert_eq!(merged.max_runs, Some(9));
}

/// `max_runs = 0` is normalized to "no limit" on both patch arms.
#[test]
fn merge_schedule_patch_normalizes_zero_max_runs_to_none() {
    let row = merge_base_row();
    let patch = WorkflowSchedulePatch {
        max_runs: Some(Some(0)),
        ..Default::default()
    };
    let merged = merge_schedule_patch(&row, &patch).expect("merge");
    assert!(merged.max_runs.is_none(), "0 must normalize to None");

    let mut zero_row = merge_base_row();
    zero_row.max_runs = Some(0);
    let merged = merge_schedule_patch(&zero_row, &WorkflowSchedulePatch::default()).expect("merge");
    assert!(merged.max_runs.is_none(), "stored 0 must normalize to None");
}

/// A stored `"manual"` (or NULL/unparseable) expression merges to
/// `Schedule::Manual`, matching the tick loop's lenient parse rules.
#[test]
fn merge_schedule_patch_manual_and_unparseable_exprs_map_to_manual() {
    let mut row = merge_base_row();
    row.schedule_expr = Some("manual".to_string());
    let merged = merge_schedule_patch(&row, &WorkflowSchedulePatch::default()).expect("merge");
    assert!(matches!(merged.schedule, Schedule::Manual));

    row.schedule_expr = None;
    let merged = merge_schedule_patch(&row, &WorkflowSchedulePatch::default()).expect("merge");
    assert!(matches!(merged.schedule, Schedule::Manual));
}

/// A row with an explicit stored catchup policy reconstructs it (window
/// included); a patch clearing it falls back to the legacy bool.
#[test]
fn merge_schedule_patch_reconstructs_and_clears_catchup_policy() {
    let mut row = merge_base_row();
    row.catchup_policy = Some("window".to_string());
    row.catchup_window_secs = Some(7200);
    let merged = merge_schedule_patch(&row, &WorkflowSchedulePatch::default()).expect("merge");
    assert_eq!(
        merged.catchup_policy,
        Some(crate::policy::CatchupPolicy::Window(Duration::from_secs(
            7200
        )))
    );

    let patch = WorkflowSchedulePatch {
        catchup_policy: Some(None),
        ..Default::default()
    };
    let merged = merge_schedule_patch(&row, &patch).expect("merge");
    assert!(merged.catchup_policy.is_none(), "Some(None) must clear");
}

/// A row without a `workflow_name` is not a workflow schedule.
#[test]
fn merge_schedule_patch_rejects_rows_without_workflow_name() {
    let mut row = merge_base_row();
    row.workflow_name = None;
    let err =
        merge_schedule_patch(&row, &WorkflowSchedulePatch::default()).expect_err("must reject");
    assert!(matches!(err, HarvestError::Config(_)));
}

/// A stored `retry_policy` JSON blob that fails to deserialize must fail
/// an UNRELATED patch loudly. A silent round-trip to NULL destroys the
/// stored policy as a side effect of, say, an input-only edit.
#[test]
fn merge_schedule_patch_corrupt_stored_retry_policy_errors_on_unrelated_patch() {
    let mut row = merge_base_row();
    row.retry_policy = Some(serde_json::json!({"not": "a retry policy"}));
    let patch = WorkflowSchedulePatch {
        input: Some(serde_json::json!({"unrelated": true})),
        ..Default::default()
    };
    let err = merge_schedule_patch(&row, &patch)
        .expect_err("corrupt stored retry_policy must not be silently dropped");
    match err {
        HarvestError::Config(msg) => {
            assert!(
                msg.contains("retry_policy"),
                "error must name retry_policy: {msg}"
            );
        }
        other => panic!("expected Config error, got {other:?}"),
    }
}

/// The corrupt-row error is repairable: a patch that explicitly sets or
/// clears `retry_policy` bypasses the stored blob entirely.
#[test]
fn merge_schedule_patch_corrupt_stored_retry_policy_repairable_by_set_or_clear() {
    let mut row = merge_base_row();
    row.retry_policy = Some(serde_json::json!({"not": "a retry policy"}));

    let clear = WorkflowSchedulePatch {
        retry_policy: Some(None),
        ..Default::default()
    };
    let merged = merge_schedule_patch(&row, &clear).expect("explicit clear must repair");
    assert!(merged.retry_policy.is_none());

    let replacement = crate::policy::RetryPolicy::exponential(3, std::time::Duration::from_secs(1));
    let set = WorkflowSchedulePatch {
        retry_policy: Some(Some(replacement.clone())),
        ..Default::default()
    };
    let merged = merge_schedule_patch(&row, &set).expect("explicit set must repair");
    assert_eq!(
        serde_json::to_value(merged.retry_policy).unwrap(),
        serde_json::to_value(Some(replacement)).unwrap()
    );
}

#[cfg(all(feature = "db", not(feature = "unified-dag-execution")))]
fn test_pool(database_url: &str) -> DbPool {
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new(database_url);
    deadpool::managed::Pool::builder(manager)
        .max_size(1)
        .build()
        .expect("test pool should build")
}

#[cfg(all(feature = "db", not(feature = "unified-dag-execution")))]
fn classic_scheduled_dag_info() -> DagInfo {
    fn build(_dag: &mut crate::dag::DagBuilder) {}

    DagInfo {
        name: "classic_scheduled",
        module: "tests",
        schedule: Some(Schedule::Interval(Duration::from_secs(60))),
        catchup: false,
        max_active_runs: 1,
        default_queue: Some("default"),
        builder: build,
        workflow_handler: None,
        jitter: ::std::time::Duration::ZERO,
        overlap_policy: crate::policy::OverlapPolicy::Skip,
        buffer_all_max: 100,
        owner: None,
        runbook_url: None,
        severity: None,
        mcp: false,
        execution_timeout: None,
        sla: None,
    }
}

fn parse_utc(value: &str) -> Timestamp {
    value.parse::<Timestamp>().expect("timestamp should parse")
}

#[test]
fn due_run_plan_without_catchup_keeps_next_live_slot() {
    let schedule = Schedule::Interval(Duration::from_secs(60));
    let first_due = parse_utc("2026-04-06T12:00:00Z");
    let now = parse_utc("2026-04-06T12:05:00Z");

    let (created, next_run_at) = due_run_plan(Some(&schedule), first_due, now, false);

    assert_eq!(created, vec![first_due]);
    assert_eq!(next_run_at, Some(parse_utc("2026-04-06T12:06:00Z")));
}

#[test]
fn due_run_plan_without_catchup_anchors_next_slot_to_first_due() {
    // Now is only slightly past first_due (e.g. jitter delay of 3 min
    // inside a 60-min interval). The next slot must be first_due + period,
    // not now + period. So the schedule does not drift on every fired slot.
    let schedule = Schedule::Interval(Duration::from_secs(3600));
    let first_due = parse_utc("2026-04-06T10:00:00Z");
    let now = parse_utc("2026-04-06T10:03:00Z"); // 3 min jitter delay

    let (created, next_run_at) = due_run_plan(Some(&schedule), first_due, now, false);

    assert_eq!(created, vec![first_due]);
    // Should be 11:00, not 11:03
    assert_eq!(next_run_at, Some(parse_utc("2026-04-06T11:00:00Z")));
}

#[test]
fn due_run_plan_with_catchup_stops_at_first_future_slot() {
    let schedule = Schedule::Interval(Duration::from_secs(60));
    let first_due = parse_utc("2026-04-06T12:00:00Z");
    let now = parse_utc("2026-04-06T12:02:30Z");

    let (created, next_run_at) = due_run_plan(Some(&schedule), first_due, now, true);

    assert_eq!(
        created,
        vec![
            parse_utc("2026-04-06T12:00:00Z"),
            parse_utc("2026-04-06T12:01:00Z"),
            parse_utc("2026-04-06T12:02:00Z")
        ]
    );
    assert_eq!(next_run_at, Some(parse_utc("2026-04-06T12:03:00Z")));
}

// ── catchup_run_plan ──────────────────────────────────────────────────────
// These tests are the red-phase assertions for issue #484.  They compile
// once `catchup_run_plan` and `CatchupPlan` are added below `due_run_plan`.

#[test]
fn catchup_run_plan_skip_all_fires_first_slot_only() {
    use crate::policy::CatchupPolicy;
    let schedule = Schedule::Interval(Duration::from_secs(60));
    let first_due = parse_utc("2026-04-06T12:00:00Z");
    let now = parse_utc("2026-04-06T12:05:00Z"); // 5 missed slots

    let plan = catchup_run_plan(
        Some(&schedule),
        first_due,
        now,
        CatchupPolicy::SkipAll,
        None,
    );

    // Identical to due_run_plan(false): one slot, zero drops. next_run_at
    // is anchored to first_due + period (12:01), but since that is already
    // behind `now` (12:05) it advances to the first future slot (12:06).
    assert_eq!(plan.run_dates, vec![first_due]);
    assert_eq!(plan.dropped, 0, "SkipAll should not record drops");
    assert_eq!(plan.next_run_at, Some(parse_utc("2026-04-06T12:06:00Z")));
}

#[test]
fn catchup_run_plan_unbounded_fires_all_slots() {
    use crate::policy::CatchupPolicy;
    let schedule = Schedule::Interval(Duration::from_secs(60));
    let first_due = parse_utc("2026-04-06T12:00:00Z");
    let now = parse_utc("2026-04-06T12:02:30Z");

    let plan = catchup_run_plan(
        Some(&schedule),
        first_due,
        now,
        CatchupPolicy::Unbounded,
        None,
    );

    assert_eq!(
        plan.run_dates,
        vec![
            parse_utc("2026-04-06T12:00:00Z"),
            parse_utc("2026-04-06T12:01:00Z"),
            parse_utc("2026-04-06T12:02:00Z"),
        ]
    );
    assert_eq!(plan.dropped, 0, "Unbounded should not drop any slots");
    assert_eq!(plan.next_run_at, Some(parse_utc("2026-04-06T12:03:00Z")));
}

#[test]
fn catchup_run_plan_most_recent_fires_exactly_one_newest_slot() {
    use crate::policy::CatchupPolicy;
    let schedule = Schedule::Interval(Duration::from_mins(15)); // 15-min
    let now = parse_utc("2026-04-06T12:00:00Z");
    // Simulate 24-hour outage: first_due = 24h ago.
    let first_due = now - jiff::SignedDuration::from_hours(24);

    let plan = catchup_run_plan(
        Some(&schedule),
        first_due,
        now,
        CatchupPolicy::MostRecent,
        None,
    );

    // 24h / 15m = 96 intervals; the slot at exactly `now` is also due, so
    // 97 total missed slots. Fire exactly 1 (the most recent).
    assert_eq!(plan.run_dates.len(), 1, "MostRecent fires exactly one slot");
    // The fired slot must be the most recent (the one closest to now).
    let fired = plan.run_dates[0];
    let next_after_fired = next_run_after(Some(&schedule), fired).unwrap_or(now);
    assert!(
        next_after_fired > now || (now - fired) < jiff::SignedDuration::from_mins(15),
        "fired slot {fired} should be the most recent: next={next_after_fired} now={now}"
    );
    // 97 slots total, 1 fired, 96 dropped.
    assert_eq!(plan.dropped, 96, "MostRecent should drop 96 of 97 slots");
    assert!(plan.next_run_at.is_some_and(|t| t > now));
}

#[test]
fn catchup_run_plan_most_recent_with_single_slot_has_zero_drops() {
    use crate::policy::CatchupPolicy;
    let schedule = Schedule::Interval(Duration::from_secs(3600));
    let first_due = parse_utc("2026-04-06T12:00:00Z");
    let now = parse_utc("2026-04-06T12:30:00Z"); // only one slot due

    let plan = catchup_run_plan(
        Some(&schedule),
        first_due,
        now,
        CatchupPolicy::MostRecent,
        None,
    );

    assert_eq!(plan.run_dates, vec![first_due]);
    assert_eq!(plan.dropped, 0, "single slot ⇒ no drops");
}

#[test]
fn catchup_run_plan_window_fires_in_window_drops_older() {
    use crate::policy::CatchupPolicy;
    let schedule = Schedule::Interval(Duration::from_mins(15)); // 15-min
    let now = parse_utc("2026-04-06T12:00:00Z");
    let first_due = now - jiff::SignedDuration::from_hours(24); // 96 missed slots

    // 1-hour window: only the ~4 slots in the last hour fire.
    let window = Duration::from_secs(3600);
    let plan = catchup_run_plan(
        Some(&schedule),
        first_due,
        now,
        CatchupPolicy::Window(window),
        None,
    );

    // All fired slots must be >= now - window.
    let cutoff = now - jiff::SignedDuration::from_secs(3600);
    for slot in &plan.run_dates {
        assert!(
            *slot >= cutoff,
            "slot {slot} is before the catchup cutoff {cutoff}"
        );
    }
    // Total missed = 97 (96 intervals + the slot at exactly now). Slots in
    // the 1-hour window (>= 11:00): 11:00, 11:15, 11:30, 11:45, 12:00 = 5.
    // Exactly fired + dropped = 97.
    let total = plan.run_dates.len() as u64 + plan.dropped;
    assert_eq!(total, 97, "fired + dropped must equal total missed slots");
    assert!(
        plan.dropped > 0,
        "Window(1h) should drop the older 92 slots"
    );
    assert!(
        plan.run_dates.len() <= 5,
        "Window(1h) fires at most 5 of 97 slots"
    );
}

#[test]
fn catchup_run_plan_window_zero_fires_only_slot_exactly_at_now() {
    use crate::policy::CatchupPolicy;
    let schedule = Schedule::Interval(Duration::from_secs(3600));
    let first_due = parse_utc("2026-04-06T12:00:00Z");
    let now = parse_utc("2026-04-06T12:00:00Z"); // exactly at first_due

    let plan = catchup_run_plan(
        Some(&schedule),
        first_due,
        now,
        CatchupPolicy::Window(Duration::ZERO),
        None,
    );

    // A zero window fires the slot at exactly `first_due = now`.
    assert!(!plan.run_dates.is_empty(), "slot at now should still fire");
}

#[test]
fn catchup_run_plan_window_cron_jump_starts_at_cutoff() {
    use crate::policy::CatchupPolicy;
    // Hourly cron, down for 7 days. A 2-hour window must fire only the
    // in-window slots. The long pre-window backlog must NOT block the
    // bounded result (issue #484 / #3069). `window_eligible_slots` starts
    // the cron walk at the window cutoff, not at first_due.
    let schedule = Schedule::Cron("0 * * * *".to_string()); // top of every hour
    let now = parse_utc("2026-04-08T00:00:00Z");
    let first_due = now - crate::time::days(7);
    let window = Duration::from_hours(2); // 2 hours

    let plan = catchup_run_plan(
        Some(&schedule),
        first_due,
        now,
        CatchupPolicy::Window(window),
        None,
    );

    // Cutoff = now - 2h = 2026-04-07T22:00:00Z (inclusive): 22:00, 23:00, 00:00.
    assert_eq!(
        plan.run_dates,
        vec![
            parse_utc("2026-04-07T22:00:00Z"),
            parse_utc("2026-04-07T23:00:00Z"),
            parse_utc("2026-04-08T00:00:00Z"),
        ],
        "Window must fire exactly the in-window hourly slots"
    );
    // The whole bounded set fires this tick, so next_run_at advances past now.
    assert_eq!(
        plan.next_run_at,
        Some(parse_utc("2026-04-08T01:00:00Z")),
        "cron Window next_run_at must be the next occurrence strictly after now"
    );
    // 7d hourly + slot at now = 169 eligible; 3 fired ⇒ 166 dropped.
    assert_eq!(plan.dropped, 166, "older out-of-window slots are dropped");
}

#[test]
fn catchup_run_plan_most_recent_high_frequency_is_bounded() {
    use crate::policy::CatchupPolicy;
    // 1-second interval down for 30 days = ~2.6M missed slots. The arithmetic
    // fast-path must return in O(1) without materializing the slot vector.
    let schedule = Schedule::Interval(Duration::from_secs(1));
    let now = parse_utc("2026-04-06T00:00:00Z");
    let first_due = now - crate::time::days(30);

    let plan = catchup_run_plan(
        Some(&schedule),
        first_due,
        now,
        CatchupPolicy::MostRecent,
        None,
    );

    let total = 30 * 24 * 3600_u64; // intervals
    assert_eq!(plan.run_dates.len(), 1, "MostRecent fires exactly one slot");
    assert_eq!(plan.run_dates[0], now, "fires the slot at exactly now");
    // total slots = intervals + 1 (slot at now); dropped = total - 1.
    assert_eq!(plan.dropped, total, "dropped = (intervals + 1) - 1");
    assert_eq!(
        plan.next_run_at,
        Some(now + jiff::SignedDuration::from_secs(1))
    );
}

#[test]
fn catchup_run_plan_most_recent_respects_end_at() {
    use crate::policy::CatchupPolicy;
    // 15-min interval; end_at sits between older slots and the newest slot.
    // MostRecent must pick the newest slot STRICTLY BEFORE end_at, not the
    // newest overdue slot (which is at/after end_at).
    let schedule = Schedule::Interval(Duration::from_mins(15));
    let first_due = parse_utc("2026-04-06T00:00:00Z");
    let now = parse_utc("2026-04-06T02:00:00Z"); // 8 missed slots + slot at now = 9
    // end_at at 01:00: eligible slots are 00:00,00:15,00:30,00:45 (4 slots,
    // since 01:00 itself is == end_at and excluded).
    let end_at = parse_utc("2026-04-06T01:00:00Z");

    let plan = catchup_run_plan(
        Some(&schedule),
        first_due,
        now,
        CatchupPolicy::MostRecent,
        Some(end_at),
    );

    assert_eq!(plan.run_dates.len(), 1, "fires exactly one eligible slot");
    assert_eq!(
        plan.run_dates[0],
        parse_utc("2026-04-06T00:45:00Z"),
        "fires the newest slot strictly before end_at"
    );
    // 4 eligible slots (00:00..00:45), 1 fired, 3 dropped.
    assert_eq!(plan.dropped, 3, "drops the 3 older eligible slots");
    // next_run_at is the natural next slot after now, ignoring end_at.
    assert_eq!(plan.next_run_at, Some(parse_utc("2026-04-06T02:15:00Z")));
}

#[test]
fn catchup_run_plan_most_recent_all_slots_after_end_at_fires_nothing() {
    use crate::policy::CatchupPolicy;
    let schedule = Schedule::Interval(Duration::from_mins(15));
    let first_due = parse_utc("2026-04-06T05:00:00Z");
    let now = parse_utc("2026-04-06T06:00:00Z");
    // end_at before first_due: no eligible slots at all.
    let end_at = parse_utc("2026-04-06T04:00:00Z");

    let plan = catchup_run_plan(
        Some(&schedule),
        first_due,
        now,
        CatchupPolicy::MostRecent,
        Some(end_at),
    );

    assert!(
        plan.run_dates.is_empty(),
        "no slot before end_at => fire nothing"
    );
    assert_eq!(plan.dropped, 0, "no eligible slots => no catchup drops");
}

#[test]
fn catchup_run_plan_window_respects_end_at() {
    use crate::policy::CatchupPolicy;
    let schedule = Schedule::Interval(Duration::from_mins(15));
    let first_due = parse_utc("2026-04-06T00:00:00Z");
    let now = parse_utc("2026-04-06T03:00:00Z");
    // 2-hour window keeps slots >= 01:00; end_at at 02:00 caps the top.
    // Eligible (< 02:00): 00:00..01:45 (8 slots). In-window (>=01:00 and
    // <02:00): 01:00,01:15,01:30,01:45 = 4 fired; dropped = 8 - 4 = 4.
    let end_at = parse_utc("2026-04-06T02:00:00Z");

    let plan = catchup_run_plan(
        Some(&schedule),
        first_due,
        now,
        CatchupPolicy::Window(Duration::from_hours(2)),
        Some(end_at),
    );

    for slot in &plan.run_dates {
        assert!(*slot < end_at, "no slot at/after end_at may fire");
        assert!(
            *slot >= parse_utc("2026-04-06T01:00:00Z"),
            "no slot before the window may fire"
        );
    }
    assert_eq!(plan.run_dates.len(), 4, "4 in-window slots before end_at");
    assert_eq!(
        plan.dropped, 4,
        "4 eligible-but-out-of-window slots dropped"
    );
}

#[test]
fn catchup_run_plan_most_recent_cron_walk_matches_arithmetic() {
    use crate::policy::CatchupPolicy;
    // Exercise the cron walk fallback (non-interval schedule).
    let schedule = Schedule::Cron("0 * * * *".to_string()); // hourly
    let now = parse_utc("2026-04-06T05:00:00Z");
    let first_due = parse_utc("2026-04-06T00:00:00Z"); // 00:00..05:00 = 6 slots

    let plan = catchup_run_plan(
        Some(&schedule),
        first_due,
        now,
        CatchupPolicy::MostRecent,
        None,
    );

    assert_eq!(plan.run_dates.len(), 1, "cron MostRecent fires one slot");
    assert_eq!(plan.run_dates[0], now, "fires the most recent hourly slot");
    assert_eq!(plan.dropped, 5, "6 slots total, 1 fired, 5 dropped");
}

#[test]
fn scheduled_workflow_starts_use_reject_duplicate_policy() {
    assert_eq!(
        scheduled_workflow_reuse_policy(),
        crate::types::WorkflowIdReusePolicy::RejectDuplicate
    );
}

#[test]
fn scheduled_start_already_exists_counts_as_duplicate_slot() {
    let existing_exec_id = ExecutionId::new();

    let outcome = scheduled_start_outcome(Err(HarvestError::AlreadyExists {
        existing_exec_id,
        existing_state: "RUNNING".to_string(),
    }))
    .expect("scheduled duplicate should be treated as an already dispatched slot");

    assert_eq!(
        outcome,
        ScheduledStartOutcome::Duplicate {
            exec_id: existing_exec_id,
            state: "RUNNING".to_string(),
        }
    );
    assert!(!outcome.created());
}

// ── plan_backfill_timestamps ──────────────────────────────────────────────

#[cfg(all(feature = "db", not(feature = "unified-dag-execution")))]
#[tokio::test]
async fn scheduler_rejects_classic_dags_when_unified_execution_is_disabled() {
    let dags = Arc::new(
        compile_dag_catalog(vec![classic_scheduled_dag_info()])
            .expect("classic DAG should compile into the catalog"),
    );
    let registry = Arc::new(HandlerRegistry::new(vec![], vec![]));

    let result = tick_once(
        test_pool("postgres://postgres:postgres@127.0.0.1:1/unreachable"),
        registry,
        dags,
        Arc::new(Vec::new()),
        SchedulerMonitor::offline(),
    )
    .await;

    let err = result.expect_err("classic DAG scheduler startup should be rejected");
    assert!(matches!(err, HarvestError::Config(_)));
    assert!(
        err.to_string().contains("classic DAG execution"),
        "error should identify the unsupported classic DAG configuration: {err}"
    );
}

#[test]
fn plan_backfill_timestamps_hourly_cron_inclusive_bounds() {
    let schedule = Schedule::Cron("0 * * * *".to_string()); // fires at :00 every hour
    let from = parse_utc("2026-04-01T10:00:00Z");
    let to = parse_utc("2026-04-01T13:00:00Z");

    let timestamps = plan_backfill_timestamps(Some(&schedule), from, to, 100)
        .expect("hourly cron backfill over 3-hour window should succeed");

    assert_eq!(
        timestamps,
        vec![
            parse_utc("2026-04-01T10:00:00Z"),
            parse_utc("2026-04-01T11:00:00Z"),
            parse_utc("2026-04-01T12:00:00Z"),
            parse_utc("2026-04-01T13:00:00Z"),
        ]
    );
}

#[test]
fn plan_backfill_timestamps_to_before_from_returns_empty() {
    let schedule = Schedule::Cron("0 * * * *".to_string());
    let from = parse_utc("2026-04-08T00:00:00Z");
    let to = parse_utc("2026-04-01T00:00:00Z");

    let timestamps = plan_backfill_timestamps(Some(&schedule), from, to, 100)
        .expect("inverted window should return empty without error");

    assert_eq!(timestamps, [] as [jiff::Timestamp; 0]);
}

#[test]
fn plan_backfill_timestamps_manual_schedule_returns_empty() {
    let from = parse_utc("2026-04-01T00:00:00Z");
    let to = parse_utc("2026-04-08T00:00:00Z");

    let timestamps = plan_backfill_timestamps(None, from, to, 100)
        .expect("unset schedule backfill should succeed with empty plan");

    assert_eq!(timestamps, [] as [jiff::Timestamp; 0]);

    let timestamps = plan_backfill_timestamps(Some(&Schedule::Manual), from, to, 100)
        .expect("manual schedule backfill should succeed with empty plan");

    assert_eq!(timestamps, [] as [jiff::Timestamp; 0]);
}

#[test]
fn plan_backfill_timestamps_enforces_max_count() {
    // Every-minute interval over a 2-hour window = 120 timestamps > limit of 10
    let schedule = Schedule::Interval(Duration::from_secs(60));
    let from = parse_utc("2026-04-01T00:00:00Z");
    let to = parse_utc("2026-04-01T02:00:00Z");

    let result = plan_backfill_timestamps(Some(&schedule), from, to, 10);

    assert_eq!(result, Err(BackfillPlanError::LimitExceeded { limit: 10 }));
}

#[test]
fn plan_backfill_timestamps_interval_from_is_first_slot() {
    let schedule = Schedule::Interval(Duration::from_secs(3600)); // 1-hour interval
    let from = parse_utc("2026-04-01T10:00:00Z");
    let to = parse_utc("2026-04-01T12:00:00Z");

    let timestamps = plan_backfill_timestamps(Some(&schedule), from, to, 100)
        .expect("interval backfill should succeed");

    assert_eq!(
        timestamps,
        vec![
            parse_utc("2026-04-01T10:00:00Z"),
            parse_utc("2026-04-01T11:00:00Z"),
            parse_utc("2026-04-01T12:00:00Z"),
        ]
    );
}

#[test]
fn plan_backfill_timestamps_equal_from_and_to_returns_single_slot() {
    let schedule = Schedule::Interval(Duration::from_secs(3600));
    let ts = parse_utc("2026-04-01T10:00:00Z");

    let timestamps = plan_backfill_timestamps(Some(&schedule), ts, ts, 100)
        .expect("single-point window should succeed");

    assert_eq!(timestamps, vec![ts]);
}

#[test]
fn plan_backfill_timestamps_7_day_hourly_cron_within_default_limit() {
    let schedule = Schedule::Cron("0 * * * *".to_string());
    let from = parse_utc("2026-04-01T00:00:00Z");
    let to = parse_utc("2026-04-08T00:00:00Z");

    let timestamps =
        plan_backfill_timestamps(Some(&schedule), from, to, DEFAULT_BACKFILL_MAX_COUNT)
            .expect("168-timestamp 7-day backfill should succeed under default limit");

    assert_eq!(timestamps.len(), 169); // 0h..168h inclusive = 169 slots
}

#[test]
fn plan_backfill_timestamps_huge_interval_returns_only_the_first_slot() {
    // The second slot is past the last date that jiff holds (issue #2048).
    let from = parse_utc("2026-04-01T00:00:00Z");
    let to = parse_utc("2026-04-08T00:00:00Z");
    for secs in [9_000_000_000_000_000, u64::MAX] {
        let schedule = Schedule::Interval(Duration::from_secs(secs));

        let timestamps = plan_backfill_timestamps(Some(&schedule), from, to, 100)
            .expect("a huge interval must not fail the plan");

        assert_eq!(timestamps, vec![from], "{secs} s");
    }
}

#[test]
fn plan_backfill_timestamps_interval_stops_at_the_end_of_time() {
    let schedule = Schedule::Interval(Duration::from_secs(60));
    let from = Timestamp::MAX - jiff::SignedDuration::from_secs(30);

    let timestamps = plan_backfill_timestamps(Some(&schedule), from, Timestamp::MAX, 100)
        .expect("the end of time must not fail the plan");

    assert_eq!(timestamps, vec![from]);
}

// ── apply_overlap_policy ──────────────────────────────────────────────────

#[test]
fn overlap_skip_always_returns_drop_with_max_active_runs_reason() {
    let fire = parse_utc("2026-05-01T10:00:00Z");
    let action = apply_overlap_policy(crate::policy::OverlapPolicy::Skip, fire, &[], 100);
    assert_eq!(
        action,
        OverlapAction::Drop {
            reason: "max_active_runs_reached"
        }
    );
    // Even with empty buffer
    let action2 = apply_overlap_policy(
        crate::policy::OverlapPolicy::Skip,
        fire,
        &[parse_utc("2026-05-01T09:00:00Z")],
        100,
    );
    assert_eq!(
        action2,
        OverlapAction::Drop {
            reason: "max_active_runs_reached"
        }
    );
}

#[test]
fn overlap_buffer_one_buffers_when_buffer_is_empty() {
    let fire = parse_utc("2026-05-01T10:00:00Z");
    let action = apply_overlap_policy(crate::policy::OverlapPolicy::BufferOne, fire, &[], 100);
    assert_eq!(action, OverlapAction::Buffer { fire_time: fire });
}

#[test]
fn overlap_buffer_one_drops_when_buffer_has_entry() {
    let fire = parse_utc("2026-05-01T10:00:00Z");
    let existing = [parse_utc("2026-05-01T09:00:00Z")];
    let action = apply_overlap_policy(
        crate::policy::OverlapPolicy::BufferOne,
        fire,
        &existing,
        100,
    );
    assert_eq!(
        action,
        OverlapAction::Drop {
            reason: "buffered_slot_full"
        }
    );
}

#[test]
fn overlap_buffer_all_buffers_within_cap() {
    let fire = parse_utc("2026-05-01T10:00:00Z");
    let existing = [
        parse_utc("2026-05-01T08:00:00Z"),
        parse_utc("2026-05-01T09:00:00Z"),
    ];
    let action = apply_overlap_policy(crate::policy::OverlapPolicy::BufferAll, fire, &existing, 5);
    assert_eq!(action, OverlapAction::Buffer { fire_time: fire });
}

#[test]
fn overlap_buffer_all_drops_when_at_cap() {
    let fire = parse_utc("2026-05-01T10:00:00Z");
    let existing = [
        parse_utc("2026-05-01T06:00:00Z"),
        parse_utc("2026-05-01T07:00:00Z"),
        parse_utc("2026-05-01T08:00:00Z"),
    ];
    let action = apply_overlap_policy(crate::policy::OverlapPolicy::BufferAll, fire, &existing, 3);
    assert_eq!(
        action,
        OverlapAction::Drop {
            reason: "buffer_full"
        }
    );
}

#[test]
fn overlap_cancel_other_returns_cancel_and_proceed() {
    let fire = parse_utc("2026-05-01T10:00:00Z");
    let action = apply_overlap_policy(crate::policy::OverlapPolicy::CancelOther, fire, &[], 100);
    assert_eq!(action, OverlapAction::CancelAndProceed);
}

#[test]
fn overlap_terminate_other_returns_terminate_and_proceed() {
    let fire = parse_utc("2026-05-01T10:00:00Z");
    let action = apply_overlap_policy(crate::policy::OverlapPolicy::TerminateOther, fire, &[], 100);
    assert_eq!(action, OverlapAction::TerminateAndProceed);
}

#[test]
fn overlap_allow_all_returns_proceed_even_with_a_full_buffer() {
    let fire = parse_utc("2026-05-01T10:00:00Z");
    let existing = [parse_utc("2026-05-01T09:00:00Z")];
    let action = apply_overlap_policy(crate::policy::OverlapPolicy::AllowAll, fire, &existing, 1);
    assert_eq!(action, OverlapAction::Proceed);
}

#[test]
fn parse_buffered_runs_parses_json_array_of_timestamps() {
    let json = serde_json::json!(["2026-05-01T08:00:00Z", "2026-05-01T09:00:00Z",]);
    let parsed = parse_buffered_runs(&json);
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed[0], parse_utc("2026-05-01T08:00:00Z"));
    assert_eq!(parsed[1], parse_utc("2026-05-01T09:00:00Z"));
}

#[test]
fn parse_buffered_runs_returns_empty_for_null_or_invalid() {
    assert_eq!(
        parse_buffered_runs(&serde_json::Value::Null),
        [] as [jiff::Timestamp; 0]
    );
    assert_eq!(
        parse_buffered_runs(&serde_json::json!([])),
        [] as [jiff::Timestamp; 0]
    );
    assert_eq!(
        parse_buffered_runs(&serde_json::json!("not-an-array")),
        [] as [jiff::Timestamp; 0]
    );
}

#[test]
fn buffered_runs_to_json_serializes_as_iso_strings() {
    let runs = vec![
        parse_utc("2026-05-01T08:00:00Z"),
        parse_utc("2026-05-01T09:00:00Z"),
    ];
    let json = buffered_runs_to_json(&runs);
    let parsed = parse_buffered_runs(&json);
    assert_eq!(parsed, runs);
}

// ── Timezone-aware schedule: next_run_after ───────────────────────────────

#[test]
fn next_run_after_spring_forward_skips_nonexistent_local_time() {
    // America/Los_Angeles spring-forward 2026: 2026-03-08 at 2:00 AM PST → 3:00 AM PDT.
    // "30 2 * * *" has no valid local instant on 2026-03-08. The scheduler
    // must skip that day and fire at 2026-03-09 02:30 PDT = 09:30 UTC.
    let schedule = Schedule::CronInTimezone {
        expr: "30 2 * * *".to_string(),
        tz: "America/Los_Angeles".to_string(),
    };
    // Reference: 2026-03-08 01:50 AM PST = 09:50 UTC (just before the gap)
    let reference = parse_utc("2026-03-08T09:50:00Z");
    let next =
        next_run_after(Some(&schedule), reference).expect("should produce a next occurrence");
    // Expected: 2026-03-09 02:30 PDT = 09:30 UTC
    let expected = parse_utc("2026-03-09T09:30:00Z");
    assert_eq!(
        next, expected,
        "spring-forward: 02:30 must not fire on Mar 8 (gap), must fire on Mar 9 instead"
    );
}

#[test]
fn next_run_after_fall_back_fires_first_occurrence_only() {
    // America/Los_Angeles fall-back 2026: 2026-11-01 at 2:00 AM PDT → 1:00 AM PST.
    // 01:30 appears twice; the cron "30 1 * * *" must fire on the FIRST 01:30 (PDT = UTC-7).
    let schedule = Schedule::CronInTimezone {
        expr: "30 1 * * *".to_string(),
        tz: "America/Los_Angeles".to_string(),
    };
    // Reference: 2026-11-01 00:50 AM PDT = 07:50 UTC
    let reference = parse_utc("2026-11-01T07:50:00Z");
    let first_next =
        next_run_after(Some(&schedule), reference).expect("should fire on fall-back day");
    // First 01:30 PDT (UTC-7) = 2026-11-01T08:30:00Z
    let expected_first = parse_utc("2026-11-01T08:30:00Z");
    assert_eq!(
        first_next, expected_first,
        "fall-back: 01:30 must fire at first occurrence (PDT)"
    );
    // Calling next_run_after again from that instant must NOT return the
    // same time (no double-fire on the repeated hour).
    let second_next =
        next_run_after(Some(&schedule), first_next).expect("should advance past fall-back");
    assert_ne!(
        second_next, first_next,
        "must not double-fire the repeated fall-back hour"
    );
    // Next occurrence is 2026-11-02 01:30 PST (UTC-8) = 09:30 UTC
    let expected_next_day = parse_utc("2026-11-02T09:30:00Z");
    assert_eq!(
        second_next, expected_next_day,
        "fall-back: after first fire, next must be the following day in PST"
    );
}

#[test]
fn next_run_after_huge_interval_is_none_not_a_panic() {
    // jiff panics on `reference + duration` past year 9999 (issue #2048).
    let now = parse_utc("2026-01-01T00:00:00Z");
    for secs in [8_300_000_000_000, 9_000_000_000_000_000, u64::MAX] {
        let schedule = Schedule::Interval(Duration::from_secs(secs));
        assert_eq!(next_run_after(Some(&schedule), now), None, "{secs} s");
    }
}

#[test]
fn next_run_after_interval_at_the_end_of_time_is_none() {
    let schedule = Schedule::Interval(Duration::from_secs(1));
    assert_eq!(next_run_after(Some(&schedule), Timestamp::MAX), None);
}

#[test]
fn next_run_after_sum_stops_exactly_at_the_last_date() {
    // The sum is valid up to the last date that jiff holds, and no further.
    let now = parse_utc("2026-01-01T00:00:00Z");
    let span = u64::try_from((Timestamp::MAX - now).as_secs()).unwrap();
    let fits = Schedule::Interval(Duration::from_secs(span));
    let over = Schedule::Interval(Duration::from_secs(span + 1));
    assert!(next_run_after(Some(&fits), now).is_some());
    assert_eq!(next_run_after(Some(&over), now), None);

    let one_second = Schedule::Interval(Duration::from_secs(1));
    let last_second = Timestamp::MAX - jiff::SignedDuration::from_secs(1);
    assert_eq!(
        next_run_after(Some(&one_second), last_second),
        Some(Timestamp::MAX)
    );
}

#[test]
fn stored_huge_interval_walks_end() {
    // A row stored before the cap can hold any period, and the parser does
    // not validate. The catchup walks must end on their own (issue #2048).
    let schedule =
        parse_schedule_from_expr("interval:9000000000000000").expect("a stored interval parses");
    let first_due = parse_utc("2026-01-01T00:00:00Z");
    let now = first_due + jiff::SignedDuration::from_hours(1);

    assert_eq!(next_run_after(Some(&schedule), first_due), None);
    assert_eq!(
        due_run_plan(Some(&schedule), first_due, now, true),
        (vec![first_due], None)
    );
    let summary = eligible_slot_summary(Some(&schedule), first_due, now, None);
    assert_eq!(summary.eligible_count, 1);
    assert_eq!(summary.last_eligible, Some(first_due));
    assert_eq!(summary.next_run_at, None);
}

#[test]
fn next_run_after_gives_a_next_run_up_to_the_interval_cap() {
    // Oracle (issue #2048): an interval that `validate_schedule` accepts
    // has a next run from a current reference.
    let now = parse_utc("2026-01-01T00:00:00Z");
    for secs in [
        1,
        3_600,
        31_536_000,
        crate::policy::MAX_INTERVAL_PERIOD.as_secs(),
    ] {
        let schedule = Schedule::Interval(Duration::from_secs(secs));
        assert!(crate::policy::validate_schedule(&schedule).is_ok());
        let expected = now + jiff::SignedDuration::from_secs(i64::try_from(secs).unwrap());
        assert_eq!(
            next_run_after(Some(&schedule), now),
            Some(expected),
            "{secs} s"
        );
    }
}

#[test]
fn schedule_expr_and_parse_round_trip_cron_in_timezone() {
    let schedule = Schedule::CronInTimezone {
        expr: "0 9 * * 1-5".to_string(),
        tz: "America/Los_Angeles".to_string(),
    };
    let expr_str = schedule_expr(Some(&schedule)).expect("should produce expr string");
    let parsed = parse_schedule_from_expr(&expr_str).expect("should round-trip parse");
    assert!(
        matches!(&parsed, Schedule::CronInTimezone { tz, .. } if tz == "America/Los_Angeles"),
        "round-trip failed: {parsed:?}"
    );
}

#[test]
fn schedule_expr_round_trips_every_valid_interval() {
    // Oracle (issue #1967): parse(write(x)) == x for each valid interval.
    let mut checked = 0;
    for interval in [
        Duration::from_secs(1),
        Duration::from_secs(60),
        crate::policy::MAX_INTERVAL_PERIOD,
        Duration::from_nanos(1),
        Duration::from_millis(500),
        Duration::from_millis(1_500),
    ] {
        let schedule = Schedule::Interval(interval);
        if crate::policy::validate_schedule(&schedule).is_err() {
            continue;
        }
        let expr = schedule_expr(Some(&schedule)).expect("interval has expr");
        let parsed = parse_schedule_from_expr(&expr);
        assert!(
            matches!(parsed, Some(Schedule::Interval(d)) if d == interval),
            "{interval:?} is valid but {expr} reads back as {parsed:?}"
        );
        checked += 1;
    }
    assert_eq!(checked, 3, "the whole-second samples must be valid");
}

// ── Overdue-schedule detection (issue #696) ──────────────────────────────
//
// Pure predicate table tests (AC2/AC3/AC6). No database. `grace = cadence
// step + jitter + tick`, so a healthy schedule caught mid-tick, deferred by
// jitter, or deliberately not firing is never flagged.

/// Build a fixed UTC instant (avoids `Timestamp::now()` non-determinism).
fn dt(y: i32, mo: u32, d: u32, h: u32, mi: u32, s: u32) -> Timestamp {
    crate::time::utc_ymd_hms(y, mo, d, h, mi, s).unwrap()
}

const TICK: Duration = Duration::from_secs(1);
const NO_JITTER: Duration = Duration::from_secs(0);

/// Build a healthy, non-bounded, non-deferring [`OverdueInputs`] (Skip, no
/// catchup, no bounds). Tests override specific fields via struct-update
/// syntax (`OverdueInputs { field, ..base(..) }`) since `OverdueInputs` is
/// `Copy`.
fn base(
    sched: Option<&Schedule>,
    next_run_at: Option<Timestamp>,
    now: Timestamp,
) -> OverdueInputs<'_> {
    OverdueInputs {
        schedule: sched,
        next_run_at,
        now,
        jitter: NO_JITTER,
        tick_interval: TICK,
        is_paused: false,
        auto_paused_at: None,
        exhausted_at: None,
        end_at: None,
        max_runs: None,
        runs_started: 0,
        overlap_policy: OverlapPolicy::Skip,
        catchup: false,
        at_capacity: false,
        effective_fire_at: None,
    }
}

#[test]
fn overdue_interval_flagged_past_grace() {
    let sched = Schedule::Interval(Duration::from_secs(300)); // 5-min cadence
    let now = dt(2026, 1, 1, 0, 10, 0);
    // grace = 300 + 0 + 1 = 301. lag = 400 > 301 => overdue.
    let next_run_at = now - jiff::SignedDuration::from_secs(400);
    let v = schedule_overdue(&base(Some(&sched), Some(next_run_at), now));
    assert!(
        v.overdue,
        "5-min schedule 400s past its slot must be overdue"
    );
    assert_eq!(
        v.overdue_by_secs,
        Some(400),
        "overdue_by_secs is now - next_run_at, not lag - grace"
    );
}

#[test]
fn overdue_interval_not_flagged_within_grace() {
    let sched = Schedule::Interval(Duration::from_secs(300));
    let now = dt(2026, 1, 1, 0, 10, 0);
    // lag = 200 <= 301 grace => not overdue (caught mid-cadence).
    let v = schedule_overdue(&base(
        Some(&sched),
        Some(now - jiff::SignedDuration::from_secs(200)),
        now,
    ));
    assert!(!v.overdue);
    assert_eq!(v.overdue_by_secs, None);
}

#[test]
fn overdue_interval_boundary_exactly_at_grace_is_not_overdue() {
    let sched = Schedule::Interval(Duration::from_secs(300));
    let now = dt(2026, 1, 1, 0, 10, 0);
    // lag == grace (301) => strictly-greater predicate => not overdue.
    let at = schedule_overdue(&base(
        Some(&sched),
        Some(now - jiff::SignedDuration::from_secs(301)),
        now,
    ));
    assert!(!at.overdue, "lag == grace must not flag (strict >)");
    // One second past the boundary flips it.
    let past = schedule_overdue(&base(
        Some(&sched),
        Some(now - jiff::SignedDuration::from_secs(302)),
        now,
    ));
    assert!(past.overdue);
    assert_eq!(past.overdue_by_secs, Some(302));
}

// ── Calendar-deferred anchor (issue #696) ─────────────────────────────────

#[test]
fn calendar_deferred_future_fire_is_not_overdue() {
    // A daily-cadence schedule whose slot fell on an excluded day. The tick
    // rebased it to a future business day and pinned next_run_at at the
    // original slot, now 2 days past. next_run_at alone is far past grace,
    // but the calendar-adjusted fire is still ahead ⇒ not overdue.
    let sched = Schedule::Interval(Duration::from_hours(24)); // daily
    let now = dt(2026, 1, 5, 12, 0, 0);
    let next_run_at = now - crate::time::days(2); // well past grace
    let v = schedule_overdue(&OverdueInputs {
        effective_fire_at: Some(now + jiff::SignedDuration::from_hours(6)), // future fire
        ..base(Some(&sched), Some(next_run_at), now)
    });
    assert!(
        !v.overdue,
        "a schedule deferred to a FUTURE calendar-adjusted fire must not be overdue"
    );
    assert_eq!(v.overdue_by_secs, None);
}

#[test]
fn calendar_deferred_past_fire_is_still_overdue() {
    // The calendar-adjusted fire is itself now in the past by > grace. The
    // scheduler is wedged past the business-day fire ⇒ still flagged.
    // Detection holds; calendar schedules are not blanket-suppressed.
    let sched = Schedule::Interval(Duration::from_hours(24)); // daily, grace ≈ 1 day
    let now = dt(2026, 1, 5, 12, 0, 0);
    let next_run_at = now - crate::time::days(3);
    let effective = now - crate::time::days(2); // adjusted fire 2 days past
    let v = schedule_overdue(&OverdueInputs {
        effective_fire_at: Some(effective),
        ..base(Some(&sched), Some(next_run_at), now)
    });
    assert!(
        v.overdue,
        "a schedule wedged PAST its calendar-adjusted fire by > grace must still be overdue"
    );
    // Lag is measured from the adjusted fire (anchor), not the raw slot.
    assert_eq!(v.overdue_by_secs, Some((now - effective).as_secs()));
}

#[test]
fn calendar_backward_rebase_keeps_raw_anchor() {
    // A `run_prev_business_day` rebase moves the effective fire EARLIER than
    // next_run_at. `max(next_run_at, effective_fire_at)` keeps the raw slot as
    // the anchor, so a genuinely stale slot is still flagged (never
    // under-detected by a backward rebase).
    let sched = Schedule::Interval(Duration::from_hours(24)); // daily
    let now = dt(2026, 1, 5, 12, 0, 0);
    let next_run_at = now - crate::time::days(2); // past grace
    let v = schedule_overdue(&OverdueInputs {
        effective_fire_at: Some(now - crate::time::days(3)), // earlier
        ..base(Some(&sched), Some(next_run_at), now)
    });
    assert!(
        v.overdue,
        "a backward calendar rebase must not suppress a genuinely stale slot"
    );
    assert_eq!(v.overdue_by_secs, Some((now - next_run_at).as_secs()));
}

#[test]
fn overdue_jitter_absorbed_by_grace() {
    // A schedule deferred for jitter holds next_run_at at the slot until
    // `now >= slot + jitter_offset`; grace's jitter term absorbs it.
    let sched = Schedule::Interval(Duration::from_secs(300));
    let now = dt(2026, 1, 1, 0, 10, 0);
    let jitter = Duration::from_secs(120);
    // lag = 300 + 100 = 400. grace = 300 + 120 + 1 = 421 => not overdue.
    let v = schedule_overdue(&OverdueInputs {
        jitter,
        ..base(
            Some(&sched),
            Some(now - jiff::SignedDuration::from_secs(400)),
            now,
        )
    });
    assert!(!v.overdue, "jitter window must be absorbed by grace");
}

#[test]
fn overdue_cron_hourly_cadence_step() {
    let sched = Schedule::Cron("0 * * * *".to_string()); // top of every hour
    let slot = dt(2026, 1, 1, 0, 0, 0); // a valid occurrence
    // grace = 3600 + 0 + 1 = 3601.
    let just_over = slot + jiff::SignedDuration::from_secs(3700);
    let v = schedule_overdue(&base(Some(&sched), Some(slot), just_over));
    assert!(v.overdue, "hourly cron 3700s past its slot is overdue");
    assert_eq!(v.overdue_by_secs, Some(3700));
    // Within one cadence step => not overdue.
    let within = schedule_overdue(&base(
        Some(&sched),
        Some(slot),
        slot + jiff::SignedDuration::from_secs(3500),
    ));
    assert!(!within.overdue);
}

#[test]
fn overdue_cron_every_five_minutes_cadence_step() {
    let sched = Schedule::Cron("*/5 * * * *".to_string()); // 300s step
    let slot = dt(2026, 1, 1, 0, 0, 0);
    // grace = 300 + 0 + 1 = 301. 400s past => overdue.
    let v = schedule_overdue(&base(
        Some(&sched),
        Some(slot),
        slot + jiff::SignedDuration::from_secs(400),
    ));
    assert!(v.overdue);
    assert_eq!(v.overdue_by_secs, Some(400));
}

#[test]
fn overdue_cron_daily_cadence_step() {
    let sched = Schedule::Cron("0 0 * * *".to_string()); // midnight, 86400s step
    let slot = dt(2026, 1, 1, 0, 0, 0);
    // Just under one day past => not overdue (grace ~= 1 day + 1s).
    let within = schedule_overdue(&base(
        Some(&sched),
        Some(slot),
        slot + jiff::SignedDuration::from_secs(86_000),
    ));
    assert!(
        !within.overdue,
        "daily schedule 86000s late is still within grace"
    );
    // Over a full day + tick => overdue.
    let over = schedule_overdue(&base(
        Some(&sched),
        Some(slot),
        slot + jiff::SignedDuration::from_secs(86_500),
    ));
    assert!(over.overdue);
}

#[test]
fn overdue_cron_weekly_cadence_step() {
    let sched = Schedule::Cron("0 0 * * 0".to_string()); // Sunday midnight
    // 2026-01-04 is a Sunday.
    let slot = dt(2026, 1, 4, 0, 0, 0);
    // 6 days late is still < one weekly step (604800s) => not overdue.
    let within = schedule_overdue(&base(
        Some(&sched),
        Some(slot),
        slot + jiff::SignedDuration::from_secs(6 * 86_400),
    ));
    assert!(!within.overdue, "weekly cadence step must be ~604800s");
    // 8 days late exceeds one weekly step => overdue.
    let over = schedule_overdue(&base(
        Some(&sched),
        Some(slot),
        slot + jiff::SignedDuration::from_secs(8 * 86_400),
    ));
    assert!(over.overdue);
}

#[test]
fn overdue_ac3_exclusions_never_flagged() {
    let sched = Schedule::Interval(Duration::from_secs(300));
    let now = dt(2026, 1, 1, 0, 10, 0);
    // A next_run_at well past grace that WOULD be overdue if active.
    let stale = Some(now - jiff::SignedDuration::from_secs(10_000));
    let b = || base(Some(&sched), stale, now);
    // Sanity: with none of the exclusions it IS overdue.
    assert!(schedule_overdue(&b()).overdue);
    // is_paused (#229).
    assert!(
        !schedule_overdue(&OverdueInputs {
            is_paused: true,
            ..b()
        })
        .overdue
    );
    // auto_paused_at set (#360).
    assert!(
        !schedule_overdue(&OverdueInputs {
            auto_paused_at: Some(now),
            ..b()
        })
        .overdue
    );
    // exhausted_at set (#478/#543).
    assert!(
        !schedule_overdue(&OverdueInputs {
            exhausted_at: Some(now),
            ..b()
        })
        .overdue
    );
    // at_capacity under the tick's DEFERRING config (Skip + catchup): the
    // tick deliberately holds next_run_at in the past — never a wedge.
    assert!(
        !schedule_overdue(&OverdueInputs {
            at_capacity: true,
            overlap_policy: OverlapPolicy::Skip,
            catchup: true,
            ..b()
        })
        .overdue
    );
}

#[test]
fn overdue_manual_and_none_never_flagged() {
    let now = dt(2026, 1, 1, 0, 10, 0);
    let stale = Some(now - jiff::SignedDuration::from_secs(10_000));
    // Manual schedule: no cadence => never overdue.
    assert!(!schedule_overdue(&base(Some(&Schedule::Manual), stale, now)).overdue);
    // Unparseable/absent schedule (None) => never overdue.
    assert!(!schedule_overdue(&base(None, stale, now)).overdue);
}

#[test]
fn overdue_next_run_at_none_never_flagged() {
    let sched = Schedule::Interval(Duration::from_secs(300));
    let now = dt(2026, 1, 1, 0, 10, 0);
    assert!(!schedule_overdue(&base(Some(&sched), None, now)).overdue);
}

#[test]
fn overdue_fleet_of_100_healthy_reports_zero_false_positives() {
    // AC6 companion test: N=100 healthy schedules under varied cadence,
    // jitter, overlap and an at-capacity (backfill/long-running) case must
    // ALL report not-overdue.
    let now = dt(2026, 1, 1, 12, 0, 0);
    let mut flagged = Vec::new();
    for i in 0..100u32 {
        // Vary the cadence across interval and cron shapes.
        let (sched, step_secs): (Schedule, i64) = match i % 4 {
            0 => (Schedule::Interval(Duration::from_secs(300)), 300),
            1 => (Schedule::Interval(Duration::from_secs(3600)), 3600),
            2 => (Schedule::Cron("0 * * * *".to_string()), 3600),
            _ => (Schedule::Cron("*/15 * * * *".to_string()), 900),
        };
        let jitter = Duration::from_secs(u64::from(i % 60)); // 0..59s jitter windows
        // Fresh next_run_at: within [now - 0, now + step] — i.e. either just
        // fired (lag up to jitter+tick) or scheduled slightly ahead. Never
        // more than one cadence past, so grace always absorbs it.
        let lag = i64::from(i % 30); // 0..29s late — well inside grace
        let next_run_at = now - jiff::SignedDuration::from_secs(lag);
        // Every 10th schedule is an overlap=Skip + catchup long-running case
        // at capacity, with next_run_at also held stale — the exact tick
        // retain-at-logical_date deferring scenario. It must still report
        // healthy (the P2-B gated suppression applies for Skip+catchup).
        let at_capacity = i % 10 == 0;
        let next_run_at = if at_capacity {
            now - jiff::SignedDuration::from_secs(step_secs * 5) // deep in the past
        } else {
            next_run_at
        };
        let v = schedule_overdue(&OverdueInputs {
            jitter,
            at_capacity,
            overlap_policy: OverlapPolicy::Skip,
            catchup: at_capacity, // Skip+catchup only for the deferring case
            ..base(Some(&sched), Some(next_run_at), now)
        });
        if v.overdue {
            flagged.push((i, v.overdue_by_secs));
        }
    }
    assert!(
        flagged.is_empty(),
        "healthy fleet must report 0 overdue; false positives: {flagged:?}"
    );
}

#[test]
fn scheduler_tick_interval_reexport_matches_internal() {
    assert_eq!(SCHEDULER_TICK_INTERVAL, DEFAULT_SCHEDULER_TICK_INTERVAL);
}

#[test]
fn overdue_grace_overflow_is_not_overdue() {
    // A pathological interval near the i64 millisecond bound makes a huge
    // `grace = step + jitter + tick`. The predicate must treat it as
    // not-overdue, and a checked add keeps it from a panic.
    let sched = Schedule::Interval(Duration::from_millis(u64::try_from(i64::MAX).unwrap()));
    let now = dt(2026, 1, 1, 0, 0, 0);
    let v = schedule_overdue(&base(
        Some(&sched),
        Some(now - jiff::SignedDuration::from_secs(10_000)),
        now,
    ));
    assert!(
        !v.overdue,
        "an overflowing grace must be treated as not overdue, never a panic"
    );
}

// ── Bounded-out from RAW fields (exhausted_at may be NULL) ────

#[test]
fn overdue_bounded_out_by_max_runs_with_null_exhausted_at() {
    // The tick would set exhausted_at (runs_started >= max_runs > 0) but its
    // process died first, leaving exhausted_at NULL. The predicate must still
    // treat the schedule as bounded-out (not overdue), mirroring
    // `now_budget_exhausted`.
    let sched = Schedule::Interval(Duration::from_secs(300));
    let now = dt(2026, 1, 1, 0, 10, 0);
    let stale = Some(now - jiff::SignedDuration::from_secs(10_000));
    let v = schedule_overdue(&OverdueInputs {
        max_runs: Some(5),
        runs_started: 5, // budget spent
        exhausted_at: None,
        ..base(Some(&sched), stale, now)
    });
    assert!(
        !v.overdue,
        "budget-exhausted (runs_started >= max_runs) must not be overdue even with NULL exhausted_at"
    );
    // max_runs = 0 is treated as unlimited by the tick (max > 0 guard), so a
    // stale slot IS a genuine miss.
    let unlimited = schedule_overdue(&OverdueInputs {
        max_runs: Some(0),
        runs_started: 5,
        ..base(Some(&sched), stale, now)
    });
    assert!(
        unlimited.overdue,
        "max_runs = 0 is unlimited (tick's `max > 0` guard); a stale slot is overdue"
    );
}

#[test]
fn overdue_bounded_out_by_end_at_with_null_exhausted_at() {
    // next_run_at >= end_at: no legal slot left, bounded-out (mirrors
    // `end_at_now_exhausted`), even with exhausted_at NULL.
    let sched = Schedule::Interval(Duration::from_secs(300));
    let now = dt(2026, 1, 1, 0, 10, 0);
    let next = now - jiff::SignedDuration::from_secs(10_000);
    let v = schedule_overdue(&OverdueInputs {
        end_at: Some(next), // next_run_at == end_at (>= end)
        exhausted_at: None,
        ..base(Some(&sched), Some(next), now)
    });
    assert!(
        !v.overdue,
        "next_run_at >= end_at is bounded-out (no legal slot left) with NULL exhausted_at"
    );
}

#[test]
fn overdue_legal_missed_slot_before_end_at_is_flagged() {
    // Converse: next_run_at < end_at is a GENUINE missed slot — the end_at
    // field must not mask it.
    let sched = Schedule::Interval(Duration::from_secs(300));
    let now = dt(2026, 1, 1, 0, 10, 0);
    let next = now - jiff::SignedDuration::from_secs(10_000);
    let v = schedule_overdue(&OverdueInputs {
        end_at: Some(now + jiff::SignedDuration::from_secs(100_000)), // far future
        exhausted_at: None,
        ..base(Some(&sched), Some(next), now)
    });
    assert!(
        v.overdue,
        "a stale slot with next_run_at < end_at is a legal missed slot => overdue"
    );
}

// ── at_capacity suppression gated to the tick's deferring config ─

#[test]
fn overdue_at_capacity_skip_catchup_is_suppressed() {
    // The one deferring config the tick retains next_run_at under: Skip +
    // catchup + at capacity. Must be suppressed (the guard's whole reason).
    let sched = Schedule::Interval(Duration::from_secs(300));
    let now = dt(2026, 1, 1, 0, 10, 0);
    let stale = Some(now - jiff::SignedDuration::from_secs(10_000));
    let v = schedule_overdue(&OverdueInputs {
        at_capacity: true,
        overlap_policy: OverlapPolicy::Skip,
        catchup: true,
        ..base(Some(&sched), stale, now)
    });
    assert!(
        !v.overdue,
        "Skip + catchup + at_capacity is the tick's deferring config; must be suppressed"
    );
}

#[test]
fn overdue_at_capacity_non_deferring_policies_are_flagged() {
    // Every NON-deferring config advances next_run_at, so a stale slot while
    // at capacity is a GENUINE stall the gauge must flag.
    let sched = Schedule::Interval(Duration::from_secs(300));
    let now = dt(2026, 1, 1, 0, 10, 0);
    let stale = Some(now - jiff::SignedDuration::from_secs(10_000));
    // (policy, catchup) combos that do NOT retain next_run_at:
    let non_deferring = [
        (OverlapPolicy::Skip, false),       // non-catchup Skip advances
        (OverlapPolicy::CancelOther, true), // cancel + proceed
        (OverlapPolicy::CancelOther, false),
        (OverlapPolicy::TerminateOther, true), // terminate + proceed
        (OverlapPolicy::TerminateOther, false),
        (OverlapPolicy::BufferOne, true), // buffer + advance
        (OverlapPolicy::BufferOne, false),
        (OverlapPolicy::BufferAll, true),
        (OverlapPolicy::BufferAll, false),
        (OverlapPolicy::AllowAll, true), // proceed past the cap
        (OverlapPolicy::AllowAll, false),
    ];
    for (policy, catchup) in non_deferring {
        let v = schedule_overdue(&OverdueInputs {
            at_capacity: true,
            overlap_policy: policy,
            catchup,
            ..base(Some(&sched), stale, now)
        });
        assert!(
            v.overdue,
            "non-deferring config {policy:?} (catchup={catchup}) at capacity with a stale \
             next_run_at is a genuine stall and must be flagged"
        );
    }
}

// ── Per-writable-shard schedule targeting (issue #796, AC4) ───────────

#[test]
fn schedule_targets_shard_single_shard_is_identical_flag_on_or_off() {
    // On a single-shard deployment the flag must not change anything:
    // the schedule targets shard 0 whether or not it opts in.
    let router = ShardRouter::single();
    let shard0 = ShardId::new(0);
    let plain = WorkflowSchedule::new("nightly", Schedule::Interval(Duration::from_secs(60)));
    let canary = WorkflowSchedule::new(
        "__harvest_canary_probe__default",
        Schedule::Interval(Duration::from_secs(30)),
    )
    .with_all_writable_shards();
    assert!(schedule_targets_shard(&plain, &router, shard0));
    assert!(schedule_targets_shard(&canary, &router, shard0));
}

#[test]
fn schedule_targets_shard_flag_off_pins_to_default_shard_only() {
    // Two writable shards; a non-DAG schedule without the flag lands ONLY
    // on the default shard (byte-identical to the pre-#796 gate).
    let s0 = ShardId::new(0);
    let s1 = ShardId::new(1);
    let router = ShardRouter::new(vec![s0, s1], vec![s0, s1], s0);
    let plain = WorkflowSchedule::new("nightly", Schedule::Interval(Duration::from_secs(60)));
    assert!(schedule_targets_shard(&plain, &router, s0));
    assert!(!schedule_targets_shard(&plain, &router, s1));
}

#[test]
fn schedule_targets_shard_flag_on_covers_every_writable_shard() {
    // With the flag, the schedule is registered on EVERY writable shard so
    // a single dead shard surfaces as a failing probe for that shard.
    let s0 = ShardId::new(0);
    let s1 = ShardId::new(1);
    let s2 = ShardId::new(2);
    // s2 is readable but NOT writable — the flag targets writable only.
    let router = ShardRouter::new(vec![s0, s1, s2], vec![s0, s1], s0);
    let canary = WorkflowSchedule::new(
        "__harvest_canary_probe__default",
        Schedule::Interval(Duration::from_secs(30)),
    )
    .with_all_writable_shards();
    assert!(schedule_targets_shard(&canary, &router, s0));
    assert!(schedule_targets_shard(&canary, &router, s1));
    assert!(
        !schedule_targets_shard(&canary, &router, s2),
        "a read-only shard is not a fire target"
    );
}

// ── Shards on one pool (issue #2405) ──────────────────────────────────

fn dag_schedule(name: &str) -> WorkflowSchedule {
    let mut ws = WorkflowSchedule::new(name, Schedule::Interval(Duration::from_secs(60)));
    ws.dag_name = Some(name.to_string());
    ws
}

#[test]
fn pool_peer_owns_finds_an_owner_on_the_same_pool() {
    let (s0, s1) = (ShardId::new(0), ShardId::new(1));
    let router = ShardRouter::new(vec![s0, s1], vec![s0], s0);
    let ws = dag_schedule("nightly");
    assert!(pool_peer_owns(&ws, &router, &[s0]), "s0 owns the DAG");
    assert!(!pool_peer_owns(&ws, &router, &[s1]), "s1 does not own it");
}

#[test]
fn pool_peer_owns_is_false_with_no_peers() {
    let s0 = ShardId::new(0);
    let router = ShardRouter::new(vec![s0], vec![s0], s0);
    assert!(!pool_peer_owns(&dag_schedule("nightly"), &router, &[]));
}

#[test]
fn pool_peer_owns_covers_a_schedule_on_every_writable_shard() {
    let (s0, s1, s2) = (ShardId::new(0), ShardId::new(1), ShardId::new(2));
    let router = ShardRouter::new(vec![s0, s1, s2], vec![s0, s1], s0);
    let ws = dag_schedule("probe").with_all_writable_shards();
    assert!(pool_peer_owns(&ws, &router, &[s1]), "s1 is writable");
    assert!(!pool_peer_owns(&ws, &router, &[s2]), "s2 is read-only");
}

#[test]
fn pool_peers_lists_only_the_other_shards_on_the_pool() {
    let (s0, s1, s2) = (ShardId::new(0), ShardId::new(1), ShardId::new(2));
    let pool = ShardedDbPool::from_dsns(
        [
            (s0, "postgres://unused/a".to_string()),
            (s1, "postgres://unused/a".to_string()),
            (s2, "postgres://unused/b".to_string()),
        ],
        s0,
        1,
    )
    .expect("a pool builds without a connection");
    assert_eq!(pool_peers(&pool, s0), vec![s1]);
    assert_eq!(pool_peers(&pool, s1), vec![s0]);
    assert!(pool_peers(&pool, s2).is_empty(), "s2 has its own pool");
}

#[test]
fn peer_owned_dags_lists_only_the_dags_that_a_peer_owns() {
    let (s0, s1) = (ShardId::new(0), ShardId::new(1));
    let router = ShardRouter::new(vec![s0, s1], vec![s0], s0);
    let schedules = vec![
        dag_schedule("nightly"),
        WorkflowSchedule::new("report", Schedule::Interval(Duration::from_secs(60))),
    ];
    let none = DagCatalog::new();
    let on_s1 = peer_owned_dags(&schedules, &none, &router, s1, &[s0]);
    assert_eq!(on_s1, BTreeSet::from(["nightly".to_string()]));
    assert!(peer_owned_dags(&schedules, &none, &router, s0, &[s1]).is_empty());
    assert!(peer_owned_dags(&schedules, &none, &router, s1, &[]).is_empty());
}

#[test]
fn peer_owned_dags_reads_a_catalog_dag_with_no_schedule() {
    let (s0, s1) = (ShardId::new(0), ShardId::new(1));
    let router = ShardRouter::new(vec![s0, s1], vec![s0], s0);
    let mut dags = DagCatalog::new();
    dags.insert("manual".to_string(), dag_with_schedule("manual", None));
    let on_s1 = peer_owned_dags(&[], &dags, &router, s1, &[s0]);
    assert_eq!(on_s1, BTreeSet::from(["manual".to_string()]));
    assert!(peer_owned_dags(&[], &dags, &router, s0, &[s1]).is_empty());
}

#[test]
fn fired_by_a_peer_skips_only_a_peer_dag() {
    let peer_dags = BTreeSet::from(["nightly".to_string()]);
    assert!(fired_by_a_peer(Some(&"nightly".to_string()), &peer_dags));
    assert!(!fired_by_a_peer(Some(&"weekly".to_string()), &peer_dags));
    assert!(!fired_by_a_peer(None, &peer_dags));
}

#[test]
fn scheduled_fire_encodes_shard_selects_dag_and_canary() {
    // DAGs already encode their shard; a canary must too (so each writable
    // shard's fire lands an execution ON that shard, AC4). An ordinary
    // non-DAG schedule keeps the UNENCODED (default-shard) exec id.
    assert!(scheduled_fire_encodes_shard("any_dag", true));
    assert!(scheduled_fire_encodes_shard(
        "__harvest_canary_probe__default",
        false
    ));
    assert!(scheduled_fire_encodes_shard(
        crate::canary::CANARY_WORKFLOW_NAME_PREFIX,
        false
    ));
    assert!(!scheduled_fire_encodes_shard("nightly_report", false));
}

/// **AC4 anti-drift guard (issue #961).** Both scheduled-fire paths must
/// mint their `ExecutionId` through the shared [`scheduled_fire_exec_id`]
/// decision. A pure-function test on that helper cannot catch a *call site*
/// that regresses to an inline `ExecutionId::new*`. That is how the two
/// drifted before. So this reads the two function bodies and asserts the
/// shared call is the only way either mints an id.
///
/// Source-level guard in the same house style as the dashboard/alert doc
/// gates, which likewise parse repository files at test time.
#[test]
fn both_scheduled_fire_paths_mint_ids_through_the_shared_decision() {
    fn body_of<'a>(source: &'a str, signature: &str) -> &'a str {
        let start = source
            .find(signature)
            .unwrap_or_else(|| panic!("`{signature}` must exist in scheduler/"));
        let rest = &source[start..];
        let end = rest
            .find("\n}\n")
            .unwrap_or_else(|| panic!("`{signature}` must have a closing brace"));
        &rest[..end]
    }

    fn check(source: &str) {
        // Normalize line endings first. A Windows checkout
        // (`core.autocrlf`) hands this file over with `\r\n`. The bare
        // `\n}\n` brace probe then finds nothing and the guard panics. Same
        // convention as `sqlite_feasibility_docs.rs`.
        let normalized = source.replace('\r', "");
        let source = normalized.as_str();

        for signature in [
            "async fn tick_one_workflow_schedule(",
            "async fn drain_claimed_buffered_schedule(",
        ] {
            let body = body_of(source, signature);
            assert!(
                body.contains("scheduled_fire_exec_id("),
                "`{signature}` must mint its fire's ExecutionId through the \
                 shared scheduled_fire_exec_id decision (issue #961 AC4)",
            );
            assert!(
                !body.contains("ExecutionId::new"),
                "`{signature}` mints an ExecutionId inline — the two fire \
                 paths must share scheduled_fire_exec_id or they drift, \
                 silently un-pinning a canary/DAG fire from its home shard \
                 (issue #961 AC4)",
            );
        }
    }

    // The two fire paths live in their own files. This test module names
    // both signatures too, so a scan of the whole module would find this text
    // first.
    let raw = [
        include_str!("tick_one.rs"),
        include_str!("buffered_drain.rs"),
    ]
    .join("\n");
    check(&raw);

    // Run the identical guard over a CRLF copy of the same source. A
    // Windows checkout hands `include_str!` this shape. Without the
    // normalization above, this fails on *every* platform, not only on the
    // Windows CI leg. That leg is how this guard first broke.
    check(&raw.replace("\r\n", "\n").replace('\n', "\r\n"));
}

/// AC4 (issue #961): the buffered-overlap drain and the main dispatch path
/// must mint the fire's `ExecutionId` through **one** shared decision, or
/// they drift.
///
/// They had: `drain_buffered_schedule_runs` gated on
/// `schedule.dag_name.is_some()` while the main path used
/// [`scheduled_fire_encodes_shard`]. A **canary** schedule is a non-DAG
/// whose fire must land ON its own shard, so a write-blocked shard
/// surfaces as a failing probe. It drained a buffered slot onto the
/// *default* shard instead. That silently un-pinned the very signal the
/// shard-coverage check relies on.
///
/// That drift is not reachable *today*. The built-in canary is registered
/// with `OverlapPolicy::Skip`, and the drain only visits rows with a
/// non-empty `buffered_runs`, which `Skip` never produces. It becomes live
/// once an operator `PATCH`es the canary schedule's overlap policy
/// (issue #771). So the two sites now share [`scheduled_fire_exec_id`] and
/// cannot diverge. For DAG and ordinary schedules the change is a strict
/// no-op.
#[test]
fn scheduled_fire_exec_id_encodes_shard_for_dag_and_canary() {
    let shard = crate::types::ShardId::new(2);
    assert_eq!(
        scheduled_fire_exec_id("any_dag", true, shard).shard(),
        shard,
        "a DAG fire must land on its home shard",
    );
    assert_eq!(
        scheduled_fire_exec_id("__harvest_canary_probe__default", false, shard).shard(),
        shard,
        "a canary fire must land on the shard it probes, DAG or not",
    );
    assert_eq!(
        scheduled_fire_exec_id("nightly_report", false, shard).shard(),
        crate::types::ShardId::UNENCODED,
        "an ordinary schedule keeps the pre-#796 UNENCODED (default-shard) id",
    );
}

// ── Schedule-registration reconciler (issue #1157) ──────────────────────
//
// Pure (no-DB) coverage for the three decision cores the reconciler fix
// introduces:
//
// * `classify_workflow_name_holder` — defect 1/1b: which row legitimately
//   owns a `workflow_name`, and what to do about a row that does not.
// * `registration_backoff_delay` / `ScheduleRegistrationBackoff` —
//   defect 2: per-schedule capped exponential backoff.
// * `workflow_schedule_row_is_converged` — defect 3: skip the write when
//   the resolved row already matches the desired state.

#[test]
fn holder_classification_truth_table() {
    use WorkflowNameHolder as H;

    // No other row holds the name: nothing to reconcile.
    assert_eq!(
        classify_workflow_name_holder("my_dag", "my_dag", NameHolder::Absent),
        H::Vacant
    );

    // A legacy workflow-only row (dag_name IS NULL) is the pre-existing
    // upgrade shape: merge/adopt, exactly as before this fix.
    assert_eq!(
        classify_workflow_name_holder("my_dag", "my_dag", NameHolder::Unowned),
        H::WorkflowOnly
    );

    // THE ISSUE #1157 SHAPE: a row whose dag_name is non-NULL and differs
    // from the workflow_name it holds. `DagInfo::as_workflow_schedule`
    // always sets workflow_name == dag_name. No registration path reaches
    // this row, so it is corrupt and must release the name it squats.
    assert_eq!(
        classify_workflow_name_holder("my_dag", "my_dag", NameHolder::OwnedBy("some_other_dag")),
        H::Squatter
    );

    // A CONSISTENT row owned by another DAG is not corrupt: refuse to write
    // rather than flap the name between them.
    //
    // Note this arm is DEFENSIVE — it is unreachable in practice. It needs
    // a foreign holder whose `dag_name` equals the registering name. But
    // `harvest_schedules.dag_name` is UNIQUE, and the caller resolves "the
    // holder is our own dag row" by id first. So the only row that could
    // carry it is already excluded. The arm keeps the classifier total if
    // that constraint is ever relaxed.
    assert_eq!(
        classify_workflow_name_holder("shared", "shared", NameHolder::OwnedBy("shared")),
        H::Conflict
    );

    // A registrant that does NOT own the name by right of its own dag_name
    // still merges the legacy workflow-only shape. That path predates
    // #1157 and is keyed on the holder, not on the registrant...
    assert_eq!(
        classify_workflow_name_holder("my_dag", "other_name", NameHolder::Unowned),
        H::WorkflowOnly
    );
    // ...but it never STRIPS a foreign holder on the strength of a claim it
    // does not have. That is reported as a named collision instead.
    assert_eq!(
        classify_workflow_name_holder("my_dag", "other_name", NameHolder::OwnedBy("third_dag")),
        H::Conflict
    );
}

/// A decoupled registration reconciles its own row, and never steals.
///
/// `WorkflowSchedule` exposes `dag_name` and `workflow_name` as independent
/// public fields. `validate_workflow_schedules` has never required them to
/// agree. So an upgrading deployment can legitimately hold rows where they
/// differ. A refusal of every such registration strands them. Their cadence
/// is never reconciled again, and a row parked by
/// [`WorkflowNameHolder::Squatter`] never re-stamps its own name.
///
/// The distinguisher is not "do the two names differ". It is **"does the
/// registrant own this `workflow_name` by right of its own DAG name?"**
/// Only a registrant whose `dag_name == workflow_name` may strip a foreign
/// holder. That is exactly issue #1157's repro, and nothing else. A
/// decoupled registrant reconciles a free name: in practice its own row,
/// excluded by id before classification. It reports a foreign holder as a
/// named [`WorkflowNameHolder::Conflict`] instead of stealing from it.
#[test]
fn a_decoupled_registration_reconciles_its_own_row_and_never_steals() {
    // Free name (its own row was excluded by id): reconcile in place.
    assert_eq!(
        classify_workflow_name_holder("my_dag", "other_name", NameHolder::Absent),
        WorkflowNameHolder::Vacant,
        "a legacy decoupled row must still be able to reconcile its own cadence"
    );

    // A foreign holder is a named collision to report, never a row to strip.
    // The registrant has no claim on this name by right of its own DAG name.
    assert_eq!(
        classify_workflow_name_holder("my_dag", "other_name", NameHolder::OwnedBy("third_dag")),
        WorkflowNameHolder::Conflict,
        "a decoupled registrant must not strip another row's workflow_name"
    );

    // ...while the #1157 repair is untouched: a registrant that owns the
    // name by right of its own dag_name still releases a squatter.
    assert_eq!(
        classify_workflow_name_holder("my_dag", "my_dag", NameHolder::OwnedBy("some_other_dag")),
        WorkflowNameHolder::Squatter,
        "issue #1157's reported repro must still repair"
    );

    // The consistent case is untouched: still the plain happy path.
    assert_eq!(
        classify_workflow_name_holder("my_dag", "my_dag", NameHolder::Absent),
        WorkflowNameHolder::Vacant
    );
}

#[test]
fn registration_backoff_delay_grows_and_caps() {
    // First failure waits the base delay; each subsequent failure doubles.
    assert_eq!(registration_backoff_delay(1), REGISTRATION_BACKOFF_BASE);
    assert_eq!(registration_backoff_delay(2), REGISTRATION_BACKOFF_BASE * 2);
    assert_eq!(registration_backoff_delay(3), REGISTRATION_BACKOFF_BASE * 4);
    // Saturates at the cap rather than overflowing.
    assert_eq!(registration_backoff_delay(1_000), REGISTRATION_BACKOFF_CAP);
    assert_eq!(
        registration_backoff_delay(u32::MAX),
        REGISTRATION_BACKOFF_CAP
    );
    // A zero-failure key is not backed off at all.
    assert_eq!(registration_backoff_delay(0), Duration::ZERO);
}

#[test]
fn backoff_suppresses_retries_until_the_delay_elapses() {
    let t0 = Timestamp::now();
    let backoff = ScheduleRegistrationBackoff::new();

    // A never-failed key always attempts.
    assert!(backoff.should_attempt("my_dag", t0));

    backoff.record_failure("my_dag", t0);
    // Immediately after a failure the schedule is suppressed — this is
    // what stops the 1 Hz re-issue of an identical failing write.
    assert!(!backoff.should_attempt("my_dag", t0));
    assert!(!backoff.should_attempt("my_dag", t0 + jiff::SignedDuration::from_millis(500)));
    // Once the delay elapses the schedule is retried.
    let base = jiff::SignedDuration::try_from(REGISTRATION_BACKOFF_BASE).unwrap();
    assert!(backoff.should_attempt("my_dag", t0 + base));
}

#[test]
fn backoff_is_per_schedule_and_clears_on_success() {
    let t0 = Timestamp::now();
    let backoff = ScheduleRegistrationBackoff::new();

    backoff.record_failure("broken_dag", t0);
    // Defect 2: one unconvergeable schedule must not suppress its peers.
    assert!(!backoff.should_attempt("broken_dag", t0));
    assert!(backoff.should_attempt("healthy_dag", t0));

    // A success clears the penalty immediately so an operator repair is
    // picked up on the very next tick, not after the cap.
    backoff.record_success("broken_dag");
    assert!(backoff.should_attempt("broken_dag", t0));
}

#[test]
fn backoff_escalates_on_repeated_failures() {
    let t0 = Timestamp::now();
    let backoff = ScheduleRegistrationBackoff::new();
    let base = jiff::SignedDuration::try_from(REGISTRATION_BACKOFF_BASE).unwrap();

    backoff.record_failure("k", t0);
    // Second failure recorded after the first delay elapsed: the next wait
    // is twice as long. A permanently broken schedule then quiesces. It does
    // not re-issue the identical write every tick forever.
    let t1 = t0 + base;
    backoff.record_failure("k", t1);
    assert!(!backoff.should_attempt("k", t1 + base));
    assert!(backoff.should_attempt("k", t1 + base * 2));
}

/// A converged (existing, desired) pair built from one `WorkflowSchedule`.
fn converged_pair() -> (HarvestSchedule, WorkflowSchedule) {
    let mut ws = WorkflowSchedule::new(
        "nightly_report",
        Schedule::Interval(Duration::from_secs(60)),
    );
    ws.queue_name = "reports".to_string();
    let mut row = merge_base_row();
    row.workflow_name = Some("nightly_report".to_string());
    row.dag_name = None;
    row.schedule_expr = schedule_expr(Some(&ws.schedule));
    row.timezone = ws.schedule.timezone_str().to_string();
    row.catchup = ws.catchup;
    row.max_active_runs = i32::try_from(ws.max_active_runs).unwrap();
    row.workflow_input = Some(ws.input.clone());
    row.queue_name = Some(ws.queue_name.clone());
    row.jitter_secs = i64::try_from(ws.jitter.as_secs()).unwrap();
    row.overlap_policy = ws.overlap_policy.as_str().to_string();
    row.buffer_all_max = i32::try_from(ws.buffer_all_max).unwrap();
    row.buffered_runs = serde_json::json!([]);
    row.calendar_name = None;
    row.skip_policy = ws.skip_policy.as_str().to_string();
    row.consecutive_failure_limit = None;
    row.end_at = None;
    row.max_runs = None;
    row.catchup_policy = None;
    row.catchup_window_secs = None;
    row.retry_policy = None;
    row.next_run_at = Some(Timestamp::now() + jiff::SignedDuration::from_secs(60));
    row.exhausted_at = None;
    (row, ws)
}

#[test]
fn a_converged_row_needs_no_write() {
    let (row, ws) = converged_pair();
    let now = Timestamp::now();
    // Defect 3: this is the fast path that removes ~2M no-op UPDATEs/day
    // on a healthy deployment.
    assert!(workflow_schedule_row_is_converged(&row, &ws, now));
}

/// A single-column drift injector for `every_written_column_is_compared`.
type Mutator = fn(&mut HarvestSchedule);

#[test]
fn every_written_column_is_compared() {
    // The danger of the defect-3 fast path is the FALSE POSITIVE: a row
    // that has drifted but is reported converged would never be repaired
    // again. Mutate each column the registration UPDATE writes and assert
    // convergence flips to false. This catches a column added to the
    // changeset but not to the comparison.
    let now = Timestamp::now();
    let mutators: Vec<(&str, Mutator)> = vec![
        ("schedule_expr", |r| {
            r.schedule_expr = Some("interval:999".to_string());
        }),
        ("timezone", |r| r.timezone = "America/New_York".to_string()),
        ("catchup", |r| r.catchup = !r.catchup),
        ("max_active_runs", |r| r.max_active_runs += 1),
        // `dag_name` is covered by its own two tests below: the changeset
        // writes `ws.dag_name.or(existing.dag_name)`, so its drift
        // semantics differ between workflow-only and DAG-backed schedules.
        ("workflow_name", |r| {
            r.workflow_name = Some("someone_else".to_string());
        }),
        ("workflow_input", |r| {
            r.workflow_input = Some(serde_json::json!({"drift": true}));
        }),
        ("queue_name", |r| r.queue_name = Some("other".to_string())),
        ("next_run_at", |r| r.next_run_at = None),
        ("jitter_secs", |r| r.jitter_secs += 7),
        ("overlap_policy", |r| {
            r.overlap_policy = OverlapPolicy::BufferAll.as_str().to_string();
        }),
        ("buffer_all_max", |r| r.buffer_all_max += 1),
        ("buffered_runs", |r| {
            r.buffered_runs = serde_json::json!(["2026-01-01T00:00:00Z"]);
        }),
        ("calendar_name", |r| {
            r.calendar_name = Some("us_holidays".to_string());
        }),
        ("skip_policy", |r| {
            r.skip_policy = crate::policy::SkipPolicy::RunNextBusinessDay
                .as_str()
                .to_string();
        }),
        ("consecutive_failure_limit", |r| {
            r.consecutive_failure_limit = Some(3);
        }),
        ("end_at", |r| r.end_at = Some(Timestamp::now())),
        ("max_runs", |r| r.max_runs = Some(5)),
        ("catchup_policy", |r| {
            r.catchup_policy = Some("window".to_string());
        }),
        ("catchup_window_secs", |r| r.catchup_window_secs = Some(60)),
        ("retry_policy", |r| {
            r.retry_policy = Some(serde_json::json!({"max_attempts": 3}));
        }),
        // Not a changeset column, but the registration pass also performs
        // exhaustion reconciliation (#478) after the UPDATE. A row that
        // still needs that reconciliation is NOT converged.
        ("exhausted_at", |r| r.exhausted_at = Some(Timestamp::now())),
        // Likewise #360's auto-pause clear: the registration UPDATE NULLs
        // `auto_paused_at` when the failure limit is disabled (which
        // `converged_pair` leaves it as). This is the one write that lives
        // outside the changeset AND does not bump `updated_at`. A
        // changeset-shaped comparison misses it entirely. A row left
        // auto-paused then stays silently disabled forever.
        ("auto_paused_at", |r| {
            r.auto_paused_at = Some(Timestamp::now());
        }),
    ];

    for (column, mutate) in mutators {
        let (mut row, ws) = converged_pair();
        mutate(&mut row);
        assert!(
            !workflow_schedule_row_is_converged(&row, &ws, now),
            "drift in `{column}` must force a repairing write, otherwise the \
             row can never be reconciled again"
        );
    }
}

#[test]
fn dag_name_drift_is_absorbed_for_a_workflow_only_schedule() {
    // The registration changeset writes `ws.dag_name.or(existing.dag_name)`.
    // So a workflow-only schedule deliberately PRESERVES a dag_name already
    // on the row. That is how a unified DAG row keeps its identity when the
    // workflow-schedule pass reconciles it. The update writes the same
    // value back, so the row is converged, not a missed repair.
    let (mut row, ws) = converged_pair();
    assert!(ws.dag_name.is_none());
    row.dag_name = Some("adopted".to_string());
    assert!(workflow_schedule_row_is_converged(
        &row,
        &ws,
        Timestamp::now()
    ));
}

#[test]
fn dag_name_drift_forces_a_write_for_a_dag_backed_schedule() {
    // A DAG-backed schedule DOES assert its own dag_name, so drift there
    // must be repaired.
    let (mut row, mut ws) = converged_pair();
    ws.dag_name = Some("nightly_report".to_string());
    row.dag_name = Some("nightly_report".to_string());
    assert!(workflow_schedule_row_is_converged(
        &row,
        &ws,
        Timestamp::now()
    ));

    row.dag_name = Some("someone_elses_dag".to_string());
    assert!(!workflow_schedule_row_is_converged(
        &row,
        &ws,
        Timestamp::now()
    ));
}

#[test]
fn updated_at_alone_never_forces_a_write() {
    // `updated_at` is bumped by the write itself; comparing it would make
    // convergence impossible and reinstate the 1 Hz storm.
    let (mut row, ws) = converged_pair();
    row.updated_at = Timestamp::now() - crate::time::days(30);
    assert!(workflow_schedule_row_is_converged(
        &row,
        &ws,
        Timestamp::now()
    ));
}

#[test]
fn pause_state_is_not_a_convergence_input() {
    // `is_paused` is operator-managed and deliberately excluded from the
    // registration changeset; a paused schedule must stay converged so
    // registration does not fight pause/resume.
    let (mut row, ws) = converged_pair();
    row.is_paused = true;
    row.paused_at = Some(Timestamp::now());
    row.paused_by = Some("operator".to_string());
    assert!(workflow_schedule_row_is_converged(
        &row,
        &ws,
        Timestamp::now()
    ));
}

/// A `Manual` schedule's `next_run_at` is permanently NULL. With a bare
/// `is_none()` guard it can *never* converge. It rewrites on every 1 Hz
/// tick forever, the storm that defect 3 ends.
#[test]
fn a_manual_schedule_converges_despite_a_null_next_run_at() {
    // Start from the known-converged fixture and change only the cadence,
    // so the assertion isolates the `next_run_at` rule.
    let (mut row, mut ws) = converged_pair();
    ws.schedule = Schedule::Manual;
    row.schedule_expr = schedule_expr(Some(&Schedule::Manual));
    // The registration UPDATE would write `None.or_else(|| None)` == None.
    row.next_run_at = None;

    assert!(
        workflow_schedule_row_is_converged(&row, &ws, Timestamp::now()),
        "a manual schedule with a NULL next_run_at is already what the write \
         would produce; reporting it un-converged reinstates the 1 Hz storm"
    );
}

/// The inverse: a *real* cadence whose `next_run_at` is genuinely missing
/// must still be repaired. This is what keeps the fix above from becoming a
/// false positive.
#[test]
fn a_scheduled_row_with_a_null_next_run_at_is_still_repaired() {
    let (mut row, ws) = converged_pair();
    row.next_run_at = None;
    assert!(
        !workflow_schedule_row_is_converged(&row, &ws, Timestamp::now()),
        "an interval schedule CAN compute a next_run_at, so a NULL column is drift"
    );
}

/// A `RegisteredDag` with everything `dag_schedule_row_is_converged` reads.
fn dag_with_schedule(name: &str, schedule: Option<Schedule>) -> RegisteredDag {
    RegisteredDag {
        name: name.to_string(),
        module: "tests".to_string(),
        schedule,
        catchup: false,
        max_active_runs: 1,
        default_queue: None,
        is_unified: true,
        definition: crate::dag::DagBuilder::new()
            .build()
            .expect("an empty DAG is a valid graph"),
        jitter: Duration::ZERO,
        overlap_policy: OverlapPolicy::Skip,
        buffer_all_max: 0,
        owner: None,
        runbook_url: None,
        severity: None,
    }
}

/// A converged (row, dag) pair for the classic-DAG registration path.
fn converged_dag_pair() -> (HarvestSchedule, RegisteredDag) {
    let dag = dag_with_schedule(
        "nightly_dag",
        Some(Schedule::Interval(Duration::from_secs(60))),
    );
    let mut row = merge_base_row();
    row.dag_name = Some("nightly_dag".to_string());
    row.schedule_expr = schedule_expr(dag.schedule.as_ref());
    row.timezone = "UTC".to_string();
    row.catchup = false;
    row.catchup_policy = None;
    row.catchup_window_secs = None;
    row.max_active_runs = 1;
    row.jitter_secs = 0;
    row.overlap_policy = OverlapPolicy::Skip.as_str().to_string();
    row.buffer_all_max = 0;
    row.buffered_runs = serde_json::json!([]);
    row.next_run_at = Some(Timestamp::now() + jiff::SignedDuration::from_secs(60));
    (row, dag)
}

#[test]
fn a_converged_dag_row_needs_no_write() {
    let (row, dag) = converged_dag_pair();
    assert!(dag_schedule_row_is_converged(&row, &dag, Timestamp::now()));
}

/// The DAG-side twin of `every_written_column_is_compared`. The classic-DAG
/// upsert has its own, smaller changeset with the identical false-positive
/// hazard. It needs its own drift injector. Otherwise nothing guards a
/// column added to `upsert_schedule`.
#[test]
fn every_dag_written_column_is_compared() {
    let mutators: Vec<(&str, Mutator)> = vec![
        ("schedule_expr", |r| {
            r.schedule_expr = Some("interval:999".to_string());
        }),
        ("timezone", |r| r.timezone = "America/New_York".to_string()),
        ("catchup", |r| r.catchup = !r.catchup),
        ("catchup_policy", |r| {
            r.catchup_policy = Some("window".to_string());
        }),
        ("catchup_window_secs", |r| r.catchup_window_secs = Some(60)),
        ("max_active_runs", |r| r.max_active_runs += 1),
        ("dag_name", |r| r.dag_name = Some("other_dag".to_string())),
        ("next_run_at", |r| r.next_run_at = None),
        ("jitter_secs", |r| r.jitter_secs += 7),
        ("overlap_policy", |r| {
            r.overlap_policy = OverlapPolicy::BufferAll.as_str().to_string();
        }),
        ("buffer_all_max", |r| r.buffer_all_max += 1),
        ("buffered_runs", |r| {
            r.buffered_runs = serde_json::json!(["2026-01-01T00:00:00Z"]);
        }),
    ];

    for (column, mutate) in mutators {
        let (mut row, dag) = converged_dag_pair();
        mutate(&mut row);
        assert!(
            !dag_schedule_row_is_converged(&row, &dag, Timestamp::now()),
            "drift in `{column}` must force a write, otherwise the classic-DAG \
             fast path silently suppresses reconciliation of that column forever"
        );
    }
}

/// An *unscheduled* DAG (`schedule: None`) also has a permanently-NULL
/// `next_run_at`, and `register_schedules_for_shard` iterates every DAG in
/// the catalog. Trigger-only DAGs are often most of a catalog, so an
/// `is_none()` guard here would leave the bulk of the cited write volume
/// untouched.
#[test]
fn an_unscheduled_dag_converges_despite_a_null_next_run_at() {
    // Start from the known-converged DAG fixture and drop only the cadence.
    let (mut row, mut dag) = converged_dag_pair();
    dag.schedule = None;
    row.schedule_expr = None;
    row.next_run_at = None;

    assert!(
        dag_schedule_row_is_converged(&row, &dag, Timestamp::now()),
        "a trigger-only DAG needs no write; rewriting it every tick is the storm"
    );
}

/// A lock-skip must be neither a success nor a failure. A recorded success
/// clears the penalty. On a multi-process fleet a broken schedule then
/// alternates lose-lock (reset) / win-lock (fail, count = 1). It never
/// escalates, and the storm persists at ~full rate.
#[test]
fn a_lock_skip_preserves_the_accumulated_backoff() {
    let t0 = Timestamp::now();
    let backoff = ScheduleRegistrationBackoff::new();
    let shard = ShardId::new(0);
    let key = registration_backoff_key("dag", "broken", shard);

    record_registration_outcome(
        &backoff,
        &key,
        "dag",
        "broken",
        shard,
        Err(HarvestError::Config("boom".to_string())),
        t0,
    );
    assert_eq!(backoff.failure_count(&key), 1);

    // A peer held the lock: nothing was attempted, so nothing changes.
    record_registration_outcome(
        &backoff,
        &key,
        "dag",
        "broken",
        shard,
        Ok(RegistrationOutcome::Skipped),
        t0,
    );
    assert_eq!(
        backoff.failure_count(&key),
        1,
        "a lock skip must not clear the penalty -- that is what lets a broken \
         schedule keep retrying at full rate across a fleet"
    );
    assert!(!backoff.should_attempt(&key, t0));

    // A genuine reconcile does clear it.
    record_registration_outcome(
        &backoff,
        &key,
        "dag",
        "broken",
        shard,
        Ok(RegistrationOutcome::Settled),
        t0,
    );
    assert_eq!(backoff.failure_count(&key), 0);
    assert!(backoff.should_attempt(&key, t0));
}

// ── Pure helper branch coverage (issue #2333) ────────────────────────────
//
// The nightly ratchet gates the branch coverage of this module. The DB
// suites reach some branches only on some nights. These lib tests take each
// branch of the pure helpers on every run.

#[test]
fn resolve_effective_fire_at_pure_needs_a_slot_and_a_cadence() {
    let slot = parse_utc("2026-06-13T12:00:00Z");
    let policy = "run_next_business_day";
    assert_eq!(
        resolve_effective_fire_at_pure(&[], true, policy, None, Some(slot)),
        None
    );
    assert_eq!(
        resolve_effective_fire_at_pure(&[], true, policy, Some("interval:3600"), None),
        None
    );
}

#[test]
fn resolve_effective_fire_at_pure_does_not_defer_a_business_day_slot() {
    // 2026-06-15 is a Monday.
    let monday = parse_utc("2026-06-15T12:00:00Z");
    assert_eq!(
        resolve_effective_fire_at_pure(
            &[],
            true,
            "run_next_business_day",
            Some("interval:3600"),
            Some(monday),
        ),
        None
    );
}

#[test]
fn scheduled_workflow_id_adds_microseconds_only_when_the_slot_has_them() {
    let id = uuid::Uuid::nil();
    let whole = parse_utc("2026-01-01T00:00:00Z");
    let fraction = whole + jiff::SignedDuration::from_micros(42);
    assert_eq!(
        scheduled_workflow_id(id, "wf", whole),
        format!("sched:{id}:wf:{}", whole.as_second())
    );
    assert_eq!(
        scheduled_workflow_id(id, "wf", fraction),
        format!("sched:{id}:wf:{}.000042", whole.as_second())
    );
    assert_eq!(
        scheduled_workflow_id_pub(id, "wf", fraction),
        scheduled_workflow_id(id, "wf", fraction)
    );
}

#[test]
fn both_scheduled_ids_keep_the_chrono_split_before_the_epoch() {
    let id = uuid::Uuid::nil();
    let half_before = Timestamp::new(0, -500_000_000).expect("in range");
    assert_eq!(
        scheduled_workflow_id(id, "wf", half_before),
        format!("sched:{id}:wf:-1.500000")
    );
    assert_eq!(
        legacy_scheduled_workflow_id("wf", half_before),
        "sched:wf:-1.500000"
    );
    let earlier = Timestamp::new(-1, -750_000_000).expect("in range");
    assert_eq!(
        legacy_scheduled_workflow_id("wf", earlier),
        "sched:wf:-2.250000"
    );
}

/// A start result with a fixed execution id.
fn started(created: bool) -> StartedWorkflowExecution {
    StartedWorkflowExecution {
        exec_id: ExecutionId::from_uuid(uuid::Uuid::from_u128(7)),
        workflow_name: "wf".to_string(),
        workflow_id: "sched:wf".to_string(),
        state: "RUNNING".to_string(),
        created,
    }
}

#[test]
fn scheduled_start_outcome_tells_a_new_run_from_a_duplicate() {
    let created = scheduled_start_outcome(Ok(started(true))).expect("created");
    assert!(created.created());
    assert_eq!(created.exec_id(), started(true).exec_id);
    assert_eq!(created.state(), "RUNNING");

    let duplicate = scheduled_start_outcome(Ok(started(false))).expect("duplicate");
    assert!(!duplicate.created());
    assert_eq!(duplicate.exec_id(), started(false).exec_id);
}

#[test]
fn scheduled_start_outcome_passes_other_errors_through() {
    let outcome = scheduled_start_outcome(Err(HarvestError::Config("boom".to_string())));
    assert!(matches!(outcome, Err(HarvestError::Config(message)) if message == "boom"));
}

#[test]
fn const_str_eq_compares_every_byte() {
    assert!(const_str_eq("dag", "dag"));
    assert!(!const_str_eq("dag", "dags"));
    assert!(!const_str_eq("dag", "dog"));
}

#[test]
fn scheduler_fence_key_pins_a_single_pool_to_the_default_shard() {
    let shard = ShardId::new(3);
    assert_eq!(scheduler_fence_key(shard, true), ShardId::UNENCODED);
    assert_eq!(scheduler_fence_key(shard, false), shard);
}

#[test]
fn plan_backfill_timestamps_caps_a_cron_window() {
    let hourly = Schedule::Cron("0 * * * *".to_string());
    let from = parse_utc("2026-01-01T00:00:00Z");
    let to = from + jiff::SignedDuration::from_hours(10);
    assert_eq!(
        plan_backfill_timestamps(Some(&hourly), from, to, 3),
        Err(BackfillPlanError::LimitExceeded { limit: 3 })
    );
}

#[test]
fn plan_backfill_timestamps_with_a_cron_that_never_fires_is_empty() {
    // An unknown zone never fires.
    let never = Schedule::CronInTimezone {
        expr: "0 * * * *".to_string(),
        tz: "Mars/Olympus_Mons".to_string(),
    };
    let from = parse_utc("2026-01-01T00:00:00Z");
    let to = from + jiff::SignedDuration::from_hours(10);
    assert_eq!(
        plan_backfill_timestamps(Some(&never), from, to, 100),
        Ok(vec![])
    );
}

// ── exhaustion_reconciliation_is_noop (issue #2333) ──────────────────────

#[test]
fn an_exhausted_row_stays_exhausted_while_a_bound_still_holds() {
    let now = parse_utc("2026-06-01T00:00:00Z");
    let (mut row, mut ws) = converged_pair();
    row.exhausted_at = Some(now);

    // The end has passed, so the exhaustion stays.
    ws.end_at = Some(now - jiff::SignedDuration::from_hours(1));
    assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));

    // A manual schedule compares the end with now.
    ws.schedule = Schedule::Manual;
    assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));
    ws.end_at = Some(now + jiff::SignedDuration::from_hours(1));
    assert!(!exhaustion_reconciliation_is_noop(&row, &ws, now));

    // The run budget is spent, so the exhaustion stays.
    ws.end_at = None;
    ws.max_runs = Some(3);
    row.runs_started = 3;
    assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));
    row.runs_started = 2;
    assert!(!exhaustion_reconciliation_is_noop(&row, &ws, now));
}

#[test]
fn a_live_row_becomes_exhausted_when_its_budget_is_spent() {
    let now = parse_utc("2026-06-01T00:00:00Z");
    let (mut row, mut ws) = converged_pair();
    ws.max_runs = Some(2);
    row.runs_started = 2;
    assert!(!exhaustion_reconciliation_is_noop(&row, &ws, now));
    row.runs_started = 1;
    assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));

    // A zero budget means no limit.
    ws.max_runs = Some(0);
    row.runs_started = 50;
    assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));
}

#[test]
fn a_live_row_becomes_exhausted_when_no_slot_is_left_before_the_end() {
    let now = parse_utc("2026-06-01T00:00:00Z");
    let (mut row, mut ws) = converged_pair();
    // `ws` fires every 60 s.
    ws.end_at = Some(now + jiff::SignedDuration::from_hours(1));

    // The pending slot is before the end.
    row.next_run_at = Some(now + jiff::SignedDuration::from_secs(60));
    assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));

    // The pending slot is past the end, but the next slot from now is not.
    row.next_run_at = Some(now + jiff::SignedDuration::from_hours(2));
    assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));

    // No slot from now is before the end.
    ws.end_at = Some(now + jiff::SignedDuration::from_secs(30));
    assert!(!exhaustion_reconciliation_is_noop(&row, &ws, now));

    // A manual schedule compares the end with now.
    ws.schedule = Schedule::Manual;
    assert!(exhaustion_reconciliation_is_noop(&row, &ws, now));
    ws.end_at = Some(now);
    assert!(!exhaustion_reconciliation_is_noop(&row, &ws, now));
}

// ── Convergence under a buffering policy (issue #2333) ───────────────────

/// A `buffered_runs` value with `count` hourly runs.
fn buffered(count: usize) -> serde_json::Value {
    let first = parse_utc("2026-01-01T00:00:00Z");
    let runs: Vec<_> = (0..count)
        .map(|i| first + jiff::SignedDuration::from_hours(i64::try_from(i).expect("small")))
        .collect();
    buffered_runs_to_json(&runs)
}

#[test]
fn a_buffer_one_row_converges_only_with_at_most_one_buffered_run() {
    let (mut row, mut ws) = converged_pair();
    ws.overlap_policy = OverlapPolicy::BufferOne;
    row.overlap_policy = OverlapPolicy::BufferOne.as_str().to_string();
    row.buffered_runs = buffered(1);
    assert!(workflow_schedule_row_is_converged(
        &row,
        &ws,
        Timestamp::now()
    ));
    row.buffered_runs = buffered(2);
    assert!(!workflow_schedule_row_is_converged(
        &row,
        &ws,
        Timestamp::now()
    ));
}

#[test]
fn a_buffer_all_row_converges_only_within_its_cap() {
    let (mut row, mut ws) = converged_pair();
    ws.overlap_policy = OverlapPolicy::BufferAll;
    ws.buffer_all_max = 2;
    row.overlap_policy = OverlapPolicy::BufferAll.as_str().to_string();
    row.buffer_all_max = 2;
    row.buffered_runs = buffered(2);
    assert!(workflow_schedule_row_is_converged(
        &row,
        &ws,
        Timestamp::now()
    ));
    row.buffered_runs = buffered(3);
    assert!(!workflow_schedule_row_is_converged(
        &row,
        &ws,
        Timestamp::now()
    ));
}

#[test]
fn an_auto_paused_row_stays_converged_while_the_failure_limit_is_on() {
    let (mut row, mut ws) = converged_pair();
    ws.consecutive_failure_limit = Some(3);
    row.consecutive_failure_limit = Some(3);
    row.auto_paused_at = Some(Timestamp::now());
    assert!(workflow_schedule_row_is_converged(
        &row,
        &ws,
        Timestamp::now()
    ));
}

#[test]
fn a_buffering_dag_row_converges_only_within_its_cap() {
    let (mut row, mut dag) = converged_dag_pair();
    dag.overlap_policy = OverlapPolicy::BufferOne;
    row.overlap_policy = OverlapPolicy::BufferOne.as_str().to_string();
    row.buffered_runs = buffered(1);
    assert!(dag_schedule_row_is_converged(&row, &dag, Timestamp::now()));
    row.buffered_runs = buffered(2);
    assert!(!dag_schedule_row_is_converged(&row, &dag, Timestamp::now()));

    dag.overlap_policy = OverlapPolicy::BufferAll;
    dag.buffer_all_max = 2;
    row.overlap_policy = OverlapPolicy::BufferAll.as_str().to_string();
    row.buffer_all_max = 2;
    assert!(dag_schedule_row_is_converged(&row, &dag, Timestamp::now()));
    row.buffered_runs = buffered(3);
    assert!(!dag_schedule_row_is_converged(&row, &dag, Timestamp::now()));
}

// ── stored_schedule_input_matches (issue #2333) ──────────────────────────

/// A codec that encodes by reversing the bytes.
struct ReverseCodec;

impl crate::payload_codec::PayloadCodec for ReverseCodec {
    fn codec_id(&self) -> &'static str {
        "reverse"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, crate::payload_codec::CodecError> {
        Ok(raw.iter().rev().copied().collect())
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, crate::payload_codec::CodecError> {
        Ok(encoded.iter().rev().copied().collect())
    }
}

/// A registry with one key that encodes the codec columns.
fn encrypting_codecs() -> crate::payload_codec::PayloadCodecs {
    let codecs = crate::payload_codec::PayloadCodecs::default();
    codecs
        .register_key("k1", Arc::new(ReverseCodec))
        .expect("register the codec");
    codecs.set_column_encoding(true);
    codecs
}

#[test]
fn stored_input_in_clear_matches_by_value() {
    let codecs = crate::payload_codec::PayloadCodecs::default();
    let id = uuid::Uuid::nil();
    let configured = serde_json::json!({"env": "A"});
    assert!(stored_schedule_input_matches(
        Some(&configured),
        id,
        &configured,
        &codecs
    ));
    assert!(!stored_schedule_input_matches(
        Some(&serde_json::json!({"env": "B"})),
        id,
        &configured,
        &codecs
    ));
    assert!(!stored_schedule_input_matches(
        None,
        id,
        &configured,
        &codecs
    ));
}

#[test]
fn stored_input_under_an_encrypting_codec_matches_by_plaintext() {
    let codecs = encrypting_codecs();
    let id = uuid::Uuid::nil();
    let configured = serde_json::json!({"env": "A"});
    let stored = codecs.encode_column(&configured).expect("encode");
    assert!(crate::payload_codec::is_codec_envelope(&stored));
    assert!(stored_schedule_input_matches(
        Some(&stored),
        id,
        &configured,
        &codecs
    ));
    // A clear-text cell reads as drift. Registration then stores it encoded.
    assert!(!stored_schedule_input_matches(
        Some(&configured),
        id,
        &configured,
        &codecs
    ));
}

#[test]
fn stored_input_that_does_not_decode_reads_as_drift() {
    let writer = encrypting_codecs();
    let configured = serde_json::json!({"env": "A"});
    let stored = writer.encode_column(&configured).expect("encode");
    // This reader has no key for the envelope.
    let reader = crate::payload_codec::PayloadCodecs::default();
    assert!(!stored_schedule_input_matches(
        Some(&stored),
        uuid::Uuid::nil(),
        &configured,
        &reader
    ));
}

#[test]
fn stored_input_in_clear_matches_when_no_key_encrypts() {
    // Column encoding is on, but no key is active, so clear text is no drift.
    let codecs = crate::payload_codec::PayloadCodecs::default();
    codecs.set_column_encoding(true);
    let configured = serde_json::json!({"env": "A"});
    assert!(stored_schedule_input_matches(
        Some(&configured),
        uuid::Uuid::nil(),
        &configured,
        &codecs
    ));
}

#[test]
fn stored_input_in_clear_reads_as_drift_under_an_encrypting_default_codec() {
    // No key is registered, but the default codec encrypts each column write.
    let mut codecs = crate::payload_codec::PayloadCodecs::default();
    codecs.set_default(Arc::new(ReverseCodec));
    codecs.set_column_encoding(true);
    let configured = serde_json::json!({"env": "A"});
    assert!(!stored_schedule_input_matches(
        Some(&configured),
        uuid::Uuid::nil(),
        &configured,
        &codecs
    ));
    let stored = codecs.encode_column(&configured).expect("encode");
    assert!(crate::payload_codec::is_codec_envelope(&stored));
    assert!(stored_schedule_input_matches(
        Some(&stored),
        uuid::Uuid::nil(),
        &configured,
        &codecs
    ));
}

// ── Catchup slot arithmetic (issue #2333) ────────────────────────────────

#[test]
fn last_eligible_step_stops_at_now_and_before_the_end() {
    assert_eq!(last_eligible_step(-1, 10, None), None);
    assert_eq!(last_eligible_step(25, 10, None), Some(2));
    assert_eq!(last_eligible_step(25, 10, Some(0)), None);
}

#[test]
fn eligible_slot_summary_walks_when_the_end_is_out_of_range() {
    // 400 years does not fit in i64 nanoseconds, so the summary walks.
    let hourly = Schedule::Interval(Duration::from_secs(3600));
    let first_due = parse_utc("2026-01-01T00:00:00Z");
    let now = first_due + jiff::SignedDuration::from_hours(3);
    let far_end = first_due + crate::time::days(400 * 365);
    let walked = eligible_slot_summary(Some(&hourly), first_due, now, Some(far_end));
    let arithmetic = eligible_slot_summary(Some(&hourly), first_due, now, None);
    assert_eq!(walked.eligible_count, 4);
    assert_eq!(walked.eligible_count, arithmetic.eligible_count);
    assert_eq!(walked.last_eligible, arithmetic.last_eligible);
    assert_eq!(walked.next_run_at, arithmetic.next_run_at);
}

#[test]
fn eligible_slot_summary_of_a_cron_stops_counting_at_the_end() {
    let hourly = Schedule::Cron("0 * * * *".to_string());
    let first_due = parse_utc("2026-01-01T00:00:00Z");
    let now = first_due + jiff::SignedDuration::from_hours(3);
    let end_at = first_due + jiff::SignedDuration::from_mins(90);
    let summary = eligible_slot_summary(Some(&hourly), first_due, now, Some(end_at));
    assert_eq!(summary.eligible_count, 2);
    assert_eq!(
        summary.last_eligible,
        Some(first_due + jiff::SignedDuration::from_hours(1))
    );
    assert_eq!(
        summary.next_run_at,
        Some(first_due + jiff::SignedDuration::from_hours(4))
    );
}

#[test]
fn window_eligible_slots_is_empty_before_the_first_slot() {
    let hourly = Schedule::Interval(Duration::from_secs(3600));
    let first_due = parse_utc("2026-01-01T00:00:00Z");
    let now = first_due - jiff::SignedDuration::from_mins(1);
    assert_eq!(
        window_eligible_slots(Some(&hourly), first_due, now, None, first_due),
        Vec::<Timestamp>::new()
    );
}

#[test]
fn window_eligible_slots_between_two_slots_is_empty() {
    let hourly = Schedule::Interval(Duration::from_secs(3600));
    let first_due = parse_utc("2026-01-01T00:00:00Z");
    let now = first_due + jiff::SignedDuration::from_mins(150);
    let cutoff = first_due + jiff::SignedDuration::from_mins(135);
    assert_eq!(
        window_eligible_slots(Some(&hourly), first_due, now, None, cutoff),
        Vec::<Timestamp>::new()
    );
}

#[test]
fn window_eligible_slots_walks_when_the_end_is_out_of_range() {
    let hourly = Schedule::Interval(Duration::from_secs(3600));
    let first_due = parse_utc("2026-01-01T00:00:00Z");
    let now = first_due + jiff::SignedDuration::from_hours(2);
    let far_end = first_due + crate::time::days(400 * 365);
    let walked = window_eligible_slots(Some(&hourly), first_due, now, Some(far_end), first_due);
    assert_eq!(
        walked,
        vec![
            first_due,
            first_due + jiff::SignedDuration::from_hours(1),
            first_due + jiff::SignedDuration::from_hours(2),
        ]
    );
    assert_eq!(
        walked,
        window_eligible_slots(Some(&hourly), first_due, now, None, first_due)
    );
}

#[test]
fn window_eligible_slots_of_a_cron_stops_at_the_end() {
    let hourly = Schedule::Cron("0 * * * *".to_string());
    let first_due = parse_utc("2026-01-01T00:00:00Z");
    let now = first_due + jiff::SignedDuration::from_hours(3);
    let end_at = first_due + jiff::SignedDuration::from_mins(90);
    assert_eq!(
        window_eligible_slots(Some(&hourly), first_due, now, Some(end_at), first_due),
        vec![first_due, first_due + jiff::SignedDuration::from_hours(1)]
    );
}

#[test]
fn window_eligible_slots_of_an_interval_past_the_end_of_time_is_empty() {
    // The first step of the period leaves the range of jiff. The walk
    // stops at once.
    let huge = Schedule::Interval(Duration::from_hours(2_500_000_000_000));
    let first_due = parse_utc("2026-01-01T00:00:00Z");
    let now = first_due + jiff::SignedDuration::from_hours(2);
    let cutoff = first_due + jiff::SignedDuration::from_hours(1);
    assert_eq!(
        window_eligible_slots(Some(&huge), first_due, now, None, cutoff),
        Vec::<Timestamp>::new()
    );
}

#[test]
fn overdue_with_budget_left_is_flagged() {
    let sched = Schedule::Interval(Duration::from_secs(300));
    let now = dt(2026, 1, 1, 0, 10, 0);
    let next_run_at = now - jiff::SignedDuration::from_secs(400);
    let verdict = schedule_overdue(&OverdueInputs {
        max_runs: Some(5),
        runs_started: 2,
        ..base(Some(&sched), Some(next_run_at), now)
    });
    assert!(
        verdict.overdue,
        "a schedule with runs left is not bounded out"
    );
}

// ── buffered_drain_gated (issue #2333) ───────────────────────────────────

/// A recorder that logs the skip and block metrics.
#[cfg(feature = "db")]
#[derive(Default)]
struct GateLog(Mutex<Vec<String>>);

#[cfg(feature = "db")]
impl crate::telemetry::MetricsRecorder for GateLog {
    fn record_schedule_skipped(&self, kind: &str, name: &str, reason: &str) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!("skipped:{kind}:{name}:{reason}"));
    }

    fn record_admission_blocked(&self, scope_kind: &str, reason_hash: &str) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(format!("blocked:{scope_kind}:{reason_hash}"));
    }
}

/// An admission gate with no expiry.
#[cfg(feature = "db")]
fn gate(scope: crate::admission_gate::GateScope) -> crate::admission_gate::AdmissionGate {
    crate::admission_gate::AdmissionGate {
        id: uuid::Uuid::from_u128(1).into(),
        scope,
        reason: "maintenance".to_string(),
        message: None,
        created_by: "operator".to_string(),
        created_at: Timestamp::now(),
        expires_at: None,
    }
}

#[cfg(feature = "db")]
#[test]
fn buffered_drain_gated_blocks_only_under_a_matching_gate() {
    use crate::admission_gate::GateScope;
    let mut row = merge_base_row();
    row.dag_name = Some("owned_dag".to_string());
    let mut dag = dag_with_schedule("owned_dag", None);
    dag.owner = Some("team-a".to_string());
    let dags = DagCatalog::from([("owned_dag".to_string(), dag)]);
    let registry = HandlerRegistry::new(vec![], vec![]);
    let log = Arc::new(GateLog::default());
    let metrics: Arc<dyn crate::telemetry::MetricsRecorder> = log.clone();
    let shard = ShardId::new(0);

    let open = [gate(GateScope::Owner("team-b".to_string()))];
    assert!(!buffered_drain_gated(
        &row, "merge_wf", shard, &dags, &registry, &metrics, &open
    ));
    assert!(
        log.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty()
    );

    // The DAG catalog supplies the owner.
    let closed = [gate(GateScope::Owner("team-a".to_string()))];
    assert!(buffered_drain_gated(
        &row, "merge_wf", shard, &dags, &registry, &metrics, &closed
    ));
    let entries = log.0.lock().unwrap_or_else(PoisonError::into_inner).clone();
    assert_eq!(entries.len(), 2, "{entries:?}");
    assert_eq!(entries[0], "skipped:workflow:merge_wf:admission_blocked");
    assert!(entries[1].starts_with("blocked:owner:"), "{entries:?}");
}

// ── compile_dag_catalog (issue #2333) ────────────────────────────────────

/// A trigger-only DAG that team-a owns.
fn plain_dag_info(name: &'static str) -> DagInfo {
    fn build(_dag: &mut crate::dag::DagBuilder) {}

    DagInfo {
        name,
        module: "tests",
        schedule: None,
        catchup: false,
        max_active_runs: 1,
        default_queue: None,
        builder: build,
        workflow_handler: None,
        jitter: Duration::ZERO,
        overlap_policy: OverlapPolicy::Skip,
        buffer_all_max: 0,
        owner: Some("team-a"),
        runbook_url: None,
        severity: None,
        mcp: false,
        execution_timeout: None,
        sla: None,
    }
}

#[test]
fn compile_dag_catalog_keys_each_dag_by_name() {
    let catalog = compile_dag_catalog(vec![plain_dag_info("a"), plain_dag_info("b")])
        .expect("two names compile");
    assert_eq!(catalog.len(), 2);
    assert_eq!(catalog["a"].owner.as_deref(), Some("team-a"));
    assert!(!catalog["b"].is_unified);
}

#[test]
fn compile_dag_catalog_rejects_a_duplicate_name() {
    let error = compile_dag_catalog(vec![plain_dag_info("a"), plain_dag_info("a")])
        .expect_err("a name registers once");
    assert!(
        matches!(&error, HarvestError::Config(message) if message.contains("'a'")),
        "{error:?}"
    );
}
