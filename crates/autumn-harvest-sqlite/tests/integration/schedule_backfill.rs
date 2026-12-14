//! The backfill of a schedule, on the `SQLite` backend.
//!
//! A backfill starts the runs of past slots, as the Postgres backfill route
//! does. Each run records the `backfill` origin and its slot. The run limit,
//! the run budget and the start throttle gate each slot, in the Postgres
//! order. Each backfill adds one row to the backfill log.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::policy::{OverlapPolicy, Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{BackfillRequest, ScheduleRunFilter, SqliteRuntime};
use jiff::Timestamp;
use serde_json::json;

#[workflow]
async fn tick(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

#[workflow(throttle(rate = "1/h", burst = 1))]
async fn paced(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;
const MINUTE: i64 = 60_000;

fn at(millis: i64) -> Timestamp {
    Timestamp::from_millisecond(millis).unwrap()
}

/// The slots `T0 + m` minutes for each `m`, with no calendar shift.
fn slots(minutes: &[i64]) -> Vec<(Timestamp, Timestamp)> {
    minutes
        .iter()
        .map(|m| (at(T0 + m * MINUTE), at(T0 + m * MINUTE)))
        .collect()
}

/// A backfill request of `minutes` by the `ops` actor.
fn request(minutes: &[i64]) -> BackfillRequest {
    let planned = slots(minutes);
    let from = planned.first().map_or_else(|| at(T0), |slot| slot.0);
    let to = planned.last().map_or_else(|| at(T0), |slot| slot.0);
    BackfillRequest::new(from, to, planned).by("ops", "api")
}

/// A runtime at `T0` with `schedule`. Both workflows are registered.
fn runtime(
    path: &std::path::Path,
    clock: &Arc<AtomicI64>,
    schedule: &WorkflowSchedule,
) -> SqliteRuntime {
    clock.store(T0, Ordering::SeqCst);
    let mut rt = SqliteRuntime::open(path).unwrap();
    let read = clock.clone();
    rt.set_clock(move || at(read.load(Ordering::SeqCst)));
    rt.register_workflow(&tick_info());
    rt.register_workflow(&paced_info());
    rt.upsert_schedule(schedule).unwrap();
    rt
}

/// A schedule of `workflow` each minute, with no jitter.
fn every_minute(workflow: &str) -> WorkflowSchedule {
    WorkflowSchedule::new(workflow, Schedule::Interval(Duration::from_secs(60)))
        .with_input(json!(3))
        .with_jitter(Duration::ZERO)
}

fn reasons(pairs: &[(&str, usize)]) -> BTreeMap<String, usize> {
    pairs.iter().map(|(k, v)| ((*k).to_owned(), *v)).collect()
}

/// The history of each run in `runs`.
fn histories(
    rt: &SqliteRuntime,
    runs: &[autumn_harvest_sqlite::ScheduleRun],
) -> Vec<Vec<autumn_harvest_sqlite::WorkflowEvent>> {
    runs.iter()
        .map(|run| rt.load_history(run.execution_id).unwrap())
        .collect()
}

/// Assert that each history of the workflow `info` replays.
async fn assert_replays(
    histories: Vec<Vec<autumn_harvest_sqlite::WorkflowEvent>>,
    info: &autumn_harvest::WorkflowInfo,
) {
    for history in histories {
        let report = WorkflowReplayer::new()
            .register_fn(info.name, info.handler)
            .replay_from_events(history)
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }
}

/// A backfill starts each slot that has no run, once. A slot whose run
/// ended still counts as started. Each run records the `backfill` origin
/// and its slot. The budget counts each run, and the failure counter and
/// the run summary skip them.
#[tokio::test]
async fn each_missing_slot_starts_once_as_a_backfill() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime(
        &dir.path().join("h.db"),
        &clock,
        &every_minute("tick").with_overlap_policy(OverlapPolicy::AllowAll),
    );
    clock.store(T0 + MINUTE, Ordering::SeqCst);
    rt.poll_once().await.unwrap();

    let report = rt
        .backfill_schedule("tick", &request(&[-2, -1, 1]))
        .unwrap();
    assert_eq!(report.status, "complete", "{report:?}");
    assert_eq!(
        (
            report.total,
            report.dispatched,
            report.skipped,
            report.failed
        ),
        (3, 2, 1, 0)
    );
    assert_eq!(report.skipped_reasons, reasons(&[("already_exists", 1)]));
    assert!(report.failures.is_empty(), "{report:?}");
    assert_eq!(rt.list_schedules().unwrap()[0].runs_started, 3);
    rt.run_until_idle().await.unwrap();

    let backfilled = rt
        .schedule_runs("tick", &ScheduleRunFilter::new(10).origins(["backfill"]))
        .unwrap();
    let fire_times: Vec<_> = backfilled.iter().map(|r| r.nominal_fire_time).collect();
    assert_eq!(
        fire_times,
        [Some(at(T0 - MINUTE)), Some(at(T0 - 2 * MINUTE))]
    );
    assert!(
        backfilled.iter().all(|r| r.state == "COMPLETED"),
        "{backfilled:?}"
    );
    assert_replays(histories(&rt, &backfilled), &tick_info()).await;

    let again = rt
        .backfill_schedule("tick", &request(&[-2, -1, 1]))
        .unwrap();
    assert_eq!((again.dispatched, again.skipped), (0, 3), "{again:?}");
    assert_eq!(again.skipped_reasons, reasons(&[("already_exists", 3)]));
    let row = &rt.list_schedules().unwrap()[0];
    assert_eq!(row.runs_started, 3);
    assert_eq!(row.consecutive_failure_count, 0);
    let summary = rt.schedule_run_summary("tick", None, None).unwrap();
    assert_eq!(
        summary.iter().map(|c| c.count).sum::<i64>(),
        1,
        "{summary:?}"
    );

    let logs = rt.last_backfills().unwrap();
    assert_eq!(logs.len(), 1, "one row per schedule: {logs:?}");
    let last = &logs[0];
    assert_eq!(last.schedule_name, "tick");
    assert_eq!(last.actor, "ops");
    assert_eq!(last.source, "api");
    assert!(!last.dry_run);
    assert_eq!(
        (last.total, last.dispatched, last.skipped, last.failed),
        (3, 0, 3, 0),
        "the newest backfill: {last:?}"
    );
    assert_eq!(last.status, "complete");
    assert_eq!(last.from, at(T0 - 2 * MINUTE));
    assert_eq!(last.to, at(T0 + MINUTE));
    assert!(last.completed_at.is_some());
}

/// The run limit skips the slots past it. The budget skips the slots past
/// it, and the last run that it allows ends the schedule. The next slot of
/// the schedule stays, as on Postgres.
#[tokio::test]
async fn a_backfill_keeps_the_run_limit_and_the_budget() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime(
        &dir.path().join("h.db"),
        &clock,
        &every_minute("tick").with_max_active_runs(1),
    );
    let report = rt
        .backfill_schedule("tick", &request(&[-3, -2, -1]))
        .unwrap();
    assert_eq!((report.dispatched, report.skipped), (1, 2), "{report:?}");
    assert_eq!(report.skipped_reasons, reasons(&[("max_active_runs", 2)]));

    rt.upsert_schedule(
        &every_minute("paced")
            .with_overlap_policy(OverlapPolicy::AllowAll)
            .with_max_runs(2),
    )
    .unwrap();
    let next = rt
        .list_schedules()
        .unwrap()
        .into_iter()
        .find(|row| row.workflow_name == "paced")
        .unwrap()
        .next_run_at;
    let budget = rt
        .backfill_schedule("paced", &request(&[-3, -2, -1]))
        .unwrap();
    assert_eq!((budget.dispatched, budget.skipped), (2, 1), "{budget:?}");
    assert_eq!(
        budget.skipped_reasons,
        reasons(&[("max_runs_exhausted", 1)])
    );
    let row = rt
        .list_schedules()
        .unwrap()
        .into_iter()
        .find(|row| row.workflow_name == "paced")
        .unwrap();
    assert_eq!(row.runs_started, 2);
    assert_eq!(row.exhausted_reason.as_deref(), Some("max_runs_exhausted"));
    assert_eq!(row.exhausted_at, Some(at(T0)));
    assert_eq!(row.next_run_at, next, "a backfill keeps the next slot");

    rt.run_until_idle().await.unwrap();
    for (workflow, info) in [("tick", tick_info()), ("paced", paced_info())] {
        let runs = rt
            .schedule_runs(workflow, &ScheduleRunFilter::new(10))
            .unwrap();
        assert!(runs.iter().all(|r| r.origin.as_deref() == Some("backfill")));
        assert_replays(histories(&rt, &runs), &info).await;
    }
}

/// The start throttle holds the slots past its burst. A held slot counts
/// as dispatched, and a second backfill finds it.
#[tokio::test]
async fn the_start_throttle_holds_the_excess_slots() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime(
        &dir.path().join("h.db"),
        &clock,
        &every_minute("paced").with_overlap_policy(OverlapPolicy::AllowAll),
    );
    let report = rt.backfill_schedule("paced", &request(&[-2, -1])).unwrap();
    assert_eq!((report.dispatched, report.skipped), (2, 0), "{report:?}");
    assert_eq!(rt.pending_starts().unwrap().len(), 1);
    assert_eq!(rt.list_schedules().unwrap()[0].runs_started, 2);

    let again = rt.backfill_schedule("paced", &request(&[-2, -1])).unwrap();
    assert_eq!(again.skipped_reasons, reasons(&[("already_exists", 2)]));
    assert_eq!(rt.pending_starts().unwrap().len(), 1);
    assert_eq!(rt.list_schedules().unwrap()[0].runs_started, 2);
}

/// A dry run starts nothing. It projects the Postgres counts and logs a
/// `dry_run` row.
#[tokio::test]
async fn a_dry_run_projects_the_counts_and_starts_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime(
        &dir.path().join("h.db"),
        &clock,
        &every_minute("tick").with_max_active_runs(1),
    );
    clock.store(T0 + MINUTE, Ordering::SeqCst);
    rt.run_until_idle().await.unwrap();

    let report = rt
        .backfill_schedule("tick", &request(&[-1, 0, 1]).dry_run(true))
        .unwrap();
    assert_eq!(report.status, "dry_run", "{report:?}");
    assert_eq!(
        (
            report.total,
            report.dispatched,
            report.skipped,
            report.failed
        ),
        (3, 1, 2, 0)
    );
    assert_eq!(
        report.skipped_reasons,
        reasons(&[("already_exists", 1), ("max_active_runs", 1)])
    );
    let runs = rt
        .schedule_runs("tick", &ScheduleRunFilter::new(10))
        .unwrap();
    assert_eq!(runs.len(), 1, "a dry run starts nothing: {runs:?}");
    assert_eq!(rt.list_schedules().unwrap()[0].runs_started, 1);
    let logs = rt.last_backfills().unwrap();
    assert!(logs[0].dry_run);
    assert_eq!(logs[0].status, "dry_run");
}

/// A backfill of an unknown schedule is refused.
#[test]
fn a_backfill_of_an_unknown_schedule_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime(&dir.path().join("h.db"), &clock, &every_minute("tick"));
    let error = rt.backfill_schedule("nope", &request(&[-1])).unwrap_err();
    assert!(
        matches!(
            error,
            autumn_harvest_sqlite::SqliteError::ScheduleNotFound(_)
        ),
        "{error}"
    );
}

/// A delete drops the backfill log of the schedule. A new schedule of the
/// same name has the same id, and on Postgres a new schedule shows no
/// backfill.
#[test]
fn a_delete_drops_the_backfill_log() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = runtime(&dir.path().join("h.db"), &clock, &every_minute("tick"));
    rt.backfill_schedule("tick", &request(&[-1]).dry_run(true))
        .unwrap();
    assert_eq!(rt.last_backfills().unwrap().len(), 1);

    rt.delete_schedule("tick").unwrap();
    rt.upsert_schedule(&every_minute("tick")).unwrap();
    assert_eq!(rt.last_backfills().unwrap(), []);
}
