//! The run history of a schedule, on the `SQLite` backend.
//!
//! Each run of a schedule records its origin and its slot, as on Postgres.
//! The run list and the state summary read them back with the Postgres
//! filters, order and cursor.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::policy::{Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{
    ScheduleRun, ScheduleRunCount, ScheduleRunFilter, ScheduleTrigger, SqliteRuntime,
};
use jiff::Timestamp;
use serde_json::json;

#[workflow]
async fn tick(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;
const MINUTE: i64 = 60_000;

fn at(millis: i64) -> Timestamp {
    Timestamp::from_millisecond(millis).unwrap()
}

/// A runtime at `T0` with a schedule of `tick` each minute, with no jitter.
fn scheduled(path: &std::path::Path, clock: &Arc<AtomicI64>) -> SqliteRuntime {
    clock.store(T0, Ordering::SeqCst);
    let mut rt = SqliteRuntime::open(path).unwrap();
    let read = clock.clone();
    rt.set_clock(move || at(read.load(Ordering::SeqCst)));
    rt.register_workflow(&tick_info());
    rt.upsert_schedule(
        &WorkflowSchedule::new("tick", Schedule::Interval(Duration::from_secs(60)))
            .with_input(json!(3))
            .with_jitter(Duration::ZERO),
    )
    .unwrap();
    rt
}

fn query(limit: i64) -> ScheduleRunFilter {
    ScheduleRunFilter::new(limit)
}

fn count(state: &str, count: i64) -> ScheduleRunCount {
    ScheduleRunCount::new(state, count)
}

/// A fire records `scheduled` and its slot. A trigger records
/// `manual_trigger` and no slot. The list is newest slot first, and the
/// summary counts the scheduled runs only.
#[tokio::test]
async fn each_run_records_its_origin_and_its_slot() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = scheduled(&dir.path().join("h.db"), &clock);

    clock.store(T0 + MINUTE, Ordering::SeqCst);
    rt.poll_once().await.unwrap();
    clock.store(T0 + MINUTE + 30_000, Ordering::SeqCst);
    let ScheduleTrigger::Fired { exec_id, .. } = rt.trigger_schedule("tick", true, None).unwrap()
    else {
        panic!("the trigger did not fire");
    };
    rt.poll_once().await.unwrap();

    let runs = rt.schedule_runs("tick", &query(10)).unwrap();
    assert_eq!(runs.len(), 2, "{runs:?}");
    assert_eq!(runs[0].execution_id, exec_id);
    assert_eq!(runs[0].origin.as_deref(), Some("manual_trigger"));
    assert_eq!(runs[0].nominal_fire_time, None);
    assert_eq!(runs[0].started_at, at(T0 + MINUTE + 30_000));
    assert_eq!(runs[1].origin.as_deref(), Some("scheduled"));
    assert_eq!(runs[1].nominal_fire_time, Some(at(T0 + MINUTE)));
    assert_eq!(runs[1].state, "COMPLETED");
    assert!(runs[1].completed_at.is_some(), "{runs:?}");
    assert_eq!(runs[1].error, None);

    let summary = rt.schedule_run_summary("tick", None, None).unwrap();
    assert_eq!(
        summary,
        [count("COMPLETED", 1)],
        "the summary counts scheduled runs only"
    );

    for run in &runs {
        let exec = run.execution_id;
        let report = WorkflowReplayer::new()
            .register_fn("tick", tick_info().handler)
            .replay_from_events(rt.load_history(exec).unwrap())
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }
}

/// The filters, the cursor and the limit follow the Postgres query. The
/// query returns one row past the limit, so a caller sees a next page.
#[tokio::test]
async fn the_run_list_takes_the_postgres_filters_and_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = scheduled(&dir.path().join("h.db"), &clock);
    for minute in 1..=3 {
        clock.store(T0 + minute * MINUTE, Ordering::SeqCst);
        rt.poll_once().await.unwrap();
    }
    rt.trigger_schedule("tick", true, None).unwrap();
    rt.poll_once().await.unwrap();

    let page = rt.schedule_runs("tick", &query(2)).unwrap();
    assert_eq!(page.len(), 3, "one row past the limit: {page:?}");
    let slots: Vec<_> = page.iter().map(ScheduleRun::sort_key).collect();
    assert_eq!(
        slots,
        [
            at(T0 + 3 * MINUTE),
            at(T0 + 3 * MINUTE),
            at(T0 + 2 * MINUTE)
        ]
    );

    let last = &page[1];
    let next = rt
        .schedule_runs(
            "tick",
            &query(10).cursor(last.sort_key(), last.execution_id),
        )
        .unwrap();
    let next_slots: Vec<_> = next.iter().map(|r| r.nominal_fire_time).collect();
    assert_eq!(
        next_slots,
        [Some(at(T0 + 2 * MINUTE)), Some(at(T0 + MINUTE))]
    );

    let manual = rt
        .schedule_runs("tick", &query(10).origins(["manual_trigger"]))
        .unwrap();
    assert_eq!(manual.len(), 1, "{manual:?}");
    let failed = rt
        .schedule_runs("tick", &query(10).states(["FAILED"]))
        .unwrap();
    assert!(failed.is_empty(), "{failed:?}");
    let bounded = rt
        .schedule_runs(
            "tick",
            &query(10)
                .since(at(T0 + 2 * MINUTE))
                .until(at(T0 + 3 * MINUTE)),
        )
        .unwrap();
    let bounded: Vec<_> = bounded.iter().map(|r| r.started_at).collect();
    assert_eq!(bounded, [at(T0 + 2 * MINUTE)]);
    assert_eq!(rt.schedule_runs("nope", &query(10)).unwrap(), []);

    let summary = rt
        .schedule_run_summary("tick", Some(at(T0 + 2 * MINUTE)), None)
        .unwrap();
    assert_eq!(summary, [count("COMPLETED", 2)]);
}
