//! The filtered read of the schedule decision log.
//!
//! It mirrors the Postgres `GET /admin/schedules/decisions` query: a
//! filter on the schedule, the time, the decision and the reason, newest
//! first, with a row limit.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]
// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::policy::{Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{DecisionFilter, ScheduleDecision, SqliteReader, SqliteRuntime};
use jiff::Timestamp;

/// Waits for `go`, so the run stays active and the next slot is skipped.
#[workflow]
async fn hold(ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(())
}

#[workflow]
async fn tick(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// 2026-01-05T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_571_200_000;
const MINUTE: i64 = 60_000;

/// A file with four decisions of `hold` and one of `tick`. The first
/// `hold` slot fires, and the next three are skipped at the run limit.
async fn decided(path: &std::path::Path) -> SqliteRuntime {
    let clock = Arc::new(AtomicI64::new(T0));
    let mut rt = SqliteRuntime::open(path).unwrap();
    let read_clock = clock.clone();
    rt.set_clock(move || Timestamp::from_millisecond(read_clock.load(Ordering::SeqCst)).unwrap());
    rt.register_workflow(&hold_info());
    rt.register_workflow(&tick_info());
    let every_minute = |name: &str| {
        WorkflowSchedule::new(name, Schedule::Interval(Duration::from_secs(60)))
            .with_input(serde_json::json!(1))
    };
    rt.upsert_schedule(&every_minute("hold")).unwrap();
    for minute in 1..=3 {
        clock.store(T0 + minute * MINUTE, Ordering::SeqCst);
        rt.poll_once().await.unwrap();
    }
    rt.upsert_schedule(&every_minute("tick")).unwrap();
    clock.store(T0 + 4 * MINUTE, Ordering::SeqCst);
    rt.poll_once().await.unwrap();
    rt
}

fn reasons(rows: &[ScheduleDecision]) -> Vec<(&str, &str)> {
    rows.iter()
        .map(|d| (d.schedule_name.as_str(), d.reason_code.as_str()))
        .collect()
}

// Each filter of the Postgres route narrows the rows, newest first.
#[tokio::test]
async fn each_filter_narrows_the_decisions_newest_first() {
    let dir = tempfile::tempdir().unwrap();
    let rt = decided(&dir.path().join("decisions.db")).await;

    let all = rt.list_schedule_decisions(&DecisionFilter::new()).unwrap();
    assert_eq!(
        reasons(&all),
        [
            ("tick", "fired_ok"),
            ("hold", "max_active_runs_reached"),
            ("hold", "max_active_runs_reached"),
            ("hold", "max_active_runs_reached"),
            ("hold", "fired_ok"),
        ]
    );

    let hold = rt
        .list_schedule_decisions(&DecisionFilter::new().schedule_name("hold"))
        .unwrap();
    assert_eq!(hold.len(), 4);
    let skipped = rt
        .list_schedule_decisions(&DecisionFilter::new().decision("skipped"))
        .unwrap();
    assert!(skipped.iter().all(|d| d.decision == "skipped"));
    assert_eq!(skipped.len(), 3);
    let fired = rt
        .list_schedule_decisions(&DecisionFilter::new().reason("fired_ok"))
        .unwrap();
    assert_eq!(
        reasons(&fired),
        [("tick", "fired_ok"), ("hold", "fired_ok")]
    );
    let since = Timestamp::from_millisecond(T0 + 3 * MINUTE).unwrap();
    let recent = rt
        .list_schedule_decisions(&DecisionFilter::new().since(since))
        .unwrap();
    assert_eq!(
        reasons(&recent),
        [
            ("tick", "fired_ok"),
            ("hold", "max_active_runs_reached"),
            ("hold", "max_active_runs_reached"),
        ]
    );
    let newest = rt
        .list_schedule_decisions(&DecisionFilter::new().schedule_name("hold").limit(1))
        .unwrap();
    assert_eq!(newest.len(), 1);
    assert_eq!(
        newest[0].occurred_at,
        Timestamp::from_millisecond(T0 + 4 * MINUTE).unwrap()
    );
    let none = rt
        .list_schedule_decisions(&DecisionFilter::new().schedule_name("nope"))
        .unwrap();
    assert!(none.is_empty(), "{none:?}");
}

// The reader runs the same query as the runtime.
#[tokio::test]
async fn the_reader_lists_the_same_decisions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("decisions.db");
    let rt = decided(&path).await;
    let filter = DecisionFilter::new()
        .schedule_name("hold")
        .decision("skipped");
    let reader = SqliteReader::open(&path).unwrap();
    assert_eq!(
        reader.list_schedule_decisions(&filter).unwrap(),
        rt.list_schedule_decisions(&filter).unwrap()
    );
}
