//! The named calendars of the `SQLite` backend.
//!
//! Each test mirrors a Postgres calendar function in
//! `autumn_harvest::calendar`: list, get, create, replace and delete. A
//! calendar that an operator writes filters the schedule tick, as on
//! Postgres.

// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use autumn_harvest::policy::{Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{ExecutionFilter, SqliteError, SqliteReader, SqliteRuntime};
use jiff::Timestamp;
use jiff::civil::date;
use serde_json::json;

#[workflow]
async fn tick(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// 2026-03-02T00:00:00Z in epoch milliseconds, a Monday.
const MONDAY: i64 = 1_772_409_600_000;
const NINE: i64 = 9 * 3_600_000;
const DAY: i64 = 86_400_000;

fn names(rt: &SqliteRuntime) -> Vec<String> {
    rt.list_calendars()
        .unwrap()
        .into_iter()
        .map(|c| c.name)
        .collect()
}

// The three built-in calendars are listed by name, as the Postgres seed
// lists them. Each is built in.
#[test]
fn the_built_in_calendars_are_listed_by_name() {
    let rt = SqliteRuntime::open_in_memory().unwrap();
    let rows = rt.list_calendars().unwrap();
    let listed: Vec<(&str, bool)> = rows.iter().map(|c| (c.name.as_str(), c.built_in)).collect();
    assert_eq!(
        listed,
        [
            ("nyse", true),
            ("us-federal-holidays", true),
            ("weekends-off", true)
        ]
    );
    let us = rt.calendar("us-federal-holidays").unwrap().expect("seeded");
    assert!(us.exclusion_dates.contains(&date(2026, 1, 1)));
    let weekends = rt.calendar("weekends-off").unwrap().expect("seeded");
    assert_eq!(weekends.exclusion_dates, []);
    assert!(rt.calendar("nope").unwrap().is_none());
}

// A custom calendar: create, list, replace its dates and delete it. A
// second create of the name is refused, as the Postgres unique name is.
#[test]
fn a_custom_calendar_round_trips() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let created = rt
        .create_calendar("ops-freeze", Some("change freeze"))
        .unwrap();
    assert_eq!(created.name, "ops-freeze");
    assert_eq!(created.description.as_deref(), Some("change freeze"));
    assert!(!created.built_in);
    assert!(names(&rt).contains(&"ops-freeze".to_string()));

    let again = rt.create_calendar("ops-freeze", None).unwrap_err();
    assert!(
        matches!(again, SqliteError::CalendarExists(ref name) if name == "ops-freeze"),
        "{again:?}"
    );

    rt.replace_calendar_exclusions("ops-freeze", &[date(2026, 3, 3), date(2026, 3, 2)])
        .unwrap();
    let detail = rt.calendar("ops-freeze").unwrap().unwrap();
    assert_eq!(
        detail.exclusion_dates,
        [date(2026, 3, 2), date(2026, 3, 3)],
        "the dates read back in order"
    );
    // A replace is a PUT: the new set is the whole set.
    rt.replace_calendar_exclusions("ops-freeze", &[date(2026, 4, 1)])
        .unwrap();
    let detail = rt.calendar("ops-freeze").unwrap().unwrap();
    assert_eq!(detail.exclusion_dates, [date(2026, 4, 1)]);

    rt.delete_calendar("ops-freeze").unwrap();
    assert!(rt.calendar("ops-freeze").unwrap().is_none());
    assert!(!names(&rt).contains(&"ops-freeze".to_string()));
    // A new calendar of the same name starts with no dates.
    rt.create_calendar("ops-freeze", None).unwrap();
    let detail = rt.calendar("ops-freeze").unwrap().unwrap();
    assert_eq!(detail.exclusion_dates, [], "{detail:?}");
}

// A missing calendar is not found for a replace and a delete. A built-in
// calendar is never deleted, but an operator can replace its dates.
#[test]
fn a_missing_or_built_in_calendar_is_refused() {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    let missing = rt
        .replace_calendar_exclusions("nope", &[date(2026, 1, 1)])
        .unwrap_err();
    assert!(
        matches!(missing, SqliteError::CalendarNotFound(ref name) if name == "nope"),
        "{missing:?}"
    );
    let missing = rt.delete_calendar("nope").unwrap_err();
    assert!(
        matches!(missing, SqliteError::CalendarNotFound(_)),
        "{missing:?}"
    );

    let built_in = rt.delete_calendar("nyse").unwrap_err();
    assert!(
        matches!(built_in, SqliteError::BuiltInCalendar(ref name) if name == "nyse"),
        "{built_in:?}"
    );
    assert!(built_in.to_string().contains("cannot be deleted"));
    rt.replace_calendar_exclusions("nyse", &[date(2026, 12, 31)])
        .unwrap();
    let nyse = rt.calendar("nyse").unwrap().unwrap();
    assert_eq!(nyse.exclusion_dates, [date(2026, 12, 31)]);
}

// The reader sees each calendar that the runtime wrote.
#[test]
fn the_reader_lists_and_gets_each_calendar() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("harvest.db");
    let mut rt = SqliteRuntime::open(&path).unwrap();
    rt.create_calendar("ops-freeze", None).unwrap();
    rt.replace_calendar_exclusions("ops-freeze", &[date(2026, 3, 2)])
        .unwrap();
    let reader = SqliteReader::open(&path).unwrap();
    let listed: Vec<String> = reader
        .list_calendars()
        .unwrap()
        .into_iter()
        .map(|c| c.name)
        .collect();
    assert!(listed.contains(&"ops-freeze".to_string()), "{listed:?}");
    let detail = reader.calendar("ops-freeze").unwrap().unwrap();
    assert_eq!(detail.exclusion_dates, [date(2026, 3, 2)]);
}

// A calendar that an operator writes filters the tick. Its excluded day
// starts no run, and the next day fires. The run replays on the core engine.
#[tokio::test]
async fn an_operator_calendar_filters_the_tick() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(MONDAY));
    let mut rt = SqliteRuntime::open(dir.path().join("harvest.db")).unwrap();
    let read_clock = clock.clone();
    rt.set_clock(move || Timestamp::from_millisecond(read_clock.load(Ordering::SeqCst)).unwrap());
    rt.register_workflow(&tick_info());
    rt.create_calendar("ops-freeze", None).unwrap();
    rt.replace_calendar_exclusions("ops-freeze", &[date(2026, 3, 2)])
        .unwrap();
    rt.upsert_schedule(
        &WorkflowSchedule::new("tick", Schedule::Cron("0 9 * * *".to_string()))
            .with_input(json!(1))
            .with_jitter(Duration::ZERO)
            .with_calendar(Some("ops-freeze".to_string())),
    )
    .unwrap();

    clock.store(MONDAY + NINE, Ordering::SeqCst);
    rt.poll_once().await.unwrap();
    let runs = rt
        .list_executions(&ExecutionFilter::new().workflow_name("tick"))
        .unwrap()
        .executions;
    assert!(runs.is_empty(), "the excluded day starts no run: {runs:?}");
    let decisions = rt.schedule_decisions(Some("tick")).unwrap();
    assert_eq!(decisions[0].reason_code, "calendar", "{decisions:?}");

    clock.store(MONDAY + DAY + NINE, Ordering::SeqCst);
    rt.run_until_idle().await.unwrap();
    let runs = rt
        .list_executions(&ExecutionFilter::new().workflow_name("tick"))
        .unwrap()
        .executions;
    assert_eq!(runs.len(), 1, "the next day fires: {runs:?}");
    let history = rt.load_history(runs[0].execution_id().unwrap()).unwrap();
    let report = WorkflowReplayer::new()
        .register_fn("tick", tick_info().handler)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}
