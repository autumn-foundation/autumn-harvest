//! Deterministic profiling harness for an app that runs cron jobs on
//! `SqliteRuntime`.
//!
//! The other harnesses of this crate start each run by hand. Here the
//! schedules start them, as in an app that hosts its jobs in one process. The
//! clock is injected, so no run waits.
//!
//! The harness moves the clock to the next wake of the runtime and drives the
//! fleet with `run_until_idle`, as the driver of an app does. Each schedule
//! fires once a minute, with the default cron jitter. Each fire starts a run
//! of two activities, which ends in the same drive.
//!
//! Wall-clock timing is unreliable on a shared machine. Run this binary under
//! `valgrind --tool=callgrind` or `valgrind --tool=dhat`.
//!
//! # Inputs
//!
//! - `CRON_PROFILE_SCHEDULES` (default `5`): the schedules of the app.
//! - `CRON_PROFILE_TICKS` (default `4`): the minutes that pass.
//! - `CRON_PROFILE_PARKED` (default `0`): the runs that wait for a signal
//!   during all ticks, such as an approval or an entity.
//! - `CRON_PROFILE_PARKED_STEPS` (default `3`): the activities that each of
//!   those runs completes before its wait.
//! - `CRON_PROFILE_DB` (default `memory`): `memory`, or a directory that
//!   receives a new database file.
//!
//! Two values of `CRON_PROFILE_TICKS` give the cost of one tick, with the
//! setup cancelled. See `docs/performance-sqlite-cron-fleet.md`.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

use autumn_harvest::policy::{Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{ActivitySpec, SqliteRuntime};
use jiff::Timestamp;
use serde_json::{Value, json};

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;
const MINUTE: i64 = 60_000;

/// One cron job: read a batch, then write its report.
#[workflow]
async fn report_job(ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    let batch = ctx
        .execute_activity_raw("extract", input, "default")
        .await
        .map_err(|e| e.to_string())?;
    ctx.execute_activity_raw("publish", batch, "default")
        .await
        .map_err(|e| e.to_string())
}

/// A run that does `steps` activities and then waits for a person.
#[workflow]
async fn approval(ctx: &WorkflowContext, steps: i64) -> Result<(), String> {
    for step in 0..steps {
        let request = job_input(usize::try_from(step).unwrap_or(0));
        ctx.execute_activity_raw("extract", request, "default")
            .await
            .map_err(|e| e.to_string())?;
    }
    ctx.wait_for_signal("approved")
        .await
        .map_err(|e| e.to_string())?;
    Ok(())
}

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// The ~230-byte input of a job, with the shape of a report request.
fn job_input(i: usize) -> Value {
    json!({
        "report": format!("daily-sales-{i:04}"),
        "region": "emea",
        "recipients": ["ops@example.com", "sales@example.com"],
        "filters": {"min_cents": 1000, "currency": "USD", "status": "settled"},
        "format": "csv",
        "page_size": 500,
    })
}

fn main() {
    let schedules = env_usize("CRON_PROFILE_SCHEDULES", 5);
    let ticks = env_usize("CRON_PROFILE_TICKS", 4);
    let parked = env_usize("CRON_PROFILE_PARKED", 0);
    let steps = env_usize("CRON_PROFILE_PARKED_STEPS", 3);
    let db = std::env::var("CRON_PROFILE_DB").unwrap_or_else(|_| "memory".to_string());

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("current-thread runtime");

    let dir = (db != "memory").then(|| tempfile::tempdir_in(&db).expect("a database directory"));
    let mut engine = dir.as_ref().map_or_else(
        || SqliteRuntime::open_in_memory().expect("open in-memory sqlite db"),
        |dir| SqliteRuntime::open(dir.path().join("cron.db")).expect("open the sqlite db file"),
    );
    let clock = Arc::new(AtomicI64::new(T0));
    let reader = clock.clone();
    engine.set_clock(move || {
        Timestamp::from_millisecond(reader.load(Ordering::SeqCst)).expect("a clock in range")
    });
    engine.register_activity_raw("extract", ActivitySpec::new(1, |input: Value| Ok(input)));
    let published = Arc::new(AtomicUsize::new(0));
    let count = published.clone();
    engine.register_activity_raw(
        "publish",
        ActivitySpec::new(1, move |input: Value| {
            count.fetch_add(1, Ordering::SeqCst);
            Ok(input)
        }),
    );
    engine.register_workflow(&approval_info());
    for _ in 0..parked {
        engine
            .start_workflow("approval", json!(steps))
            .expect("start_workflow");
    }
    for i in 0..schedules {
        // A schedule is keyed by its workflow type, so each job has its own.
        let name: &'static str = Box::leak(format!("report_job_{i:04}").into_boxed_str());
        let mut info = report_job_info();
        info.name = name;
        engine.register_workflow(&info);
        engine
            .upsert_schedule(
                &WorkflowSchedule::new(name, Schedule::Cron("* * * * *".to_string()))
                    .with_input(job_input(i)),
            )
            .expect("upsert_schedule");
    }
    rt.block_on(engine.run_until_idle())
        .expect("the first drive");

    // Each cron job fires with its own jitter, so the app wakes once for each
    // job. The jitter is under half a minute, so each slot fires by `end`.
    let end = T0 + i64::try_from(ticks).unwrap_or(0) * MINUTE + MINUTE / 2;
    while let Some(at) = engine.next_wake_at().expect("next_wake_at") {
        if at > end {
            break;
        }
        clock.fetch_max(at, Ordering::SeqCst);
        rt.block_on(engine.run_until_idle())
            .expect("run_until_idle");
    }

    assert_eq!(
        published.load(Ordering::SeqCst),
        schedules * ticks,
        "each fire must run its job to the end"
    );
    println!(
        "cron_fleet_profile: schedules={schedules} ticks={ticks} parked={parked} steps={steps} db={}",
        if db == "memory" { "memory" } else { "file" },
    );
}
