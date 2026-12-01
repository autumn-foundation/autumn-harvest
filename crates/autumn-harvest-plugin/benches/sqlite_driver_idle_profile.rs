//! The idle cost and the timer lateness of the SQLite driver task (ADR 0021).
//!
//! The harness uses only the public API. So the same file builds on the code
//! before ADR 0021 and after it, and one A/B compares the two drive loops.
//! `docs/performance-sqlite-driver-idle.md` has the results and the method.
//!
//! `SQLITE_IDLE_MODE` selects one of three modes:
//!
//! - `component`: the cost of one idle drive pass and of one read of the
//!   next deadline, with `SQLITE_IDLE_N` parked runs. Run it under
//!   `valgrind --tool=callgrind` with `--toggle-collect='*idle_passes*'` or
//!   `--toggle-collect='*next_wake_reads*'`. Each function repeats its call
//!   `SQLITE_IDLE_REPS` times.
//! - `idle`: a real app with `SQLITE_IDLE_N` parked runs. The harness prints
//!   the CPU time of the process over `SQLITE_IDLE_WINDOWS` windows of
//!   `SQLITE_IDLE_SECS` seconds each.
//! - `lateness`: durable timers of one second. `SQLITE_IDLE_N` runs start at
//!   random gaps of 0 to `SQLITE_IDLE_GAP_MS` milliseconds. With a gap of 0
//!   the runs start one at a time, each after the last one ends. Each run
//!   reports how late its timer fired.
//!
//! The CPU time reads `/proc/self/stat`, so the `idle` mode runs on Linux
//! only. It assumes 100 clock ticks each second, the Linux default.
//!
//! ```text
//! cargo bench -p autumn-harvest-plugin --features sqlite \
//!   --bench sqlite_driver_idle_profile --no-run
//! SQLITE_IDLE_MODE=idle SQLITE_IDLE_N=1000 target/release/deps/sqlite_driver_idle_profile-*
//! ```

// The `#[workflow]` and `#[activity]` macros need an `async fn`. They also
// read each input, so an unused input still counts as used.
#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use autumn_harvest::ExecutionId;
use autumn_harvest::prelude::*;
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::{HarvestSqlite, StartOptions};
use autumn_harvest_sqlite::SqliteRuntime;
use autumn_web::config::AutumnConfig;
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// Waits for a signal that never comes, so its run stays `RUNNING`.
#[workflow]
async fn parked(ctx: &WorkflowContext, n: u64) -> Result<u64, String> {
    ctx.wait_for_signal("never")
        .await
        .map_err(|error| error.to_string())?;
    Ok(n)
}

/// The wall clock in epoch milliseconds.
#[activity]
async fn stamp(_ctx: &ActivityContext, _step: u32) -> Result<i64, String> {
    Ok(jiff::Timestamp::now().as_millisecond())
}

/// Stamps the time, sleeps on a durable timer of one second, then stamps
/// again. The output is the lateness of the timer in milliseconds: the time
/// between the stamps, less the timer. It also holds the time that the
/// cycle takes to arm the timer, so it is an upper bound.
#[workflow]
async fn stamped(ctx: &WorkflowContext, _n: u64) -> Result<i64, String> {
    let before: i64 = ctx
        .execute_activity(&stamp_info(), 1)
        .await
        .map_err(|error| error.to_string())?;
    ctx.timer("nap", 1)
        .await
        .map_err(|error| error.to_string())?;
    let after: i64 = ctx
        .execute_activity(&stamp_info(), 2)
        .await
        .map_err(|error| error.to_string())?;
    Ok(after - before - 1000)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let mode = std::env::var("SQLITE_IDLE_MODE").unwrap_or_else(|_| "component".to_owned());
    let n = env_u64("SQLITE_IDLE_N", 100);
    let tokio = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    match mode.as_str() {
        "component" => component(&tokio, n),
        "idle" => tokio.block_on(idle(n)),
        "lateness" => tokio.block_on(lateness(n)),
        other => panic!("unknown SQLITE_IDLE_MODE {other}"),
    }
}

/// Park `n` runs on a file, drive them to idle, then measure the two calls.
fn component(tokio: &tokio::runtime::Runtime, n: u64) {
    let dir = tempfile::tempdir().expect("temp dir");
    let mut runtime = SqliteRuntime::open(dir.path().join("h.db")).expect("open");
    runtime.register_workflow(&parked_info());
    for i in 0..n {
        runtime.start_workflow("parked", json!(i)).expect("start");
    }
    tokio.block_on(runtime.run_until_idle()).expect("idle");
    let reps = env_u64("SQLITE_IDLE_REPS", 10);
    // One warm pass and one warm read first. Each measured call then meets a
    // warm history and a compiled statement.
    tokio.block_on(runtime.poll_once()).expect("warm pass");
    runtime.next_wake_after(0).expect("warm read");
    idle_passes(tokio, &mut runtime, reps);
    next_wake_reads(&runtime, reps);
    println!("component n={n} reps={reps}");
}

/// `reps` idle drive passes. None of them makes progress.
#[inline(never)]
fn idle_passes(tokio: &tokio::runtime::Runtime, runtime: &mut SqliteRuntime, reps: u64) {
    for _ in 0..reps {
        let progressed = tokio.block_on(runtime.poll_once()).expect("pass");
        assert!(!progressed, "an idle pass made progress");
    }
}

/// `reps` reads of the next deadline, as an idle driver makes them.
#[inline(never)]
fn next_wake_reads(runtime: &SqliteRuntime, reps: u64) {
    let after = jiff::Timestamp::now().as_millisecond();
    for _ in 0..reps {
        std::hint::black_box(runtime.next_wake_after(after).expect("read"));
    }
}

fn app(dir: &Path) -> (TestClient, Arc<HarvestSqlite>) {
    let mut config = AutumnConfig::default();
    config.database.url = Some(format!("sqlite://{}", dir.join("app.db").display()));
    let client = TestApp::new()
        .config(config)
        .profile("dev")
        .plugin(
            HarvestPlugin::new()
                .workflows(workflows![parked, stamped])
                .activities(activities![stamp]),
        )
        .build();
    let handle = client
        .state()
        .extension::<HarvestSqlite>()
        .expect("the startup hook installs the handle");
    (client, handle)
}

/// The CPU time of this process, user and system, in milliseconds.
fn cpu_ms() -> u64 {
    let stat = std::fs::read_to_string("/proc/self/stat").expect("/proc/self/stat");
    // The command name can hold spaces, so the fields start after its `)`.
    let fields: Vec<&str> = stat
        .rsplit_once(')')
        .expect("stat format")
        .1
        .split_whitespace()
        .collect();
    // `utime` and `stime` are fields 14 and 15, so 12 and 13 after the name.
    let ticks: u64 =
        fields[11].parse::<u64>().expect("utime") + fields[12].parse::<u64>().expect("stime");
    ticks * 10
}

/// Park `n` runs in a real app, then measure the CPU time of the idle app.
async fn idle(n: u64) {
    let dir = tempfile::tempdir().expect("temp dir");
    let (_client, handle) = app(dir.path());
    for i in 0..n {
        handle
            .start("parked", json!(i), StartOptions::new())
            .await
            .expect("start");
    }
    // Let the driver reach its idle point and the history cache warm.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let secs = env_u64("SQLITE_IDLE_SECS", 10);
    let windows = env_u64("SQLITE_IDLE_WINDOWS", 3);
    for window in 0..windows {
        let (cpu, wall) = (cpu_ms(), Instant::now());
        tokio::time::sleep(Duration::from_secs(secs)).await;
        let used = cpu_ms() - cpu;
        let elapsed = wall.elapsed().as_secs_f64();
        #[allow(clippy::cast_precision_loss)]
        let per_sec = used as f64 / elapsed;
        println!(
            "idle n={n} window={window} cpu_ms={used} wall_s={elapsed:.2} cpu_ms_per_s={per_sec:.1}"
        );
    }
    handle.shutdown().await.expect("shutdown");
}

/// A small fixed-seed generator, so each build sees the same gaps.
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % bound.max(1)
    }
}

async fn wait_output(handle: &HarvestSqlite, exec: ExecutionId) -> i64 {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let row = handle.describe(exec).await.expect("describe");
        if row.summary.state.clone().into_value().as_deref() == Some("COMPLETED") {
            let output = row.output_json.into_value().expect("output");
            let value: Value = serde_json::from_str(&output).expect("json");
            return value.as_i64().expect("lateness");
        }
        assert!(Instant::now() < deadline, "run {exec} did not complete");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Start `n` timer runs, then print how late each timer fired.
async fn lateness(n: u64) {
    let dir = tempfile::tempdir().expect("temp dir");
    let (_client, handle) = app(dir.path());
    let gap = env_u64("SQLITE_IDLE_GAP_MS", 600);
    let mut lcg = Lcg(0x5eed);
    let mut late = Vec::new();
    if gap == 0 {
        for i in 0..n {
            let exec = handle
                .start("stamped", json!(i), StartOptions::new())
                .await
                .expect("start")
                .exec_id;
            late.push(wait_output(&handle, exec).await);
            // A random pause moves the next start against the old tick.
            tokio::time::sleep(Duration::from_millis(lcg.below(250))).await;
        }
    } else {
        let mut execs = Vec::new();
        for i in 0..n {
            let exec = handle
                .start("stamped", json!(i), StartOptions::new())
                .await
                .expect("start")
                .exec_id;
            execs.push(exec);
            tokio::time::sleep(Duration::from_millis(lcg.below(gap))).await;
        }
        for exec in execs {
            late.push(wait_output(&handle, exec).await);
        }
    }
    late.sort_unstable();
    #[allow(clippy::cast_precision_loss)]
    let mean = late.iter().sum::<i64>() as f64 / late.len() as f64;
    let at = |q: usize| late[(late.len() - 1) * q / 100];
    println!(
        "lateness n={n} gap_ms={gap} min={} p50={} p90={} p99={} max={} mean={mean:.1}",
        late[0],
        at(50),
        at(90),
        at(99),
        late[late.len() - 1],
    );
    handle.shutdown().await.expect("shutdown");
}
