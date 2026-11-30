//! Deterministic (non-criterion) instruction/allocation-count harness for
//! `retry_storm::simulate`.
//!
//! Run the binary under `valgrind --tool=callgrind` or `--tool=dhat`.
//!
//! # Workload
//!
//! An outage scenario with a retry budget. `RS_RATE` first attempts each
//! second (default 400) arrive for 60 s. The dependency fails from 10 s to
//! 40 s. The policy retries up to 6 times with jittered exponential delay.
//! The budget is the default 10 % ratio.

use std::hint::black_box;
use std::time::Duration;

use autumn_harvest::policy::{RetryBudgetPolicy, RetryPolicy};
use autumn_harvest::retry_storm::{StormScenario, simulate};

fn env_f64(key: &str, default: f64) -> f64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let scenario = StormScenario {
        arrivals_per_sec: env_f64("RS_RATE", 400.0),
        traffic: Duration::from_secs(60),
        outage_start: Duration::from_secs(10),
        outage_end: Duration::from_secs(40),
        bucket: Duration::from_secs(1),
        horizon: Duration::from_secs(900),
    };
    let policy = RetryPolicy::exponential(6, Duration::from_millis(500));
    let budget = RetryBudgetPolicy::new(0.1, 10.0, 1.0);
    let with_budget = env_f64("RS_BUDGET", 1.0) > 0.0;
    let report = simulate(
        black_box(&policy),
        with_budget.then_some(&budget),
        black_box(&scenario),
    )
    .expect("scenario simulates");
    println!(
        "calls={} retries={} deferrals={} exhausted={}",
        report.calls, report.retries, report.deferrals, report.exhausted
    );
    black_box(report);
}
