//! Deterministic (non-criterion) instruction/allocation-count harness for
//! `retry_storm::simulate`.
//!
//! Run the binary under `valgrind --tool=callgrind` or `valgrind --tool=dhat`.
//!
//! # Workload
//!
//! A 2000 calls/s service gets 60 s of traffic and a 30 s outage. The policy
//! is exponential backoff with 6 attempts. One run has no budget and one
//! run has the default retry budget.
//!
//! ```text
//! cargo bench -p autumn-harvest --no-default-features --bench retry_storm_profile --no-run
//! valgrind --tool=callgrind --callgrind-out-file=cg.out <binary>
//! ```

use std::hint::black_box;
use std::time::Duration;

use autumn_harvest::policy::{RetryBudgetPolicy, RetryPolicy};
use autumn_harvest::retry_storm::{StormScenario, simulate};

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let traffic = env_usize("RS_TRAFFIC_SECS", 60) as u64;
    let rate = f64::from(u32::try_from(env_usize("RS_RATE", 2000)).unwrap_or(2000));
    let policy = RetryPolicy::exponential(6, Duration::from_millis(200));
    let budget = RetryBudgetPolicy::new(0.1, 10.0, 1.0);
    let scenario = StormScenario {
        arrivals_per_sec: rate,
        traffic: Duration::from_secs(traffic),
        outage_start: Duration::from_secs(10),
        outage_end: Duration::from_secs(40),
        bucket: Duration::from_secs(1),
        horizon: Duration::from_secs(3600),
    };
    let mode = std::env::var("RS_MODE").unwrap_or_else(|_| "both".into());
    if mode != "budget" {
        let r = simulate(&policy, None, &scenario).unwrap();
        black_box((r.attempts(), r.retries, r.buckets.len()));
    }
    if mode != "plain" {
        let r = simulate(&policy, Some(&budget), &scenario).unwrap();
        black_box((r.attempts(), r.deferrals, r.buckets.len()));
    }
}
