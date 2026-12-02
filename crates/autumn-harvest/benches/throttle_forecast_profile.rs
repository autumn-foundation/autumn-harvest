//! Deterministic instruction/allocation harness for
//! `throttle_forecast::forecast_schedules`.
//!
//! Run the binary under `valgrind --tool=callgrind` or `--tool=dhat`.
//!
//! # Workload
//!
//! 500 tenants share one throttled workflow type. Most schedules use one of
//! four hourly or daily cron expressions, and some use an interval. The
//! forecast covers 48 hours.
//!
//! ```text
//! cargo bench -p autumn-harvest --no-default-features --bench throttle_forecast_profile --no-run
//! valgrind --tool=callgrind --callgrind-out-file=cg.out <binary>
//! ```

use std::hint::black_box;
use std::time::Duration;

use autumn_harvest::policy::Schedule;
use autumn_harvest::throttle::ThrottlePolicy;
use autumn_harvest::throttle_forecast::forecast_schedules;
use jiff::Timestamp;

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let tenants = env_usize("TF_TENANTS", 500);
    let hours = env_usize("TF_HOURS", 48) as i64;
    let exprs = ["0 * * * *", "30 * * * *", "0 9 * * *", "*/15 * * * *"];
    let schedules: Vec<Schedule> = (0..tenants)
        .map(|i| {
            if i % 10 == 9 {
                Schedule::Interval(Duration::from_secs(3600 + (i as u64 % 7) * 60))
            } else {
                Schedule::Cron(exprs[i % exprs.len()].to_string())
            }
        })
        .collect();
    let policy = ThrottlePolicy {
        refill_per_sec: 5.0,
        burst: 20.0,
        key_expr: None,
        schedule_to_start: Some(Duration::from_secs(600)),
    };
    let from: Timestamp = "2026-01-01T00:00:00Z".parse().unwrap();
    let until = from + jiff::SignedDuration::from_hours(hours);
    let f = forecast_schedules(&policy, &schedules, from, until).unwrap();
    black_box((f.admitted(), f.dropped(), f.truncated));
}
