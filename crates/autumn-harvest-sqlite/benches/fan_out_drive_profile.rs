//! Deterministic profiling harness for a fan-out workflow on `SqliteRuntime`.
//!
//! A fan-out is a common shape: one decision schedules `N` activities, and
//! the workflow joins them. `runtime_drive_profile.rs` drives activities in
//! sequence, so it never holds more than one open activity. This harness
//! holds `N` open activities at once.
//!
//! Wall-clock timing is unreliable on this machine. Run this binary under
//! `valgrind --tool=callgrind` or `valgrind --tool=dhat`, which count
//! deterministically.
//!
//! # Workload
//!
//! `fan_out_workflow(ctx, n)` starts `n` calls of `execute_activity_raw`
//! and joins them with `try_join_all`. Each call has the ~230-byte order
//! payload of `runtime_drive_profile.rs` as its input and output. The
//! harness starts one run and drives it with `run_until_blocked` until it
//! completes.
//!
//! - `FAN_OUT_PROFILE_N` (default `200`): the number of activities.
//! - `FAN_OUT_PROFILE_REPS` (default `1`): the number of runs, each on a
//!   new in-memory database.
//! - `FAN_OUT_PROFILE_RESIDENT` (default `1`): `0` turns resident workflows
//!   off, so each decision replays the run cold. Compare the two to price
//!   the resident resume.
//!
//! # Running
//!
//! ```text
//! BIN=$(cargo bench -p autumn-harvest-sqlite --bench fan_out_drive_profile \
//!   --no-run --message-format=json \
//!   | jq -r 'select(.executable != null) | .executable')
//! FAN_OUT_PROFILE_N=200 valgrind --tool=callgrind --branch-sim=no \
//!   --cache-sim=no --callgrind-out-file=cg.200 "$BIN"
//! FAN_OUT_PROFILE_N=200 valgrind --tool=dhat --num-callers=30 \
//!   --dhat-out-file=dhat.200 "$BIN"
//! ```

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{ActivitySpec, ExecutionOutcome, RunState, SqliteRuntime};
use serde_json::{Value, json};

/// An order line item, the same shape as in `runtime_drive_profile.rs`.
fn activity_payload(i: usize) -> Value {
    json!({
        "order_id": format!("order-{i:08}"),
        "customer_id": i % 4096,
        "amount_cents": (i as u64 * 137) % 1_000_000,
        "currency": "USD",
        "items": [
            {"sku": format!("SKU-{}", i % 512), "qty": 1 + (i % 5), "unit_cents": 999},
            {"sku": format!("SKU-{}", (i + 7) % 512), "qty": 1 + ((i + 3) % 5), "unit_cents": 1499},
        ],
        "status": "processing",
    })
}

/// Start `n` activities at once, then join them.
#[workflow]
async fn fan_out_workflow(ctx: &WorkflowContext, n: i64) -> Result<Value, String> {
    let n = usize::try_from(n).unwrap_or(0);
    let calls = (0..n).map(|i| ctx.execute_activity_raw("charge", activity_payload(i), "default"));
    let joined = futures::future::try_join_all(calls)
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!(joined.len()))
}

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let n = env_usize("FAN_OUT_PROFILE_N", 200);
    let reps = env_usize("FAN_OUT_PROFILE_REPS", 1);
    let resident = env_usize("FAN_OUT_PROFILE_RESIDENT", 1) != 0;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("current-thread runtime");

    for _ in 0..reps {
        let mut engine = SqliteRuntime::open_in_memory().expect("open in-memory sqlite db");
        engine.set_resident_workflows(resident);
        engine.register_workflow(&fan_out_workflow_info());
        engine.register_activity_raw("charge", ActivitySpec::new(1, Ok));
        let exec = engine
            .start_workflow(
                "fan_out_workflow",
                json!(i64::try_from(n).unwrap_or(i64::MAX)),
            )
            .expect("start_workflow");
        let state = rt
            .block_on(engine.run_until_blocked(exec))
            .expect("run_until_blocked");
        assert!(
            matches!(state, RunState::Completed(_)),
            "the run must complete: {state:?}"
        );
        let outcome = engine.outcome(exec).expect("outcome");
        assert!(matches!(outcome, ExecutionOutcome::Completed(_)));
        std::hint::black_box(&engine);
    }

    println!("fan_out_drive_profile: n={n} reps={reps} resident={resident}");
}
