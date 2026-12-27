//! Deterministic profiling harness for `SqliteRuntime` runs that wait on
//! other runs and on signals.
//!
//! The other drive harnesses only wait on activities. This harness drives
//! child workflows and signals from their start to their end.
//!
//! Wall-clock timing is unreliable on this machine. Run this binary under
//! `valgrind --tool=callgrind` or `valgrind --tool=dhat`, which count
//! deterministically.
//!
//! # Workloads
//!
//! `COMPOSITION_PROFILE_SHAPE` selects the shape:
//!
//! - `children` (default): one order run starts one child run per line item,
//!   `COMPOSITION_PROFILE_N` in all, and joins them. Each child runs one
//!   activity. One `run_until_blocked` call drives the whole tree.
//! - `children_fleet`: the same tree, driven by `run_until_idle`, as the
//!   worker loop drives it.
//! - `children_timeout`: one order run starts one child run with a one-hour
//!   deadline, waits for it, and repeats, `COMPOSITION_PROFILE_N` times.
//! - `signals`: one run waits for a signal, runs one activity, and repeats,
//!   `COMPOSITION_PROFILE_N` times. The host sends each signal and then
//!   drives the run until it blocks.
//! - `signals_timeout`: as `signals`, but each wait has a one-hour deadline,
//!   so each wait also arms and drops a timer.
//! - `deadlines`: as `signals_timeout`, but no signal comes. Each deadline
//!   fires, as in a job that polls until a stop signal. The host moves an
//!   injected clock past each deadline.
//!
//! Each payload is the ~230-byte order of `runtime_drive_profile.rs`.
//!
//! - `COMPOSITION_PROFILE_N` (default `200`): the size, as given above.
//! - `COMPOSITION_PROFILE_RESIDENT` (default `1`): `0` turns resident
//!   workflows off, so each decision replays the run cold.
//!
//! # Running
//!
//! ```text
//! BIN=$(cargo bench -p autumn-harvest-sqlite --bench composition_drive_profile \
//!   --no-run --message-format=json \
//!   | jq -r 'select(.executable != null) | .executable')
//! COMPOSITION_PROFILE_N=200 valgrind --tool=callgrind --branch-sim=no \
//!   --cache-sim=no --callgrind-out-file=cg.200 "$BIN"
//! COMPOSITION_PROFILE_N=200 valgrind --tool=dhat --num-callers=40 \
//!   --dhat-out-file=dhat.200 "$BIN"
//! ```

use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{ActivitySpec, ExecutionOutcome, RunState, SqliteRuntime};
use jiff::Timestamp;
use serde_json::{Value, json};

/// The deadline of one wait in the shapes that have one.
const DEADLINE: Duration = Duration::from_secs(3600);

/// An order line item, the same shape as in `runtime_drive_profile.rs`.
fn order(i: usize) -> Value {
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

/// Charges one line item.
#[workflow]
async fn line_item(ctx: &WorkflowContext, item: Value) -> Result<Value, String> {
    ctx.execute_activity_raw("charge", item, "default")
        .await
        .map_err(|e| e.to_string())
}

/// Starts `n` children at once, then joins them.
#[workflow]
async fn order_parent(ctx: &WorkflowContext, n: usize) -> Result<usize, String> {
    let children = (0..n).map(|i| ctx.spawn_child_workflow_raw("line_item", order(i)));
    let joined = futures::future::try_join_all(children)
        .await
        .map_err(|e| e.to_string())?;
    Ok(joined.len())
}

/// Runs `n` children one after the other, with a deadline on each one.
#[workflow]
async fn order_parent_deadline(ctx: &WorkflowContext, n: usize) -> Result<usize, String> {
    for i in 0..n {
        ctx.spawn_child_workflow_timeout("line_item", order(i), DEADLINE)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("the child missed its deadline")?;
    }
    Ok(n)
}

/// Waits for `n` orders, one signal each, and charges each one.
#[workflow]
async fn order_inbox(ctx: &WorkflowContext, n: usize) -> Result<usize, String> {
    for _ in 0..n {
        let item = ctx
            .wait_for_signal("order")
            .await
            .map_err(|e| e.to_string())?;
        ctx.execute_activity_raw("charge", item, "default")
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(n)
}

/// As `order_inbox`, with a deadline on each wait.
#[workflow]
async fn order_inbox_deadline(ctx: &WorkflowContext, n: usize) -> Result<usize, String> {
    for _ in 0..n {
        let item = ctx
            .wait_for_signal_timeout("order", DEADLINE)
            .await
            .map_err(|e| e.to_string())?
            .ok_or("no order before the deadline")?;
        ctx.execute_activity_raw("charge", item, "default")
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(n)
}

/// Polls once per deadline until a `stop` signal, for at most `n` deadlines.
#[workflow]
async fn poll_until_stop(ctx: &WorkflowContext, n: usize) -> Result<usize, String> {
    for i in 0..n {
        let stop = ctx
            .wait_for_signal_timeout("stop", DEADLINE)
            .await
            .map_err(|e| e.to_string())?;
        if stop.is_some() {
            return Ok(i);
        }
        ctx.execute_activity_raw("charge", order(i), "default")
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(n)
}

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let shape =
        std::env::var("COMPOSITION_PROFILE_SHAPE").unwrap_or_else(|_| "children".to_owned());
    let n = env_usize("COMPOSITION_PROFILE_N", 200);
    let resident = env_usize("COMPOSITION_PROFILE_RESIDENT", 1) != 0;
    let (workflow, signals) = match shape.as_str() {
        "children" | "children_fleet" => ("order_parent", 0),
        "children_timeout" => ("order_parent_deadline", 0),
        "signals" => ("order_inbox", n),
        "signals_timeout" => ("order_inbox_deadline", n),
        "deadlines" => ("poll_until_stop", 0),
        other => panic!("unknown COMPOSITION_PROFILE_SHAPE `{other}`"),
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("current-thread runtime");
    let mut engine = SqliteRuntime::open_in_memory().expect("open in-memory sqlite db");
    engine.set_resident_workflows(resident);
    engine.register_workflow(&line_item_info());
    engine.register_workflow(&order_parent_info());
    engine.register_workflow(&order_parent_deadline_info());
    engine.register_workflow(&order_inbox_info());
    engine.register_workflow(&order_inbox_deadline_info());
    engine.register_workflow(&poll_until_stop_info());
    engine.register_activity_raw("charge", ActivitySpec::new(1, Ok));

    let exec = engine
        .start_workflow(workflow, json!(n))
        .expect("start_workflow");
    if shape == "children_fleet" {
        rt.block_on(engine.run_until_idle())
            .expect("run_until_idle");
    } else if shape == "deadlines" {
        let mut now = Timestamp::now();
        for _ in 0..=n {
            rt.block_on(engine.run_until_blocked_as_of(exec, now))
                .expect("run_until_blocked_as_of");
            now += DEADLINE;
        }
    } else {
        for i in 0..signals {
            let state = rt
                .block_on(engine.run_until_blocked(exec))
                .expect("run_until_blocked");
            assert!(
                matches!(state, RunState::WaitingSignal(_)),
                "the run must wait for signal {i}: {state:?}"
            );
            engine
                .send_signal(exec, "order", order(i))
                .expect("send_signal");
        }
        rt.block_on(engine.run_until_blocked(exec))
            .expect("run_until_blocked");
    }
    let outcome = engine.outcome(exec).expect("outcome");
    assert!(
        matches!(outcome, ExecutionOutcome::Completed(_)),
        "the run must complete: {outcome:?}"
    );

    println!("composition_drive_profile: shape={shape} n={n} resident={resident}");
}
