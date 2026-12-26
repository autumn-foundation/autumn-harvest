//! Deterministic profiling harness for a `#[dag]` run on `SqliteRuntime`.
//!
//! `run_unified_dag` walks every `#[dag]` run on both backends. The other DAG
//! harnesses profile offline tools, such as the simulator and the graph view.
//! This harness runs a DAG from its trigger to its end.
//!
//! Wall-clock timing is unreliable on this machine. Run this binary under
//! `valgrind --tool=callgrind` or `valgrind --tool=dhat`, which count
//! deterministically.
//!
//! # Workloads
//!
//! `DAG_PROFILE_SHAPE` selects the shape:
//!
//! - `mapped` (default): `extract` returns `DAG_PROFILE_N` orders. `charge`
//!   maps over them, one activity per order. `summarize` reads every result,
//!   and `notify` reads the summary. This is the usual batch job.
//! - `graph`: `DAG_PROFILE_N` layers of ten nodes. Each node binds the output
//!   of two nodes of the layer before it. This is the usual model build.
//!
//! Each order has the ~230-byte payload of `runtime_drive_profile.rs`. Each
//! `graph` node returns ten orders.
//!
//! - `DAG_PROFILE_N` (default `200`): the size, as given above.
//! - `DAG_PROFILE_RESIDENT` (default `1`): `0` turns resident workflows off,
//!   so each decision replays the run cold.
//! - `DAG_PROFILE_REPLAYS` (default `0`): the number of times that the
//!   harness then replays the history with `WorkflowReplayer`.
//!
//! # Running
//!
//! ```text
//! BIN=$(cargo bench -p autumn-harvest-sqlite --bench dag_drive_profile \
//!   --no-run --message-format=json \
//!   | jq -r 'select(.executable != null) | .executable')
//! DAG_PROFILE_N=200 valgrind --tool=callgrind --branch-sim=no \
//!   --cache-sim=no --callgrind-out-file=cg.200 "$BIN"
//! DAG_PROFILE_N=200 valgrind --tool=dhat --num-callers=30 \
//!   --dhat-out-file=dhat.200 "$BIN"
//! ```

use std::sync::OnceLock;

use autumn_harvest::DagInfo;
use autumn_harvest::prelude::*;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{ActivitySpec, RunState, SqliteRuntime};
use serde_json::{Value, json};

/// The nodes in one layer of the `graph` shape.
const LAYER_WIDTH: usize = 10;
/// The orders that one `graph` node returns.
const ORDERS_PER_NODE: usize = 10;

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

fn orders(n: usize) -> Value {
    Value::Array((0..n).map(order).collect())
}

/// `DAG_PROFILE_N`. A `#[dag]` builder takes no argument, so it reads this.
fn size() -> usize {
    static SIZE: OnceLock<usize> = OnceLock::new();
    *SIZE.get_or_init(|| env_usize("DAG_PROFILE_N", 200))
}

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

// The builder reads only the names of these functions. `main` registers the
// bodies with `register_activity_raw`.
const fn extract() {}
const fn charge() {}
const fn summarize() {}
const fn notify() {}
const fn build_model() {}

/// `extract → charge (mapped) → summarize → notify`.
#[dag]
fn mapped_dag(dag: &mut DagBuilder) {
    let extract = dag.activity(extract);
    let charge = dag.map_activity(charge).over(&extract);
    let summarize = dag.activity(summarize).input_from(&charge);
    let _notify = dag.activity(notify).input_from(&summarize);
}

/// Layers of `build_model` nodes, each bound to two nodes of the last layer.
#[dag]
fn graph_dag(dag: &mut DagBuilder) {
    let mut last: Vec<_> = (0..LAYER_WIDTH).map(|_| dag.activity(extract)).collect();
    for _ in 1..size() {
        last = (0..LAYER_WIDTH)
            .map(|i| {
                let right = &last[(i + 1) % LAYER_WIDTH];
                dag.activity(build_model)
                    .input_from_aliased(&[("left", &last[i]), ("right", right)])
            })
            .collect();
    }
}

fn main() {
    let shape = std::env::var("DAG_PROFILE_SHAPE").unwrap_or_else(|_| "mapped".to_owned());
    let resident = env_usize("DAG_PROFILE_RESIDENT", 1) != 0;
    let replays = env_usize("DAG_PROFILE_REPLAYS", 0);
    let (dag, extracted): (DagInfo, usize) = match shape.as_str() {
        "mapped" => (__autumn_dag_info_mapped_dag(), size()),
        "graph" => (__autumn_dag_info_graph_dag(), ORDERS_PER_NODE),
        other => panic!("unknown DAG_PROFILE_SHAPE `{other}`"),
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("current-thread runtime");
    let mut engine = SqliteRuntime::open_in_memory().expect("open in-memory sqlite db");
    engine.set_resident_workflows(resident);
    engine.register_dag(&dag);
    engine.register_activity_raw(
        "extract",
        ActivitySpec::new(1, move |_| Ok(orders(extracted))),
    );
    engine.register_activity_raw("charge", ActivitySpec::new(1, Ok));
    engine.register_activity_raw(
        "summarize",
        ActivitySpec::new(1, |input: Value| {
            Ok(json!({ "charged": input.as_array().map(Vec::len) }))
        }),
    );
    engine.register_activity_raw("notify", ActivitySpec::new(1, Ok));
    engine.register_activity_raw(
        "build_model",
        ActivitySpec::new(1, |_| Ok(orders(ORDERS_PER_NODE))),
    );

    let exec = engine.trigger_dag(dag.name, None).expect("trigger_dag");
    let state = rt
        .block_on(engine.run_until_blocked(exec))
        .expect("run_until_blocked");
    assert!(
        matches!(state, RunState::Completed(_)),
        "the DAG must complete: {state:?}"
    );

    let history = engine.load_history(exec).expect("load_history");
    let events = history.len();
    let info = dag.as_workflow_info().expect("shadow workflow");
    for _ in 0..replays {
        let report = rt.block_on(
            WorkflowReplayer::new()
                .register_fn(info.name, info.handler)
                .replay_from_events(history.clone()),
        );
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "the history must replay:\n{report}"
        );
    }

    println!(
        "dag_drive_profile: shape={shape} n={} resident={resident} replays={replays} events={events}",
        size()
    );
}
