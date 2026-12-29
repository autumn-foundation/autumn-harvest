//! Deterministic profiling harness for a long-lived keyed entity on
//! `SqliteRuntime`.
//!
//! A keyed entity runs for a long time and gets one op at a time. Each op is
//! one decision. An entity parks on a signal wait, and a resident future does
//! not resume a lone signal wait (`ResumeDeclined::NoResolution`). So each
//! decision replays the run from its start, or from its last checkpoint.
//!
//! Wall-clock timing is unreliable on this machine. Run this binary under
//! `valgrind --tool=callgrind` or `valgrind --tool=dhat`, which count
//! deterministically.
//!
//! # Workload
//!
//! An `Entity::<Counter>::from_input(ctx, input).run(handler)` loop. The
//! harness sends `ENTITY_DECISION_PROFILE_N` ops (default `200`). It sends
//! each op as its own `signal_with_start`, then drives the run until it
//! blocks. So each op is one decision, as a steady trickle of ops makes. Each op adds a number and a note of about 60 bytes to the state.
//! The state keeps the last 8 notes, so the snapshot stays near 600 bytes.
//!
//! The harness asserts that each decision replayed every earlier op, that
//! the run is still live, and that its projected state holds the expected
//! total.
//!
//! # Running
//!
//! ```text
//! BIN=$(cargo bench -p autumn-harvest-sqlite --bench entity_decision_profile \
//!   --no-run --message-format=json \
//!   | jq -r 'select(.executable != null) | .executable')
//! for n in 100 200 400; do
//!   ENTITY_DECISION_PROFILE_N=$n valgrind --tool=callgrind --branch-sim=no \
//!     --cache-sim=no --callgrind-out-file=cg.$n "$BIN"
//! done
//! valgrind --tool=dhat --num-callers=30 --dhat-out-file=dhat.json "$BIN"
//! ```
//!
//! `docs/performance-entity-history-bytes.md` records the numbers.

use std::sync::atomic::{AtomicUsize, Ordering};

use autumn_harvest::entity::{ENTITY_OP_SIGNAL, Entity, EntityMessage};
use autumn_harvest::prelude::*;
use autumn_harvest::{ExecutionId, WorkflowIdReusePolicy};
use autumn_harvest_sqlite::{
    ExecutionFilter, ExecutionSummary, RunState, SignalWithStart, SqliteRuntime,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

/// The op handler calls, replays included.
static HANDLED: AtomicUsize = AtomicUsize::new(0);

/// The notes the state keeps.
const KEPT_NOTES: usize = 8;

const NAME: &str = "resident_counter";
const KEY: &str = "counter-1";

/// The entity state: a running total and the last notes.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Counter {
    total: i64,
    notes: Vec<String>,
}

/// One op: a number to add and a note.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Add {
    by: i64,
    note: String,
}

#[workflow]
async fn resident_counter(
    ctx: &WorkflowContext,
    input: serde_json::Value,
) -> Result<serde_json::Value, String> {
    let state = Entity::<Counter>::from_input(ctx, input)
        .run(|mut counter: Counter, op: Add| async move {
            HANDLED.fetch_add(1, Ordering::Relaxed);
            counter.total += op.by;
            counter.notes.push(op.note);
            if counter.notes.len() > KEPT_NOTES {
                counter.notes.remove(0);
            }
            Ok(counter)
        })
        .await
        .map_err(|e| e.to_string())?;
    Ok(json!(state))
}

fn op(i: usize) -> Add {
    Add {
        by: i64::try_from(i % 97).unwrap_or(0) + 1,
        note: format!("order-{i:08} shipped to warehouse {} by carrier", i % 31),
    }
}

/// The newest run of the key.
fn live_run(rt: &SqliteRuntime) -> ExecutionId {
    let filter = ExecutionFilter::new().workflow_id(KEY);
    rt.list_executions(&filter)
        .expect("list executions")
        .executions
        .iter()
        .find_map(ExecutionSummary::execution_id)
        .expect("a run of the key")
}

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() {
    let n = env_usize("ENTITY_DECISION_PROFILE_N", 200);
    let tokio_rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("current-thread runtime");

    let mut rt = SqliteRuntime::open_in_memory().expect("open in-memory sqlite db");
    rt.register_workflow(&resident_counter_info());
    let mut expected = 0i64;
    for i in 0..n {
        let add = op(i);
        expected += add.by;
        rt.signal_with_start(SignalWithStart {
            workflow_name: NAME,
            workflow_id: KEY,
            input: json!({}),
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            signal_name: ENTITY_OP_SIGNAL,
            signal_payload: serde_json::to_value(EntityMessage::op(add)).expect("op json"),
            idempotency_key: None,
            tenant: None,
            queue: None,
            load_shed: false,
        })
        .expect("signal_with_start");
        let exec = live_run(&rt);
        let state = tokio_rt
            .block_on(rt.run_until_blocked(exec))
            .expect("run_until_blocked");
        assert!(
            matches!(state, RunState::WaitingSignal(_)),
            "the entity waits for its next op: {state:?}"
        );
    }

    // Each drive handles its op live, then replays all `i + 1` ops.
    assert_eq!(
        HANDLED.load(Ordering::Relaxed),
        n * (n + 3) / 2,
        "each decision replays the whole run"
    );
    let row = rt
        .entity_state(NAME, KEY)
        .expect("entity state")
        .expect("a projected row");
    assert_eq!(row.snapshot["state"]["total"], json!(expected));
    println!("entity_decision_profile: n={n} total={expected}");
}
