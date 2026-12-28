//! The memory of one `WorkflowCache` entry, measured.
//!
//! The cache charges each entry an estimate against its byte budget. This
//! test measures the live heap of the parts of an entry with a counting
//! allocator. It covers the bench workflow and an agent loop. It then checks
//! that the estimate of `autumn_harvest::cache` covers the measured heap.
//!
//! Run it with `--nocapture` to print the table that
//! `docs/rnd/2026-12-13-workflow-cache-entry-bytes.md` records.

#![cfg(feature = "testing")]
// The counter is thread-local, so each test runs on one thread. A workflow
// context is not `Sync`, and these futures never move between threads.
#![allow(clippy::future_not_send)]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;

use autumn_harvest::cache::estimate_entry_bytes;
use autumn_harvest::context::{WorkflowCommand, WorkflowContext};
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::executor::WorkflowOutcome;
use autumn_harvest::resident::{self, ResidentWorkflow};
use autumn_harvest::types::{ActivityExecId, ExecutionId};
use jiff::Timestamp;
use serde_json::{Value, json};

struct Counting;

thread_local! {
    static LIVE: Cell<i64> = const { Cell::new(0) };
}

fn add_live(delta: i64) {
    let _ = LIVE.try_with(|n| n.set(n.get() + delta));
}

fn signed(size: usize) -> i64 {
    i64::try_from(size).unwrap_or(i64::MAX)
}

// SAFETY: every call forwards unchanged to `System`.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        add_live(signed(layout.size()));
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        add_live(-signed(layout.size()));
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        add_live(signed(new_size) - signed(layout.size()));
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// The heap that `f` allocates and keeps alive in its result.
fn retained<T>(f: impl FnOnce() -> T) -> (T, u64) {
    let before = LIVE.with(Cell::get);
    let out = f();
    let kept = LIVE.with(Cell::get) - before;
    (out, u64::try_from(kept).unwrap_or(0))
}

type HandlerFuture<'a> = Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>>;

/// The bench workflow: one activity after another, `input` times.
fn sequential_workflow(ctx: &WorkflowContext, input: Value) -> HandlerFuture<'_> {
    Box::pin(async move {
        let n = input.as_u64().unwrap_or(0);
        let mut last = Value::Null;
        for i in 0..n {
            last = ctx
                .execute_activity_raw(&format!("activity_{i}"), Value::Null, "default")
                .await
                .map_err(|e| e.to_string())?;
        }
        Ok(last)
    })
}

/// A model reply of about 2 KiB of text, as an agent loop stores it.
fn model_reply(round: u64) -> Value {
    json!({
        "role": "assistant",
        "content": "lorem ipsum dolor sit amet ".repeat(80),
        "tool_calls": (0..4).map(|tool| json!({"name": format!("tool_{tool}"), "round": round}))
            .collect::<Vec<_>>(),
    })
}

/// An agent loop: a model call, then four tool calls, per round.
fn agent_loop_workflow(ctx: &WorkflowContext, input: Value) -> HandlerFuture<'_> {
    Box::pin(async move {
        let rounds = input.as_u64().unwrap_or(0);
        let mut transcript = Vec::new();
        for round in 0..rounds {
            let plan = ctx
                .execute_activity_raw("model", json!({ "round": round }), "default")
                .await
                .map_err(|e| e.to_string())?;
            let calls = (0..4).map(|tool| {
                ctx.execute_activity_raw("tool", json!({ "plan": plan, "tool": tool }), "default")
            });
            let results = futures::future::try_join_all(calls)
                .await
                .map_err(|e| e.to_string())?;
            transcript.push(json!(results));
        }
        Ok(json!(transcript))
    })
}

fn started(input: Value) -> WorkflowEvent {
    WorkflowEvent::WorkflowStarted {
        input,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }
}

/// The events that resolve each activity of a suspension, with `output`.
fn completions(outcome: &WorkflowOutcome, output: &dyn Fn(&str) -> Value) -> Vec<WorkflowEvent> {
    let WorkflowOutcome::Suspended { commands } = outcome else {
        panic!("the decision must suspend: {outcome:?}");
    };
    let mut scheduled = Vec::new();
    let mut done = Vec::new();
    for command in commands {
        if let WorkflowCommand::ScheduleActivity {
            activity_id,
            name,
            input,
            queue,
            ..
        } = command
        {
            scheduled.push(WorkflowEvent::ActivityScheduled {
                activity_id: *activity_id,
                name: name.clone(),
                input: input.clone(),
                queue: queue.clone(),
                result_cap: None,
            });
            done.push(WorkflowEvent::ActivityCompleted {
                activity_id: *activity_id,
                output: output(name),
            });
        }
    }
    scheduled.extend(done);
    scheduled
}

/// Runs `decisions` decisions of `handler` and returns the history with the
/// workflow parked at its end.
///
/// Each drive lends the history, as the worker does. So the parked workflow
/// holds no copy of the events.
async fn parked_run(
    handler: autumn_harvest::info::WorkflowHandlerFn,
    input: Value,
    decisions: usize,
    output: &dyn Fn(&str) -> Value,
) -> (Vec<WorkflowEvent>, ResidentWorkflow) {
    let exec_id = ExecutionId::new();
    let (mut outcome, mut parked, returned) =
        resident::start_lending(exec_id, vec![started(input.clone())], handler, input).await;
    let mut history = returned.expect("the drive gives the history back");
    for _ in 1..decisions {
        let delta_start = history.len();
        history.extend(completions(&outcome, output));
        let live = parked.expect("the run stays resident");
        (outcome, parked) = live
            .resume_lending(&mut history, delta_start)
            .await
            .expect("the resume runs");
    }
    (history, parked.expect("the run stays resident"))
}

/// The JSON bytes of `events`, as the store holds them.
fn json_bytes(events: &[WorkflowEvent]) -> u64 {
    events
        .iter()
        .map(|event| serde_json::to_vec(event).expect("encode").len() as u64)
        .sum()
}

/// The live heap of the parsed form of `events`.
fn parsed_heap(events: &[WorkflowEvent]) -> u64 {
    let stored: Vec<String> = events
        .iter()
        .map(|event| serde_json::to_string(event).expect("encode"))
        .collect();
    let (parsed, heap) = retained(|| {
        stored
            .iter()
            .map(|json| serde_json::from_str::<WorkflowEvent>(json).expect("decode"))
            .collect::<Vec<_>>()
    });
    drop(parsed);
    heap
}

/// The live heap that a parked workflow keeps after `decisions` decisions,
/// past its history.
async fn resident_heap(
    handler: autumn_harvest::info::WorkflowHandlerFn,
    input: Value,
    decisions: usize,
    output: &dyn Fn(&str) -> Value,
) -> u64 {
    let before = LIVE.with(Cell::get);
    let (history, parked) = parked_run(handler, input, decisions, output).await;
    drop(history);
    let kept = LIVE.with(Cell::get) - before;
    drop(parked);
    u64::try_from(kept).unwrap_or(0)
}

struct Measured {
    shape: &'static str,
    events: usize,
    json: u64,
    heap: u64,
    resident: u64,
    estimate: u64,
}

async fn measure_sequential(decisions: usize) -> Measured {
    let input = Value::from(decisions as u64 + 1);
    let (history, parked) = parked_run(sequential_workflow, input.clone(), decisions, &|_| {
        Value::Null
    })
    .await;
    drop(parked);
    Measured {
        shape: "bench workflow",
        events: history.len(),
        json: json_bytes(&history),
        heap: parsed_heap(&history),
        resident: resident_heap(sequential_workflow, input, decisions, &|_| Value::Null).await,
        estimate: estimate_entry_bytes(&history, true),
    }
}

async fn measure_agent_loop(rounds: usize) -> Measured {
    let input = Value::from(rounds as u64 + 1);
    let output = |name: &str| {
        if name == "model" {
            model_reply(0)
        } else {
            json!({"result": "x".repeat(200)})
        }
    };
    let (history, parked) =
        parked_run(agent_loop_workflow, input.clone(), rounds * 2, &output).await;
    drop(parked);
    Measured {
        shape: "agent loop",
        events: history.len(),
        json: json_bytes(&history),
        heap: parsed_heap(&history),
        resident: resident_heap(agent_loop_workflow, input, rounds * 2, &output).await,
        estimate: estimate_entry_bytes(&history, true),
    }
}

fn print(rows: &[Measured]) {
    println!(
        "| shape | events | JSON bytes | parsed heap | heap / JSON | parked future | estimate |"
    );
    println!("|---|---|---|---|---|---|---|");
    for row in rows {
        #[allow(clippy::cast_precision_loss)]
        let ratio = row.heap as f64 / row.json.max(1) as f64;
        println!(
            "| {} | {} | {} | {} | {ratio:.2} | {} | {} |",
            row.shape, row.events, row.json, row.heap, row.resident, row.estimate
        );
    }
}

/// The estimate covers the measured heap of the events and the parked
/// future. It stays within four times that heap, so the budget is not
/// wasted on a pessimistic guess.
#[tokio::test]
async fn the_estimate_covers_the_measured_entry_heap() {
    let rows = vec![
        measure_sequential(10).await,
        measure_sequential(100).await,
        measure_sequential(1_000).await,
        measure_agent_loop(4).await,
        measure_agent_loop(12).await,
    ];
    print(&rows);
    for row in &rows {
        let measured = row.heap + row.resident;
        assert!(
            row.estimate >= measured,
            "{} at {} events: estimate {} is under the measured {measured}",
            row.shape,
            row.events,
            row.estimate
        );
        assert!(
            row.estimate <= measured * 4,
            "{} at {} events: estimate {} is over four times the measured {measured}",
            row.shape,
            row.events,
            row.estimate
        );
    }
}

/// An activity id has a fixed size, so the parsed heap of a history
/// does not depend on the ids.
#[test]
fn an_activity_id_adds_no_heap() {
    let (id, heap) = retained(ActivityExecId::new);
    assert_eq!(heap, 0, "{id:?}");
}
