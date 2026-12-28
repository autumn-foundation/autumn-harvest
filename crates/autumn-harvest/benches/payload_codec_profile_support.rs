//! Shared workload for the payload codec profiling harnesses.
//!
//! `payload_codec_profile` round-trips this history through the codec.
//! `event_row_encode_profile` writes it as append rows (issue #2804). Both
//! use one builder, so the two harnesses measure one workload.

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::types::{ActivityExecId, WorkerId};
use jiff::Timestamp;
use serde_json::{Value, json};

fn now() -> Timestamp {
    Timestamp::new(1_800_000_000, 0).unwrap()
}

/// A representative per-event payload -- a nested order-processing
/// document, not a bare scalar, so a full-tree clone or walk carries a
/// real cost. Large and varied enough to be typical of real activity
/// input/output.
fn payload(i: usize) -> Value {
    json!({
        "order_id": format!("order-{i:08}"),
        "customer": {
            "id": format!("cust-{:06}", i % 5000),
            "email": format!("customer{i}@example.com"),
            "tier": if i.is_multiple_of(7) { "gold" } else { "standard" },
        },
        "line_items": (0..3)
            .map(|j| {
                json!({
                    "sku": format!("sku-{:05}", (i + j) % 900),
                    "qty": (j + 1) as u64,
                    "unit_cents": ((i * 37 + j * 911) % 50_000) as u64,
                })
            })
            .collect::<Vec<_>>(),
        "amount_cents": (i as u64 * 137) % 1_000_000,
        "currency": "USD",
    })
}

const ACTIVITY_NAMES: [&str; 4] = [
    "charge_card",
    "send_receipt",
    "notify_partner",
    "sync_inventory",
];
const QUEUES: [&str; 4] = ["payments", "email", "webhooks", "inventory"];

/// Builds the fixed, realistic event history that both harnesses encode.
///
/// It opens with a `WorkflowStarted`, carrying a
/// scheduled-carryover `last_completion_result` on 1 in 5 runs (issue
/// #488). It then adds `n` regular activities: 9 of every 10 close, and 1
/// of every 5 closed ones retries once before succeeding, mirroring
/// `timeline_profile.rs`. Local activities and heartbeats scale off `n`.
/// A terminal `WorkflowCompleted` closes the history.
#[must_use]
pub fn build_history(n: usize) -> Vec<WorkflowEvent> {
    let mut events: Vec<WorkflowEvent> = Vec::new();
    let worker = WorkerId::new("worker-a");

    events.push(WorkflowEvent::WorkflowStarted {
        input: payload(0),
        timestamp: now(),
        last_completion_result: Some(payload(1)),
        last_error: None,
        scheduled_time: None,
    });

    let mut closed_count: usize = 0;
    for i in 0..n {
        let activity_id = ActivityExecId::new();
        let name = ACTIVITY_NAMES[i % ACTIVITY_NAMES.len()].to_string();
        let queue = QUEUES[i % QUEUES.len()].to_string();
        events.push(WorkflowEvent::ActivityScheduled {
            activity_id,
            name,
            input: payload(i),
            queue,
            result_cap: None,
        });
        if i % 10 != 9 {
            let retries = closed_count % 5 == 4;
            closed_count += 1;
            if retries {
                events.push(WorkflowEvent::ActivityStarted {
                    activity_id,
                    worker_id: worker.clone(),
                });
                events.push(WorkflowEvent::ActivityFailed {
                    activity_id,
                    error: "transient".to_string(),
                    attempt: 1,
                    error_type: "Error".to_string(),
                    non_retryable: false,
                    details: Some(payload(i)),
                });
            }
            events.push(WorkflowEvent::ActivityStarted {
                activity_id,
                worker_id: worker.clone(),
            });
            events.push(WorkflowEvent::ActivityHeartbeat {
                activity_id,
                details: payload(i),
            });
            events.push(WorkflowEvent::ActivityCompleted {
                activity_id,
                output: payload(i),
            });
        }
    }

    let local_n = (n / 4).max(1);
    for i in 0..local_n {
        let activity_id = ActivityExecId::new();
        let name = format!("local_{}", ACTIVITY_NAMES[i % ACTIVITY_NAMES.len()]);
        events.push(WorkflowEvent::LocalActivityScheduled {
            activity_id,
            name,
            input: payload(i),
            resolved: true,
            retry_policy: None,
            start_to_close_nanos: None,
        });
        if i % 10 != 9 {
            events.push(WorkflowEvent::LocalActivityCompleted {
                activity_id,
                output: payload(i),
            });
        }
    }

    events.push(WorkflowEvent::WorkflowCompleted { output: payload(n) });

    events
}

/// Reads `key` from the environment as a `usize`, or gives `default`.
///
/// # Panics
///
/// Panics when `key` is set but is not valid Unicode or a valid `usize`.
#[must_use]
pub fn env_usize(key: &str, default: usize) -> usize {
    match std::env::var(key) {
        Ok(raw) => raw
            .parse()
            .unwrap_or_else(|e| panic!("{key}={raw:?} is not a valid usize: {e}")),
        Err(std::env::VarError::NotPresent) => default,
        Err(std::env::VarError::NotUnicode(raw)) => {
            panic!("{key}={} is not valid Unicode", raw.to_string_lossy())
        }
    }
}
