//! Unit tests of the context module.

#[cfg(feature = "db")]
use super::activity::should_check_durable_cancellation;
use super::activity::{ActivityIdentity, HeartbeatSink};
use super::business_day::FrozenBusinessDay;
use super::command::WorkflowCommand;
use super::history_policy::{
    DEFAULT_CONTINUE_AS_NEW_DEADLINE_FRACTION, DEFAULT_CURRENT_DETAILS_CAP_BYTES,
    DEFAULT_HISTORY_BLOAT_WARN_FRACTION, DEFAULT_HISTORY_BYTE_HARD_CAP,
    DEFAULT_HISTORY_EVENT_HARD_CAP, DURABLE_STREAM_MAX_CHUNKS, MAX_HISTORY_BLOAT_WARN_FRACTION,
    PROGRESS_CHUNK_MAX_BYTES, PROGRESS_SEQ_LOCAL_MASK, SharedStateMap, WorkflowHistoryPolicy,
    empty_shared_state, encode_progress_seq,
};
use super::logger::{
    DEFAULT_WORKFLOW_LOG_MAX_LINES, DEFAULT_WORKFLOW_LOG_MAX_MESSAGE_BYTES, WorkflowLogLevel,
    WorkflowLogPolicy,
};
use super::session::{
    DEFAULT_SESSION_ACQUISITION_TIMEOUT, SESSION_ACQUIRE_ACTIVITY_NAME,
    SESSION_DROP_RELEASE_ACTIVITY_NAME, SESSION_RELEASE_ACTIVITY_NAME, SessionOptions,
    is_reserved_session_activity_name,
};
use super::state::ResidentDelta;
use super::timer::{TimerOutcome, remaining_secs_until};
use super::{ActivityContext, WorkflowContext};
use crate::error::{HarvestError, HarvestResult, PayloadKind};
use crate::event::WorkflowEvent;
use crate::replay::HistoryMatch;
use crate::types::{
    ExecutionId, IdempotencyKey, SessionId, StartProvenance, StartSource, TimerId, UpdateId,
};
use serde_json::Value;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;
#[cfg(feature = "db")]
use std::sync::Mutex;

use crate::error::TimeoutType;
use crate::shard::ShardRouter;
use crate::types::{ActivityExecId, ShardId};
use jiff::Timestamp;
use std::time::Duration;

// ── Embedded-backend context (issue #2024) ──────────────────────────────

#[tokio::test]
async fn an_embedded_context_heartbeats_and_resumes() {
    let identity = ActivityIdentity::for_test();
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let ctx = ActivityContext::new_embedded(
        empty_shared_state(),
        identity.clone(),
        tx,
        Some(serde_json::json!({"done": 2})),
    );

    let resumed: Option<Value> = ctx.heartbeat_details().unwrap();
    assert_eq!(resumed, Some(serde_json::json!({"done": 2})));
    ctx.heartbeat(serde_json::json!({"done": 3})).await.unwrap();
    assert_eq!(rx.recv().await, Some(serde_json::json!({"done": 3})));
    assert_eq!(
        ctx.idempotency_key().unwrap(),
        &IdempotencyKey::from_activity_exec_id(identity.activity_id)
    );
    assert_eq!(ctx.identity(), identity);
    assert!(!ctx.is_local());
    assert!(!ctx.is_cancelled());
    ctx.check_cancellation().await.unwrap();
}

/// A stamped sink carries the send time with each heartbeat.
#[tokio::test]
async fn an_embedded_context_stamps_each_heartbeat_at_send() {
    let (tx, mut rx) = tokio::sync::mpsc::channel(4);
    let ctx =
        ActivityContext::new_embedded(empty_shared_state(), ActivityIdentity::for_test(), tx, None);
    let before = std::time::Instant::now();
    ctx.heartbeat(serde_json::json!({"done": 1})).await.unwrap();
    let after = std::time::Instant::now();
    let beat: super::activity::StampedHeartbeat = rx.recv().await.unwrap();
    assert_eq!(beat.details, serde_json::json!({"done": 1}));
    assert!(before <= beat.sent_order && beat.sent_order <= after);
}

#[tokio::test]
async fn an_embedded_context_reports_a_closed_sink_as_cancelled() {
    let (tx, rx) = tokio::sync::mpsc::channel::<super::activity::StampedHeartbeat>(1);
    drop(rx);
    let ctx =
        ActivityContext::new_embedded(empty_shared_state(), ActivityIdentity::for_test(), tx, None);

    let resumed: Option<Value> = ctx.heartbeat_details().unwrap();
    assert_eq!(resumed, None);
    assert!(matches!(
        ctx.heartbeat(1).await,
        Err(HarvestError::ActivityCancelled(_))
    ));
}

/// An embedded backend stores no run tenant. Every other context does.
#[test]
fn only_an_embedded_context_keeps_no_run_tenant() {
    let (tx, _rx) = tokio::sync::mpsc::channel::<Value>(1);
    let embedded =
        ActivityContext::new_embedded(empty_shared_state(), ActivityIdentity::for_test(), tx, None);
    assert!(!embedded.keeps_run_tenant());
    let local =
        ActivityContext::new_embedded_local(empty_shared_state(), ActivityIdentity::for_test());
    assert!(!local.keeps_run_tenant());
    assert!(ActivityContext::new_test().keeps_run_tenant());
}

// ── Signal handlers (issue #546) ────────────────────────────────────────

fn started_event() -> WorkflowEvent {
    WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }
}

// ── Cross-shard placement router (issue #1263 items 11/15/17) ──────────

/// `resolved_placement_router` must return `None` for the ordinary
/// production shape: no router explicitly threaded via
/// `with_shard_router`. The persist-time preflight then asks the
/// process-global router fresh, exactly as it always has.
#[test]
fn resolved_placement_router_is_none_without_an_explicit_router() {
    let ctx = WorkflowContext::new_test();
    assert!(ctx.resolved_placement_router().is_none());
}

/// `resolved_placement_router` must return the EXACT router installed
/// via `with_shard_router`. The worker's persist-time preflight can
/// then validate a placement against the same topology that resolved
/// it. It need not independently re-ask the process-global router,
/// which can be a different topology, or absent (issue #1263 items
/// 11/15/17).
#[test]
fn resolved_placement_router_returns_the_explicitly_installed_router() {
    let router = ShardRouter::new(
        vec![ShardId::new(0), ShardId::new(1)],
        vec![ShardId::new(0), ShardId::new(1)],
        ShardId::new(0),
    );
    let ctx = WorkflowContext::new_test().with_shard_router(router.clone());
    let resolved = ctx
        .resolved_placement_router()
        .expect("an explicitly installed router must be returned");
    assert_eq!(resolved.default_shard(), router.default_shard());
    assert_eq!(resolved.writable_shards(), router.writable_shards());
}

#[test]
fn register_signal_handler_raw_is_idempotent() {
    let ctx = WorkflowContext::new_test();
    // Registering twice must not panic or error.
    ctx.register_signal_handler_raw("cancel", |_payload: Value| {});
    ctx.register_signal_handler_raw("cancel", |_payload: Value| {});
    assert!(
        ctx.list_signal_handler_names()
            .contains(&"cancel".to_string())
    );
}

#[test]
fn register_signal_handler_raw_emits_no_commands() {
    let ctx = WorkflowContext::new_test();
    ctx.register_signal_handler_raw("cancel", |_payload: Value| {});
    let cmds = ctx.drain_commands();
    assert!(cmds.is_empty(), "registration must not emit any commands");
}

#[test]
fn register_signal_handler_raw_dispatches_already_buffered_signal_once_flushed() {
    // Dispatch is deferred: registration only stores the handler.
    // `flush_pending_signal_handlers` mirrors the trigger every other
    // history-consulting call (activity/timer/deterministic primitive)
    // provides naturally, and the executor's own end-of-cycle flush.
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!({"reason": "user_requested"}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let received: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(vec![]));
    let received_clone = received.clone();
    ctx.register_signal_handler_raw("cancel", move |payload: Value| {
        received_clone.lock().unwrap().push(payload);
    });
    ctx.flush_pending_signal_handlers();

    assert_eq!(
        *received.lock().unwrap(),
        vec![serde_json::json!({"reason": "user_requested"})],
        "signal delivered before the handler existed must still be dispatched \
             once the handler is registered and the cycle is flushed"
    );
}

#[test]
fn register_signal_handler_typed_deserializes_payload() {
    #[derive(serde::Deserialize)]
    struct CancelRequest {
        reason: String,
    }

    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!({"reason": "budget_exceeded"}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let received: Arc<std::sync::Mutex<Vec<String>>> = Arc::new(std::sync::Mutex::new(vec![]));
    let received_clone = received.clone();
    ctx.register_signal_handler("cancel", move |req: CancelRequest| {
        received_clone.lock().unwrap().push(req.reason);
    });
    ctx.flush_pending_signal_handlers();

    assert_eq!(
        *received.lock().unwrap(),
        vec!["budget_exceeded".to_string()]
    );
}

#[test]
fn register_signal_handler_multiple_events_dispatched_in_order() {
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!(1),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!(2),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let received: Arc<std::sync::Mutex<Vec<i64>>> = Arc::new(std::sync::Mutex::new(vec![]));
    let received_clone = received.clone();
    ctx.register_signal_handler_raw("cancel", move |payload: Value| {
        received_clone
            .lock()
            .unwrap()
            .push(payload.as_i64().unwrap());
    });
    ctx.flush_pending_signal_handlers();

    assert_eq!(*received.lock().unwrap(), vec![1, 2]);
}

#[test]
fn register_signal_handler_does_not_dispatch_when_no_signal_recorded() {
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), vec![started_event()]);
    let received: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(vec![]));
    let received_clone = received.clone();
    ctx.register_signal_handler_raw("cancel", move |payload: Value| {
        received_clone.lock().unwrap().push(payload);
    });
    assert!(received.lock().unwrap().is_empty());
}

#[test]
fn register_signal_handler_does_not_fire_for_other_names() {
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let received: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(vec![]));
    let received_clone = received.clone();
    ctx.register_signal_handler_raw("cancel", move |payload: Value| {
        received_clone.lock().unwrap().push(payload);
    });
    assert!(received.lock().unwrap().is_empty());
}

#[test]
fn signal_handler_and_wait_for_signal_do_not_double_deliver() {
    // Two "cancel" signals recorded. The push handler, registered first at
    // the top of the workflow body, claims both. A later pull-based
    // wait_for_signal for the same name must not also see them.
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!(1),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let received: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(vec![]));
    let received_clone = received.clone();
    ctx.register_signal_handler_raw("cancel", move |payload: Value| {
        received_clone.lock().unwrap().push(payload);
    });
    ctx.flush_pending_signal_handlers();
    assert_eq!(*received.lock().unwrap(), vec![serde_json::json!(1)]);

    // A later pull-based wait for the same name in the same task must not
    // see the dispatched event. It is NoMatch, so it suspends for a future
    // occurrence.
    let history_match = ctx.match_history(|m| m.match_signal("cancel"));
    assert_eq!(history_match, HistoryMatch::NoMatch);
}

#[tokio::test]
async fn register_signal_handler_does_not_fire_before_an_unconsumed_activity_is_matched() {
    // Regression (PR #890 review, "preserve history order when
    // dispatching handlers"). The history is WorkflowStarted,
    // ActivityScheduled, ActivityCompleted, SignalReceived("cancel"). A
    // handler registered at the top of the workflow body must NOT fire
    // before the workflow replays the recorded activity. The original
    // code drained every recorded "cancel" event at registration time,
    // past the activity in between. A workflow that gated the activity
    // call on handler-mutated state could then skip the recorded
    // `execute_activity` call and diverge from history.
    let activity_id = ActivityExecId::new();
    let events = vec![
        started_event(),
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("sent"),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!({"reason": "manual"}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let received: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(vec![]));
    let received_clone = received.clone();
    ctx.register_signal_handler_raw("cancel", move |payload: Value| {
        received_clone.lock().unwrap().push(payload);
    });
    assert!(
        received.lock().unwrap().is_empty(),
        "handler must not fire before the workflow has matched the preceding activity"
    );

    // The workflow body now actually replays the activity.
    let result = ctx
        .execute_activity_raw("send_email", Value::Null, "default")
        .await;
    assert_eq!(result.unwrap(), serde_json::json!("sent"));

    // Only now -- after the cursor has passed the activity -- is the
    // trailing signal visible to the handler.
    assert_eq!(
        *received.lock().unwrap(),
        vec![serde_json::json!({"reason": "manual"})]
    );
}

#[tokio::test]
async fn signal_handlers_dispatch_in_history_order_across_names_not_registration_order() {
    // Regression (PR #890 review, "preserve signal history order across
    // handlers"). History records "pause" before "cancel", but the
    // workflow body registers the "cancel" handler first. A real command,
    // here an activity, separates registration from both signals. The
    // pump that matching it triggers takes every registered handler
    // together and sorts by event index. So dispatch follows
    // SignalReceived history order (pause, then cancel), not registration
    // order. See `signal_handlers_dispatch_in_history_order_with_zero_intervening_commands`
    // for the same guarantee with nothing between the two registrations.
    let activity_id = ActivityExecId::new();
    let events = vec![
        started_event(),
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("sent"),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "pause".into(),
            payload: serde_json::json!("pause-payload"),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!("cancel-payload"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let order: Arc<std::sync::Mutex<Vec<&'static str>>> = Arc::new(std::sync::Mutex::new(vec![]));

    let order_for_cancel = order.clone();
    ctx.register_signal_handler_raw("cancel", move |_payload: Value| {
        order_for_cancel.lock().unwrap().push("cancel");
    });
    let order_for_pause = order.clone();
    ctx.register_signal_handler_raw("pause", move |_payload: Value| {
        order_for_pause.lock().unwrap().push("pause");
    });

    // Both registrations' own eager pumps find nothing yet -- the
    // ActivityScheduled event blocks the cursor-bound sweep.
    assert!(
        order.lock().unwrap().is_empty(),
        "neither handler may fire before the preceding activity is matched"
    );

    // The workflow body now actually replays the activity, advancing the
    // cursor past both trailing signals in one go.
    let result = ctx
        .execute_activity_raw("send_email", Value::Null, "default")
        .await;
    assert_eq!(result.unwrap(), serde_json::json!("sent"));

    assert_eq!(
        *order.lock().unwrap(),
        vec!["pause", "cancel"],
        "dispatch must follow SignalReceived history order, not registration order"
    );
}

#[test]
fn signal_handlers_dispatch_in_history_order_with_zero_intervening_commands() {
    // An earlier eager-per-registration design could not fix this case
    // (PR #890 review follow-up). History records "pause" before
    // "cancel". The workflow body registers "cancel" then "pause"
    // back-to-back with *nothing* in between. BOTH signals are recorded
    // before either `register_*` call runs. Dispatch is deferred, so
    // neither registration pumps inline. A single flush takes both
    // handlers together and sorts by event index. So "pause" still fires
    // first, in history order, with no intervening command at all.
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "pause".into(),
            payload: serde_json::json!("pause-payload"),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!("cancel-payload"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let order: Arc<std::sync::Mutex<Vec<&'static str>>> = Arc::new(std::sync::Mutex::new(vec![]));

    let order_for_cancel = order.clone();
    ctx.register_signal_handler_raw("cancel", move |_payload: Value| {
        order_for_cancel.lock().unwrap().push("cancel");
    });
    let order_for_pause = order.clone();
    ctx.register_signal_handler_raw("pause", move |_payload: Value| {
        order_for_pause.lock().unwrap().push("pause");
    });

    // Neither registration dispatches inline -- nothing has fired yet.
    assert!(
        order.lock().unwrap().is_empty(),
        "dispatch must be deferred, not fired inline per registration call"
    );

    // Mirrors the executor's end-of-cycle flush.
    ctx.flush_pending_signal_handlers();

    assert_eq!(
        *order.lock().unwrap(),
        vec!["pause", "cancel"],
        "dispatch must follow SignalReceived history order even with zero \
             intervening commands between the two registrations"
    );
}

#[test]
fn list_signal_handler_names_returns_sorted_names() {
    let ctx = WorkflowContext::new_test();
    ctx.register_signal_handler_raw("zeta", |_: Value| {});
    ctx.register_signal_handler_raw("alpha", |_: Value| {});
    ctx.register_signal_handler_raw("mid", |_: Value| {});
    assert_eq!(
        ctx.list_signal_handler_names(),
        vec!["alpha".to_string(), "mid".to_string(), "zeta".to_string()]
    );
}

#[test]
fn register_signal_handler_typed_deserialization_failure_does_not_panic() {
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct CancelRequest {
        reason: String,
    }

    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            // Missing the required "reason" field.
            payload: serde_json::json!({}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    // Must not panic even though the payload cannot deserialize into CancelRequest.
    ctx.register_signal_handler("cancel", |_req: CancelRequest| {
        panic!("handler must never run on a deserialization failure");
    });
}

// ── Non-blocking signal drain (issue #775) ────────────────────────────

#[test]
fn drain_signals_raw_returns_all_buffered_in_order() {
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "event".into(),
            payload: serde_json::json!({"seq": 1}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "event".into(),
            payload: serde_json::json!({"seq": 2}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "event".into(),
            payload: serde_json::json!({"seq": 3}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let drained = ctx.drain_signals_raw("event").unwrap();
    assert_eq!(
        drained,
        vec![
            serde_json::json!({"seq": 1}),
            serde_json::json!({"seq": 2}),
            serde_json::json!({"seq": 3}),
        ]
    );
    // A second drain sees nothing (no double delivery).
    assert_eq!(
        ctx.drain_signals_raw("event").unwrap(),
        [] as [serde_json::Value; 0]
    );
}

#[test]
fn drain_signals_typed_deserializes_each() {
    #[derive(serde::Deserialize, PartialEq, Debug)]
    struct Item {
        id: u64,
    }
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "item".into(),
            payload: serde_json::json!({"id": 10}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "item".into(),
            payload: serde_json::json!({"id": 20}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let drained: Vec<Item> = ctx.drain_signals("item").unwrap();
    assert_eq!(drained, vec![Item { id: 10 }, Item { id: 20 }]);
}

#[test]
fn drain_signals_fail_fast_on_bad_payload() {
    #[derive(serde::Deserialize, Debug)]
    #[allow(dead_code)]
    struct Item {
        id: u64,
    }
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "item".into(),
            payload: serde_json::json!({"id": 10}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "item".into(),
            // Wrong shape: cannot deserialize into Item.
            payload: serde_json::json!("not-an-object"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx.drain_signals::<Item>("item");
    assert!(
        matches!(result, Err(HarvestError::Serialization(_))),
        "a bad payload must abort the drain with a Serialization error: {result:?}"
    );
}

#[test]
fn drain_signals_collect_returns_per_slot_results() {
    // The poison-tolerant collect variant (issue #775 review): a single bad
    // payload mid-batch must NOT discard its good siblings. Mirrors the
    // fan-out fail-fast/collect pair (`execute_activity_fan_out_collect`).
    #[derive(serde::Deserialize, PartialEq, Debug)]
    struct Item {
        id: u64,
    }
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "item".into(),
            payload: serde_json::json!({"id": 10}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "item".into(),
            // Poison payload sandwiched between two good ones.
            payload: serde_json::json!("not-an-object"),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "item".into(),
            payload: serde_json::json!({"id": 30}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let per_slot: Vec<Result<Item, String>> = ctx.drain_signals_collect("item").unwrap();
    assert_eq!(per_slot.len(), 3);
    // Crucially: both GOOD payloads survive the poison one — no data loss.
    assert_eq!(per_slot[0], Ok(Item { id: 10 }));
    assert!(per_slot[1].is_err(), "the poison slot is Err, not dropped");
    assert_eq!(per_slot[2], Ok(Item { id: 30 }));
}

#[test]
fn try_receive_signal_returns_oldest_then_none() {
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "event".into(),
            payload: serde_json::json!({"seq": 1}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "event".into(),
            payload: serde_json::json!({"seq": 2}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let first: Option<Value> = ctx.try_receive_signal("event").unwrap();
    assert_eq!(first, Some(serde_json::json!({"seq": 1})));
    let second: Option<Value> = ctx.try_receive_signal("event").unwrap();
    assert_eq!(second, Some(serde_json::json!({"seq": 2})));
    let third: Option<Value> = ctx.try_receive_signal("event").unwrap();
    assert_eq!(third, None);
}

#[test]
fn try_wait_for_signal_none_when_empty() {
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), vec![started_event()]);
    assert_eq!(ctx.try_wait_for_signal("event").unwrap(), None);
}

#[test]
fn try_wait_for_signal_returns_some_when_buffered() {
    // Direct coverage of the untyped `Some` path (previously only exercised
    // transitively through `try_receive_signal`).
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "event".into(),
            payload: serde_json::json!({"seq": 1}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    assert_eq!(
        ctx.try_wait_for_signal("event").unwrap(),
        Some(serde_json::json!({"seq": 1}))
    );
    // Consumed — a following call sees nothing.
    assert_eq!(ctx.try_wait_for_signal("event").unwrap(), None);
}

#[test]
fn try_receive_signal_emits_no_commands() {
    // The non-blocking drain must NEVER push a WaitForSignal command (or
    // any command) — proving it can never suspend the workflow.
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), vec![started_event()]);
    let got: Option<Value> = ctx.try_receive_signal("event").unwrap();
    assert_eq!(got, None);
    assert!(
        ctx.drain_commands().is_empty(),
        "try_receive_signal must not emit any command"
    );

    // Same for drain_signals over an empty buffer.
    let drained = ctx.drain_signals_raw("event").unwrap();
    assert_eq!(drained, [] as [serde_json::Value; 0]);
    assert!(
        ctx.drain_commands().is_empty(),
        "drain_signals must not emit any command"
    );
}

#[test]
fn drain_then_wait_for_signal_no_double_delivery() {
    // A pull-based match_signal (via wait_for_signal's fast path) must not
    // re-see an event a prior drain already consumed.
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "event".into(),
            payload: serde_json::json!({"seq": 1}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let drained = ctx.drain_signals_raw("event").unwrap();
    assert_eq!(drained, vec![serde_json::json!({"seq": 1})]);

    // The pull path now sees nothing recorded → it would suspend live.
    // We assert the matcher-level effect: no buffered signal remains.
    assert_eq!(ctx.try_wait_for_signal("event").unwrap(), None);
}

#[test]
fn drain_skips_race_reserved_signal() {
    // A signal reserved for an open signal-or-deadline race (issue #476)
    // must not be drained out from under the race.
    let timer_id = "__signal_timeout:1:approval";
    let events = vec![
        started_event(),
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new(timer_id),
            duration_secs: 300,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new(timer_id),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    assert!(
        ctx.drain_signals_raw("approval").unwrap().is_empty(),
        "the racing signal must not be drained"
    );
    assert_eq!(ctx.try_wait_for_signal("approval").unwrap(), None);
}

#[test]
fn drain_and_push_handler_first_claim_wins() {
    // A push handler and a drain consume from one buffered-signal pool.
    // The first to run, in code-execution order, claims the event. The
    // other sees nothing for that occurrence, so nothing is delivered twice.
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "event".into(),
            payload: serde_json::json!({"seq": 1}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    // The drain runs first and claims the event.
    let drained = ctx.drain_signals_raw("event").unwrap();
    assert_eq!(drained, vec![serde_json::json!({"seq": 1})]);

    // A push handler registered afterwards sees nothing for that event.
    let received: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(vec![]));
    let received_clone = received.clone();
    ctx.register_signal_handler_raw("event", move |payload: Value| {
        received_clone.lock().unwrap().push(payload);
    });
    ctx.flush_pending_signal_handlers();
    assert!(
        received.lock().unwrap().is_empty(),
        "a drain that already claimed the event leaves nothing for a push handler"
    );
}

#[test]
fn push_handler_first_claim_leaves_nothing_for_a_later_drain() {
    // The reverse of `drain_and_push_handler_first_claim_wins`. A push
    // handler that claimed the event via dispatch leaves nothing for a
    // later drain.
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "event".into(),
            payload: serde_json::json!({"seq": 1}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    // The push handler runs first and claims the event.
    let received: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(vec![]));
    let received_clone = received.clone();
    ctx.register_signal_handler_raw("event", move |payload: Value| {
        received_clone.lock().unwrap().push(payload);
    });
    ctx.flush_pending_signal_handlers();
    assert_eq!(
        *received.lock().unwrap(),
        vec![serde_json::json!({"seq": 1})],
        "the push handler must receive the signal"
    );

    // A drain afterwards sees nothing — the handler already claimed it.
    assert!(
        ctx.drain_signals_raw("event").unwrap().is_empty(),
        "a push handler that already claimed the event leaves nothing for a drain"
    );
}

#[tokio::test]
async fn signal_after_a_drain_is_observable_by_a_subsequent_drain() {
    // AC6b: an early drain cannot see a signal recorded AFTER an activity
    // the workflow has not reached. A SUBSEQUENT drain sees it once the
    // workflow's own code moves the cursor past that activity.
    let activity_id = ActivityExecId::new();
    let events = vec![
        started_event(),
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("sent"),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "event".into(),
            payload: serde_json::json!({"seq": 1}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    // First drain: the signal sits behind an unconsumed activity → invisible.
    assert!(
        ctx.drain_signals_raw("event").unwrap().is_empty(),
        "a signal behind an unconsumed activity is not observable to an early drain"
    );

    // The workflow's own code replays the activity, advancing the cursor.
    let result = ctx
        .execute_activity_raw("send_email", Value::Null, "default")
        .await;
    assert_eq!(result.unwrap(), serde_json::json!("sent"));

    // Subsequent drain: the now-reachable signal is returned.
    assert_eq!(
        ctx.drain_signals_raw("event").unwrap(),
        vec![serde_json::json!({"seq": 1})],
        "a signal after the drain point is observable by a subsequent drain"
    );
}

#[test]
fn workflow_context_history_event_count_reports_loaded_history() {
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "poll_for_work".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!({"work": false}),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    assert_eq!(ctx.history_event_count(), 3);
    assert!(
        ctx.is_replaying(),
        "counting history must not advance replay"
    );
}

/// A replay context with `extra` marker events after the start event.
/// The cursor starts at the first event.
fn ctx_with_extra_events(extra: usize, threshold: u64) -> WorkflowContext {
    let mut events = vec![WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }];
    events.extend((0..extra).map(|n| WorkflowEvent::MarkerRecorded {
        name: "poll-cycle".into(),
        details: serde_json::json!({ "n": n }),
    }));
    WorkflowContext::for_replay_with_state_and_history_policy(
        ExecutionId::new(),
        events,
        empty_shared_state(),
        WorkflowHistoryPolicy::default().with_continue_as_new_threshold(threshold),
    )
}

fn next_side_effect() -> WorkflowEvent {
    WorkflowEvent::SideEffectRecorded {
        kind: crate::event::SideEffectKind::Custom,
        name: Some("next".to_string()),
        value: serde_json::json!(7),
    }
}

fn continue_decision(value: bool) -> WorkflowEvent {
    WorkflowEvent::SideEffectRecorded {
        kind: crate::event::SideEffectKind::Custom,
        name: Some(crate::replay::CONTINUE_AS_NEW_SIDE_EFFECT_NAME.to_string()),
        value: serde_json::json!(value),
    }
}

#[test]
fn should_continue_as_new_records_a_live_true_decision() {
    let ctx = ctx_with_extra_events(0, 0);
    assert_eq!(ctx.history_event_count(), 1);
    assert!(ctx.should_continue_as_new());
    let cmds = ctx.drain_commands();
    assert!(
        matches!(
            cmds.as_slice(),
            [WorkflowCommand::RecordSideEffect {
                kind: crate::event::SideEffectKind::Custom,
                name: Some(name),
                value,
            }] if name == crate::replay::CONTINUE_AS_NEW_SIDE_EFFECT_NAME
                && value == &serde_json::json!(true)
        ),
        "a live true decision records one side effect, got {cmds:?}"
    );
}

#[test]
fn should_continue_as_new_reads_a_legacy_checkpoint_after_the_deadline_probe() {
    // A history from before #2080 with an execution timeout holds the
    // deadline clock read, then the checkpoint.
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let ctx = deadline_ctx(
        t0,
        vec![
            recorded_now(t0),
            WorkflowEvent::WorkflowContinuedAsNew {
                new_exec_id: ExecutionId::new(),
                input: Value::Null,
                new_workflow_type: None,
            },
        ],
        Some(jiff::SignedDuration::from_secs(30)),
    );
    assert!(ctx.should_continue_as_new());
    assert!(ctx.drain_commands().is_empty());
}

#[test]
fn should_continue_as_new_replays_the_decision_before_the_deadline_probe() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let ctx = deadline_ctx(
        t0,
        vec![
            continue_decision(true),
            recorded_now(t0),
            next_side_effect(),
        ],
        Some(jiff::SignedDuration::from_secs(30)),
    );
    assert!(ctx.should_continue_as_new());
    assert!(ctx.drain_commands().is_empty());
    assert_eq!(ctx.side_effect("next", || 0).unwrap(), 7);
}

#[test]
fn should_continue_as_new_dispatches_signal_handlers_like_history_event_count() {
    // Both calls pass through `match_history`, so a signal at the cursor
    // reaches its handler at the same point as before issue #2080.
    let dispatched = |call: fn(&WorkflowContext)| {
        let events = vec![
            WorkflowEvent::WorkflowStarted {
                input: Value::Null,
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::SignalReceived {
                signal_name: "cancel".into(),
                payload: serde_json::json!(1),
            },
            next_side_effect(),
        ];
        let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
        let received: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(vec![]));
        let sink = received.clone();
        ctx.register_signal_handler_raw("cancel", move |payload: Value| {
            sink.lock().unwrap().push(payload);
        });
        call(&ctx);
        let count = received.lock().unwrap().len();
        assert_eq!(ctx.side_effect("next", || 0).unwrap(), 7);
        count
    };
    let old = dispatched(|ctx| {
        let _ = ctx.history_event_count();
    });
    let new = dispatched(|ctx| {
        assert!(!ctx.should_continue_as_new());
    });
    assert_eq!(new, old, "the dispatch point must not move");
}

#[test]
fn should_continue_as_new_keeps_false_positions_apart_across_signals() {
    // A signal-driven loop calls the method between signals, with no other
    // command in between. Each call owns its own decision (issue #2080).
    let signal = |n: i64| WorkflowEvent::SignalReceived {
        signal_name: "op".into(),
        payload: serde_json::json!(n),
    };
    let ctx = deadline_ctx_with_policy(
        Timestamp::now(),
        vec![
            continue_decision(false),
            signal(1),
            continue_decision(false),
            signal(2),
            continue_decision(true),
        ],
        None,
        WorkflowHistoryPolicy::default(),
    );
    assert!(!ctx.should_continue_as_new());
    assert!(!ctx.should_continue_as_new());
    assert!(ctx.should_continue_as_new());
    assert!(ctx.drain_commands().is_empty());
}

#[test]
fn should_continue_as_new_records_a_live_false_decision() {
    let ctx = WorkflowContext::new_test();
    assert!(!ctx.should_continue_as_new());
    let cmds = ctx.drain_commands();
    assert!(
        matches!(
            cmds.as_slice(),
            [WorkflowCommand::RecordSideEffect {
                kind: crate::event::SideEffectKind::Custom,
                name: Some(name),
                value,
            }] if name == crate::replay::CONTINUE_AS_NEW_SIDE_EFFECT_NAME
                && value == &serde_json::json!(false)
        ),
        "a live false decision records one side effect, got {cmds:?}"
    );
}

#[test]
fn should_continue_as_new_reads_a_recorded_false_as_false() {
    let ctx = deadline_ctx_with_policy(
        Timestamp::now(),
        vec![continue_decision(false), next_side_effect()],
        None,
        WorkflowHistoryPolicy::default(),
    );
    assert!(!ctx.should_continue_as_new());
    assert_eq!(ctx.side_effect("next", || 0).unwrap(), 7);
}

#[test]
fn should_continue_as_new_ignores_history_that_grows_after_the_call() {
    // Three events are loaded and the threshold is two. The cursor is
    // still inside the history, so the live answer was false (issue #2080).
    let ctx = ctx_with_extra_events(2, 2);
    assert_eq!(ctx.history_event_count(), 3);
    assert!(!ctx.should_continue_as_new());
    assert!(ctx.drain_commands().is_empty());
}

#[test]
fn should_continue_as_new_replays_a_recorded_true_decision() {
    let ctx = deadline_ctx_with_policy(
        Timestamp::now(),
        vec![continue_decision(true), next_side_effect()],
        None,
        WorkflowHistoryPolicy::default(),
    );
    assert!(ctx.should_continue_as_new());
    assert!(ctx.drain_commands().is_empty());
    // The decision event is consumed. The next side effect still matches.
    assert_eq!(ctx.side_effect("next", || 0).unwrap(), 7);
}

#[test]
fn should_continue_as_new_reads_a_legacy_checkpoint_as_true() {
    // A history that predates the decision event ends in the checkpoint.
    let ctx = deadline_ctx_with_policy(
        Timestamp::now(),
        vec![WorkflowEvent::WorkflowContinuedAsNew {
            new_exec_id: ExecutionId::new(),
            input: Value::Null,
            new_workflow_type: None,
        }],
        None,
        WorkflowHistoryPolicy::default(),
    );
    assert!(ctx.should_continue_as_new());
    assert!(ctx.drain_commands().is_empty());
}

#[test]
fn workflow_context_should_continue_as_new_is_false_at_threshold_boundary() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "poll-cycle".into(),
            details: serde_json::json!({"n": 1}),
        },
    ];
    let policy = WorkflowHistoryPolicy::default().with_continue_as_new_threshold(2);

    let ctx = WorkflowContext::for_replay_with_state_and_history_policy(
        ExecutionId::new(),
        events,
        empty_shared_state(),
        policy,
    );

    assert_eq!(ctx.history_event_count(), 2);
    assert!(!ctx.should_continue_as_new());
}

// ── Deadline-aware continue-as-new (issue #772) ─────────────────────────

/// Build a replay context whose first event carries `t0` as the
/// `WorkflowStarted` timestamp, plus any extra events (e.g. a recorded
/// `SideEffectRecorded{Now}` for `system_now`).
fn deadline_ctx(
    t0: Timestamp,
    extra: Vec<WorkflowEvent>,
    execution_timeout: Option<jiff::SignedDuration>,
) -> WorkflowContext {
    let mut events = vec![WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: t0,
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }];
    events.extend(extra);
    WorkflowContext::for_replay(ExecutionId::new(), events)
        .with_execution_timeout(execution_timeout)
}

/// Like [`deadline_ctx`] but with a caller-supplied history policy so tests
/// can vary the deadline fraction (issue #772 Finding 3/4).
fn deadline_ctx_with_policy(
    t0: Timestamp,
    extra: Vec<WorkflowEvent>,
    execution_timeout: Option<jiff::SignedDuration>,
    policy: WorkflowHistoryPolicy,
) -> WorkflowContext {
    let mut events = vec![WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: t0,
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }];
    events.extend(extra);
    WorkflowContext::for_replay_with_state_and_history_policy(
        ExecutionId::new(),
        events,
        empty_shared_state(),
        policy,
    )
    .with_execution_timeout(execution_timeout)
}

/// A recorded deadline-probe clock read at the given wall-clock instant —
/// recorded under the reserved probe name so the tolerant matcher consumes
/// it (issue #772).
fn recorded_now(instant: Timestamp) -> WorkflowEvent {
    WorkflowEvent::SideEffectRecorded {
        kind: crate::event::SideEffectKind::Now,
        name: Some(crate::replay::DEADLINE_PROBE_SIDE_EFFECT_NAME.to_string()),
        value: serde_json::json!(instant.as_millisecond()),
    }
}

/// A recorded author-side `system_now()` capture (`name: None`) at `instant`.
/// The PUBLIC [`system_now`](WorkflowContext::system_now) /
/// [`time_until_deadline`](WorkflowContext::time_until_deadline) accessors
/// match this shape strictly. The tolerant deadline probe (issue #772)
/// does not.
fn recorded_user_now(instant: Timestamp) -> WorkflowEvent {
    WorkflowEvent::SideEffectRecorded {
        kind: crate::event::SideEffectKind::Now,
        name: None,
        value: serde_json::json!(instant.as_millisecond()),
    }
}

#[test]
fn deadline_returns_start_plus_timeout() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let ctx = deadline_ctx(t0, vec![], Some(jiff::SignedDuration::from_secs(30)));
    assert_eq!(
        ctx.deadline(),
        Some(t0 + jiff::SignedDuration::from_secs(30))
    );
}

#[test]
fn deadline_is_none_without_timeout() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let ctx = deadline_ctx(t0, vec![], None);
    assert_eq!(ctx.deadline(), None);
}

/// Issue #772: the PUBLIC `ctx.deadline()` is the replay-STABLE *nominal*
/// deadline `start + execution_timeout`. It must NEVER return the mutable
/// `deadline_at` column, which pause/resume (#383) and redrive shift
/// forward. Author code may branch on `deadline()` or embed it in an
/// activity/child input. So it must be identical on every replay cycle,
/// even after a resume shifts `deadline_at`. The *internal*
/// continue-as-new budget check reads the live shifted value instead (see
/// `should_continue_as_new_uses_live_effective_deadline_not_nominal`).
#[test]
fn deadline_public_accessor_is_nominal_not_shifted_deadline_at() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let timeout = jiff::SignedDuration::from_secs(30);
    // A resume shift of +120s pushes the row's `deadline_at` past start+timeout.
    let shift = jiff::SignedDuration::from_secs(120);
    let shifted = t0 + timeout + shift;
    let ctx = deadline_ctx(t0, vec![], Some(timeout)).with_deadline(Some(shifted));
    assert_eq!(
        ctx.deadline(),
        Some(t0 + timeout),
        "public deadline() must be the replay-stable nominal start+timeout"
    );
    assert_ne!(
        ctx.deadline(),
        Some(shifted),
        "public deadline() must NOT reflect the mutable (resume-shifted) deadline_at"
    );
}

/// Issue #772: backward-compat fallback. The replayer and test-env paths
/// carry only the timeout, not an absolute deadline. There
/// `ctx.deadline()` falls back to `start + execution_timeout`, as before.
#[test]
fn deadline_falls_back_to_start_plus_timeout_without_absolute() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let timeout = jiff::SignedDuration::from_secs(30);
    // Explicit None threaded — must behave identically to not threading.
    let ctx = deadline_ctx(t0, vec![], Some(timeout)).with_deadline(None);
    assert_eq!(ctx.deadline(), Some(t0 + timeout));
}

/// Issue #772: the *internal* deadline branch of
/// `should_continue_as_new()` reads the live *effective* (shifted) deadline,
/// not the public nominal. A recorded clock read at t0+25s trips against
/// the nominal 30s deadline (25/30 = 0.83 ≥ 0.8). It must NOT trip when a
/// long pause has shifted the row's `deadline_at` an hour into the future.
/// The run is then nowhere near its fraction of the effective deadline.
#[test]
fn should_continue_as_new_reads_shifted_deadline_not_stale_start_plus_timeout() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let timeout = jiff::SignedDuration::from_secs(30);
    let clock = t0 + jiff::SignedDuration::from_secs(25);
    let shifted = t0 + timeout + jiff::SignedDuration::from_hours(1);
    let ctx =
        deadline_ctx(t0, vec![recorded_now(clock)], Some(timeout)).with_deadline(Some(shifted));
    // The public accessor stays nominal ...
    assert_eq!(ctx.deadline(), Some(t0 + timeout));
    // ... but the internal budget check uses the live shifted deadline.
    assert!(
        !ctx.should_continue_as_new(),
        "must not trip: the effective (shifted) deadline is far in the future, \
             even though 25s/30s of the raw budget looks consumed"
    );
}

/// Issue #772: the internal continue-as-new budget check uses the
/// LIVE effective deadline, not the public nominal. The nominal
/// `start + execution_timeout` can already be in the PAST (nominal fraction
/// ≥ 1.0) while a long pause shifted the row's `deadline_at` well into the
/// FUTURE. Then `should_continue_as_new()` must return FALSE. The run is not
/// near its real (shifted) deadline, so it must not continue-as-new
/// immediately on resume.
#[test]
fn should_continue_as_new_uses_live_effective_deadline_not_nominal() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let timeout = jiff::SignedDuration::from_secs(30);
    // Recorded clock is PAST the nominal deadline (t0+30s): nominal fraction
    // is > 1.0, so a nominal-based check would trip.
    let clock = t0 + jiff::SignedDuration::from_secs(40);
    // But the effective deadline was shifted an hour into the future.
    let shifted = t0 + timeout + jiff::SignedDuration::from_hours(1);

    // Control: WITHOUT a threaded deadline_at, the effective deadline IS
    // the (past) nominal, so the check DOES trip. So the live read is the
    // only difference.
    let nominal_ctx = deadline_ctx(t0, vec![recorded_now(clock)], Some(timeout));
    assert!(
        nominal_ctx.should_continue_as_new(),
        "control: a past nominal deadline must trip when no deadline_at is threaded"
    );

    // With the shifted deadline_at threaded, the live budget check sees a
    // future deadline and must NOT trip (no premature continue-as-new).
    let live_ctx =
        deadline_ctx(t0, vec![recorded_now(clock)], Some(timeout)).with_deadline(Some(shifted));
    assert!(
        !live_ctx.should_continue_as_new(),
        "must not trip: the live effective deadline is far in the future \
             even though the nominal budget is fully consumed"
    );
}

/// Issue #772: a declarative `#[update]` handler on a workflow with an
/// `execution_timeout` must observe `ctx.deadline()` == `Some(..)`, not
/// `None`. `new_for_handler` inits the deadline fields to `None`. So
/// `register_declarative_update_handler` must thread the parent's
/// `execution_timeout`/`deadline_at` into the handler context. The
/// workflow body and query handlers already see them. Update handlers
/// were the missed path.
#[tokio::test]
async fn update_handler_inherits_parent_deadline() {
    // `UpdateHandlerFn` takes the ctx `Arc` by value; the signature is fixed.
    #[allow(clippy::needless_pass_by_value)]
    fn probe_handler(
        ctx: std::sync::Arc<WorkflowContext>,
        _input: Value,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send>> {
        let has_deadline = ctx.deadline().is_some();
        Box::pin(async move { Ok(serde_json::json!(has_deadline)) })
    }

    let info = crate::info::UpdateHandlerInfo {
        name: "probe",
        workflow: "wf",
        module: "test",
        input_type_hint: "",
        output_type_hint: "bool",
        has_validator: false,
        handler: probe_handler,
        validator: None,
        mcp: false,
        description: None,
        arg_schema: None,
        response_schema: None,
    };

    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let parent = deadline_ctx(t0, vec![], Some(jiff::SignedDuration::from_secs(30)));
    // Sanity: the parent workflow context itself sees the deadline.
    assert_eq!(
        parent.deadline(),
        Some(t0 + jiff::SignedDuration::from_secs(30))
    );

    parent.register_declarative_update_handler(&info);
    let fut = parent
        .invoke_update("probe", Value::Null)
        .expect("handler registered");
    let result = fut.await;
    assert_eq!(
        result,
        Ok(serde_json::json!(true)),
        "a declarative update handler must inherit the parent's execution_timeout \
             so ctx.deadline() returns Some(..)"
    );
}

/// Issue #772: the update-handler context also gets the resume-shifted
/// absolute `deadline_at`. So the handler of a paused or redriven run sees
/// the live deadline that the workflow body's budget check reads.
#[tokio::test]
async fn update_handler_inherits_parent_shifted_deadline_at() {
    #[allow(clippy::needless_pass_by_value)]
    fn deadline_at_handler(
        ctx: std::sync::Arc<WorkflowContext>,
        _input: Value,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send>> {
        // The public accessor is the nominal deadline; return its millis so
        // the test can assert the handler inherited execution_timeout.
        let nominal = ctx.deadline().map(jiff::Timestamp::as_millisecond);
        Box::pin(async move { Ok(serde_json::json!(nominal)) })
    }

    let info = crate::info::UpdateHandlerInfo {
        name: "deadline_at",
        workflow: "wf",
        module: "test",
        input_type_hint: "",
        output_type_hint: "i64",
        has_validator: false,
        handler: deadline_at_handler,
        validator: None,
        mcp: false,
        description: None,
        arg_schema: None,
        response_schema: None,
    };

    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let timeout = jiff::SignedDuration::from_secs(30);
    let shifted = t0 + timeout + jiff::SignedDuration::from_hours(1);
    let parent = deadline_ctx(t0, vec![], Some(timeout)).with_deadline(Some(shifted));

    parent.register_declarative_update_handler(&info);
    let fut = parent
        .invoke_update("deadline_at", Value::Null)
        .expect("handler registered");
    let result = fut.await;
    assert_eq!(
        result,
        Ok(serde_json::json!((t0 + timeout).as_millisecond())),
        "the update handler must inherit execution_timeout (nominal deadline present)"
    );
}

/// Issue #698: a declarative `#[update]` handler invoked on a child run
/// must observe the spawning parent via `ctx.info().parent_execution_id`.
/// `new_for_handler` inits it to `None`. So
/// `register_declarative_update_handler` and the `invoke_update` fallback
/// must thread the parent's `parent_execution_id` into the handler
/// context. This is the same class as the
/// `execution_timeout`/`deadline_at` threading in the tests before it.
#[tokio::test]
async fn update_handler_inherits_parent_execution_id() {
    #[allow(clippy::needless_pass_by_value)]
    fn parent_probe_handler(
        ctx: std::sync::Arc<WorkflowContext>,
        _input: Value,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send>> {
        // The handler reads the parent id via the exact accessor issue #698
        // exposes to author code.
        let parent = ctx.info().parent_execution_id.map(|p| p.to_string());
        Box::pin(async move { Ok(serde_json::json!(parent)) })
    }

    let info = crate::info::UpdateHandlerInfo {
        name: "parent_probe",
        workflow: "wf",
        module: "test",
        input_type_hint: "",
        output_type_hint: "string",
        has_validator: false,
        handler: parent_probe_handler,
        validator: None,
        mcp: false,
        description: None,
        arg_schema: None,
        response_schema: None,
    };

    let parent_id = ExecutionId::new();
    let child_ctx = WorkflowContext::for_replay(ExecutionId::new(), vec![started_event()])
        .with_parent_execution_id(Some(parent_id));
    // Sanity: the child workflow context itself reports the parent.
    assert_eq!(child_ctx.info().parent_execution_id, Some(parent_id));

    child_ctx.register_declarative_update_handler(&info);
    let fut = child_ctx
        .invoke_update("parent_probe", Value::Null)
        .expect("handler registered");
    let result = fut.await;
    assert_eq!(
        result,
        Ok(serde_json::json!(parent_id.to_string())),
        "a declarative update handler must inherit the spawning parent's execution id \
             so ctx.info().parent_execution_id is Some(parent) inside the handler"
    );
}

/// Issue #2082: a declarative update handler sees the start source of its run.
#[tokio::test]
async fn update_handler_inherits_start_provenance() {
    #[allow(clippy::needless_pass_by_value)]
    fn source_probe_handler(
        ctx: std::sync::Arc<WorkflowContext>,
        _input: Value,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send>> {
        let source = ctx.info().start_source.as_str();
        Box::pin(async move { Ok(serde_json::json!(source)) })
    }

    let info = crate::info::UpdateHandlerInfo {
        name: "source_probe",
        workflow: "wf",
        module: "test",
        input_type_hint: "",
        output_type_hint: "string",
        has_validator: false,
        handler: source_probe_handler,
        validator: None,
        mcp: false,
        description: None,
        arg_schema: None,
        response_schema: None,
    };

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), vec![started_event()])
        .with_start_provenance(StartProvenance::fresh(StartSource::SignalWithStart));
    ctx.register_declarative_update_handler(&info);
    let result = ctx
        .invoke_update("source_probe", Value::Null)
        .expect("handler registered")
        .await;
    assert_eq!(result, Ok(serde_json::json!("signal_with_start")));
}

/// The writable shards of the router that an update handler resolves a
/// child placement with, or `null` for no router.
#[allow(clippy::needless_pass_by_value)]
fn router_probe_handler(
    ctx: std::sync::Arc<WorkflowContext>,
    _input: Value,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, String>> + Send>> {
    let shards = ctx.resolved_placement_router().map(|router| {
        router
            .writable_shards()
            .iter()
            .map(|shard| shard.as_i32())
            .collect::<Vec<_>>()
    });
    Box::pin(async move { Ok(serde_json::json!(shards)) })
}

fn router_probe_info() -> crate::info::UpdateHandlerInfo {
    crate::info::UpdateHandlerInfo {
        name: "router_probe",
        workflow: "wf",
        module: "test",
        input_type_hint: "",
        output_type_hint: "",
        has_validator: false,
        handler: router_probe_handler,
        validator: None,
        mcp: false,
        description: None,
        arg_schema: None,
        response_schema: None,
    }
}

fn two_shard_router() -> ShardRouter {
    ShardRouter::new(
        vec![ShardId::new(0), ShardId::new(1)],
        vec![ShardId::new(0), ShardId::new(1)],
        ShardId::new(0),
    )
}

/// An update handler resolves a child placement with the router that its
/// context threads.
#[tokio::test]
async fn an_update_handler_keeps_the_threaded_placement_router() {
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), vec![started_event()])
        .with_placement_router(Some(two_shard_router()));
    ctx.register_declarative_update_handler(&router_probe_info());
    let result = ctx
        .invoke_update("router_probe", Value::Null)
        .expect("handler registered")
        .await;
    assert_eq!(result, Ok(serde_json::json!([0, 1])));
}

/// An update handler also keeps a router that `with_shard_router` threads.
/// It does not read the process router, which can be another topology.
#[tokio::test]
async fn an_update_handler_keeps_the_explicit_shard_router() {
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), vec![started_event()])
        .with_shard_router(two_shard_router());
    ctx.register_declarative_update_handler(&router_probe_info());
    let result = ctx
        .invoke_update("router_probe", Value::Null)
        .expect("handler registered")
        .await;
    assert_eq!(result, Ok(serde_json::json!([0, 1])));
}

/// The fallback path of `invoke_update` keeps the threaded router too.
#[tokio::test]
async fn the_declarative_update_fallback_keeps_the_threaded_router() {
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), vec![started_event()])
        .with_placement_router(Some(two_shard_router()));
    ctx.declarative_updates
        .lock()
        .expect("declarative_updates lock poisoned")
        .insert("router_probe".to_string(), router_probe_handler);
    let result = ctx
        .invoke_update("router_probe", Value::Null)
        .expect("handler stored")
        .await;
    assert_eq!(result, Ok(serde_json::json!([0, 1])));
}

#[test]
fn time_until_deadline_uses_recorded_clock() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let clock = t0 + jiff::SignedDuration::from_secs(10);
    // execution_timeout = 30s, recorded clock = t0+10s ⇒ 20s remaining.
    // `time_until_deadline()` reads the PUBLIC (strict) `system_now()`, so
    // the recorded clock must be a bare user `Now` (`name: None`), not the
    // deadline probe's sentinel-named read (issue #772).
    let ctx = deadline_ctx(
        t0,
        vec![recorded_user_now(clock)],
        Some(jiff::SignedDuration::from_secs(30)),
    );
    assert_eq!(
        ctx.time_until_deadline(),
        Some(jiff::SignedDuration::from_secs(20))
    );
}

#[test]
fn time_until_deadline_is_none_without_deadline() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    // No execution_timeout: time_until_deadline must be None AND must not
    // consult (or record) the wall clock.
    let ctx = deadline_ctx(t0, vec![], None);
    assert_eq!(ctx.time_until_deadline(), None);
    assert!(
        ctx.drain_commands().is_empty(),
        "no side-effect command must be recorded when there is no deadline"
    );
}

#[test]
fn should_continue_as_new_trips_on_deadline_fraction() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    // 25s of a 30s budget consumed (0.83 ≥ 0.8) ⇒ trips, even though the
    // event count is far under the soft threshold.
    let clock = t0 + jiff::SignedDuration::from_secs(25);
    let ctx = deadline_ctx(
        t0,
        vec![recorded_now(clock)],
        Some(jiff::SignedDuration::from_secs(30)),
    );
    assert!(ctx.history_event_count() < 10_000);
    assert!(ctx.should_continue_as_new());
}

#[test]
fn should_continue_as_new_not_yet_before_fraction() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    // Only 10s of a 30s budget consumed (0.33 < 0.8) ⇒ does not trip.
    let clock = t0 + jiff::SignedDuration::from_secs(10);
    let ctx = deadline_ctx(
        t0,
        vec![recorded_now(clock)],
        Some(jiff::SignedDuration::from_secs(30)),
    );
    assert!(!ctx.should_continue_as_new());
}

#[test]
fn should_continue_as_new_no_timeout_records_no_deadline_event() {
    // A workflow with no execution_timeout records no deadline clock read.
    // It records only the history-size decision.
    let ctx = WorkflowContext::new_test();
    assert!(!ctx.should_continue_as_new());
    let cmds = ctx.drain_commands();
    assert!(
        cmds.iter().all(|c| !matches!(
            c,
            WorkflowCommand::RecordSideEffect {
                kind: crate::event::SideEffectKind::Now,
                ..
            }
        )),
        "no deadline clock read without a deadline, got {cmds:?}"
    );
}

#[test]
fn should_continue_as_new_still_trips_on_history_count() {
    // The event-count trigger fires at the frontier, independent of the
    // deadline path (no execution_timeout here).
    assert!(ctx_with_extra_events(0, 0).should_continue_as_new());
}

#[test]
fn workflow_history_policy_deadline_fraction_default_and_clamp() {
    let default = WorkflowHistoryPolicy::default();
    assert!(
        (default.continue_as_new_deadline_fraction() - DEFAULT_CONTINUE_AS_NEW_DEADLINE_FRACTION)
            .abs()
            < f64::EPSILON
    );

    // Clamped to [0.0, 1.0].
    let over = WorkflowHistoryPolicy::default().with_continue_as_new_deadline_fraction(1.5);
    assert!((over.continue_as_new_deadline_fraction() - 1.0).abs() < f64::EPSILON);
    let under = WorkflowHistoryPolicy::default().with_continue_as_new_deadline_fraction(-0.5);
    assert!(under.continue_as_new_deadline_fraction().abs() < f64::EPSILON);
    let mid = WorkflowHistoryPolicy::default().with_continue_as_new_deadline_fraction(0.6);
    assert!((mid.continue_as_new_deadline_fraction() - 0.6).abs() < f64::EPSILON);
}

// ── Default history caps (issue #1804) ──────────────────────────────────

#[test]
fn workflow_history_policy_ships_default_hard_caps() {
    let policy = WorkflowHistoryPolicy::default();
    assert_eq!(DEFAULT_HISTORY_EVENT_HARD_CAP, 50_000);
    assert_eq!(DEFAULT_HISTORY_BYTE_HARD_CAP, 50 * 1024 * 1024);
    assert_eq!(
        policy.event_hard_cap(),
        Some(DEFAULT_HISTORY_EVENT_HARD_CAP)
    );
    assert_eq!(policy.byte_hard_cap(), Some(DEFAULT_HISTORY_BYTE_HARD_CAP));
}

#[test]
fn workflow_history_policy_default_warning_lands_at_10240_events() {
    // 50,000 * 0.2048 = 10,240: the default soft threshold.
    let policy = WorkflowHistoryPolicy::default();
    assert_eq!(policy.history_bloat_warn_threshold(), Some(10_240));
    assert_eq!(
        policy
            .without_event_hard_cap()
            .history_bloat_warn_threshold(),
        None
    );
    assert_eq!(
        policy
            .with_history_bloat_warn_fraction(0.0)
            .history_bloat_warn_threshold(),
        None
    );
}

#[test]
fn workflow_history_policy_caps_accept_unlimited() {
    let policy = WorkflowHistoryPolicy::default()
        .without_event_hard_cap()
        .without_byte_hard_cap();
    assert_eq!(policy.event_hard_cap(), None);
    assert_eq!(policy.byte_hard_cap(), None);

    let capped = policy.with_event_hard_cap(7).with_byte_hard_cap(9);
    assert_eq!(capped.event_hard_cap(), Some(7));
    assert_eq!(capped.byte_hard_cap(), Some(9));
}

// ── Operator early-warning for history bloat (issue #704) ────────────────

#[test]
fn workflow_history_policy_bloat_warn_fraction_default_and_clamp() {
    let default = WorkflowHistoryPolicy::default();
    assert!(
        (default.history_bloat_warn_fraction() - DEFAULT_HISTORY_BLOAT_WARN_FRACTION).abs()
            < f64::EPSILON
    );

    // Clamped to [0.0, MAX_HISTORY_BLOAT_WARN_FRACTION] -- deliberately
    // NOT the full [0.0, 1.0] `continue_as_new_deadline_fraction` uses;
    // see MAX_HISTORY_BLOAT_WARN_FRACTION's doc comment (PR #1139 P2).
    let over = WorkflowHistoryPolicy::default().with_history_bloat_warn_fraction(1.5);
    assert!(
        (over.history_bloat_warn_fraction() - MAX_HISTORY_BLOAT_WARN_FRACTION).abs() < f64::EPSILON
    );
    assert!(over.history_bloat_warn_fraction() < 1.0);
    // Exactly 1.0 must ALSO clamp down -- it is the specific value that
    // silently disables the signal if let through (see the constant's
    // doc comment).
    let exactly_one = WorkflowHistoryPolicy::default().with_history_bloat_warn_fraction(1.0);
    assert!(exactly_one.history_bloat_warn_fraction() < 1.0);
    let under = WorkflowHistoryPolicy::default().with_history_bloat_warn_fraction(-0.5);
    assert!(under.history_bloat_warn_fraction().abs() < f64::EPSILON);
    let mid = WorkflowHistoryPolicy::default().with_history_bloat_warn_fraction(0.5);
    assert!((mid.history_bloat_warn_fraction() - 0.5).abs() < f64::EPSILON);

    // 0.0 is a valid value that means "disabled" (AC4). The crossing
    // detection, tested separately, treats it as a no-op, not a threshold
    // of zero events.
    let disabled = WorkflowHistoryPolicy::default().with_history_bloat_warn_fraction(0.0);
    assert!(disabled.history_bloat_warn_fraction().abs() < f64::EPSILON);
}

/// PR #1139 review: `f64::clamp` leaves `NAN` untouched, because both of
/// its internal comparisons against `NAN` are `false`. So the code must
/// normalize a `NAN` input explicitly. Otherwise a stored `NAN` fraction
/// makes the `(cap as f64 * NAN) as u64` cast in
/// `history_bloat_threshold_crossed` give `0`. That trips the soft
/// threshold on the first suspended cycle of every execution, whatever
/// its history size.
#[test]
fn workflow_history_policy_bloat_warn_fraction_normalizes_nan() {
    let nan_input = WorkflowHistoryPolicy::default().with_history_bloat_warn_fraction(f64::NAN);
    assert!(
        !nan_input.history_bloat_warn_fraction().is_nan(),
        "a NAN input must never be stored as NAN"
    );
    assert!(
        (nan_input.history_bloat_warn_fraction() - DEFAULT_HISTORY_BLOAT_WARN_FRACTION).abs()
            < f64::EPSILON,
        "a NAN input must normalize to the documented default, not to 0.0 \
             (which would silently and indistinguishably behave like the \
             intentional \"disabled\" value)"
    );

    // IEEE 754 has multiple NaN bit patterns. `is_nan()` must catch the
    // negative one too, not just the canonical one.
    let neg_nan_input =
        WorkflowHistoryPolicy::default().with_history_bloat_warn_fraction(-f64::NAN);
    assert!(!neg_nan_input.history_bloat_warn_fraction().is_nan());
    assert!(
        (neg_nan_input.history_bloat_warn_fraction() - DEFAULT_HISTORY_BLOAT_WARN_FRACTION).abs()
            < f64::EPSILON
    );
}

// ── Cross-version replay tolerance (issue #772 / #603, Finding 1) ────────

/// An in-flight execution recorded under a pre-#772 binary has NO
/// `SideEffectRecorded{Now}` at the `should_continue_as_new()` call site.
/// The new binary reads the deadline clock there. On resume, the tolerant
/// read sees the non-`Now` recorded event at the cursor and returns
/// `None`, so the deadline branch is off. It must NOT diverge or
/// nd-block, and must NOT record a command. The canonical shape is
/// `should_continue_as_new()` at the top, then `ctx.timer(...)`. So the
/// event at the cursor is a `TimerStarted`.
#[test]
fn deadline_read_tolerates_non_now_cursor_event_no_divergence_no_command() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    // execution_timeout is Some, so the deadline branch IS evaluated. But
    // the cursor holds a TimerStarted, because a pre-#772 history recorded
    // no Now here. So the tolerant read degrades to history-count-only.
    let ctx = deadline_ctx(
        t0,
        vec![WorkflowEvent::TimerStarted {
            timer_id: crate::types::TimerId::new("renewal"),
            duration_secs: 3600,
        }],
        Some(jiff::SignedDuration::from_secs(30)),
    );

    // Deadline branch is off (returns None → false); event count is far
    // under the soft threshold, so the whole call is false.
    assert!(
        !ctx.should_continue_as_new(),
        "pre-#772 history must not trip the deadline branch"
    );
    // No side-effect command recorded (NotRecorded path).
    assert!(
        ctx.drain_commands().is_empty(),
        "tolerant read must not record a command against a recorded non-Now event"
    );
    // Crucially: NO deferred non-determinism error — this is what would
    // nd-block the run under the strict `system_now` path (the pre-fix bug).
    assert!(
        ctx.take_deferred_nd_error().is_none(),
        "the deadline read must not record a non-determinism error against pre-#772 history"
    );
}

/// At the live frontier, with no recorded event left to match, the
/// tolerant deadline read records a fresh `SideEffectRecorded{Now}`, as
/// `system_now()` does. So a NEW execution behaves as strict does. Every
/// later replay of the grown history matches the recorded value.
#[test]
fn deadline_read_records_live_at_frontier() {
    // t0 far in the past + a 30s budget ⇒ the frozen live clock
    // (Timestamp::now()) is well past the deadline, so the branch trips. The key
    // assertion is that exactly one Now side-effect command is recorded.
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let ctx = deadline_ctx(t0, vec![], Some(jiff::SignedDuration::from_secs(30)));

    assert!(
        ctx.should_continue_as_new(),
        "a run past its deadline must trip the deadline branch"
    );
    let cmds = ctx.drain_commands();
    // The history-size decision comes first, then the deadline clock read.
    assert_eq!(
        cmds.len(),
        2,
        "the frontier read must record the decision and one clock read, got {cmds:?}"
    );
    assert!(
        matches!(
            &cmds[0],
            WorkflowCommand::RecordSideEffect {
                kind: crate::event::SideEffectKind::Custom,
                name: Some(name),
                ..
            } if name == crate::replay::CONTINUE_AS_NEW_SIDE_EFFECT_NAME
        ),
        "the first command must be the decision, got {:?}",
        cmds[0]
    );
    assert!(
        matches!(
            &cmds[1],
            WorkflowCommand::RecordSideEffect {
                kind: crate::event::SideEffectKind::Now,
                name: Some(name),
                ..
            } if name == crate::replay::DEADLINE_PROBE_SIDE_EFFECT_NAME
        ),
        "the recorded command must be a sentinel-named Now side-effect, got {:?}",
        cmds[1]
    );
}

// ── Deadline-fraction config effect (issue #772 Finding 3) ──────────────

/// The 0.8 default is load-bearing: at 0.6 of the budget consumed, the
/// deadline branch must NOT trip. A silent default change to 0.5 would flip
/// this to a trip, so this test pins the default boundary's *effect*.
#[test]
fn default_fraction_does_not_trip_at_0_6_consumed() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    // 18s of a 30s budget consumed (0.6). Remaining 12s > (1-0.8)*30 = 6s.
    let clock = t0 + jiff::SignedDuration::from_secs(18);
    let ctx = deadline_ctx(
        t0,
        vec![recorded_now(clock)],
        Some(jiff::SignedDuration::from_secs(30)),
    );
    assert!(
        !ctx.should_continue_as_new(),
        "at 0.6 consumed the DEFAULT 0.8 fraction must not trip"
    );
}

/// The configured fraction actually shifts the boundary: the SAME 0.6-consumed
/// history that does not trip at 0.8 DOES trip at 0.5.
#[test]
fn configured_fraction_shifts_the_boundary() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let clock = t0 + jiff::SignedDuration::from_secs(18); // 0.6 consumed of 30s
    let policy = WorkflowHistoryPolicy::default().with_continue_as_new_deadline_fraction(0.5);
    let ctx = deadline_ctx_with_policy(
        t0,
        vec![recorded_now(clock)],
        Some(jiff::SignedDuration::from_secs(30)),
        policy,
    );
    // Remaining 12s ≤ (1-0.5)*30 = 15s ⇒ trips.
    assert!(
        ctx.should_continue_as_new(),
        "at 0.6 consumed a 0.5 fraction must trip (proving config shifts the boundary)"
    );
}

// ── Edge cases (issue #772 Finding 4) ───────────────────────────────────

/// (a) A clock recorded PAST the deadline (consumed > budget ⇒ negative
/// remaining) still trips at the default fraction.
#[test]
fn deadline_in_the_past_still_trips() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    // 40s consumed of a 30s budget ⇒ deadline already 10s in the past.
    let clock = t0 + jiff::SignedDuration::from_secs(40);
    let ctx = deadline_ctx(
        t0,
        vec![recorded_now(clock)],
        Some(jiff::SignedDuration::from_secs(30)),
    );
    assert!(
        ctx.should_continue_as_new(),
        "a run past its deadline must trip"
    );
}

/// (b) Clamp endpoints: fraction 0.0 trips on any consumption; fraction 1.0
/// only trips once the deadline is reached (remaining ≤ 0).
#[test]
fn fraction_clamp_endpoints_behave() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();

    // fraction 0.0: trips even at 1s consumed of a 30s budget.
    let clock = t0 + jiff::SignedDuration::from_secs(1);
    let ctx0 = deadline_ctx_with_policy(
        t0,
        vec![recorded_now(clock)],
        Some(jiff::SignedDuration::from_secs(30)),
        WorkflowHistoryPolicy::default().with_continue_as_new_deadline_fraction(0.0),
    );
    assert!(
        ctx0.should_continue_as_new(),
        "fraction 0.0 must trip on any consumption"
    );

    // fraction 1.0, 29s consumed of 30s (still 1s remaining): must NOT trip.
    let clock_before = t0 + jiff::SignedDuration::from_secs(29);
    let ctx1_before = deadline_ctx_with_policy(
        t0,
        vec![recorded_now(clock_before)],
        Some(jiff::SignedDuration::from_secs(30)),
        WorkflowHistoryPolicy::default().with_continue_as_new_deadline_fraction(1.0),
    );
    assert!(
        !ctx1_before.should_continue_as_new(),
        "fraction 1.0 must not trip before the deadline is reached"
    );

    // fraction 1.0, exactly at the deadline (remaining 0): trips.
    let clock_at = t0 + jiff::SignedDuration::from_secs(30);
    let ctx1_at = deadline_ctx_with_policy(
        t0,
        vec![recorded_now(clock_at)],
        Some(jiff::SignedDuration::from_secs(30)),
        WorkflowHistoryPolicy::default().with_continue_as_new_deadline_fraction(1.0),
    );
    assert!(
        ctx1_at.should_continue_as_new(),
        "fraction 1.0 must trip once remaining <= 0"
    );
}

/// (c) An `execution_timeout` so large that `start_time + budget`
/// overflows makes `deadline()` return `None`. The deadline branch then
/// degrades to false, with no panic and no immediate trip.
#[test]
fn deadline_overflow_returns_none_and_does_not_trip() {
    let t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    // ~547k years — well past the jiff date range when added to a 2023
    // start, so `checked_add` fails.
    let huge = crate::time::days(200_000_000);
    let ctx = deadline_ctx(t0, vec![recorded_now(t0)], Some(huge));
    assert_eq!(ctx.deadline(), None, "an overflowing deadline must be None");
    assert!(
        !ctx.should_continue_as_new(),
        "an overflowing deadline must not trip the deadline branch"
    );
    // And it must not have consumed/recorded a clock read (deadline() None
    // short-circuits before the read).
    assert!(ctx.drain_commands().is_empty());
}

/// (d) Continue-as-new re-anchors the deadline. A successor run with a
/// later `WorkflowStarted` timestamp derives `deadline()` from its OWN
/// start time, not the predecessor's.
#[test]
fn deadline_reanchors_for_continue_as_new_successor() {
    let predecessor_t0 = Timestamp::from_millisecond(1_700_000_000_000).unwrap();
    let successor_t0 = predecessor_t0 + jiff::SignedDuration::from_secs(100);
    let budget = jiff::SignedDuration::from_secs(30);

    let predecessor = deadline_ctx(predecessor_t0, vec![], Some(budget));
    // A successor-shaped history: its first event is the successor's own
    // WorkflowStarted with a later timestamp.
    let successor = deadline_ctx(successor_t0, vec![], Some(budget));

    assert_eq!(predecessor.deadline(), Some(predecessor_t0 + budget));
    assert_eq!(successor.deadline(), Some(successor_t0 + budget));
    assert_ne!(
        predecessor.deadline(),
        successor.deadline(),
        "the successor must not inherit the predecessor's deadline"
    );
}

#[tokio::test]
async fn workflow_context_continue_as_new_pushes_terminal_command() {
    let ctx = WorkflowContext::new_test();
    let payload = serde_json::json!({"cycle": 2});

    // The future never resolves, so race it against a short sleep. Drain
    // and inspect the queued command after the await drops.
    let cont = ctx.continue_as_new(payload.clone());
    tokio::pin!(cont);
    tokio::select! {
        _ = &mut cont => panic!("continue_as_new must not resolve"),
        () = tokio::time::sleep(std::time::Duration::from_millis(20)) => {}
    }

    let drained = ctx.drain_commands();
    assert_eq!(drained.len(), 1);
    match &drained[0] {
        WorkflowCommand::ContinueAsNew {
            input,
            new_workflow_type,
        } => {
            assert_eq!(input, &payload);
            assert!(
                new_workflow_type.is_none(),
                "the legacy same-type call must record no target type (issue #803 AC1)"
            );
        }
        other => panic!("expected ContinueAsNew, got {other:?}"),
    }
}

// ── Cross-type continue-as-new (issue #803) ─────────────────────────

/// Drive a never-resolving continue-as-new future far enough to queue its
/// command, then hand back whatever was drained.
async fn drain_parked_continue_as_new(
    ctx: &WorkflowContext,
    fut: impl std::future::Future<Output = HarvestResult<()>>,
) -> Vec<WorkflowCommand> {
    tokio::pin!(fut);
    tokio::select! {
        _ = &mut fut => panic!("continue_as_new must not resolve"),
        () = tokio::time::sleep(std::time::Duration::from_millis(20)) => {}
    }
    ctx.drain_commands()
}

/// AC1/AC2: the untyped cross-type call records the named target type.
#[tokio::test]
async fn continue_as_new_as_type_records_the_target_type() {
    let ctx = WorkflowContext::new_test();
    let payload = serde_json::json!({"tier": "paid"});

    let drained = drain_parked_continue_as_new(
        &ctx,
        ctx.continue_as_new_as_type("paid_subscription", payload.clone()),
    )
    .await;

    assert_eq!(drained.len(), 1);
    match &drained[0] {
        WorkflowCommand::ContinueAsNew {
            input,
            new_workflow_type,
        } => {
            assert_eq!(input, &payload);
            assert_eq!(new_workflow_type.as_deref(), Some("paid_subscription"));
        }
        other => panic!("expected ContinueAsNew, got {other:?}"),
    }
}

/// AC1: the typed entry point takes the target name from the
/// `#[workflow]`-generated `WorkflowInfo` and serializes the input.
#[tokio::test]
async fn continue_as_new_as_takes_the_type_from_workflow_info() {
    let ctx = WorkflowContext::new_test();
    let info = crate::info::WorkflowInfo {
        mcp_hints: crate::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name: "paid_subscription",
        module: "app::phases",
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,
        debounce: None,
        batch: None,
        throttle: None,
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        description: None,
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
    };

    let drained =
        drain_parked_continue_as_new(&ctx, ctx.continue_as_new_as(&info, vec![1_u8, 2])).await;

    assert_eq!(drained.len(), 1);
    match &drained[0] {
        WorkflowCommand::ContinueAsNew {
            input,
            new_workflow_type,
        } => {
            assert_eq!(input, &serde_json::json!([1, 2]));
            assert_eq!(new_workflow_type.as_deref(), Some("paid_subscription"));
        }
        other => panic!("expected ContinueAsNew, got {other:?}"),
    }
}

/// **Presence decides** (documented rule). Naming the *current* type is
/// still a cross-type request, so it is recorded, not normalized away.
/// The author explicitly asked for that type's declared defaults.
#[tokio::test]
async fn continue_as_new_as_type_naming_the_current_type_is_still_recorded() {
    let ctx = WorkflowContext::new_test();
    let own = ctx.workflow_type().to_string();

    let drained = drain_parked_continue_as_new(
        &ctx,
        ctx.continue_as_new_as_type(&own, serde_json::json!({})),
    )
    .await;

    match &drained[0] {
        WorkflowCommand::ContinueAsNew {
            new_workflow_type, ..
        } => assert_eq!(new_workflow_type.as_deref(), Some(own.as_str())),
        other => panic!("expected ContinueAsNew, got {other:?}"),
    }
}

/// AC6: replaying a recorded cross-type history re-emits the same target
/// type, and the future still never resolves.
#[tokio::test]
async fn continue_as_new_as_type_replays_the_recorded_target_type() {
    let payload = serde_json::json!({"tier": "paid"});
    let history = vec![
        WorkflowEvent::WorkflowStarted {
            input: serde_json::Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::WorkflowContinuedAsNew {
            new_exec_id: crate::types::ExecutionId::new(),
            input: payload.clone(),
            new_workflow_type: Some("paid_subscription".to_string()),
        },
    ];
    let ctx = WorkflowContext::for_replay(crate::types::ExecutionId::new(), history);

    let drained = drain_parked_continue_as_new(
        &ctx,
        ctx.continue_as_new_as_type("paid_subscription", payload.clone()),
    )
    .await;

    assert_eq!(drained.len(), 1);
    match &drained[0] {
        WorkflowCommand::ContinueAsNew {
            input,
            new_workflow_type,
        } => {
            assert_eq!(input, &payload);
            assert_eq!(new_workflow_type.as_deref(), Some("paid_subscription"));
        }
        other => panic!("expected ContinueAsNew, got {other:?}"),
    }
}

/// AC6: redirecting a recorded continuation to a different type is
/// non-determinism, not a silent re-route.
#[tokio::test]
async fn continue_as_new_target_type_change_is_nondeterministic() {
    let payload = serde_json::json!({"tier": "paid"});
    let history = vec![
        WorkflowEvent::WorkflowStarted {
            input: serde_json::Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::WorkflowContinuedAsNew {
            new_exec_id: crate::types::ExecutionId::new(),
            input: payload.clone(),
            new_workflow_type: Some("paid_subscription".to_string()),
        },
    ];
    let ctx = WorkflowContext::for_replay(crate::types::ExecutionId::new(), history);

    // Bounded on purpose. If the type guard regresses, the call resolves
    // `Matched` and parks forever (`park_until_dropped`). That would turn
    // a regression into a multi-hour CI timeout, not a red test. The
    // sibling `drain_parked_continue_as_new` helper exists for the same
    // reason.
    let err = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        ctx.continue_as_new_as_type("churned", payload),
    )
    .await
    .expect("a redirected target must diverge, not park forever")
    .expect_err("a redirected target type must be non-deterministic");
    assert!(
        matches!(err, HarvestError::NonDeterministic { .. }),
        "got {err:?}"
    );
    assert!(
        ctx.drain_commands().is_empty(),
        "a divergence must queue no command"
    );
}

/// A SAME-type continuation's payload-cap check names the run's own
/// type and uses its own resolved cap — unchanged by issue #1161.
#[tokio::test]
async fn continue_as_new_payload_cap_names_the_current_type() {
    let ctx = WorkflowContext::new_test().with_payload_caps(1, 1, 1, 1);
    let own = ctx.workflow_type().to_string();
    let big = serde_json::json!({"blob": "x".repeat(256)});

    let err = ctx
        .continue_as_new(big)
        .await
        .expect_err("an oversized input must be rejected");
    match err {
        HarvestError::PayloadTooLarge { workflow_type, .. } => {
            assert_eq!(workflow_type, own);
        }
        other => panic!("expected PayloadTooLarge, got {other:?}"),
    }
}

/// Issue #1161: a cross-type continuation's payload cap can only be the
/// TARGET type's, which this in-process context cannot resolve. An input
/// over the *current* type's cap is therefore no longer rejected here.
/// The command is still pushed, deferring the real check to the
/// worker's authoritative re-check at persist time
/// (`persist_workflow_continue_as_new`).
#[tokio::test]
async fn continue_as_new_as_type_defers_the_payload_cap_to_the_worker() {
    let ctx = WorkflowContext::new_test().with_payload_caps(1, 1, 1, 1);
    let big = serde_json::json!({"blob": "x".repeat(256)});

    let drained = drain_parked_continue_as_new(
        &ctx,
        ctx.continue_as_new_as_type("paid_subscription", big.clone()),
    )
    .await;

    assert_eq!(drained.len(), 1);
    match &drained[0] {
        WorkflowCommand::ContinueAsNew { input, .. } => assert_eq!(input, &big),
        other => panic!("expected ContinueAsNew, got {other:?}"),
    }
}

#[tokio::test]
async fn workflow_context_continue_as_new_replays_recorded_terminal_event() {
    let payload = serde_json::json!({"cycle": 2});
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::WorkflowContinuedAsNew {
            new_exec_id: ExecutionId::new(),
            input: payload.clone(),
            new_workflow_type: None,
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let cont = ctx.continue_as_new(payload.clone());
    tokio::pin!(cont);
    tokio::select! {
        _ = &mut cont => panic!("continue_as_new must not resolve"),
        () = tokio::time::sleep(std::time::Duration::from_millis(20)) => {}
    }

    let drained = ctx.drain_commands();
    assert_eq!(drained.len(), 1);
    match &drained[0] {
        WorkflowCommand::ContinueAsNew { input, .. } => assert_eq!(input, &payload),
        other => panic!("expected ContinueAsNew, got {other:?}"),
    }
    assert!(!ctx.is_replaying());
}

#[tokio::test]
async fn workflow_context_continue_as_new_divergence_is_nondeterministic() {
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx.continue_as_new(serde_json::json!({"cycle": 2})).await;

    assert!(matches!(result, Err(HarvestError::NonDeterministic { .. })));
    assert!(
        ctx.drain_commands().is_empty(),
        "replay divergence must not emit a new continue-as-new command"
    );
}

#[tokio::test]
async fn workflow_context_continue_as_new_input_mismatch_is_nondeterministic() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::WorkflowContinuedAsNew {
            new_exec_id: ExecutionId::new(),
            input: serde_json::json!({"cycle": 3}),
            new_workflow_type: None,
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx.continue_as_new(serde_json::json!({"cycle": 2})).await;

    assert!(matches!(result, Err(HarvestError::NonDeterministic { .. })));
    assert!(
        ctx.drain_commands().is_empty(),
        "replay input mismatch must not emit a new continue-as-new command"
    );
}

#[test]
fn activity_context_state_returns_none_when_not_registered() {
    let ctx = ActivityContext::new_test();
    let state: Option<&String> = ctx.state::<String>();
    assert!(state.is_none());
}

#[test]
fn activity_context_surfaces_attached_trace_context() {
    let carrier = crate::telemetry::TraceContextCarrier::from_traceparent("00-aaaa-bbbb-01");
    let ctx = ActivityContext::new_test().with_trace_context(Some(carrier.clone()));
    assert_eq!(ctx.trace_context(), Some(&carrier));
}

#[test]
fn activity_context_trace_context_defaults_to_none() {
    let ctx = ActivityContext::new_test();
    assert!(ctx.trace_context().is_none());
}

#[derive(Debug, PartialEq, serde::Deserialize)]
struct TestHeartbeatDetails {
    progress: u32,
}

fn activity_context_with_heartbeat_details(details: Option<serde_json::Value>) -> ActivityContext {
    let mut ctx = ActivityContext::new_test();
    ctx.heartbeat_details = details;
    ctx.heartbeat_unsupported_reason = None;
    ctx
}

#[test]
fn activity_context_heartbeat_details_deserializes_previous_payload() {
    let ctx = activity_context_with_heartbeat_details(Some(serde_json::json!({
        "progress": 42,
    })));

    let details = ctx
        .heartbeat_details::<TestHeartbeatDetails>()
        .expect("heartbeat details should deserialize");

    assert_eq!(details, Some(TestHeartbeatDetails { progress: 42 }));
}

#[test]
fn activity_context_heartbeat_details_type_mismatch_returns_error() {
    let ctx = activity_context_with_heartbeat_details(Some(serde_json::json!({
        "progress": "not a number",
    })));

    let result = ctx.heartbeat_details::<TestHeartbeatDetails>();

    assert!(matches!(result, Err(HarvestError::Serialization(_))));
}

#[test]
fn heartbeat_details_treats_stored_null_as_absent() {
    // A liveness-only auto-heartbeat (issue #682) persists JSON `null`. It
    // must read back as no checkpoint (`Ok(None)`), never a hard
    // deserialization error. That keeps the issue #151 resume contract.
    let ctx = activity_context_with_heartbeat_details(Some(serde_json::Value::Null));
    let details = ctx
        .heartbeat_details::<TestHeartbeatDetails>()
        .expect("stored JSON null must read as Ok(None)");
    assert_eq!(details, None);

    // A real checkpoint still deserializes normally.
    let ctx = activity_context_with_heartbeat_details(Some(serde_json::json!({
        "progress": 7,
    })));
    let details = ctx
        .heartbeat_details::<TestHeartbeatDetails>()
        .expect("real checkpoint should deserialize");
    assert_eq!(details, Some(TestHeartbeatDetails { progress: 7 }));
}

#[tokio::test]
async fn local_activity_context_heartbeat_returns_explicit_error() {
    let ctx = ActivityContext::new_local_activity(
        empty_shared_state(),
        tokio_util::sync::CancellationToken::new(),
        ActivityIdentity::for_test(),
    );

    let result = ctx.heartbeat(serde_json::json!({"progress": 1})).await;

    assert!(
        matches!(result, Err(HarvestError::Config(message)) if message.contains("local activities do not support heartbeats"))
    );
}

#[tokio::test]
async fn activity_context_without_heartbeat_channel_rejects_heartbeats() {
    let ctx = ActivityContext::new(
        empty_shared_state(),
        None,
        tokio_util::sync::CancellationToken::new(),
        ActivityIdentity::for_test(),
    );

    let heartbeat_result = ctx.heartbeat(serde_json::json!({"progress": 1})).await;
    let details_result = ctx.heartbeat_details::<TestHeartbeatDetails>();

    assert!(
        matches!(heartbeat_result, Err(HarvestError::Config(message)) if message.contains("heartbeats are not supported"))
    );
    assert!(
        matches!(details_result, Err(HarvestError::Config(message)) if message.contains("heartbeats are not supported"))
    );
}

#[tokio::test]
async fn activity_context_heartbeat_sends_on_channel() {
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let cancel = tokio_util::sync::CancellationToken::new();
    let ctx = ActivityContext::new(
        Arc::new(HashMap::new()),
        Some(HeartbeatSink::Plain(tx)),
        cancel,
        ActivityIdentity::for_test(),
    );

    // Send a couple of heartbeats with different payloads.
    ctx.heartbeat(serde_json::json!({"progress": 50}))
        .await
        .expect("heartbeat should succeed");
    ctx.heartbeat(serde_json::json!({"progress": 100}))
        .await
        .expect("heartbeat should succeed");

    // Verify both payloads arrived in order.
    let first = rx.recv().await.expect("should receive first heartbeat");
    assert_eq!(first, serde_json::json!({"progress": 50}));

    let second = rx.recv().await.expect("should receive second heartbeat");
    assert_eq!(second, serde_json::json!({"progress": 100}));
}

#[tokio::test]
async fn activity_context_detects_cancellation() {
    let (tx, _rx) = tokio::sync::mpsc::channel(16);
    let cancel = tokio_util::sync::CancellationToken::new();
    let ctx = ActivityContext::new(
        Arc::new(HashMap::new()),
        Some(HeartbeatSink::Plain(tx)),
        cancel.clone(),
        ActivityIdentity::for_test(),
    );

    // Before cancellation -- should not be cancelled.
    assert!(!ctx.is_cancelled());

    // Trigger cancellation.
    cancel.cancel();

    // Now is_cancelled() should return true.
    assert!(ctx.is_cancelled());

    // Heartbeat should return ActivityCancelled error.
    let result = ctx.heartbeat(serde_json::json!({})).await;
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(matches!(err, HarvestError::ActivityCancelled(_)));
}

#[tokio::test]
async fn activity_check_cancellation_returns_ok_when_not_cancelled() {
    let (tx, _rx) = tokio::sync::mpsc::channel(16);
    let cancel = tokio_util::sync::CancellationToken::new();
    let ctx = ActivityContext::new(
        Arc::new(HashMap::new()),
        Some(HeartbeatSink::Plain(tx)),
        cancel,
        ActivityIdentity::for_test(),
    );
    assert!(ctx.check_cancellation().await.is_ok());
}

#[tokio::test]
async fn activity_check_cancellation_returns_activity_cancelled_when_token_set() {
    let (tx, _rx) = tokio::sync::mpsc::channel(16);
    let cancel = tokio_util::sync::CancellationToken::new();
    let ctx = ActivityContext::new(
        Arc::new(HashMap::new()),
        Some(HeartbeatSink::Plain(tx)),
        cancel.clone(),
        ActivityIdentity::for_test(),
    );
    cancel.cancel();
    let result = ctx.check_cancellation().await;
    assert!(
        matches!(result, Err(HarvestError::ActivityCancelled(_))),
        "check_cancellation should return ActivityCancelled when token is set"
    );
}

// ── Auto-heartbeat guard (issue #682) ────────────────────────────────────

/// Build a live-channel activity context with a heartbeat timeout, plus its
/// receiver and cancellation token, for auto-heartbeat guard testing.
fn auto_heartbeat_ctx(
    timeout: Duration,
) -> (
    ActivityContext,
    tokio::sync::mpsc::Receiver<serde_json::Value>,
    tokio_util::sync::CancellationToken,
) {
    let (tx, rx) = tokio::sync::mpsc::channel(64);
    let cancel = tokio_util::sync::CancellationToken::new();
    let ctx = ActivityContext::new(
        empty_shared_state(),
        Some(HeartbeatSink::Plain(tx)),
        cancel.clone(),
        ActivityIdentity::for_test(),
    )
    .with_heartbeat_timeout(timeout);
    (ctx, rx, cancel)
}

/// Deterministically fire `n` ticks of a paused-clock interval, yielding
/// after each advance so the spawned ticker task drains its send.
async fn advance_ticks(interval: Duration, n: usize) {
    // The first `interval.tick()` is immediate; let it fire.
    tokio::task::yield_now().await;
    for _ in 0..n {
        tokio::time::advance(interval).await;
        tokio::task::yield_now().await;
    }
}

fn drain(rx: &mut tokio::sync::mpsc::Receiver<serde_json::Value>) -> Vec<serde_json::Value> {
    let mut out = Vec::new();
    while let Ok(v) = rx.try_recv() {
        out.push(v);
    }
    out
}

#[tokio::test(start_paused = true)]
async fn auto_heartbeat_ticks_send_payloads() {
    let (ctx, mut rx, _cancel) = auto_heartbeat_ctx(Duration::from_secs(3));
    let interval = Duration::from_millis(300);
    let _guard = ctx
        .start_auto_heartbeat(interval)
        .expect("auto-heartbeat should start with a configured timeout");

    advance_ticks(interval, 4).await;

    let pings = drain(&mut rx);
    assert!(
        pings.len() >= 3,
        "expected at least 3 auto-heartbeat pings, got {}",
        pings.len()
    );
}

#[tokio::test(start_paused = true)]
async fn auto_heartbeat_guard_drop_stops_ticker() {
    let (ctx, mut rx, _cancel) = auto_heartbeat_ctx(Duration::from_secs(3));
    let interval = Duration::from_millis(200);
    let guard = ctx.start_auto_heartbeat(interval).expect("start guard");

    advance_ticks(interval, 3).await;
    assert!(!drain(&mut rx).is_empty(), "ticker should have sent pings");

    // Drop stops the ticker (AC#7).
    drop(guard);
    tokio::task::yield_now().await;
    let _ = drain(&mut rx); // clear anything in flight at drop

    advance_ticks(interval, 5).await;
    assert!(
        drain(&mut rx).is_empty(),
        "no pings should arrive after the guard is dropped"
    );
}

#[tokio::test(start_paused = true)]
async fn auto_heartbeat_stops_on_cancellation() {
    let (ctx, mut rx, cancel) = auto_heartbeat_ctx(Duration::from_secs(3));
    let interval = Duration::from_millis(200);
    let _guard = ctx.start_auto_heartbeat(interval).expect("start guard");

    advance_ticks(interval, 3).await;
    let _ = drain(&mut rx);

    // Cancelling the activity's own (parent) token cancels the ticker's
    // child token, so the ticker stops. The activity still sees the
    // cancellation through is_cancelled(). The guard does not swallow it.
    cancel.cancel();
    tokio::task::yield_now().await;
    let _ = drain(&mut rx);

    advance_ticks(interval, 5).await;
    assert!(
        drain(&mut rx).is_empty(),
        "no pings should arrive after cancellation"
    );
    assert!(
        ctx.is_cancelled(),
        "the activity must still observe cancellation through is_cancelled()"
    );
}

#[tokio::test(start_paused = true)]
async fn auto_heartbeat_closed_channel_no_panic() {
    let (ctx, rx, _cancel) = auto_heartbeat_ctx(Duration::from_secs(3));
    let interval = Duration::from_millis(200);
    let guard = ctx.start_auto_heartbeat(interval).expect("start guard");

    // Close the channel: the flusher's receiver is gone.
    drop(rx);

    // The next tick's send fails; the ticker must break cleanly (never .unwrap()).
    advance_ticks(interval, 3).await;

    // Extract the handle without running Drop, which would abort the task.
    // Then prove the ticker exited by a clean `break` that returns Ok(()).
    // A panic would surface as a JoinError. `JoinHandle::is_finished()`
    // alone is not enough, because it is also true for a panicked task.
    let joined = guard.into_join_handle().await;
    assert!(
        joined.is_ok(),
        "the ticker must exit cleanly (Ok) via break on a closed channel, \
             not panic; got {joined:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn auto_heartbeat_last_write_wins() {
    let (ctx, mut rx, _cancel) = auto_heartbeat_ctx(Duration::from_secs(3));
    let interval = Duration::from_millis(200);

    // Seed the checkpoint, then drain the manual send so we observe only
    // subsequent auto pings.
    ctx.heartbeat(serde_json::json!({"a": 1}))
        .await
        .expect("manual heartbeat");
    let _guard = ctx.start_auto_heartbeat(interval).expect("start guard");
    let _ = drain(&mut rx); // clear the manual {a:1}

    advance_ticks(interval, 3).await;
    let phase1 = drain(&mut rx);
    assert!(!phase1.is_empty(), "auto pings should have arrived");
    assert!(
        phase1.iter().all(|v| v == &serde_json::json!({"a": 1})),
        "auto pings must re-send the last heartbeat payload, got {phase1:?}"
    );

    // Update the checkpoint; auto pings must now reflect the new payload.
    ctx.heartbeat(serde_json::json!({"b": 2}))
        .await
        .expect("manual heartbeat");
    let _ = drain(&mut rx); // clear the manual {b:2}
    advance_ticks(interval, 3).await;
    let phase2 = drain(&mut rx);
    assert!(!phase2.is_empty(), "auto pings should have arrived");
    assert!(
        phase2.iter().all(|v| v == &serde_json::json!({"b": 2})),
        "auto pings must reflect the last-written payload, got {phase2:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn auto_heartbeat_liveness_only_ping() {
    // No manual heartbeat, no resume snapshot: the liveness ping sends the
    // initial cell value (JSON null) without panicking.
    let (ctx, mut rx, _cancel) = auto_heartbeat_ctx(Duration::from_secs(3));
    let interval = Duration::from_millis(200);
    let _guard = ctx.start_auto_heartbeat(interval).expect("start guard");

    advance_ticks(interval, 3).await;

    let pings = drain(&mut rx);
    assert!(!pings.is_empty(), "liveness pings should have arrived");
    assert!(
        pings.iter().all(|v| v == &serde_json::Value::Null),
        "liveness-only pings should be JSON null, got {pings:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn auto_heartbeat_default_interval_is_timeout_over_three() {
    // AC#2: start_auto_heartbeat_default() derives interval = heartbeat_timeout / 3.
    // With heartbeat_timeout = 9s the interval must be exactly 3s. This
    // distinguishes /3 (3s) from /2 (4.5s), /1 (9s), and *3 (27s): a second
    // ping arrives at exactly 3s, not before and not later.
    let (ctx, mut rx, _cancel) = auto_heartbeat_ctx(Duration::from_secs(9));
    let _guard = ctx
        .start_auto_heartbeat_default()
        .expect("default auto-heartbeat should start with a configured timeout");

    // Let the ticker spawn and fire its immediate first tick.
    tokio::task::yield_now().await;
    let first = drain(&mut rx);
    assert_eq!(
        first.len(),
        1,
        "the immediate first tick should have fired exactly once, got {first:?}"
    );

    // Advance to just before the derived 3s boundary (2999ms): no second
    // ping yet (rules out any interval < 3s, e.g. /9=1s or a stray /2).
    tokio::time::advance(Duration::from_millis(2999)).await;
    tokio::task::yield_now().await;
    assert!(
        drain(&mut rx).is_empty(),
        "no second ping before the derived 3s interval elapses"
    );

    // Cross the exact 3s boundary: the second ping fires now (rules out any
    // interval > 3s, e.g. /2=4.5s or the whole 9s timeout).
    tokio::time::advance(Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        drain(&mut rx).len(),
        1,
        "the second ping must fire exactly at the derived 3s (= 9s / 3) boundary"
    );
}

#[cfg(feature = "db")]
#[tokio::test(start_paused = true)]
async fn auto_heartbeat_first_ping_preserves_resume_checkpoint() {
    // AC#4 (#151 under #682): new_with_cancellation_check seeds the
    // auto-heartbeat cell from the previous attempt's resume snapshot. So
    // the FIRST liveness ping, before any manual ctx.heartbeat, re-sends
    // the resumed checkpoint instead of `null`. A regression to
    // Mutex::new(None) would silently drop the checkpoint on retry.
    let (tx, mut rx) = tokio::sync::mpsc::channel(64);
    let cancel = tokio_util::sync::CancellationToken::new();
    // Lazily-built pool: never connected (the ticker path never touches the
    // durable cancellation check), it only satisfies the ctor signature.
    let manager = diesel_async::pooled_connection::AsyncDieselConnectionManager::<
        diesel_async::AsyncPgConnection,
    >::new("postgres://invalid-not-connected/db");
    let pool = deadpool::managed::Pool::builder(manager)
        .max_size(1)
        .build()
        .expect("lazy pool should build without connecting");

    let ctx = ActivityContext::new_with_cancellation_check(
        empty_shared_state(),
        Some(HeartbeatSink::Plain(tx)),
        Some(serde_json::json!({"checkpoint": 42})),
        cancel,
        crate::queue::TaskClaim::new(uuid::Uuid::new_v4(), "test-worker", 1),
        pool,
        ActivityIdentity::for_test(),
    )
    .with_heartbeat_timeout(Duration::from_secs(3));

    // No manual heartbeat: start the ticker and let its first ping fire.
    let interval = Duration::from_millis(200);
    let _guard = ctx
        .start_auto_heartbeat(interval)
        .expect("auto-heartbeat should start");

    advance_ticks(interval, 1).await;

    let pings = drain(&mut rx);
    assert!(!pings.is_empty(), "the first auto ping should have fired");
    assert!(
        pings
            .iter()
            .all(|v| v == &serde_json::json!({"checkpoint": 42})),
        "the first auto ping must re-send the resumed checkpoint (not null), got {pings:?}"
    );
}

#[tokio::test]
async fn auto_heartbeat_requires_heartbeat_timeout() {
    // Live flusher, but NO heartbeat_timeout configured: both methods reject
    // rather than silently spawning a ticker whose pings are never checked.
    let (tx, _rx) = tokio::sync::mpsc::channel(16);
    let cancel = tokio_util::sync::CancellationToken::new();
    let ctx = ActivityContext::new(
        empty_shared_state(),
        Some(HeartbeatSink::Plain(tx)),
        cancel,
        ActivityIdentity::for_test(),
    );

    assert!(
        matches!(
            ctx.start_auto_heartbeat(Duration::from_millis(100)),
            Err(HarvestError::Config(message)) if message.contains("heartbeat_timeout")
        ),
        "start_auto_heartbeat must reject with a heartbeat_timeout-specific message"
    );
    assert!(
        matches!(
            ctx.start_auto_heartbeat_default(),
            Err(HarvestError::Config(message)) if message.contains("heartbeat_timeout")
        ),
        "start_auto_heartbeat_default must reject with a heartbeat_timeout-specific message"
    );
}

#[tokio::test]
async fn auto_heartbeat_rejected_on_local() {
    // Local activities cannot heartbeat at all — auto-heartbeat must reject
    // with the unsupported reason, even if a timeout were somehow set.
    let ctx = ActivityContext::new_local_activity(
        empty_shared_state(),
        tokio_util::sync::CancellationToken::new(),
        ActivityIdentity::for_test(),
    )
    .with_heartbeat_timeout(Duration::from_secs(3));

    assert!(
        matches!(
            ctx.start_auto_heartbeat(Duration::from_millis(100)),
            Err(HarvestError::Config(message)) if message.contains("local activities")
        ),
        "auto-heartbeat must be rejected for local activities"
    );
    assert!(
        matches!(
            ctx.start_auto_heartbeat_default(),
            Err(HarvestError::Config(message)) if message.contains("local activities")
        ),
        "auto-heartbeat (default) must be rejected for local activities"
    );

    // A no-flusher context is likewise rejected.
    let no_flusher = ActivityContext::new(
        empty_shared_state(),
        None,
        tokio_util::sync::CancellationToken::new(),
        ActivityIdentity::for_test(),
    )
    .with_heartbeat_timeout(Duration::from_secs(3));
    assert!(
        matches!(
            no_flusher.start_auto_heartbeat_default(),
            Err(HarvestError::Config(_))
        ),
        "auto-heartbeat must be rejected when no heartbeat flusher is attached"
    );
}

#[tokio::test]
async fn activity_check_cancellation_works_without_heartbeat_channel() {
    // Local activities have no heartbeat channel; check_cancellation must
    // still detect token cancellation correctly.
    let cancel = tokio_util::sync::CancellationToken::new();
    let ctx = ActivityContext::new(
        Arc::new(HashMap::new()),
        None,
        cancel.clone(),
        ActivityIdentity::for_test(),
    );
    assert!(ctx.check_cancellation().await.is_ok());
    cancel.cancel();
    let result = ctx.check_cancellation().await;
    assert!(
        matches!(result, Err(HarvestError::ActivityCancelled(_))),
        "check_cancellation on token-less context should still fire on cancel"
    );
}

#[cfg(feature = "db")]
#[test]
fn durable_cancellation_check_is_rate_limited() {
    let last_checked_at = Mutex::new(None);
    let start = std::time::Instant::now();

    assert!(should_check_durable_cancellation(&last_checked_at, start));
    assert!(!should_check_durable_cancellation(
        &last_checked_at,
        start + std::time::Duration::from_millis(999)
    ));
    assert!(should_check_durable_cancellation(
        &last_checked_at,
        start + std::time::Duration::from_secs(1)
    ));
}

#[tokio::test]
async fn activity_context_heartbeat_errors_when_channel_closed() {
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let cancel = tokio_util::sync::CancellationToken::new();
    let ctx = ActivityContext::new(
        Arc::new(HashMap::new()),
        Some(HeartbeatSink::Plain(tx)),
        cancel,
        ActivityIdentity::for_test(),
    );

    // Drop the receiver -- channel is now closed.
    drop(rx);

    let result = ctx.heartbeat(serde_json::json!({})).await;
    assert!(result.is_err());
    assert!(matches!(
        result.unwrap_err(),
        HarvestError::ActivityCancelled(_)
    ));
}

#[test]
fn context_now_returns_deterministic_time() {
    let fixed_time = "2026-01-15T10:30:00Z"
        .parse::<Timestamp>()
        .expect("valid timestamp");

    let events = vec![WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: fixed_time,
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    // now() must return the exact WorkflowStarted timestamp, not wall clock.
    assert_eq!(ctx.now(), fixed_time);
    // Calling again returns the same value (deterministic).
    assert_eq!(ctx.now(), fixed_time);
}

#[tokio::test]
async fn context_replays_completed_activity() -> Result<(), crate::error::HarvestError> {
    let activity_id = ActivityExecId::new();
    let output = serde_json::json!({"email_id": "msg-001"});

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: serde_json::json!({"to": "alice@example.com"}),
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: output.clone(),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    // The context should be replaying (events remain after WorkflowStarted).
    assert!(ctx.is_replaying());

    // execute_activity_raw should return the recorded output immediately.
    let result = ctx
        .execute_activity_raw(
            "send_email",
            serde_json::json!({"to": "alice@example.com"}),
            "default",
        )
        .await;

    assert!(result.is_ok());
    assert_eq!(result?, output);

    // After consuming all events, no longer replaying.
    assert!(!ctx.is_replaying());

    // No commands emitted during replay.
    assert!(ctx.drain_commands().is_empty());
    Ok(())
}

/// Runs one deferred activity call on `ctx` until it waits or ends. Returns
/// the result and the number of times that the input was built.
fn poll_deferred_activity(ctx: &WorkflowContext, input: &Value) -> (Option<Value>, usize) {
    use futures::FutureExt as _;

    let builds = std::sync::atomic::AtomicUsize::new(0);
    let result = ctx
        .execute_activity_deferred(
            "send_email",
            || {
                builds.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                input.clone()
            },
            "default",
            None,
            None,
        )
        .now_or_never();
    (result.map(Result::unwrap), builds.into_inner())
}

/// A started run with one completed `send_email` call of `input`.
fn completed_send_email(input: &Value) -> Vec<WorkflowEvent> {
    let activity_id = ActivityExecId::new();
    vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: input.clone(),
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("sent"),
        },
    ]
}

#[test]
fn a_replayed_deferred_activity_does_not_build_its_input() {
    let input = serde_json::json!({"to": "alice@example.com"});
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), completed_send_email(&input));

    let (result, builds) = poll_deferred_activity(&ctx, &input);

    assert_eq!(result, Some(serde_json::json!("sent")));
    assert_eq!(builds, 0, "a replayed call never reads its input");
    assert!(ctx.drain_commands().is_empty());
}

#[test]
fn a_live_deferred_activity_schedules_the_built_input() {
    let input = serde_json::json!({"to": "alice@example.com"});
    let mut events = completed_send_email(&input);
    events.truncate(1);
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let (result, builds) = poll_deferred_activity(&ctx, &input);

    assert_eq!(result, None, "a live call waits for its worker");
    assert_eq!(builds, 1);
    let commands = ctx.drain_commands();
    assert!(
        matches!(
            commands.as_slice(),
            [WorkflowCommand::ScheduleActivity { name, input: scheduled, .. }]
                if name == "send_email" && *scheduled == input
        ),
        "{commands:?}"
    );
}

#[tokio::test]
async fn context_replays_failed_activity() {
    let activity_id = ActivityExecId::new();

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityFailed {
            activity_id,
            error: "SMTP connection refused".into(),
            attempt: 3,
            error_type: "Error".into(),
            non_retryable: false,
            details: None,
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let result = ctx
        .execute_activity_raw("send_email", Value::Null, "default")
        .await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(matches!(err, HarvestError::ActivityFailed { .. }));
    assert!(err.to_string().contains("send_email"));
}

#[tokio::test]
async fn context_replays_circuit_open_failure_with_typed_metadata() {
    // Consumability (issue #369): a replayed CircuitOpen ActivityFailed
    // surfaces its typed error_type and details, not just a message. So a
    // workflow can branch on `is_circuit_open()` and read
    // `retry_after_secs` deterministically on replay.
    let activity_id = ActivityExecId::new();
    let failure = crate::failure::ActivityFailure::circuit_open(
        "charge_card",
        None,
        Some(std::time::Duration::from_secs(45)),
    );
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "charge_card".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityFailed {
            activity_id,
            error: failure.message.clone(),
            attempt: 1,
            error_type: failure.error_type.clone(),
            non_retryable: true,
            details: failure.details.clone(),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let err = ctx
        .execute_activity_raw("charge_card", Value::Null, "default")
        .await
        .expect_err("replay must reproduce the CircuitOpen failure");

    assert_eq!(err.activity_error_type(), Some("CircuitOpen"));
    assert!(err.is_circuit_open());
    let details = err
        .activity_details()
        .expect("CircuitOpen failure carries structured details on replay");
    assert!((details["retry_after_secs"].as_f64().unwrap() - 45.0).abs() < 0.001);
}

#[tokio::test]
async fn context_replays_timed_out_activity() {
    let activity_id = ActivityExecId::new();

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityTimedOut {
            activity_id,
            timeout_type: TimeoutType::StartToClose,
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let result = ctx
        .execute_activity_raw("send_email", Value::Null, "default")
        .await;

    assert!(matches!(
        result,
        Err(HarvestError::Timeout {
            timeout_type: TimeoutType::StartToClose,
            ..
        })
    ));
}

#[test]
fn context_version_returns_recorded_version() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "version:billing_v2".into(),
            details: serde_json::json!(2),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let version = ctx.version("billing_v2", 1, 3);
    assert_eq!(version, 2);

    // No commands during replay.
    assert!(ctx.drain_commands().is_empty());
}

#[test]
fn context_side_effect_returns_diverged_error_when_mismatched() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: crate::types::ActivityExecId::new(),
            name: "some_activity".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    // Request a side effect but history has ActivityScheduled
    let result: Result<i32, _> = ctx.side_effect("random_num", || 99);

    assert!(result.is_err());
    if let Err(HarvestError::NonDeterministic { reason: msg, .. }) = result {
        assert!(msg.contains("side effect mismatch"));
    } else {
        panic!("Expected NonDeterministic error");
    }
}

// ── Red-phase versioning tests ────────────────────────────────────────

/// min > max is a programmer error — must panic immediately with a clear message.
#[test]
#[should_panic(expected = "min version 5 must not exceed max version 2")]
fn version_panics_when_min_exceeds_max() {
    let ctx = WorkflowContext::new_test();
    ctx.version("my_gate", 5, 2);
}

#[test]
fn context_version_emits_marker_during_live_execution() {
    let ctx = WorkflowContext::new_test();

    // Live execution: should return max and emit RecordMarker.
    let version = ctx.version("billing_v2", 1, 3);
    assert_eq!(version, 3);

    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1);
    assert!(
        matches!(&cmds[0], WorkflowCommand::RecordMarker { name, .. } if name == "version:billing_v2")
    );
}

// ── Patched / deprecate_patch (issue #687) ─────────────────────────────

#[test]
fn context_patched_records_marker_and_returns_true_on_live_execution() {
    let ctx = WorkflowContext::new_test();

    assert!(ctx.patched("billing_v2"));

    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1);
    assert!(
        matches!(&cmds[0], WorkflowCommand::RecordMarker { name, .. } if name == "patch:billing_v2")
    );
}

#[test]
fn context_patched_returns_true_on_replay_with_marker() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "patch:billing_v2".into(),
            details: serde_json::json!(1),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    assert!(ctx.patched("billing_v2"));

    // No commands during replay.
    assert!(ctx.drain_commands().is_empty());
}

#[tokio::test]
async fn context_patched_returns_false_on_replay_without_marker() {
    let activity_id = crate::types::ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "some_activity".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("ok"),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    // Pre-patch history: no marker at this position → old branch.
    assert!(!ctx.patched("billing_v2"));
    assert!(ctx.drain_commands().is_empty());

    // The cursor was not advanced — the recorded activity still matches.
    let output = ctx
        .execute_activity_raw("some_activity", Value::Null, "default")
        .await
        .expect("activity at cursor must still match after patched() miss");
    assert_eq!(output, serde_json::json!("ok"));
}

#[test]
fn context_patched_observes_version_marker_as_patched() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "version:billing_v2".into(),
            details: serde_json::json!(2),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    // Interop: a run recorded under the old ctx.version() API is patched.
    assert!(ctx.patched("billing_v2"));
    assert!(ctx.drain_commands().is_empty());
}

#[test]
fn context_deprecate_patch_emits_no_commands_on_live_execution() {
    let ctx = WorkflowContext::new_test();

    ctx.deprecate_patch("x");
    assert!(ctx.drain_commands().is_empty());

    // The documented footgun, pinned deliberately: after deprecate_patch,
    // a residual patched() call treats a NEW execution as unpatched and
    // records nothing. The fix is to delete the residual call.
    assert!(!ctx.patched("x"));
    assert!(ctx.drain_commands().is_empty());
}

#[tokio::test]
async fn context_deprecate_patch_consumes_marker_anywhere_and_residual_patched_returns_true() {
    let activity_id = crate::types::ActivityExecId::new();
    // Phase-1 history: the marker sits at the old patched() call position,
    // BEFORE the activity — but phase-2 code deprecates first.
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "patch:x".into(),
            details: serde_json::json!(1),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "some_activity".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("ok"),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    ctx.deprecate_patch("x");

    // The marker is transparent wherever it sits — the activity matches.
    let output = ctx
        .execute_activity_raw("some_activity", Value::Null, "default")
        .await
        .expect("activity must match cleanly past the deprecated marker");
    assert_eq!(output, serde_json::json!("ok"));

    // Residual patched() call stays deterministic: marker was present.
    assert!(ctx.patched("x"));
    assert!(ctx.drain_commands().is_empty());
}

#[tokio::test]
async fn context_deprecate_patch_tolerates_pre_patch_history() {
    let activity_id = crate::types::ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "some_activity".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("ok"),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    // Phase-0 history has no marker: deprecation no-ops.
    ctx.deprecate_patch("x");

    let output = ctx
        .execute_activity_raw("some_activity", Value::Null, "default")
        .await
        .expect("activity must match after a no-op deprecation");
    assert_eq!(output, serde_json::json!("ok"));

    assert!(!ctx.patched("x"));
    assert!(ctx.drain_commands().is_empty());
}

#[tokio::test]
async fn context_deprecate_patch_consumes_version_marker_interop() {
    let activity_id = crate::types::ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "version:x".into(),
            details: serde_json::json!(2),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "some_activity".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("ok"),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    ctx.deprecate_patch("x");

    let output = ctx
        .execute_activity_raw("some_activity", Value::Null, "default")
        .await
        .expect("activity must match cleanly past the deprecated version marker");
    assert_eq!(output, serde_json::json!("ok"));

    assert!(ctx.patched("x"));
    assert!(ctx.drain_commands().is_empty());
}

/// An empty patch id is a programmer error — must panic immediately with
/// a clear message (mirrors `version_panics_when_min_exceeds_max`).
#[test]
#[should_panic(expected = "patch id must not be empty")]
fn patched_panics_on_empty_patch_id() {
    let ctx = WorkflowContext::new_test();
    ctx.patched("");
}

#[test]
#[should_panic(expected = "patch id must not be empty")]
fn deprecate_patch_panics_on_empty_patch_id() {
    let ctx = WorkflowContext::new_test();
    ctx.deprecate_patch("");
}

#[test]
fn context_patched_then_deprecate_then_patched_is_consistent_live() {
    // The sandwich flip. On the live cycle, the marker of the first
    // patched() call exists only as a pending command. A naive
    // deprecate_patch history scan would latch `false`. The residual
    // patched() would then return false live and true on replay, a
    // permanent nd-block. The this-cycle latch makes the memo agree with
    // every replay cycle.
    let ctx = WorkflowContext::new_test();

    assert!(ctx.patched("x"));
    ctx.deprecate_patch("x");
    assert!(
        ctx.patched("x"),
        "residual patched() must agree with the marker recorded this cycle"
    );

    // Exactly ONE marker command: the residual call hits the memo and
    // must not record a second marker.
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1);
    assert!(matches!(&cmds[0], WorkflowCommand::RecordMarker { name, .. } if name == "patch:x"));
}

#[test]
fn context_patched_is_deterministic_across_repeated_calls() {
    // Live: two calls → two markers, both true.
    let ctx = WorkflowContext::new_test();
    assert!(ctx.patched("x"));
    assert!(ctx.patched("x"));
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 2);
    assert!(
        cmds.iter()
            .all(|c| matches!(c, WorkflowCommand::RecordMarker { name, .. } if name == "patch:x"))
    );

    // Replay of a history with two markers → both calls true, no commands.
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "patch:x".into(),
            details: serde_json::json!(1),
        },
        WorkflowEvent::MarkerRecorded {
            name: "patch:x".into(),
            details: serde_json::json!(1),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    assert!(ctx.patched("x"));
    assert!(ctx.patched("x"));
    assert!(ctx.drain_commands().is_empty());
}

// ── Cancellable / renewable durable timers (issue #768) ───────────────

fn timer_started_event(id: &str, dur: u64) -> WorkflowEvent {
    WorkflowEvent::TimerStarted {
        timer_id: crate::types::TimerId::new(id),
        duration_secs: dur,
    }
}

fn wf_started_event() -> WorkflowEvent {
    WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }
}

#[test]
fn start_timer_emits_arm_command_without_suspending() {
    let ctx = WorkflowContext::new_test();
    // `start_timer` is synchronous (non-suspending) — it returns a handle
    // immediately without parking the coroutine.
    let handle = ctx.start_timer("idle", 300);
    assert_eq!(handle.timer_id(), "idle");
    assert_eq!(handle.duration_secs(), 300);
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1, "arming pushes exactly one command: {cmds:?}");
    assert!(matches!(
        &cmds[0],
        WorkflowCommand::ArmTimer { timer_id, duration_secs, for_await: false }
            if timer_id.as_str() == "idle" && *duration_secs == 300
    ));
}

#[test]
fn cancel_timer_emits_cancel_command() {
    let ctx = WorkflowContext::new_test();
    ctx.cancel_timer("idle").expect("cancel is infallible");
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1);
    assert!(matches!(
        &cmds[0],
        WorkflowCommand::CancelTimer { timer_id } if timer_id.as_str() == "idle"
    ));
}

#[test]
fn cancel_timer_on_a_classic_timer_id_is_a_no_op() {
    // Issue #768: the main body used a CLASSIC `ctx.timer("deadline")` and a
    // same-context handler calls `cancel_timer("deadline")`. The cancel must
    // NOT delete the classic row. It pushes no `CancelTimer`, because
    // "deadline" belongs to the classic timer API. The test records the
    // classic id directly, as `ctx.timer` does.
    let ctx = WorkflowContext::new_test();
    ctx.record_classic_timer_id("deadline");
    ctx.cancel_timer("deadline").expect("cancel is infallible");
    assert!(
        ctx.drain_commands().is_empty(),
        "cancel_timer on a classic timer id must never emit a CancelTimer (no row delete)"
    );
}

#[tokio::test]
async fn cancel_timer_blocked_by_unreplayed_command_records_deferred_nd_in_normal_replay() {
    // Issue #768: NORMAL worker replay (strict_replay =
    // false, as `for_replay` builds). History records the cancel AFTER an
    // activity; new code moved `cancel_timer` BEFORE it. `match_timer_cancel`'s
    // scan STOPS at the unconsumed `ActivityScheduled` (blocked) rather than
    // reaching the recorded `TimerCancelled`. This must surface as a
    // non-determinism divergence (deferred nd → #603 nd-block), NOT silently
    // append a new `CancelTimer` past a command it has not replayed.
    let activity_id = ActivityExecId::new();
    let events = vec![
        wf_started_event(),
        timer_started_event("idle", 300),
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("sent"),
        },
        WorkflowEvent::TimerCancelled {
            timer_id: crate::types::TimerId::new("idle"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    // Consume the recorded arm.
    let _handle = ctx.start_timer("idle", 300);
    let _ = ctx.drain_commands();
    // Reordered: cancel BEFORE the activity replays.
    ctx.cancel_timer("idle").expect("cancel returns Ok");
    assert!(
        ctx.take_deferred_nd_error().is_some(),
        "a blocked cancel scan in normal replay must record a deferred nd error"
    );
    assert!(
        !ctx.drain_commands()
            .iter()
            .any(|c| matches!(c, WorkflowCommand::CancelTimer { .. })),
        "a blocked cancel scan must NOT append a new CancelTimer past an unreplayed command"
    );
}

#[tokio::test]
async fn await_timer_fire_blocked_by_unreplayed_command_records_deferred_nd_in_normal_replay() {
    // Issue #768: the fire-outcome scan's blocked case in NORMAL worker
    // replay. History records `TimerFired` AFTER an activity. New code awaits
    // the timer BEFORE it. `match_timer_or_cancel` STOPS at the unconsumed
    // `ActivityScheduled` (blocked). This must be a divergence. A re-arm+park
    // would insert a durable timer row and extend history past an unreplayed
    // command.
    let activity_id = ActivityExecId::new();
    let events = vec![
        wf_started_event(),
        timer_started_event("idle", 300),
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("sent"),
        },
        WorkflowEvent::TimerFired {
            timer_id: crate::types::TimerId::new("idle"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let handle = ctx.start_timer("idle", 300);
    let _ = ctx.drain_commands();
    // Reordered: await BEFORE the activity replays.
    let result = handle.await_fire().await;
    assert!(
        result.is_err(),
        "a blocked await scan in normal replay must return a non-determinism error"
    );
    assert!(
        ctx.take_deferred_nd_error().is_some(),
        "a blocked await scan in normal replay must also record a deferred nd error"
    );
    assert!(
        !ctx.drain_commands().iter().any(|c| matches!(
            c,
            WorkflowCommand::ArmTimer {
                for_await: true,
                ..
            }
        )),
        "a blocked await scan must NOT re-arm (for_await) past an unreplayed command"
    );
}

#[test]
fn reset_emits_cancel_then_arm_command() {
    let ctx = WorkflowContext::new_test();
    let mut handle = ctx.start_timer("idle", 300);
    // Clear the initial arm so we observe only the reset's commands.
    let _ = ctx.drain_commands();
    handle.reset(600).expect("reset is infallible");
    assert_eq!(handle.duration_secs(), 600);
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 2, "reset pushes cancel + arm: {cmds:?}");
    assert!(matches!(
        &cmds[0],
        WorkflowCommand::CancelTimer { timer_id } if timer_id.as_str() == "idle"
    ));
    assert!(matches!(
        &cmds[1],
        WorkflowCommand::ArmTimer { timer_id, duration_secs, for_await: false }
            if timer_id.as_str() == "idle" && *duration_secs == 600
    ));
}

#[tokio::test]
async fn await_fire_returns_cancelled_when_history_has_timercancelled_before_fire() {
    let events = vec![
        wf_started_event(),
        timer_started_event("idle", 300),
        WorkflowEvent::TimerCancelled {
            timer_id: crate::types::TimerId::new("idle"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let handle = ctx.start_timer("idle", 300);
    let outcome = handle.await_fire().await.expect("await resolves");
    assert_eq!(outcome, TimerOutcome::Cancelled);
    assert!(
        ctx.drain_commands().is_empty(),
        "a fully-resolved cancelled timer emits no new commands on replay"
    );
    assert!(ctx.take_deferred_nd_error().is_none());
}

#[tokio::test]
async fn await_fire_returns_fired_and_fire_wins_over_late_cancel() {
    // A genuine fire-vs-cancel race: TimerFired precedes TimerCancelled in
    // history, so the fire wins (AC3). The trailing cancel replays as a no-op.
    let events = vec![
        wf_started_event(),
        timer_started_event("idle", 300),
        WorkflowEvent::TimerFired {
            timer_id: crate::types::TimerId::new("idle"),
        },
        WorkflowEvent::TimerCancelled {
            timer_id: crate::types::TimerId::new("idle"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let handle = ctx.start_timer("idle", 300);
    let outcome = handle.await_fire().await.expect("await resolves");
    assert_eq!(outcome, TimerOutcome::Fired);
    // The recorded cancel is consumed as a no-op (fire already won).
    ctx.cancel_timer("idle").expect("cancel is infallible");
    assert!(
        ctx.drain_commands().is_empty(),
        "fire wins over a late cancel; no new commands emitted"
    );
}

#[tokio::test]
async fn await_fire_reams_timer_and_parks_on_first_live_await() {
    // The first live await re-arms the timer (idempotently), so the parked
    // task is scheduled to the armed deadline. The coroutine parks, not
    // returns.
    let ctx = WorkflowContext::new_test();
    let handle = ctx.start_timer("idle", 300);
    // Drain the initial arm.
    let _ = ctx.drain_commands();
    // await_fire should park forever on a live NoMatch; race it against a
    // timeout to prove it suspends and pushes exactly one re-arm command.
    let awaited =
        tokio::time::timeout(std::time::Duration::from_millis(50), handle.await_fire()).await;
    assert!(awaited.is_err(), "await_fire must park (suspend) when live");
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1, "a live await re-arms exactly once: {cmds:?}");
    assert!(
        matches!(
            &cmds[0],
            WorkflowCommand::ArmTimer { timer_id, for_await: true, .. }
                if timer_id.as_str() == "idle"
        ),
        "await_fire's re-arm carries for_await=true (row-only): {cmds:?}"
    );
}

#[tokio::test]
async fn await_fire_after_same_cycle_cancel_resolves_cancelled_without_rearming() {
    // Issue #768: a same-task `start_timer; cancel; await_fire` on the LIVE
    // frontier must resolve Cancelled. It must NOT push a third (re-arm)
    // ArmTimer after the cancel. Otherwise the worker persists
    // TimerStarted, TimerCancelled, TimerStarted, and the "cancelled"
    // timer re-arms and later fires (AC2/AC3 violation).
    let ctx = WorkflowContext::new_test();
    let handle = ctx.start_timer("idle", 300);
    handle.cancel().expect("cancel is infallible");
    // Drain the initial arm + cancel so we observe only await_fire's output.
    let pre = ctx.drain_commands();
    assert_eq!(pre.len(), 2, "arm + cancel: {pre:?}");
    let outcome = handle.await_fire().await.expect("await resolves");
    assert_eq!(outcome, TimerOutcome::Cancelled);
    assert!(
        ctx.drain_commands().is_empty(),
        "a logically-cancelled timer must not re-arm on await_fire"
    );
    assert!(ctx.take_deferred_nd_error().is_none());
}

#[tokio::test]
async fn await_fire_after_cancel_then_reset_rearms_and_parks() {
    // A `cancel(); reset(30); await_fire()` must re-arm and wait/fire (the
    // reset supersedes the earlier cancel), NOT short-circuit to Cancelled.
    let ctx = WorkflowContext::new_test();
    let mut handle = ctx.start_timer("idle", 300);
    handle.cancel().expect("cancel is infallible");
    handle.reset(30).expect("reset is infallible");
    let _ = ctx.drain_commands();
    let awaited =
        tokio::time::timeout(std::time::Duration::from_millis(50), handle.await_fire()).await;
    assert!(
        awaited.is_err(),
        "await_fire must park after a reset re-arm, not resolve Cancelled"
    );
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1, "a live await re-arms exactly once: {cmds:?}");
    assert!(matches!(
        &cmds[0],
        WorkflowCommand::ArmTimer { timer_id, for_await: true, .. }
            if timer_id.as_str() == "idle"
    ));
}

#[tokio::test]
async fn await_fire_then_same_cycle_reset_emits_the_stale_arm_cancelling_batch() {
    // Issue #768: an `await_fire()` polled BEFORE a sibling
    // `reset()` in the same task cycle emits the batch
    // `[ArmTimer(for_await:true, old), CancelTimer, ArmTimer(for_await:false,
    // new)]`. The reset's later same-id cancel must supersede the earlier
    // await arm, so the worker's planner arms NO stale firing row. Otherwise
    // the live run fires off the old await duration. A replay of the
    // recorded history (whose `TimerCancelled` precedes the fresh
    // `TimerStarted`) then resolves `Cancelled`, a live-vs-replay divergence.
    // worker.rs asserts the planner's handling of this exact batch
    // (`plan_timer_lifecycle_pure_excludes_an_await_arm_cancelled_by_a_later_reset`
    // → `armed_indices` empty → wake now). The replay side (recorded
    // `TimerCancelled` before any `TimerFired` → `Cancelled`) is covered by
    // `await_fire_returns_cancelled_when_history_has_timercancelled_before_fire`.
    // This test proves that the real API sequence produces exactly that batch.
    let ctx = WorkflowContext::new_test();
    let mut handle = ctx.start_timer("idle", 300);
    let _ = ctx.drain_commands(); // drain the initial fresh arm
    // Poll await_fire once so it re-arms (for_await:true) and parks.
    let awaited =
        tokio::time::timeout(std::time::Duration::from_millis(50), handle.await_fire()).await;
    assert!(awaited.is_err(), "await_fire must park (suspend) when live");
    // The sibling branch then resets the timer to a new duration.
    handle.reset(600).expect("reset is infallible");
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 3, "await re-arm + cancel + fresh arm: {cmds:?}");
    assert!(
        matches!(&cmds[0], WorkflowCommand::ArmTimer { for_await: true, timer_id, .. } if timer_id.as_str() == "idle"),
        "cmds[0] must be the await re-arm (for_await:true): {cmds:?}"
    );
    assert!(
        matches!(&cmds[1], WorkflowCommand::CancelTimer { timer_id } if timer_id.as_str() == "idle"),
        "cmds[1] must be the reset's cancel: {cmds:?}"
    );
    assert!(
        matches!(&cmds[2], WorkflowCommand::ArmTimer { for_await: false, timer_id, .. } if timer_id.as_str() == "idle"),
        "cmds[2] must be the reset's fresh arm (for_await:false): {cmds:?}"
    );
}

#[tokio::test]
async fn await_fire_clears_armed_state_so_reused_id_records_fresh_arm() {
    // Issue #768: consuming a fire must CLEAR the Armed logical state. A
    // LOOP can reuse the same id (arm; await→Fired; arm again, here with a
    // DIFFERENT duration). It must then record a fresh arm per iteration. It
    // must not swallow the second `start_timer` as a duplicate active arm of
    // the now-fired arming. Proven on REPLAY (the harder path):
    // both `TimerStarted`s must be consumed and the reused handle must carry
    // the fresh duration.
    let events = vec![
        wf_started_event(),
        timer_started_event("idle", 300),
        WorkflowEvent::TimerFired {
            timer_id: crate::types::TimerId::new("idle"),
        },
        timer_started_event("idle", 600),
        WorkflowEvent::TimerFired {
            timer_id: crate::types::TimerId::new("idle"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    // Iteration 0.
    let h0 = ctx.start_timer("idle", 300);
    assert_eq!(h0.await_fire().await.expect("await 0"), TimerOutcome::Fired);
    // Iteration 1 reuses the id with a DIFFERENT duration — must NOT be a
    // duplicate no-op; it must consume the second recorded TimerStarted(600).
    let h1 = ctx.start_timer("idle", 600);
    assert_eq!(
        h1.duration_secs(),
        600,
        "the re-armed handle must carry the FRESH duration, not the stale 300"
    );
    assert_eq!(h1.await_fire().await.expect("await 1"), TimerOutcome::Fired);
    assert!(
        ctx.take_deferred_nd_error().is_none(),
        "reusing the id after a fire must not diverge"
    );
    assert!(
        !ctx.history_has_unconsumed_events(),
        "both TimerStarted/TimerFired pairs must be consumed by the loop"
    );
}

#[test]
fn duplicate_active_start_timer_is_idempotent_noop_live() {
    // Issue #768: two `start_timer` calls for one id, with no cancel or
    // reset between them, record exactly ONE arm on the live frontier. The
    // durable row is deduped, so the worker emits one `TimerStarted`. The
    // second call must push NO command and defer no Nd.
    let ctx = WorkflowContext::new_test();
    let _h1 = ctx.start_timer("idle", 300);
    let _h2 = ctx.start_timer("idle", 300); // duplicate active arm
    let cmds = ctx.drain_commands();
    assert_eq!(
        cmds.len(),
        1,
        "a duplicate active arm records nothing: {cmds:?}"
    );
    assert!(matches!(
        &cmds[0],
        WorkflowCommand::ArmTimer { timer_id, duration_secs, for_await: false }
            if timer_id.as_str() == "idle" && *duration_secs == 300
    ));
    assert!(ctx.take_deferred_nd_error().is_none());
}

#[test]
fn duplicate_active_start_timer_does_not_consume_a_second_history_event() {
    // Issue #768: on REPLAY, history holds exactly ONE `TimerStarted`. The
    // first `start_timer` consumes it (Matched). The second must be a
    // no-op. It must not re-run the positional `match_timer_arm`, which
    // would diverge against the next real event. It must not emit a
    // command. Here `TimerFired` is the "next real event" that the second
    // arm must NOT trip over.
    let events = vec![
        wf_started_event(),
        timer_started_event("idle", 300),
        WorkflowEvent::TimerFired {
            timer_id: crate::types::TimerId::new("idle"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let _h1 = ctx.start_timer("idle", 300);
    let _h2 = ctx.start_timer("idle", 300); // duplicate active arm
    assert!(
        ctx.drain_commands().is_empty(),
        "a duplicate active arm emits no command on replay"
    );
    assert!(
        ctx.take_deferred_nd_error().is_none(),
        "the second arm must NOT diverge against the trailing TimerFired"
    );
}

#[test]
fn start_timer_after_cancel_re_matches_history() {
    // The idempotent guard must NOT swallow a genuine re-arm after a cancel:
    // `start_timer; cancel; start_timer` records a full
    // [ArmTimer, CancelTimer, ArmTimer] on the live frontier.
    let ctx = WorkflowContext::new_test();
    let _h1 = ctx.start_timer("idle", 300);
    ctx.cancel_timer("idle").expect("cancel is infallible");
    let _h2 = ctx.start_timer("idle", 300); // re-arm after cancel — NOT a no-op
    let cmds = ctx.drain_commands();
    assert_eq!(
        cmds.len(),
        3,
        "arm + cancel + re-arm after cancel: {cmds:?}"
    );
    assert!(matches!(&cmds[0], WorkflowCommand::ArmTimer { .. }));
    assert!(matches!(&cmds[1], WorkflowCommand::CancelTimer { .. }));
    assert!(matches!(&cmds[2], WorkflowCommand::ArmTimer { .. }));
    assert!(ctx.take_deferred_nd_error().is_none());
}

#[tokio::test]
async fn cancel_then_classic_timer_same_id_emits_start_timer() {
    // Issue #768: after `start_timer("idle")` + `cancel()`, a classic
    // `ctx.timer("idle", ..)` on the live frontier must push a fresh
    // `StartTimer` command. The cancellable arm recorded no durable row, so
    // nothing is wedged and the classic timer arms cleanly.
    // The fresh cancellable arm carries `for_await: false`.
    let ctx = WorkflowContext::new_test();
    let handle = ctx.start_timer("idle", 300);
    handle.cancel().expect("cancel is infallible");
    // `ctx.timer` parks on the live frontier; race it against a timeout to
    // prove it suspends and capture the pushed commands.
    let _ = tokio::time::timeout(std::time::Duration::from_millis(50), ctx.timer("idle", 60)).await;
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 3, "arm + cancel + classic start: {cmds:?}");
    assert!(matches!(
        &cmds[0],
        WorkflowCommand::ArmTimer {
            for_await: false,
            ..
        }
    ));
    assert!(matches!(&cmds[1], WorkflowCommand::CancelTimer { .. }));
    assert!(matches!(&cmds[2], WorkflowCommand::StartTimer { .. }));
    assert!(ctx.take_deferred_nd_error().is_none());
}

#[tokio::test]
async fn classic_timer_reusing_a_live_cancellable_arm_id_fails_fast() {
    // Issue #768: `start_timer("x")` (live arm) followed by a classic
    // `ctx.timer("x")` in the same task must fail fast with a clear
    // deterministic error. It must NOT silently drop the arm event and
    // corrupt history, and it must NOT hang.
    let ctx = WorkflowContext::new_test();
    let _h = ctx.start_timer("x", 30);
    let err = ctx
        .timer("x", 5)
        .await
        .expect_err("same-id collision across the two timer APIs must fail");
    assert!(
        matches!(err, HarvestError::Config(_)),
        "expected a clear Config error, got {err:?}"
    );
    let msg = err.to_string();
    assert!(
        msg.contains("distinct"),
        "error message must guide to distinct ids: {msg}"
    );
    // The classic timer must NOT have pushed a StartTimer (no batch collision).
    let cmds = ctx.drain_commands();
    assert!(
        cmds.iter()
            .all(|c| !matches!(c, WorkflowCommand::StartTimer { .. })),
        "collision must reject before pushing StartTimer: {cmds:?}"
    );
}

#[tokio::test]
async fn classic_timer_with_distinct_id_from_cancellable_arm_still_works() {
    // The distinct-id case is unaffected: `ctx.timer("b")` alongside a
    // cancellable `start_timer("a")` suspends normally.
    let ctx = WorkflowContext::new_test();
    let _h = ctx.start_timer("a", 30);
    let outcome =
        tokio::time::timeout(std::time::Duration::from_millis(50), ctx.timer("b", 5)).await;
    assert!(
        outcome.is_err(),
        "a distinct-id classic timer must suspend, not return"
    );
    let cmds = ctx.drain_commands();
    assert!(
            cmds.iter()
                .any(|c| matches!(c, WorkflowCommand::StartTimer { timer_id, .. } if timer_id.as_str() == "b")),
            "distinct-id classic timer must push its StartTimer: {cmds:?}"
        );
}

#[tokio::test]
async fn cancellable_start_timer_after_classic_timer_same_id_fails_fast() {
    // Issue #768: the classic-first direction, caught at the source. A
    // classic `ctx.timer("x")` used first, then a cancellable
    // `start_timer("x")` on the same id, must be rejected deterministically.
    // `start_timer` returns a handle (not a Result). So the rejection
    // surfaces as a deferred nd error (→ #603 nd-block), and NO `ArmTimer`
    // command is pushed (no batch collision).
    let ctx = WorkflowContext::new_test();
    // Classic timer parks; race it against a timeout so it records its id.
    let _ = tokio::time::timeout(std::time::Duration::from_millis(50), ctx.timer("x", 5)).await;
    let _ = ctx.drain_commands(); // discard the classic StartTimer
    // Cancellable arm reusing the classic id → deferred nd, no arm.
    let _h = ctx.start_timer("x", 30);
    assert!(
        ctx.take_deferred_nd_error().is_some(),
        "classic-first then cancellable same-id must record a deferred nd error"
    );
    let cmds = ctx.drain_commands();
    assert!(
        cmds.iter()
            .all(|c| !matches!(c, WorkflowCommand::ArmTimer { .. })),
        "classic-first collision must reject before pushing ArmTimer: {cmds:?}"
    );
}

#[tokio::test]
async fn cancellable_first_then_classic_same_id_still_fails_fast() {
    // Issue #768: the cancellable-first direction (then classic)
    // stays green and order-independent — `ctx.timer` returns a Config error.
    let ctx = WorkflowContext::new_test();
    let _h = ctx.start_timer("x", 30);
    let err = ctx
        .timer("x", 5)
        .await
        .expect_err("cancellable-first then classic same-id must fail");
    assert!(matches!(err, HarvestError::Config(_)), "got {err:?}");
}

#[tokio::test]
async fn reset_timer_on_a_classic_timer_id_is_a_no_op() {
    // Issue #768: `reset_timer` on a classic
    // timer id must NOT emit a `CancelTimer` (which would delete the classic
    // durable row) nor a fresh `ArmTimer`.
    let ctx = WorkflowContext::new_test();
    ctx.record_classic_timer_id("deadline");
    ctx.reset_timer("deadline", 60)
        .expect("reset is infallible");
    let cmds = ctx.drain_commands();
    assert!(
        cmds.is_empty(),
        "reset_timer on a classic timer id must push no commands: {cmds:?}"
    );
}

#[test]
#[should_panic(expected = "timer_id must be non-empty")]
fn start_timer_panics_on_empty_id() {
    let ctx = WorkflowContext::new_test();
    let _ = ctx.start_timer("", 300);
}

#[test]
fn context_side_effect_returns_recorded_value() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "side_effect:random_num".into(),
            details: serde_json::json!(42),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx.side_effect("random_num", || 99).unwrap();
    assert_eq!(result, 42);

    // No commands during replay.
    assert!(ctx.drain_commands().is_empty());
}

#[test]
fn context_side_effect_emits_marker_during_live_execution() {
    let ctx = WorkflowContext::new_test();

    let result = ctx.side_effect("random_num", || 42).unwrap();
    assert_eq!(result, 42);

    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1);
    match &cmds[0] {
        WorkflowCommand::RecordSideEffect { kind, name, value } => {
            assert_eq!(*kind, crate::event::SideEffectKind::Custom);
            assert_eq!(name.as_deref(), Some("random_num"));
            assert_eq!(value, &serde_json::json!(42));
        }
        _ => panic!("Expected RecordSideEffect command"),
    }
}

#[test]
fn context_random_uuid_returns_recorded_value() {
    let expected_uuid = uuid::Uuid::new_v4();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "side_effect:txn_id".into(),
            details: serde_json::json!(expected_uuid),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx.random_uuid("txn_id").unwrap();
    assert_eq!(result, expected_uuid);
}

#[test]
fn context_random_uuid_emits_marker_during_live_execution() {
    let ctx = WorkflowContext::new_test();

    let result = ctx.random_uuid("txn_id").unwrap();

    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1);
    match &cmds[0] {
        WorkflowCommand::RecordSideEffect { kind, name, value } => {
            assert_eq!(*kind, crate::event::SideEffectKind::Custom);
            assert_eq!(name.as_deref(), Some("txn_id"));
            assert_eq!(value, &serde_json::json!(result));
        }
        _ => panic!("Expected RecordSideEffect command"),
    }
}

// ── Deterministic built-in primitives (issue #384) ────────────────────────

use crate::event::SideEffectKind;

#[test]
fn system_now_emits_side_effect_event_during_live_execution() {
    let ctx = WorkflowContext::new_test();
    let t = ctx.system_now();
    // The captured instant is a real wall-clock value (>= the year 2020).
    assert!(t.as_second() > 1_577_836_800);

    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1);
    match &cmds[0] {
        WorkflowCommand::RecordSideEffect { kind, name, .. } => {
            assert_eq!(*kind, SideEffectKind::Now);
            assert_eq!(*name, None, "built-in primitives have no name");
        }
        other => panic!("expected RecordSideEffect, got {other:?}"),
    }
}

#[test]
fn system_now_replays_recorded_value_verbatim() {
    let frozen_millis = 1_700_000_123_456_i64;
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SideEffectRecorded {
            kind: SideEffectKind::Now,
            name: None,
            value: serde_json::json!(frozen_millis),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let t = ctx.system_now();
    assert_eq!(t.as_millisecond(), frozen_millis);
    // No command emitted on replay.
    assert!(ctx.drain_commands().is_empty());
    assert!(ctx.take_deferred_nd_error().is_none());
}

// ── sleep_until (issue #749) ──────────────────────────────────────────

#[test]
fn remaining_secs_until_truth_table() {
    let base = 1_700_000_000_000_i64;
    let now = Timestamp::from_millisecond(base).unwrap();
    let at = |delta_ms: i64| Timestamp::from_millisecond(base + delta_ms).unwrap();

    // Future: exactly one hour out.
    assert_eq!(remaining_secs_until(at(3_600_000), now), 3600);
    // Exact-now clamps to zero.
    assert_eq!(remaining_secs_until(now, now), 0);
    // Past clamps to zero (never wraps into a multi-year sleep).
    assert_eq!(remaining_secs_until(at(-10_000), now), 0);
    // Sub-second remainders round UP so the wait never resolves early.
    assert_eq!(remaining_secs_until(at(1_500), now), 2);
    assert_eq!(remaining_secs_until(at(1), now), 1);
    assert_eq!(remaining_secs_until(at(999), now), 1);
    // Sub-millisecond remainders round up too (nanosecond-precise) — the
    // millisecond-granular `at()` helper cannot express these, so build the
    // deadlines with micro/nanosecond offsets directly.
    assert_eq!(
        remaining_secs_until(now + jiff::SignedDuration::from_micros(500), now),
        1
    );
    assert_eq!(
        remaining_secs_until(now + jiff::SignedDuration::from_nanos(1), now),
        1
    );
    // A whole second plus a single nanosecond still rounds up to 2.
    assert_eq!(
        remaining_secs_until(
            now + jiff::SignedDuration::from_secs(1) + jiff::SignedDuration::from_nanos(1),
            now
        ),
        2
    );
    // Exactly whole seconds do not round up.
    assert_eq!(remaining_secs_until(at(2_000), now), 2);
    // Large future.
    assert_eq!(
        remaining_secs_until(at(400 * 86_400 * 1000), now),
        400 * 86_400
    );
}

/// Property tests for the `pub(crate)` [`remaining_secs_until`] helper
/// (issue #749 `sleep_until`). Kept in-crate because the fn is not part of
/// the public API, so it cannot be reached from `tests/property/`.
///
/// `PROPTEST_CASES` overrides the (low) default case count; on-disk failure
/// persistence is disabled to keep CI runners artifact-free.
mod remaining_secs_until_props {
    use jiff::{SignedDuration, Timestamp};
    use proptest::prelude::*;

    fn dt(secs: i64, nanos: u32) -> Timestamp {
        Timestamp::new(secs, i32::try_from(nanos).expect("subsecond nanos"))
            .expect("in-range timestamp")
    }

    fn config() -> proptest::test_runner::Config {
        let cases = std::env::var("PROPTEST_CASES")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .filter(|&c| c > 0)
            .unwrap_or(128);
        proptest::test_runner::Config {
            cases,
            failure_persistence: None,
            ..proptest::test_runner::Config::default()
        }
    }

    proptest! {
        #![proptest_config(config())]

        /// Any past-or-equal deadline clamps to zero (never wraps).
        #[test]
        fn past_or_equal_clamps_to_zero(
            secs in 0i64..4_000_000_000,
            nanos in 0u32..1_000_000_000,
            back_ns in 0i64..=10_000_000_000_000,
        ) {
            let now = dt(secs, nanos);
            let deadline = now - SignedDuration::from_nanos(back_ns);
            prop_assert_eq!(super::remaining_secs_until(deadline, now), 0);
        }

        /// A future deadline rounds up: the reconstructed fire instant
        /// (`now + result seconds`) is at or after the deadline — the wait
        /// never resolves strictly before the deadline.
        #[test]
        fn future_deadline_never_fires_early(
            secs in 0i64..4_000_000_000,
            nanos in 0u32..1_000_000_000,
            delta_ns in 1i64..=10_000_000_000_000,
        ) {
            let now = dt(secs, nanos);
            let deadline = now + SignedDuration::from_nanos(delta_ns);
            let result = super::remaining_secs_until(deadline, now);
            prop_assert!(result >= 1, "positive delta produced zero wait");
            let fire_at = now + SignedDuration::from_secs(i64::try_from(result).expect("small result"));
            prop_assert!(fire_at >= deadline, "would fire early: {fire_at} < {deadline}");
        }

        /// An exact whole-second delta is not over-rounded.
        #[test]
        fn whole_seconds_do_not_over_round(
            secs in 0i64..4_000_000_000,
            delta_secs in 0u64..=1_000_000,
        ) {
            let now = dt(secs, 0);
            let deadline = now + SignedDuration::from_secs(i64::try_from(delta_secs).expect("small"));
            prop_assert_eq!(super::remaining_secs_until(deadline, now), delta_secs);
        }
    }
}

#[tokio::test]
async fn sleep_until_live_emits_side_effect_then_timer() {
    let ctx = WorkflowContext::new_test();
    // Base the deadline on a fresh wall-clock read so it is ~1h ahead of
    // the internal `system_now()` capture regardless of `ctx.now()`.
    let deadline = Timestamp::now() + jiff::SignedDuration::from_hours(1);

    let fut = ctx.sleep_until("wake", deadline);
    let mut fut = Box::pin(fut);
    let waker = std::task::Waker::noop();
    let mut poll_cx = std::task::Context::from_waker(waker);
    assert!(
        std::future::Future::poll(fut.as_mut(), &mut poll_cx).is_pending(),
        "live sleep_until must suspend on the durable timer"
    );

    let cmds = ctx.drain_commands();
    assert_eq!(
        cmds.len(),
        2,
        "expected RecordSideEffect(Now) + StartTimer, got {cmds:?}"
    );
    assert!(
        matches!(
            &cmds[0],
            WorkflowCommand::RecordSideEffect {
                kind: SideEffectKind::Now,
                name: None,
                ..
            }
        ),
        "first command must capture the wall clock deterministically, got {cmds:?}"
    );
    let WorkflowCommand::StartTimer {
        timer_id,
        duration_secs,
        ..
    } = &cmds[1]
    else {
        panic!("second command must be StartTimer, got {cmds:?}");
    };
    assert_eq!(timer_id.as_str(), "wake");
    // ~3600s, but the exact whole-second value depends on sub-second timing.
    // `deadline` is a full-precision `Timestamp::now() + 1h`. The internal
    // `system_now()` capture truncates to whole milliseconds. In the same
    // wall-clock millisecond, the remaining delta is `1h + frac_ms`, and
    // the nanosecond-precise round-up yields 3601. A millisecond or two
    // between the reads gives 3600, or 3599 under load. All three are
    // correct "never resolve before the deadline" outcomes.
    assert!(
        (3599..=3601).contains(duration_secs),
        "expected ~3600s remaining, got {duration_secs}"
    );
}

#[tokio::test]
async fn sleep_until_past_deadline_starts_zero_duration_timer() {
    let ctx = WorkflowContext::new_test();
    let deadline = Timestamp::now() - crate::time::days(365);

    let fut = ctx.sleep_until("wake", deadline);
    let mut fut = Box::pin(fut);
    let waker = std::task::Waker::noop();
    let mut poll_cx = std::task::Context::from_waker(waker);
    assert!(std::future::Future::poll(fut.as_mut(), &mut poll_cx).is_pending());

    let cmds = ctx.drain_commands();
    let WorkflowCommand::StartTimer { duration_secs, .. } = &cmds[1] else {
        panic!("expected StartTimer as second command, got {cmds:?}");
    };
    assert_eq!(
        *duration_secs, 0,
        "a past deadline must clamp to a zero-duration timer (fires next poll)"
    );
}

#[tokio::test]
async fn sleep_until_replays_recorded_timer_without_new_commands() {
    // Frozen `system_now()` capture and a deadline exactly one hour after
    // it, so the recorded timer duration is a consistent 3600s.
    let frozen_millis = 1_700_000_000_000_i64;
    let deadline_millis = frozen_millis + 3_600_000;
    let d = remaining_secs_until(
        Timestamp::from_millisecond(deadline_millis).unwrap(),
        Timestamp::from_millisecond(frozen_millis).unwrap(),
    );
    assert_eq!(d, 3600, "fixture math must be internally consistent");

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SideEffectRecorded {
            kind: SideEffectKind::Now,
            name: None,
            value: serde_json::json!(frozen_millis),
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("wake"),
            duration_secs: d,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("wake"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let deadline = Timestamp::from_millisecond(deadline_millis).unwrap();
    let result = ctx.sleep_until("wake", deadline).await;
    assert!(
        result.is_ok(),
        "recorded sleep_until must replay cleanly: {result:?}"
    );
    assert!(
        ctx.drain_commands().is_empty(),
        "replay must not emit new commands"
    );
    assert!(ctx.take_deferred_nd_error().is_none());
}

// ── timer_business_days (issue #806) ──────────────────────────────────

/// A live context frozen at `anchor`, carrying `cals` in shared state.
///
/// The `WorkflowStarted` timestamp seeds `start_time`.
/// `with_advancing_timer_clock` makes `business_day_anchor()` read that
/// virtual clock, not the real wall clock. So every business-day test is
/// hermetic across all seven weekdays (issue #806 R6).
#[cfg(test)]
fn bd_ctx(anchor: Timestamp, cals: crate::calendar::BusinessCalendars) -> WorkflowContext {
    bd_ctx_with_events(anchor, cals, vec![])
}

#[cfg(test)]
fn bd_ctx_with_events(
    anchor: Timestamp,
    cals: crate::calendar::BusinessCalendars,
    mut tail: Vec<WorkflowEvent>,
) -> WorkflowContext {
    let mut events = vec![WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: anchor,
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }];
    events.append(&mut tail);
    let mut map: SharedStateMap = HashMap::new();
    map.insert(
        std::any::TypeId::of::<crate::calendar::BusinessCalendars>(),
        Box::new(cals),
    );
    WorkflowContext::for_replay_with_state(ExecutionId::new(), events, std::sync::Arc::new(map))
        .with_advancing_timer_clock()
}

#[cfg(test)]
fn bd_utc(s: &str) -> Timestamp {
    s.parse::<Timestamp>().expect("valid RFC 3339 instant")
}

#[cfg(test)]
fn bd_poll_pending<T>(fut: impl std::future::Future<Output = HarvestResult<T>>) {
    let mut fut = Box::pin(fut);
    let waker = std::task::Waker::noop();
    let mut poll_cx = std::task::Context::from_waker(waker);
    assert!(
        std::future::Future::poll(fut.as_mut(), &mut poll_cx).is_pending(),
        "the call must suspend on its durable timer"
    );
}

#[tokio::test]
async fn business_day_reused_id_second_call_is_still_a_prologue_error() {
    // Replay regression. The prologue's "is a snapshot registered?" guard
    // was skipped when ANY freeze under this name existed in history, a
    // GLOBAL name scan. But `side_effect` matches POSITIONALLY. So in the
    // documented poll-loop idiom
    //
    //     loop { ctx.timer_business_days("poll", 1, cal).await?; ... }
    //
    // iteration 2+ is a FRESH dispatch that the scan reported as
    // already-frozen. On a worker without the snapshot it fell through to
    // the freeze with `holidays: None`. That DURABLY recorded an
    // `UnknownCalendar` rejection that replays forever and needs a
    // workflow reset. The guard exists to prevent exactly that poisoning.
    // Iteration 1 would have produced the retryable prologue error.
    //
    // Build iteration 1's real recorded history WITH a snapshot, then
    // re-drive it WITHOUT one.
    let cals = crate::calendar::BusinessCalendars::new().with_calendar("biz", []);
    let warm = bd_ctx(bd_utc("2026-07-02T09:00:00Z"), cals);
    bd_poll_pending(warm.timer_business_days("poll", 1, "biz"));
    let freeze_name = match &warm.drain_commands()[0] {
        WorkflowCommand::RecordSideEffect { name: Some(n), .. } => n.clone(),
        other => panic!("expected a freeze command, got {other:?}"),
    };

    // History as iteration 1 left it: freeze + armed timer + fired timer.
    let recorded = vec![
        WorkflowEvent::SideEffectRecorded {
            kind: SideEffectKind::Custom,
            name: Some(freeze_name),
            value: serde_json::to_value(FrozenBusinessDay::resolved(
                bd_utc("2026-07-02T09:00:00Z"),
                "biz".into(),
                &crate::calendar::BusinessDayResolution {
                    deadline: bd_utc("2026-07-03T09:00:00Z"),
                    skipped: vec![],
                },
                None,
            ))
            .expect("serializes"),
        },
        WorkflowEvent::TimerStarted {
            timer_id: crate::types::TimerId::new("poll"),
            duration_secs: 86_400,
        },
        WorkflowEvent::TimerFired {
            timer_id: crate::types::TimerId::new("poll"),
        },
    ];

    // A worker that does NOT hold the snapshot (heterogeneous fleet
    // mid-deploy, or the DB-loaded-snapshot path).
    let ctx = WorkflowContext::for_replay_with_state(
        ExecutionId::new(),
        {
            let mut ev = vec![WorkflowEvent::WorkflowStarted {
                input: Value::Null,
                timestamp: bd_utc("2026-07-02T09:00:00Z"),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            }];
            ev.extend(recorded);
            ev
        },
        std::sync::Arc::new(HashMap::new()),
    )
    .with_advancing_timer_clock();

    // Iteration 1 replays from the frozen record -- no snapshot needed.
    ctx.timer_business_days("poll", 1, "biz")
        .await
        .expect("iteration 1 must replay from its frozen record");

    // Iteration 2 is a FRESH dispatch on a worker without the snapshot. It
    // must FREEZE an UnknownCalendar outcome. "Is this calendar available
    // here?" is worker-local deployment state. An early return would make
    // the recording worker and a corrected worker take different branches,
    // so replay would diverge.
    let err = ctx
        .timer_business_days("poll", 1, "biz")
        .await
        .expect_err("iteration 2 is a fresh dispatch with no snapshot");
    assert!(
        matches!(&err, HarvestError::NotFound(m) if m.contains("biz")),
        "an unavailable calendar must surface as the frozen NotFound naming \
             the calendar; got {err:?}"
    );
    let cmds = ctx.drain_commands();
    assert!(
        cmds.iter().any(|c| matches!(
            c,
            WorkflowCommand::RecordSideEffect { name: Some(n), .. }
                if n == "__harvest_business_day:2:poll"
        )),
        "iteration 2 must FREEZE under its OWN sequence number (2) so the \
             replayed outcome is stable on every worker; got {cmds:?}"
    );
}

#[tokio::test]
async fn timer_business_days_live_records_one_freeze_then_timer() {
    // Thursday 2026-07-02T09:00Z + 2 business days = Monday 2026-07-06T09:00Z
    // (Sat 07-04 / Sun 07-05 stepped over) = 4 calendar days = 345_600s.
    let cals = crate::calendar::BusinessCalendars::new().with_calendar("biz", []);
    let ctx = bd_ctx(bd_utc("2026-07-02T09:00:00Z"), cals);

    bd_poll_pending(ctx.timer_business_days("t1", 2, "biz"));

    let cmds = ctx.drain_commands();
    assert_eq!(
        cmds.len(),
        2,
        "exactly ONE freeze + ONE timer -- no separate Now capture: {cmds:?}"
    );
    assert!(
        matches!(
            &cmds[0],
            WorkflowCommand::RecordSideEffect {
                kind: SideEffectKind::Custom,
                name: Some(n),
                ..
            } if n == "__harvest_business_day:1:t1"
        ),
        "first command must be the single business-day freeze, got {cmds:?}"
    );
    let WorkflowCommand::StartTimer {
        timer_id,
        duration_secs,
        ..
    } = &cmds[1]
    else {
        panic!("second command must be StartTimer, got {cmds:?}");
    };
    assert_eq!(timer_id.as_str(), "t1");
    assert_eq!(*duration_secs, 4 * 86_400, "Thu 09:00Z -> Mon 09:00Z");
}

#[tokio::test]
async fn timer_business_days_skips_a_holiday() {
    let cals = crate::calendar::BusinessCalendars::new()
        .with_calendar("biz", [crate::time::date_ymd(2026, 7, 6).expect("valid")]);
    let ctx = bd_ctx(bd_utc("2026-07-02T09:00:00Z"), cals);

    bd_poll_pending(ctx.timer_business_days("t1", 2, "biz"));

    let cmds = ctx.drain_commands();
    let WorkflowCommand::StartTimer { duration_secs, .. } = &cmds[1] else {
        panic!("expected StartTimer, got {cmds:?}");
    };
    assert_eq!(
        *duration_secs,
        5 * 86_400,
        "Mon 07-06 is a holiday -> Tue 07-07"
    );
}

#[tokio::test]
async fn business_days_from_now_records_only_the_freeze() {
    let cals = crate::calendar::BusinessCalendars::new().with_calendar("biz", []);
    let ctx = bd_ctx(bd_utc("2026-07-02T09:00:00Z"), cals);

    let deadline = ctx
        .business_days_from_now("d1", 2, "biz")
        .expect("resolves");
    assert_eq!(deadline, bd_utc("2026-07-06T09:00:00Z"));

    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1, "no timer is armed: {cmds:?}");
    assert!(matches!(
        &cmds[0],
        WorkflowCommand::RecordSideEffect {
            kind: SideEffectKind::Custom,
            name: Some(n),
            ..
        } if n == "__harvest_business_day:1:d1"
    ));
}

// ── Deployment-dependent outcomes are FROZEN (issue #806) ───

#[tokio::test]
async fn business_day_missing_calendars_freezes_unknown_calendar() {
    // No BusinessCalendars in shared state. "Is this calendar available on
    // this worker?" is worker-local deployment state, so the outcome MUST
    // be frozen. An early return would let the recording worker and a
    // corrected worker take different branches, diverging on replay.
    let ctx = WorkflowContext::new_test();
    let err = ctx
        .timer_business_days("t1", 2, "biz")
        .await
        .expect_err("must reject");
    assert!(
        matches!(&err, HarvestError::NotFound(m) if m.contains("biz")),
        "expected the frozen NotFound naming the calendar, got {err:?}"
    );
    let cmds = ctx.drain_commands();
    assert!(
        cmds.iter().any(|c| matches!(
            c,
            WorkflowCommand::RecordSideEffect {
                kind: SideEffectKind::Custom,
                name: Some(n),
                ..
            } if n == "__harvest_business_day:1:t1"
        )),
        "a deployment-dependent outcome must be FROZEN so every later replay \
             reproduces it verbatim; got {cmds:?}"
    );
}

/// Issue #806 regression: a workflow CATCHES the unavailable-calendar
/// error and records something after it. It must still replay cleanly
/// once the operator registers the calendar.
///
/// Falsifiable by construction. Deploy A records
/// `[WorkflowStarted, <freeze>, TimerStarted(fallback)]`. Deploy B replays
/// with the calendar now registered. If the outcome were NOT frozen, the
/// freeze would land where history holds `TimerStarted`. This call would
/// then return `NonDeterministic`, not the caught error.
#[tokio::test]
async fn business_day_caught_unavailable_calendar_replays_after_the_fix() {
    let anchor = bd_utc("2026-07-02T09:00:00Z");

    // ── Deploy A: the calendar is not registered. ──
    let deploy_a = WorkflowContext::new_test();
    let err = deploy_a
        .timer_business_days("t1", 2, "biz")
        .await
        .expect_err("deploy A has no calendar");
    assert!(matches!(&err, HarvestError::NotFound(_)));
    // The workflow catches it and arms a fallback timer instead.
    let mut recorded: Vec<WorkflowEvent> = deploy_a
        .drain_commands()
        .iter()
        .filter_map(|c| match c {
            WorkflowCommand::RecordSideEffect { kind, name, value } => {
                Some(WorkflowEvent::SideEffectRecorded {
                    kind: *kind,
                    name: name.clone(),
                    value: value.clone(),
                })
            }
            _ => None,
        })
        .collect();
    assert_eq!(recorded.len(), 1, "deploy A must have frozen the outcome");
    recorded.push(WorkflowEvent::TimerStarted {
        timer_id: crate::types::TimerId::new("fallback"),
        duration_secs: 3600,
    });

    // ── Deploy B: the operator registered the calendar. ──
    let deploy_b = bd_ctx_with_events(
        anchor,
        crate::calendar::BusinessCalendars::new().with_calendar("biz", []),
        recorded,
    );
    let replayed = deploy_b
        .timer_business_days("t1", 2, "biz")
        .await
        .expect_err("the frozen outcome must replay verbatim");
    assert!(
        matches!(&replayed, HarvestError::NotFound(m) if m.contains("biz")),
        "replay must reproduce the CAUGHT error, not diverge; got {replayed:?}"
    );
    assert!(
        !matches!(&replayed, HarvestError::NonDeterministic { .. }),
        "the whole point: a corrected deployment must not nd-block this run"
    );
    // And the fallback timer still matches at its recorded position.
    bd_poll_pending(deploy_b.timer("fallback", 3600));
}

#[tokio::test]
async fn business_day_namespace_collision_records_no_command() {
    let cals = crate::calendar::BusinessCalendars::new().with_calendar("biz", []);
    let ctx = bd_ctx(bd_utc("2026-07-02T09:00:00Z"), cals);
    // Arm a cancellable timer on the same id first (issue #768 namespace).
    let _handle = ctx.start_timer("t1", 60);
    let before = ctx.drain_commands().len();
    assert_eq!(before, 1, "start_timer records its own arm command");

    let err = ctx
        .timer_business_days("t1", 2, "biz")
        .await
        .expect_err("must reject the cross-API id collision");
    assert!(
        matches!(&err, HarvestError::Config(m) if m.contains("distinct timer ids")),
        "expected the cross-API collision Config error, got {err:?}"
    );
    assert!(
        ctx.drain_commands().is_empty(),
        "the collision check must be HOISTED ABOVE the freeze -- otherwise a \
             collision records an orphaned SideEffectRecorded"
    );
}

#[tokio::test]
async fn business_day_invalid_n_records_no_command() {
    let cals = crate::calendar::BusinessCalendars::new().with_calendar("biz", []);
    let ctx = bd_ctx(bd_utc("2026-07-02T09:00:00Z"), cals);
    let err = ctx
        .timer_business_days("t1", u32::MAX, "biz")
        .await
        .expect_err("must reject an out-of-range n");
    assert!(
        matches!(&err, HarvestError::Config(m) if m.contains("MAX_BUSINESS_DAYS")),
        "expected a Config error naming the bound, got {err:?}"
    );
    assert!(
        ctx.drain_commands().is_empty(),
        "an out-of-range n must record nothing"
    );
}

#[tokio::test]
async fn every_failure_path_pushes_zero_start_timer_commands() {
    // The other half of the "never silently fire now" pair: a regression
    // that mapped a rejection to Ok(0) would still pass
    // `n_zero_on_business_day_yields_duration_zero`, but fails here.
    let cals = crate::calendar::BusinessCalendars::new().with_calendar_covering(
        "biz",
        [],
        crate::time::date_ymd(2026, 7, 3).expect("valid"),
    );
    for (label, id, n, cal) in [
        ("missing calendar name", "a", 2_u32, "typo"),
        ("coverage exhausted", "b", 5, "biz"),
        ("n out of range", "c", u32::MAX, "biz"),
    ] {
        let ctx = bd_ctx(
            bd_utc("2026-07-02T09:00:00Z"),
            crate::calendar::BusinessCalendars::clone(&cals),
        );
        let res = ctx.timer_business_days(id, n, cal).await;
        assert!(res.is_err(), "{label} must be an Err, never Ok");
        let start_timers = ctx
            .drain_commands()
            .into_iter()
            .filter(|c| matches!(c, WorkflowCommand::StartTimer { .. }))
            .count();
        assert_eq!(
            start_timers, 0,
            "{label} must never arm a timer (a zero-duration timer would \
                 escalate IMMEDIATELY instead of at the business deadline)"
        );
    }
}

// ── Frozen rejections replay identically (issue #806) ─────────────────

/// Drive once against `cals`, capture the recorded freeze, then re-drive the
/// recorded history against `corrected` and return both errors.
#[cfg(test)]
async fn bd_frozen_rejection_round_trip(
    cals: crate::calendar::BusinessCalendars,
    corrected: crate::calendar::BusinessCalendars,
    n: u32,
    calendar: &str,
) -> (HarvestError, HarvestError) {
    let anchor = bd_utc("2026-07-02T09:00:00Z");
    let ctx = bd_ctx(anchor, cals);
    let first = ctx
        .timer_business_days("t1", n, calendar)
        .await
        .expect_err("first drive must reject");

    let cmds = ctx.drain_commands();
    let WorkflowCommand::RecordSideEffect { kind, name, value } = &cmds[0] else {
        panic!("expected the rejection to be FROZEN as a side effect, got {cmds:?}");
    };
    let recorded = WorkflowEvent::SideEffectRecorded {
        kind: *kind,
        name: name.clone(),
        value: value.clone(),
    };

    // Re-drive with a calendar that WOULD resolve successfully.
    let replay = bd_ctx_with_events(anchor, corrected, vec![recorded]);
    let second = replay
        .timer_business_days("t1", n, calendar)
        .await
        .expect_err("the frozen rejection must replay identically");
    (first, second)
}

/// An unknown calendar NAME is a **prologue** error, not a frozen one.
///
/// It is the same class of misconfiguration as no registered snapshot at
/// all: a typo, or a worker built from a partial registration. So it records
/// nothing, and a redeploy that fixes the name lets the call succeed.
///
/// Freezing it instead would durably poison every in-flight execution and
/// force a per-execution workflow reset even after the operator corrected
/// the registration (issue #806 review).
#[tokio::test]
async fn business_day_unknown_calendar_is_frozen_not_returned_early() {
    let anchor = bd_utc("2026-07-02T09:00:00Z");
    let ctx = bd_ctx(
        anchor,
        crate::calendar::BusinessCalendars::new().with_calendar("biz", []),
    );
    let err = ctx
        .timer_business_days("t1", 2, "typo")
        .await
        .expect_err("an unknown calendar must reject");
    assert!(
        matches!(&err, HarvestError::NotFound(m) if m.contains("typo")),
        "unknown calendar must be a typed NotFound naming the requested \
             calendar, got {err:?}"
    );
    // The message must NOT list the worker's registered calendars. That set
    // is worker-local. In a FROZEN outcome, it would make the replayed
    // message differ between workers.
    assert!(
        !format!("{err}").contains("biz"),
        "the frozen message must not carry worker-local registered names: {err}"
    );
    let cmds = ctx.drain_commands();
    assert!(
        cmds.iter().any(|c| matches!(
            c,
            WorkflowCommand::RecordSideEffect { name: Some(n), .. }
                if n == "__harvest_business_day:1:t1"
        )),
        "a typo'd calendar name is worker-local deployment state, so it must \
             be FROZEN rather than returned early; got {cmds:?}"
    );

    // A NEW execution started after the registration is fixed resolves
    // normally — only runs that already froze the outcome need a reset.
    let fixed = bd_ctx(
        anchor,
        crate::calendar::BusinessCalendars::new().with_calendar("typo", []),
    );
    bd_poll_pending(fixed.timer_business_days("t1", 2, "typo"));
    let cmds = fixed.drain_commands();
    assert!(
        matches!(cmds.first(), Some(WorkflowCommand::RecordSideEffect { .. })),
        "a fresh execution must freeze a real resolution, got {cmds:?}"
    );
}

#[tokio::test]
async fn business_day_coverage_exhausted_is_frozen_rejection() {
    let horizon = crate::time::date_ymd(2026, 7, 3).expect("valid");
    let (first, second) = bd_frozen_rejection_round_trip(
        crate::calendar::BusinessCalendars::new().with_calendar_covering("biz", [], horizon),
        // The corrected snapshot extends coverage well past the deadline.
        crate::calendar::BusinessCalendars::new().with_calendar_covering(
            "biz",
            [],
            crate::time::date_ymd(2027, 12, 31).expect("valid"),
        ),
        5,
        "biz",
    )
    .await;
    assert!(
        matches!(&first, HarvestError::Config(m) if m.contains("2026-07-03")),
        "coverage exhaustion must name the horizon, got {first:?}"
    );
    assert_eq!(
        first.to_string(),
        second.to_string(),
        "extending the calendar must NOT retroactively resolve a frozen rejection"
    );
}

#[tokio::test]
async fn distinct_error_variants_for_prologue_vs_frozen() {
    // A future consolidation that collapsed these onto one variant would
    // silently change which failures are frozen vs returned early.

    // Prologue: `n` over the cap is a pure function of the ARGUMENT, so it
    // fires identically everywhere -> Config, zero commands.
    let cals = crate::calendar::BusinessCalendars::new().with_calendar("biz", []);
    let ctx = bd_ctx(bd_utc("2026-07-02T09:00:00Z"), cals);
    let prologue = ctx
        .timer_business_days("t1", crate::calendar::MAX_BUSINESS_DAYS + 1, "biz")
        .await
        .expect_err("prologue");
    assert!(
        matches!(prologue, HarvestError::Config(_)),
        "prologue (n over cap, deterministic) => Config"
    );
    assert!(ctx.drain_commands().is_empty(), "prologue records nothing");

    // Frozen: no snapshot at all is WORKER-LOCAL state -> NotFound, recorded.
    let ctx = WorkflowContext::new_test();
    let absent = ctx
        .timer_business_days("t2", 2, "biz")
        .await
        .expect_err("snapshot absent");
    assert!(
        matches!(absent, HarvestError::NotFound(_)),
        "frozen (calendar unavailable) => NotFound"
    );
    assert!(
        !ctx.drain_commands().is_empty(),
        "an unavailable calendar MUST be frozen, not returned early"
    );

    // Frozen: snapshot present but the NAME is absent -> same class.
    let cals = crate::calendar::BusinessCalendars::new().with_calendar("biz", []);
    let ctx = bd_ctx(bd_utc("2026-07-02T09:00:00Z"), cals);
    let unknown = ctx
        .timer_business_days("t3", 2, "nope")
        .await
        .expect_err("unknown calendar name");
    assert!(
        matches!(unknown, HarvestError::NotFound(_)),
        "frozen (unknown calendar NAME) => NotFound"
    );
    assert!(
        !ctx.drain_commands().is_empty(),
        "an unknown calendar name is worker-local state, so it MUST be frozen"
    );

    // Frozen: coverage exhausted -> Config, and it IS recorded.
    let horizon = crate::time::date_ymd(2026, 7, 3).expect("valid");
    let cals = crate::calendar::BusinessCalendars::new().with_calendar_covering("biz", [], horizon);
    let ctx = bd_ctx(bd_utc("2026-07-02T09:00:00Z"), cals);
    let frozen = ctx
        .timer_business_days("t3", 5, "biz")
        .await
        .expect_err("coverage exhausted");
    assert!(
        matches!(frozen, HarvestError::Config(_)),
        "frozen (coverage exhausted, needs a reset) => Config"
    );
    assert!(
        matches!(
            ctx.drain_commands().first(),
            Some(WorkflowCommand::RecordSideEffect { .. })
        ),
        "a coverage rejection MUST be frozen so a catching workflow replays \
             the same branch"
    );
}

// ── Semantics + boundary pins (issue #806) ────────────────────────────

#[tokio::test]
async fn n_zero_on_business_day_yields_duration_zero() {
    let cals = crate::calendar::BusinessCalendars::new().with_calendar("biz", []);
    let ctx = bd_ctx(bd_utc("2026-07-02T09:00:00Z"), cals);
    bd_poll_pending(ctx.timer_business_days("t1", 0, "biz"));
    let cmds = ctx.drain_commands();
    let WorkflowCommand::StartTimer { duration_secs, .. } = &cmds[1] else {
        panic!("expected StartTimer, got {cmds:?}");
    };
    assert_eq!(
        *duration_secs, 0,
        "n = 0 on a business instant fires at the anchor"
    );
}

#[tokio::test]
async fn n_zero_on_a_weekend_rolls_forward_to_monday() {
    let cals = crate::calendar::BusinessCalendars::new().with_calendar("biz", []);
    // Saturday 2026-07-04.
    let ctx = bd_ctx(bd_utc("2026-07-04T09:00:00Z"), cals);
    bd_poll_pending(ctx.timer_business_days("t1", 0, "biz"));
    let cmds = ctx.drain_commands();
    let WorkflowCommand::StartTimer { duration_secs, .. } = &cmds[1] else {
        panic!("expected StartTimer, got {cmds:?}");
    };
    assert_eq!(
        *duration_secs,
        2 * 86_400,
        "Sat -> Mon, never 'one day later'"
    );
}

#[tokio::test]
async fn utc_midnight_boundary_anchor_shifts_a_business_day() {
    // KNOWN LIMITATION pin (issue #806): business days count on UTC dates.
    // So two anchors two seconds apart across UTC midnight resolve one
    // business day apart. This is documented, not fixed. A per-call
    // timezone is a named follow-up. This test makes any change to the
    // limitation visible.
    let mk = |anchor: &str| {
        let cals = crate::calendar::BusinessCalendars::new().with_calendar("biz", []);
        let ctx = bd_ctx(bd_utc(anchor), cals);
        let deadline = ctx.business_days_from_now("d", 1, "biz").expect("resolves");
        crate::time::utc_date(deadline)
    };
    // Friday 23:59:59Z -> +1 business day = Monday.
    assert_eq!(
        mk("2026-07-03T23:59:59Z"),
        crate::time::date_ymd(2026, 7, 6).expect("valid"),
    );
    // Two seconds later it is Saturday in UTC -> +1 business day = Tuesday.
    assert_eq!(
        mk("2026-07-04T00:00:01Z"),
        crate::time::date_ymd(2026, 7, 7).expect("valid"),
    );

    // The SHARPER form of the same limitation. For a deployment east of
    // UTC, the roll-forward of `n = 0` can be entirely SUPPRESSED. Sat
    // 2026-07-04 08:00 in UTC+10 is Fri 2026-07-03 22:00 UTC, a UTC
    // business day. So `n = 0` fires at once, though it is locally a
    // Saturday. It does not roll forward to the local Monday.
    let mk0 = |anchor: &str| {
        let cals = crate::calendar::BusinessCalendars::new().with_calendar("biz", []);
        let ctx = bd_ctx(bd_utc(anchor), cals);
        ctx.business_days_from_now("d", 0, "biz").expect("resolves")
    };
    let local_saturday_in_utc_plus_10 = bd_utc("2026-07-03T22:00:00Z");
    assert_eq!(
        mk0("2026-07-03T22:00:00Z"),
        local_saturday_in_utc_plus_10,
        "n = 0 fires at the anchor because the UTC date is Friday -- the \
             local-Saturday roll-forward is suppressed (known limitation)"
    );
}

#[tokio::test]
async fn business_day_history_event_types_are_exact() {
    // AC: no new WorkflowEvent variant. The live command sequence maps onto
    // exactly the two EXISTING event types.
    let cals = crate::calendar::BusinessCalendars::new().with_calendar("biz", []);
    let ctx = bd_ctx(bd_utc("2026-07-02T09:00:00Z"), cals);
    bd_poll_pending(ctx.timer_business_days("t1", 2, "biz"));
    let kinds: Vec<&'static str> = ctx
        .drain_commands()
        .iter()
        .map(|c| match c {
            WorkflowCommand::RecordSideEffect { .. } => "SideEffectRecorded",
            WorkflowCommand::StartTimer { .. } => "TimerStarted",
            other => panic!("unexpected command {other:?}"),
        })
        .collect();
    assert_eq!(kinds, vec!["SideEffectRecorded", "TimerStarted"]);
}

#[test]
fn frozen_business_day_payload_round_trips() {
    // R11: the frozen payload carries a `v` schema tag so it can evolve
    // without breaking already-recorded histories.
    let anchor = bd_utc("2026-07-02T09:00:00Z");
    let res = crate::calendar::BusinessDayResolution {
        deadline: bd_utc("2026-07-06T09:00:00Z"),
        skipped: vec![crate::time::date_ymd(2026, 7, 4).expect("valid")],
    };
    for original in [
        FrozenBusinessDay::resolved(anchor, "biz".into(), &res, None),
        FrozenBusinessDay::unknown_calendar(anchor, "biz".into()),
        FrozenBusinessDay::rejected(
            anchor,
            "biz".into(),
            crate::calendar::BusinessDayRejection::ScanExhausted { scanned_days: 21 },
        ),
    ] {
        let json = serde_json::to_value(&original).expect("serializes");
        assert_eq!(json["v"], 1, "schema version tag is present: {json}");
        let back: FrozenBusinessDay = serde_json::from_value(json).expect("round-trips");
        assert_eq!(back, original);
    }
}

#[tokio::test]
async fn freeze_completes_well_under_a_decision_budget_at_max_n() {
    // R10: a decision cycle must stay cheap. The scan is bounded and uses
    // BTreeSet lookups, so even MAX_BUSINESS_DAYS is cheap.
    // Every tenth day stays open, so no run is longer than 30 days (issue #1968).
    let holidays: Vec<jiff::civil::Date> = (0..400)
        .filter(|i| i % 10 != 0)
        .filter_map(|i| {
            crate::time::date_ymd(2026, 1, 1)?
                .checked_add(jiff::Span::new().days(i))
                .ok()
        })
        .collect();
    let cals = crate::calendar::BusinessCalendars::new().with_calendar("biz", holidays);
    // A shared CI runner can preempt one scan for longer than the budget.
    // Preemption only adds time, so the fastest of several scans measures
    // the scan cost. Each scan gets a fresh context and its own outcome check.
    let mut fastest = std::time::Duration::MAX;
    for _ in 0..5 {
        let ctx = bd_ctx(bd_utc("2026-07-02T09:00:00Z"), cals.clone());
        let start = std::time::Instant::now();
        let out = ctx.business_days_from_now("d", crate::calendar::MAX_BUSINESS_DAYS, "biz");
        fastest = fastest.min(start.elapsed());
        // Assert the outcome, not just the timing: discarding the Result would
        // let the scan bail out immediately with an error and still "pass".
        // With no declared coverage horizon the resolution must SUCCEED, and it
        // must land past the 400-day holiday span.
        let deadline = out.expect("MAX_BUSINESS_DAYS must resolve, not reject");
        assert!(
            deadline > bd_utc("2027-02-05T00:00:00Z"),
            "MAX_BUSINESS_DAYS (~14 years) must land far in the future, got {deadline}"
        );
    }
    assert!(
        fastest < std::time::Duration::from_millis(50),
        "the bounded scan must stay far under 50 ms, the fastest of 5 took {fastest:?}"
    );
}

/// The `MAX_BUSINESS_DAYS` boundary: exactly the cap is accepted, one past
/// it is a prologue rejection with **zero** commands recorded.
#[test]
fn max_business_days_boundary_accepts_cap_and_rejects_cap_plus_one() {
    let cals = crate::calendar::BusinessCalendars::new().with_calendar("biz", []);
    let at_cap = bd_ctx(bd_utc("2026-07-02T09:00:00Z"), cals.clone());
    assert!(
        at_cap
            .business_days_from_now("ok", crate::calendar::MAX_BUSINESS_DAYS, "biz")
            .is_ok(),
        "exactly MAX_BUSINESS_DAYS must be accepted"
    );

    let over = bd_ctx(bd_utc("2026-07-02T09:00:00Z"), cals);
    let err = over
        .business_days_from_now("bad", crate::calendar::MAX_BUSINESS_DAYS + 1, "biz")
        .expect_err("one past the cap must be rejected");
    assert!(
        matches!(err, HarvestError::Config(ref m) if m.contains("MAX_BUSINESS_DAYS")),
        "the over-cap rejection must name the bound, got: {err}"
    );
    assert!(
        over.drain_commands().is_empty(),
        "an over-cap rejection is a PROLOGUE error: it must record no commands"
    );
}

#[test]
fn new_uuid_is_v7_and_captured() {
    let ctx = WorkflowContext::new_test();
    let id = ctx.new_uuid();
    assert_eq!(id.get_version_num(), 7, "new_uuid must mint a UUIDv7");
    let cmds = ctx.drain_commands();
    assert!(matches!(
        &cmds[0],
        WorkflowCommand::RecordSideEffect {
            kind: SideEffectKind::Uuid,
            name: None,
            ..
        }
    ));
}

#[test]
fn new_uuid_replays_recorded_value() {
    let expected = uuid::Uuid::now_v7();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SideEffectRecorded {
            kind: SideEffectKind::Uuid,
            name: None,
            value: serde_json::json!(expected),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    assert_eq!(ctx.new_uuid(), expected);
}

#[test]
fn random_helpers_replay_recorded_values() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SideEffectRecorded {
            kind: SideEffectKind::Random,
            name: None,
            value: serde_json::json!(42_u64),
        },
        WorkflowEvent::SideEffectRecorded {
            kind: SideEffectKind::Random,
            name: None,
            value: serde_json::json!(7_i32),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    assert_eq!(ctx.random_u64(), 42);
    assert_eq!(ctx.random_range(0..100_i32), 7);
    assert!(ctx.take_deferred_nd_error().is_none());
}

#[test]
fn random_f64_rejects_out_of_domain_replayed_value() {
    // A call site changed from random_u64() to random_f64(): the recorded
    // draw (42) deserializes fine as 42.0 but violates the [0, 1) contract.
    // It must be reported as drift, not silently returned.
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SideEffectRecorded {
            kind: SideEffectKind::Random,
            name: None,
            value: serde_json::json!(42_u64),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let v = ctx.random_f64();
    assert!(
        (0.0..1.0).contains(&v),
        "fallback draw must still honour the contract"
    );
    let nd = ctx
        .take_deferred_nd_error()
        .expect("out-of-domain replay must record drift");
    assert!(nd.contains("side-effect drift mismatch"), "{nd}");
    assert!(nd.contains("out-of-domain"), "{nd}");
}

#[test]
fn random_f64_replays_valid_recorded_value() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SideEffectRecorded {
            kind: SideEffectKind::Random,
            name: None,
            value: serde_json::json!(0.25_f64),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    assert!((ctx.random_f64() - 0.25).abs() < f64::EPSILON);
    assert!(ctx.take_deferred_nd_error().is_none());
}

#[test]
fn random_range_rejects_out_of_range_replayed_value() {
    // History captured 7 from random_range(0..100); the code now narrows to
    // 0..5. The replayed 7 is outside the current range and must drift.
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SideEffectRecorded {
            kind: SideEffectKind::Random,
            name: None,
            value: serde_json::json!(7_i32),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let v: i32 = ctx.random_range(0..5_i32);
    assert!((0..5).contains(&v), "fallback draw must honour the range");
    let nd = ctx
        .take_deferred_nd_error()
        .expect("out-of-range replay must record drift");
    assert!(nd.contains("side-effect drift mismatch"), "{nd}");
    assert!(nd.contains("out-of-range"), "{nd}");
}

/// Replay safety (AC): a workflow that calls `system_now()` 1,000 times
/// produces a byte-identical sequence of recorded values on every replay.
#[test]
fn thousand_now_calls_replay_byte_identical() {
    // Build a history with 1,000 distinct recorded Now values.
    let mut events = vec![WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }];
    for i in 0..1000_i64 {
        events.push(WorkflowEvent::SideEffectRecorded {
            kind: SideEffectKind::Now,
            name: None,
            value: serde_json::json!(1_700_000_000_000_i64 + i),
        });
    }

    // Replay twice; both passes must yield the identical ordered sequence.
    let run = || {
        let ctx = WorkflowContext::for_replay(ExecutionId::new(), events.clone());
        let seq: Vec<i64> = (0..1000)
            .map(|_| ctx.system_now().as_millisecond())
            .collect();
        assert!(ctx.take_deferred_nd_error().is_none());
        seq
    };
    let first = run();
    let second = run();
    assert_eq!(first, second);
    assert_eq!(first[0], 1_700_000_000_000);
    assert_eq!(first[999], 1_700_000_000_999);
}

/// Drift detection (AC): an infallible built-in that diverges from history
/// records a deferred non-determinism error the executor can surface.
#[test]
fn builtin_primitive_records_deferred_nd_on_divergence() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        // History expects an activity here, but the code calls system_now().
        WorkflowEvent::ActivityScheduled {
            activity_id: crate::types::ActivityExecId::new(),
            name: "some_activity".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let _ = ctx.system_now(); // returns a fallback value, records the drift
    let nd = ctx
        .take_deferred_nd_error()
        .expect("drift must be recorded");
    assert!(
        nd.contains("side-effect drift mismatch"),
        "message must classify as side-effect drift: {nd}"
    );
    assert!(nd.contains("ActivityScheduled"), "actual event named: {nd}");
}

#[test]
fn builtin_kind_mismatch_records_drift() {
    // History recorded a Uuid capture but the code now calls system_now().
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SideEffectRecorded {
            kind: SideEffectKind::Uuid,
            name: None,
            value: serde_json::json!(uuid::Uuid::now_v7()),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let _ = ctx.system_now();
    let nd = ctx
        .take_deferred_nd_error()
        .expect("kind drift must be recorded");
    assert!(nd.contains("side-effect drift mismatch"), "{nd}");
    assert!(
        nd.contains("SideEffectRecorded(uuid)"),
        "actual kind named: {nd}"
    );
}

#[test]
fn side_effect_reads_legacy_marker_for_in_flight_compat() {
    // In-flight executions recorded side effects as MarkerRecorded under the
    // pre-#384 engine. The migrated matcher must still replay them.
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "side_effect:legacy".into(),
            details: serde_json::json!("hello"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let v: String = ctx.side_effect("legacy", || "fresh".to_string()).unwrap();
    assert_eq!(v, "hello");
}

#[tokio::test]
async fn context_suspends_on_new_activity() {
    // Spawn the execute_activity_raw call -- it should suspend (await the oneshot).
    let handle = tokio::spawn({
        let ctx = WorkflowContext::new_test();

        async move {
            ctx.execute_activity_raw("send_email", Value::Null, "default")
                .await
        }
    });

    // Give the task a moment to start and emit the command.
    tokio::task::yield_now().await;

    // The handle should NOT be finished yet -- the activity is suspended.
    // Use a brief timeout to verify.
    let timeout_result = tokio::time::timeout(std::time::Duration::from_millis(50), handle).await;

    // The timeout should fire (the task is still suspended), which means
    // the outer Result is Err(Elapsed).
    assert!(
        timeout_result.is_err(),
        "expected task to be suspended, but it completed"
    );
}

#[tokio::test]
async fn context_live_activity_resolves_via_oneshot() -> Result<(), String> {
    let ctx = Arc::new(WorkflowContext::new_test());
    let ctx2 = Arc::clone(&ctx);

    let expected_output = serde_json::json!({"sent": true});
    let expected_output2 = expected_output.clone();

    // Spawn the workflow coroutine.
    let handle = tokio::spawn(async move {
        ctx2.execute_activity_raw("send_email", Value::Null, "default")
            .await
    });

    // Yield to let the coroutine emit the command.
    tokio::task::yield_now().await;

    // Drain commands and resolve the oneshot.
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1);

    if let WorkflowCommand::ScheduleActivity {
        result_tx, name, ..
    } = cmds.into_iter().next().ok_or("no command")?
    {
        assert_eq!(name, "send_email");
        result_tx
            .send(Ok(expected_output2))
            .expect("send should succeed");
    } else {
        panic!("expected ScheduleActivity command");
    }

    // The coroutine should now resolve with the output.
    let result = handle.await.expect("task should not panic");
    assert!(result.is_ok());
    assert_eq!(result.map_err(|e| e.to_string())?, expected_output);
    Ok(())
}

#[tokio::test]
async fn context_reparks_inflight_activity_without_rescheduling() {
    let activity_id = ActivityExecId::new();
    let ctx = Arc::new(WorkflowContext::for_replay(
        ExecutionId::new(),
        vec![
            WorkflowEvent::WorkflowStarted {
                input: Value::Null,
                timestamp: Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            WorkflowEvent::ActivityScheduled {
                activity_id,
                name: "send_email".into(),
                input: Value::Null,
                queue: "default".into(),
                result_cap: None,
            },
        ],
    ));
    let ctx2 = Arc::clone(&ctx);

    let handle = tokio::spawn(async move {
        ctx2.execute_activity_raw("send_email", Value::Null, "default")
            .await
    });
    tokio::task::yield_now().await;

    let timeout_result = tokio::time::timeout(std::time::Duration::from_millis(50), handle).await;
    assert!(
        timeout_result.is_err(),
        "activity with only a scheduled event should suspend until its terminal event arrives"
    );

    let commands = ctx.drain_commands();
    assert!(
        commands
            .iter()
            .all(|cmd| !matches!(cmd, WorkflowCommand::ScheduleActivity { .. })),
        "in-flight activity replay must not emit a fresh ScheduleActivity: {commands:?}"
    );
}

#[tokio::test]
async fn context_detects_non_deterministic_activity() {
    let activity_id = ActivityExecId::new();

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "charge_payment".into(),
            input: Value::Null,
            queue: "billing".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: Value::Null,
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    // Calling with a different activity name than the one in history.
    let result = ctx
        .execute_activity_raw("send_email", Value::Null, "default")
        .await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(matches!(err, HarvestError::NonDeterministic { .. }));
    assert!(err.to_string().contains("send_email"));
    assert!(err.to_string().contains("charge_payment"));
}

#[tokio::test]
async fn context_replays_multiple_activities_in_sequence() -> Result<(), crate::error::HarvestError>
{
    let id1 = ActivityExecId::new();
    let id2 = ActivityExecId::new();
    let output1 = serde_json::json!({"email_id": "msg-001"});
    let output2 = serde_json::json!({"charge_id": "ch-999"});

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: id1,
            name: "send_email".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: id1,
            output: output1.clone(),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: id2,
            name: "charge_payment".into(),
            input: Value::Null,
            queue: "billing".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: id2,
            output: output2.clone(),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let r1 = ctx
        .execute_activity_raw("send_email", Value::Null, "default")
        .await;
    assert_eq!(r1?, output1);

    let r2 = ctx
        .execute_activity_raw("charge_payment", Value::Null, "billing")
        .await;
    assert_eq!(r2?, output2);

    assert!(!ctx.is_replaying());
    assert!(ctx.drain_commands().is_empty());
    Ok(())
}

#[tokio::test]
async fn context_cancelled_when_sender_dropped() {
    let ctx = WorkflowContext::new_test();

    // Spawn a task that will await an activity.
    let handle = tokio::spawn(async move {
        ctx.execute_activity_raw("send_email", Value::Null, "default")
            .await
    });

    // Yield to let it emit the command.
    tokio::task::yield_now().await;

    // The spawned task owns the context, so this test cannot drain its
    // commands directly. Abort the task instead and verify the handle
    // reports the cancellation.
    handle.abort();
    let result = handle.await;
    assert!(result.is_err()); // JoinError from abort
}

#[test]
fn context_execution_id_accessible() {
    let exec_id = ExecutionId::new();
    let events = vec![WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }];
    let ctx = WorkflowContext::for_replay(exec_id, events);
    assert_eq!(ctx.execution_id(), exec_id);
}

#[test]
fn context_drain_commands_returns_empty_when_no_commands() {
    let ctx = WorkflowContext::new_test();
    assert!(ctx.drain_commands().is_empty());
}

#[test]
fn context_state_access() {
    let mut state_map: HashMap<TypeId, Box<dyn Any + Send + Sync>> = HashMap::new();
    state_map.insert(TypeId::of::<String>(), Box::new(String::from("hello")));

    let events = vec![WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }];

    let ctx =
        WorkflowContext::for_replay_with_state(ExecutionId::new(), events, Arc::new(state_map));

    assert_eq!(ctx.state::<String>(), Some(&String::from("hello")));
    assert!(ctx.state::<u32>().is_none());
}

#[tokio::test]
async fn context_timer_replays_when_fired() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("cooldown"),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("cooldown"),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx.timer("cooldown", 300).await;
    assert!(result.is_ok());
    assert!(!ctx.is_replaying());
}

#[tokio::test]
async fn context_timer_detects_divergence() {
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "foo".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx.timer("cooldown", 300).await;
    assert!(result.is_err());
    assert!(matches!(
        result.unwrap_err(),
        HarvestError::NonDeterministic { .. }
    ));
}

/// AC4 (issue #697): a child spawned by a pinned parent must inherit the
/// parent's shard, so data residency spans the whole workflow tree. The
/// `ExecutionId` carries the shard in its first two bytes. Every id-based
/// lookup would route an `ExecutionId::new()` (UNENCODED sentinel) child
/// to the *default* shard, though its row lands on the parent's shard.
#[tokio::test]
async fn awaited_child_workflow_inherits_the_parents_shard() {
    let parent_shard = ShardId::new(7);
    let ctx =
        WorkflowContext::for_replay(ExecutionId::new_for_shard(parent_shard), started_history());

    let fut = ctx.spawn_child_workflow_raw("process_order", serde_json::json!({"sku": "book"}));
    let mut fut = Box::pin(fut);
    let waker = std::task::Waker::noop();
    let mut poll_cx = std::task::Context::from_waker(waker);
    assert!(
        std::future::Future::poll(fut.as_mut(), &mut poll_cx).is_pending(),
        "a fresh awaited child must suspend on its result channel"
    );

    let cmds = ctx.drain_commands();
    let WorkflowCommand::StartChildWorkflow { child_id, .. } = &cmds[0] else {
        panic!("expected StartChildWorkflow, got {cmds:?}");
    };
    assert_eq!(
        child_id.shard(),
        parent_shard,
        "an awaited child must inherit the parent's shard (issue #697 AC4)"
    );
}

/// Issue #1405: a parent minted on ORIGIN shard 7 has since been
/// rebalanced to shard 12. It must place a `ParentShard` child on 12,
/// its CURRENT residence, not on 7, the id's stale origin bits.
///
/// A child placed on 7 does not fail closed. `worker.rs`'s
/// `child_target_shard` classifies placement by comparing the id's
/// encoded bits against the parent's LIVE shard. A mismatch reads as a
/// genuine cross-shard placement. It relays the child onto shard 7
/// through the ordinary cross-shard-child path. Shard 7 is a normal,
/// healthy shard, simply not where this parent lives any more, so the
/// relay succeeds. It silently creates the row there. The failure is
/// silent misplacement, not an unresolvable id.
#[tokio::test]
async fn awaited_child_workflow_inherits_the_parents_current_shard_not_its_origin() {
    let origin_shard = ShardId::new(7);
    let current_shard = ShardId::new(12);
    let ctx =
        WorkflowContext::for_replay(ExecutionId::new_for_shard(origin_shard), started_history())
            .with_current_shard_id(Some(current_shard));

    let fut = ctx.spawn_child_workflow_raw("process_order", serde_json::json!({"sku": "book"}));
    let mut fut = Box::pin(fut);
    let waker = std::task::Waker::noop();
    let mut poll_cx = std::task::Context::from_waker(waker);
    assert!(
        std::future::Future::poll(fut.as_mut(), &mut poll_cx).is_pending(),
        "a fresh awaited child must suspend on its result channel"
    );

    let cmds = ctx.drain_commands();
    let WorkflowCommand::StartChildWorkflow { child_id, .. } = &cmds[0] else {
        panic!("expected StartChildWorkflow, got {cmds:?}");
    };
    assert_eq!(
        child_id.shard(),
        current_shard,
        "a child must inherit the parent's CURRENT shard (issue #1405), not its origin"
    );
}

/// AC4 (issue #697): the `ctx.race()` child-workflow branch mints its own
/// `ExecutionId`. It must inherit the parent's shard, as the plain awaited
/// path does.
#[tokio::test]
async fn race_child_workflow_branch_inherits_the_parents_shard() {
    let parent_shard = ShardId::new(11);
    let ctx =
        WorkflowContext::for_replay(ExecutionId::new_for_shard(parent_shard), started_history());

    let fut = ctx
        .race()
        .child_workflow_raw("leg_a", serde_json::json!({}))
        .child_workflow_raw("leg_b", serde_json::json!({}))
        .run();
    let mut fut = Box::pin(fut);
    let waker = std::task::Waker::noop();
    let mut poll_cx = std::task::Context::from_waker(waker);
    assert!(
        std::future::Future::poll(fut.as_mut(), &mut poll_cx).is_pending(),
        "a fresh child race must suspend awaiting its branches"
    );

    let started: Vec<ExecutionId> = ctx
        .drain_commands()
        .iter()
        .filter_map(|c| match c {
            WorkflowCommand::StartChildWorkflow { child_id, .. } => Some(*child_id),
            _ => None,
        })
        .collect();
    assert_eq!(started.len(), 2, "both race branches must be dispatched");
    for child_id in started {
        assert_eq!(
            child_id.shard(),
            parent_shard,
            "a raced child must inherit the parent's shard (issue #697 AC4)"
        );
    }
}

/// Issue #1405: `race()`'s child-workflow branch mints its own
/// `ExecutionId` inline, separately from [`mint_child_id`]. It must also
/// place on the parent's CURRENT shard, not the origin bits encoded in
/// `self.exec_id`.
#[tokio::test]
async fn race_child_workflow_branch_inherits_the_parents_current_shard_not_its_origin() {
    let origin_shard = ShardId::new(11);
    let current_shard = ShardId::new(21);
    let ctx =
        WorkflowContext::for_replay(ExecutionId::new_for_shard(origin_shard), started_history())
            .with_current_shard_id(Some(current_shard));

    let fut = ctx
        .race()
        .child_workflow_raw("leg_a", serde_json::json!({}))
        .child_workflow_raw("leg_b", serde_json::json!({}))
        .run();
    let mut fut = Box::pin(fut);
    let waker = std::task::Waker::noop();
    let mut poll_cx = std::task::Context::from_waker(waker);
    assert!(
        std::future::Future::poll(fut.as_mut(), &mut poll_cx).is_pending(),
        "a fresh child race must suspend awaiting its branches"
    );

    let started: Vec<ExecutionId> = ctx
        .drain_commands()
        .iter()
        .filter_map(|c| match c {
            WorkflowCommand::StartChildWorkflow { child_id, .. } => Some(*child_id),
            _ => None,
        })
        .collect();
    assert_eq!(started.len(), 2, "both race branches must be dispatched");
    for child_id in started {
        assert_eq!(
            child_id.shard(),
            current_shard,
            "a raced child must inherit the parent's CURRENT shard (issue #1405), not its origin"
        );
    }
}

/// AC4 (issue #697): the child-or-deadline race (`#779`) mints its own
/// child `ExecutionId` on a fresh dispatch and must inherit the parent's
/// shard. Already correct pre-#697 -- locked in so a future refactor of the
/// mixed `StartChildWorkflow + StartTimer` suspension cannot silently
/// regress residency for a deadline-bounded sub-orchestration.
#[tokio::test]
async fn child_timeout_race_inherits_the_parents_shard() {
    let parent_shard = ShardId::new(9);
    let ctx =
        WorkflowContext::for_replay(ExecutionId::new_for_shard(parent_shard), started_history());

    let fut = ctx.spawn_child_workflow_timeout(
        "bounded_child",
        serde_json::json!({}),
        std::time::Duration::from_secs(60),
    );
    let mut fut = Box::pin(fut);
    let waker = std::task::Waker::noop();
    let mut poll_cx = std::task::Context::from_waker(waker);
    assert!(
        std::future::Future::poll(fut.as_mut(), &mut poll_cx).is_pending(),
        "a fresh child-timeout race must suspend awaiting the child or the deadline"
    );

    let commands = ctx.drain_commands();
    let child_id = commands
        .iter()
        .find_map(|c| match c {
            WorkflowCommand::StartChildWorkflow { child_id, .. } => Some(*child_id),
            _ => None,
        })
        .expect("the race must dispatch exactly one child");
    assert_eq!(
        child_id.shard(),
        parent_shard,
        "a deadline-bounded child must inherit the parent's shard (issue #697 AC4)"
    );
}

/// AC4 (issue #697): the detached path already inherits -- lock it in so a
/// future refactor cannot silently regress residency for detached children.
#[tokio::test]
async fn detached_child_workflow_inherits_the_parents_shard() {
    let parent_shard = ShardId::new(3);
    let ctx =
        WorkflowContext::for_replay(ExecutionId::new_for_shard(parent_shard), started_history());

    let child_id = ctx
        .spawn_child_workflow_detached_raw(
            "audit_trail",
            serde_json::json!({}),
            crate::ParentClosePolicy::Abandon,
        )
        .expect("detached spawn should succeed");

    assert_eq!(
        child_id.shard(),
        parent_shard,
        "a detached child must inherit the parent's shard (issue #697 AC4)"
    );
}

#[tokio::test]
async fn context_replays_child_workflow_completion() {
    let child_id = ExecutionId::new();
    let output = serde_json::json!({"order_id": "A-1001"});
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"sku": "book"}),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: output.clone(),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx
        .spawn_child_workflow_raw("process_order", serde_json::json!({"sku": "book"}))
        .await
        .expect("child should replay from history");

    assert_eq!(result, output);
    assert!(ctx.drain_commands().is_empty());
}

#[tokio::test]
async fn context_replays_typed_child_workflow_failure_as_workflow_failed() {
    // A parent replays a child that failed with a typed `WorkflowFailure`
    // (issue #767). It observes `HarvestError::WorkflowFailed` with the
    // child's error_type / details / non_retryable. It does not observe a
    // stringly-typed `ActivityFailed`.
    let child_id = ExecutionId::new();
    let decoded = crate::failure::DecodedWorkflowFailure {
        message: "card declined".into(),
        error_type: Some("ValidationRejected".into()),
        details: Some(serde_json::json!({ "code": 402 })),
        non_retryable: Some(true),
    };
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "charge_card".into(),
            input: Value::Null,
        },
        WorkflowEvent::child_workflow_failed_typed(child_id, &decoded),
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let err = ctx
        .spawn_child_workflow_raw("charge_card", Value::Null)
        .await
        .expect_err("child failure should surface as an Err");

    assert!(
        matches!(err, HarvestError::WorkflowFailed { .. }),
        "expected WorkflowFailed, got {err:?}"
    );
    assert_eq!(err.workflow_error_type(), Some("ValidationRejected"));
    assert_eq!(
        err.workflow_details(),
        Some(&serde_json::json!({ "code": 402 }))
    );
    assert!(err.is_workflow_non_retryable());
}

#[tokio::test]
async fn context_replays_legacy_child_workflow_failure_untyped() {
    // A pre-#767 (untyped) child failure surfaces as `WorkflowFailed` with
    // a `None` error_type. So the `"Error"` sentinel converts back to
    // untyped and does not leak a synthetic class.
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "charge_card".into(),
            input: Value::Null,
        },
        WorkflowEvent::child_workflow_failed(child_id, "boom"),
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let err = ctx
        .spawn_child_workflow_raw("charge_card", Value::Null)
        .await
        .expect_err("child failure should surface as an Err");

    assert!(!err.is_workflow_non_retryable());
    // A legacy untyped child must produce `non_retryable: None` (not
    // `Some(false)`) so it is byte-identical to a direct untyped failure.
    match err {
        HarvestError::WorkflowFailed {
            error_type,
            details,
            non_retryable,
            ..
        } => {
            assert_eq!(error_type, None);
            assert!(details.is_none());
            assert_eq!(non_retryable, None);
        }
        other => panic!("expected WorkflowFailed, got {other:?}"),
    }
}

#[tokio::test]
async fn context_replays_typed_non_retryable_child_preserves_flag() {
    // A typed non-retryable child failure surfaces `non_retryable ==
    // Some(true)` on the underlying field (issue #767). That holds even for
    // the degenerate `"Error"` class, whose `error_type` collapses to `None`.
    let child_id = ExecutionId::new();
    let decoded = crate::failure::DecodedWorkflowFailure {
        message: "permanent".into(),
        // `"Error"` class collapses to None on decode, but the
        // non-retryable flag keeps the failure "typed".
        error_type: None,
        details: None,
        non_retryable: Some(true),
    };
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "charge_card".into(),
            input: Value::Null,
        },
        WorkflowEvent::child_workflow_failed_typed(child_id, &decoded),
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let err = ctx
        .spawn_child_workflow_raw("charge_card", Value::Null)
        .await
        .expect_err("child failure should surface as an Err");

    assert!(err.is_workflow_non_retryable());
    match err {
        HarvestError::WorkflowFailed {
            error_type,
            non_retryable,
            ..
        } => {
            assert_eq!(error_type, None);
            assert_eq!(non_retryable, Some(true));
        }
        other => panic!("expected WorkflowFailed, got {other:?}"),
    }
}

#[tokio::test]
async fn context_live_child_command_round_trip() {
    let ctx = Arc::new(WorkflowContext::new_test());
    let ctx_for_task = Arc::clone(&ctx);
    let workflow_name = "process_order";

    let join = tokio::spawn(async move {
        ctx_for_task
            .spawn_child_workflow_raw(workflow_name, serde_json::json!({"sku":"book"}))
            .await
    });
    tokio::task::yield_now().await;

    let mut commands = ctx.drain_commands();
    assert_eq!(commands.len(), 1);
    let WorkflowCommand::StartChildWorkflow {
        workflow_name: emitted_name,
        result_tx,
        ..
    } = commands.remove(0)
    else {
        panic!("expected StartChildWorkflow command");
    };
    assert_eq!(emitted_name, workflow_name);
    result_tx
        .send(Ok(serde_json::json!({"ok": true})))
        .expect("receiver should exist");

    let result = join.await.expect("join should succeed");
    assert_eq!(
        result.expect("child call should succeed"),
        serde_json::json!({"ok": true})
    );
}

/// A child's `ChildWorkflowStarted` event can be in history before its
/// terminal arrives. The context must then re-emit a `StartChildWorkflow`
/// command that carries the **existing** `child_id`, not a fresh one. So
/// the worker can re-park the parent idempotently.
#[tokio::test]
async fn context_child_in_progress_re_emits_with_existing_child_id() {
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"sku": "book"}),
        },
    ];

    let ctx = Arc::new(WorkflowContext::for_replay(ExecutionId::new(), events));
    let ctx_task = Arc::clone(&ctx);
    let join = tokio::spawn(async move {
        ctx_task
            .spawn_child_workflow_raw("process_order", serde_json::json!({"sku":"book"}))
            .await
    });
    tokio::task::yield_now().await;

    let mut commands = ctx.drain_commands();
    assert_eq!(
        commands.len(),
        1,
        "in-progress child must re-emit exactly one StartChildWorkflow command"
    );
    let WorkflowCommand::StartChildWorkflow {
        child_id: reused_id,
        workflow_name,
        result_tx,
        ..
    } = commands.remove(0)
    else {
        panic!("expected StartChildWorkflow command");
    };
    assert_eq!(workflow_name, "process_order");
    assert_eq!(
        reused_id, child_id,
        "re-emitted command must carry the existing child_id, not a new one"
    );

    result_tx
        .send(Ok(serde_json::json!({"done": true})))
        .expect("receiver must be alive");
    let result = join.await.expect("join").expect("should succeed");
    assert_eq!(result, serde_json::json!({"done": true}));
}

#[tokio::test]
async fn context_child_workflow_name_mismatch_is_nondeterministic() {
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "other_workflow".to_string(),
            input: serde_json::json!({"id": "B-2002"}),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx
        .spawn_child_workflow_raw("process_order", serde_json::json!({"id": "B-2002"}))
        .await;

    assert!(result.is_err());
    assert!(matches!(
        result.unwrap_err(),
        HarvestError::NonDeterministic { .. }
    ));

    let cmds = ctx.drain_commands();
    assert!(cmds.is_empty());
}

#[tokio::test]
async fn context_child_input_mismatch_is_nondeterministic_and_no_live_start() {
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"sku": "book"}),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"order_id":"A-1001"}),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx
        .spawn_child_workflow_raw("process_order", serde_json::json!({"sku":"magazine"}))
        .await;

    assert!(matches!(result, Err(HarvestError::NonDeterministic { .. })));
    assert!(
        ctx.drain_commands().is_empty(),
        "replay must not emit new child start command on input mismatch"
    );
}

#[tokio::test]
async fn context_replays_interleaved_child_starts_without_live_commands() {
    let child_a = ExecutionId::new();
    let child_b = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id: child_a,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id":"A"}),
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id: child_b,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id":"B"}),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id: child_a,
            output: serde_json::json!({"id":"A","ok":true}),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id: child_b,
            output: serde_json::json!({"id":"B","ok":true}),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let a = ctx
        .spawn_child_workflow_raw("process_order", serde_json::json!({"id":"A"}))
        .await
        .expect("A should replay");
    let b = ctx
        .spawn_child_workflow_raw("process_order", serde_json::json!({"id":"B"}))
        .await
        .expect("B should replay");

    assert_eq!(a, serde_json::json!({"id":"A","ok":true}));
    assert_eq!(b, serde_json::json!({"id":"B","ok":true}));
    assert!(ctx.drain_commands().is_empty());
}

#[tokio::test]
async fn context_replays_child_with_interleaved_activity_without_live_commands() {
    let child_id = ExecutionId::new();
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id":"A"}),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: serde_json::json!({"id":"A"}),
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!({"sent":true}),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"id":"A","ok":true}),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let child = ctx
        .spawn_child_workflow_raw("process_order", serde_json::json!({"id":"A"}))
        .await
        .expect("child should replay");
    let activity = ctx
        .execute_activity_raw("send_email", serde_json::json!({"id":"A"}), "default")
        .await
        .expect("activity should replay");

    assert_eq!(child, serde_json::json!({"id":"A","ok":true}));
    assert_eq!(activity, serde_json::json!({"sent":true}));
    assert!(ctx.drain_commands().is_empty());
}

/// A `wait_for_signal` over a history carrying a stray, unconsumed
/// `TimerStarted` PARKS, leaving the stray event unclaimed for the
/// executor's end-of-cycle authority to nd-block on.
///
/// This used to return `HarvestError::NonDeterministic` synchronously.
/// Issue #950 moved the verdict. At match time the scan cannot tell a stray
/// timer from the timer of a `join!(wait_for_signal, ctx.timer)` mixed
/// batch. The sibling branch of that batch may not be polled yet. An
/// early verdict nd-blocked that advertised composition on its first wake
/// (PR #1245).
/// The signal scan is a lookahead. A lookahead must not return a verdict
/// on events it merely passed over.
///
/// This mirrors the strict-`Suspended` arm of `wait_for_signal_timeout`.
/// See the `has_non_lifecycle_unconsumed` comment there. That arm also
/// re-parks. It defers to `history_has_unconsumed_events`, which runs once
/// after the whole `join!` is polled. The end-to-end outcome is
/// unchanged. The integration test
/// `interleaved_sibling_signal_stray_timer_started_still_diverges` pins it.
/// It asserts that the replay reports non-determinism.
#[tokio::test]
async fn wait_for_signal_parks_and_leaves_a_stray_timer_for_the_cycle_guard() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("timer-1"),
            duration_secs: 10,
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    // The wait must PARK, not resolve either way. Racing it against a
    // timeout is the assertion: a synchronous error (the old behaviour) or a
    // spurious value would both complete here.
    let parked = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        ctx.wait_for_signal("my-signal"),
    )
    .await;
    assert!(
        parked.is_err(),
        "the wait must park on the undelivered signal, not resolve: {parked:?}"
    );

    // ...and the stray timer must still be unclaimed, which is exactly what
    // the executor's suspend-time guard keys on to fail the workflow.
    assert!(
        ctx.history_has_unconsumed_events(),
        "the stray TimerStarted must be left unconsumed so the end-of-cycle \
             guard nd-blocks the run instead of parking it forever"
    );
}

#[tokio::test]
async fn wait_for_signal_replays_recorded_signal() {
    let exec_id = ExecutionId::new();
    let history = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approved".to_string(),
            payload: serde_json::json!({"ok": true}),
        },
    ];
    let ctx = WorkflowContext::for_replay(exec_id, history);

    let payload = ctx
        .wait_for_signal("approved")
        .await
        .expect("signal should replay");
    assert_eq!(payload, serde_json::json!({"ok": true}));
}

// ── wait_for_signal_matching / receive_signal_matching (issue #1985) ──

fn order_signal(payload: Value) -> WorkflowEvent {
    WorkflowEvent::SignalReceived {
        signal_name: "order".to_string(),
        payload,
    }
}

#[tokio::test]
async fn wait_for_signal_matching_returns_the_first_matching_payload() {
    let ctx = WorkflowContext::for_replay(
        ExecutionId::new(),
        vec![
            started_event(),
            order_signal(serde_json::json!({"id": 41})),
            order_signal(serde_json::json!({"id": 42})),
        ],
    );
    let payload = ctx
        .wait_for_signal_matching("order", |p| p["id"] == 42)
        .await
        .expect("the matching signal replays");
    assert_eq!(payload, serde_json::json!({"id": 42}));
    let skipped = ctx.wait_for_signal("order").await.expect("still buffered");
    assert_eq!(skipped, serde_json::json!({"id": 41}));
}

#[tokio::test]
async fn wait_for_signal_matching_parks_without_a_match() {
    let ctx = WorkflowContext::for_replay(
        ExecutionId::new(),
        vec![started_event(), order_signal(serde_json::json!({"id": 41}))],
    );
    let parked = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        ctx.wait_for_signal_matching("order", |p| p["id"] == 42),
    )
    .await;
    assert!(parked.is_err(), "the wait must park: {parked:?}");
    let commands = ctx.drain_commands();
    assert!(
        commands.iter().any(|c| matches!(
            c,
            WorkflowCommand::WaitForSignal { signal_name, .. } if signal_name == "order"
        )),
        "the park reuses WaitForSignal: {commands:?}"
    );
    assert!(
        ctx.signal_probed_at_frontier("order"),
        "a predicate wait must stop a warm resume"
    );
    assert!(
        !ctx.history_has_unconsumed_events(),
        "the rejected signal is not drift"
    );
}

#[tokio::test]
async fn wait_for_signal_matching_predicate_may_call_the_context() {
    let ctx = WorkflowContext::for_replay(
        ExecutionId::new(),
        vec![
            started_event(),
            order_signal(serde_json::json!({"id": 41})),
            order_signal(serde_json::json!({"id": 42})),
        ],
    );
    let matched = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        ctx.wait_for_signal_matching("order", |p| !ctx.is_replaying() || p["id"] == 42),
    )
    .await
    .expect("a predicate that reads the context must not deadlock")
    .expect("the matching signal replays");
    assert_eq!(matched, serde_json::json!({"id": 42}));
}

#[tokio::test]
async fn wait_for_signal_matching_stops_at_the_first_match() {
    let ctx = WorkflowContext::for_replay(
        ExecutionId::new(),
        vec![
            started_event(),
            order_signal(serde_json::json!({"id": 42})),
            order_signal(serde_json::json!("not an order")),
        ],
    );
    let matched = ctx
        .wait_for_signal_matching("order", |p| {
            p["id"]
                .as_u64()
                .expect("the predicate never sees a later payload")
                == 42
        })
        .await
        .expect("the first signal matches");
    assert_eq!(matched, serde_json::json!({"id": 42}));
}

#[derive(Debug, serde::Deserialize, PartialEq)]
struct Order {
    id: u64,
}

#[tokio::test]
async fn receive_signal_matching_skips_a_payload_that_does_not_decode() {
    let ctx = WorkflowContext::for_replay(
        ExecutionId::new(),
        vec![
            started_event(),
            order_signal(serde_json::json!("not an order")),
            order_signal(serde_json::json!({"id": 42})),
        ],
    );
    let order: Order = ctx
        .receive_signal_matching("order", |o: &Order| o.id == 42)
        .await
        .expect("the decodable match replays");
    assert_eq!(order, Order { id: 42 });
}

// ── wait_for_signal_timeout / receive_signal_timeout (issue #476) ──────

#[tokio::test]
async fn wait_for_signal_timeout_returns_payload_when_signal_recorded_first() {
    let history = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("__signal_timeout:1:approval"),
            duration_secs: 300,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".to_string(),
            payload: serde_json::json!({"approved": true}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), history);

    let result = ctx
        .wait_for_signal_timeout("approval", std::time::Duration::from_secs(300))
        .await
        .expect("race should replay");
    assert_eq!(result, Some(serde_json::json!({"approved": true})));

    // Signal-win must proactively tear down the still-armed deadline timer
    // (issue #476 parity with the child-timeout twin): exactly one
    // bookkeeping-only CancelRaceLosers targeting the race timer.
    let commands = ctx.drain_commands();
    assert_eq!(
        commands.len(),
        1,
        "signal-win must push exactly one CancelRaceLosers to tear down the \
             deadline timer: {commands:?}"
    );
    let WorkflowCommand::CancelRaceLosers {
        activities,
        children,
        timers,
        ..
    } = &commands[0]
    else {
        panic!("expected CancelRaceLosers, got {:?}", commands[0]);
    };
    assert_eq!(activities.as_slice(), []);
    assert_eq!(children.as_slice(), []);
    assert_eq!(
        timers,
        &vec![TimerId::new("__signal_timeout:1:approval")],
        "the still-armed deadline timer must be targeted for durable deletion"
    );
}

/// Issue #476 parity: the signal-win branch of `wait_for_signal_timeout`
/// must durably cancel the still-armed deadline timer. The child-timeout
/// twin (`spawn_child_workflow_timeout`) does the same. Otherwise an
/// unfired `harvest_timers` row (`fired = false`) pins the terminal
/// workflow forever. `retention::should_skip_candidate` blocks retention
/// on any pending timer. A completed run's task is terminal, so no later
/// claim fires it. Expect exactly one bookkeeping-only `CancelRaceLosers`
/// that targets the race timer, and no child or activity.
#[tokio::test]
async fn wait_for_signal_timeout_signal_win_cancels_the_deadline_timer() {
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let history = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".to_string(),
            payload: serde_json::json!({"approved": true}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), history);

    let result = ctx
        .wait_for_signal_timeout("approval", std::time::Duration::from_secs(300))
        .await
        .expect("race should replay");
    assert_eq!(result, Some(serde_json::json!({"approved": true})));

    let commands = ctx.drain_commands();
    assert_eq!(
        commands.len(),
        1,
        "signal-win must push exactly one CancelRaceLosers to tear down the \
             deadline timer: {commands:?}"
    );
    let WorkflowCommand::CancelRaceLosers {
        activities,
        children,
        timers,
        ..
    } = &commands[0]
    else {
        panic!("expected CancelRaceLosers, got {:?}", commands[0]);
    };
    assert_eq!(activities.as_slice(), []);
    assert_eq!(children.as_slice(), []);
    assert_eq!(
        timers,
        &vec![timer_id],
        "the still-armed deadline timer must be targeted for durable deletion"
    );
}

#[tokio::test]
async fn wait_for_signal_timeout_returns_none_when_timer_recorded_first() {
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let history = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired { timer_id },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), history);

    let result = ctx
        .wait_for_signal_timeout("approval", std::time::Duration::from_secs(300))
        .await
        .expect("race should replay");
    assert_eq!(result, None);
    assert!(ctx.drain_commands().is_empty());
}

#[tokio::test]
async fn wait_for_signal_timeout_timer_win_keeps_late_signal_observable() {
    // The signal arrived after the deadline: the race returns None and the
    // late signal is still consumable by a subsequent receive_signal call.
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let history = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired { timer_id },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".to_string(),
            payload: serde_json::json!({"approved": true}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), history);

    let result = ctx
        .wait_for_signal_timeout("approval", std::time::Duration::from_secs(300))
        .await
        .expect("race should replay");
    assert_eq!(result, None, "timer won — no signal payload consumed");

    let late = ctx
        .wait_for_signal("approval")
        .await
        .expect("late signal must still be deliverable");
    assert_eq!(late, serde_json::json!({"approved": true}));
}

#[tokio::test]
async fn wait_for_signal_timeout_replays_signal_branch_when_both_events_exist() {
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let history = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".to_string(),
            payload: serde_json::json!({"approved": true}),
        },
        WorkflowEvent::TimerFired { timer_id },
    ];

    // Whichever event is first in recorded history wins on every replay.
    for _ in 0..3 {
        let ctx = WorkflowContext::for_replay(ExecutionId::new(), history.clone());
        let result = ctx
            .wait_for_signal_timeout("approval", std::time::Duration::from_secs(300))
            .await
            .expect("race should replay");
        assert_eq!(result, Some(serde_json::json!({"approved": true})));
    }
}

#[tokio::test]
async fn receive_signal_timeout_deserializes_typed_payload() {
    #[derive(serde::Deserialize, Debug, PartialEq, Eq)]
    struct Approval {
        approved: bool,
    }

    let history = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("__signal_timeout:1:approval"),
            duration_secs: 60,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".to_string(),
            payload: serde_json::json!({"approved": true}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), history);

    let result: Option<Approval> = ctx
        .receive_signal_timeout("approval", std::time::Duration::from_secs(60))
        .await
        .expect("race should replay");
    assert_eq!(result, Some(Approval { approved: true }));
}

#[tokio::test]
async fn receive_signal_timeout_returns_none_on_timeout_branch() {
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let history = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 60,
        },
        WorkflowEvent::TimerFired { timer_id },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), history);

    let result: Option<Value> = ctx
        .receive_signal_timeout("approval", std::time::Duration::from_secs(60))
        .await
        .expect("race should replay");
    assert_eq!(result, None);
}

#[tokio::test]
async fn wait_for_signal_timeout_signal_win_without_recorded_timer() {
    // Signal arrived before the race even started on the live run — the
    // timer was never started, so no TimerStarted event exists.
    let history = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".to_string(),
            payload: serde_json::json!({"approved": false}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), history);

    let result = ctx
        .wait_for_signal_timeout("approval", std::time::Duration::from_secs(300))
        .await
        .expect("race should replay");
    assert_eq!(result, Some(serde_json::json!({"approved": false})));
    assert!(
        ctx.drain_commands().is_empty(),
        "no timer must be started when the signal already won"
    );
}

/// Gate guard (issue #476 parity): the stashed-signal-before-race
/// short-circuit records no `TimerStarted`. So no armed deadline timer
/// needs teardown. `history_contains_timer_started` gates the signal-win
/// teardown push, and this path must emit **zero** `CancelRaceLosers`.
/// This locks the API-level gate against an unconditional-push
/// regression. `replay.rs` covers the matcher-level false case.
#[tokio::test]
async fn wait_for_signal_timeout_stashed_signal_before_race_emits_no_teardown() {
    let payload = serde_json::json!({"approved": false});
    let history = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".to_string(),
            payload: payload.clone(),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), history);

    let result = ctx
        .wait_for_signal_timeout("approval", std::time::Duration::from_secs(300))
        .await
        .expect("race should replay");
    assert_eq!(result, Some(payload));

    let commands = ctx.drain_commands();
    assert_eq!(
        commands
            .iter()
            .filter(|c| matches!(c, WorkflowCommand::CancelRaceLosers { .. }))
            .count(),
        0,
        "no timer was armed, so no CancelRaceLosers teardown must be emitted: {commands:?}"
    );
}

#[tokio::test]
async fn wait_for_signal_timeout_live_emits_timer_and_signal_wait_commands() {
    let ctx = WorkflowContext::new_test();

    let fut = ctx.wait_for_signal_timeout("approval", std::time::Duration::from_millis(1500));
    let mut fut = Box::pin(fut);
    let waker = std::task::Waker::noop();
    let mut poll_cx = std::task::Context::from_waker(waker);
    assert!(
        std::future::Future::poll(fut.as_mut(), &mut poll_cx).is_pending(),
        "live race must suspend"
    );

    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 2, "expected StartTimer + WaitForSignal");
    let WorkflowCommand::StartTimer {
        timer_id,
        duration_secs,
        ..
    } = &cmds[0]
    else {
        panic!("first command must be StartTimer, got {cmds:?}");
    };
    assert_eq!(timer_id.as_str(), "__signal_timeout:1:approval");
    assert_eq!(
        *duration_secs, 2,
        "sub-second timeouts round up to whole seconds"
    );
    assert!(
        matches!(
            &cmds[1],
            WorkflowCommand::WaitForSignal { signal_name, .. } if signal_name == "approval"
        ),
        "second command must be WaitForSignal, got {cmds:?}"
    );
}

#[tokio::test]
async fn wait_for_signal_timeout_diverges_on_unrelated_history() {
    let history = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: ActivityExecId::new(),
            name: "send_email".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), history);

    let result = ctx
        .wait_for_signal_timeout("approval", std::time::Duration::from_secs(300))
        .await;
    assert!(matches!(
        result.unwrap_err(),
        HarvestError::NonDeterministic { .. }
    ));
}

#[test]
fn context_is_not_cancelled_without_terminal_event() {
    let events = vec![WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    assert!(!ctx.is_cancelled());
    assert!(ctx.cancellation_reason().is_none());
    assert!(ctx.check_cancellation().is_ok());
}

#[test]
fn context_reports_cancellation_from_history() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::WorkflowCancelled {
            reason: "operator stop".into(),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    assert!(ctx.is_cancelled());
    assert_eq!(ctx.cancellation_reason(), Some("operator stop"));
    let err = ctx
        .check_cancellation()
        .expect_err("cancelled history should yield Cancelled error");
    assert!(matches!(err, HarvestError::Cancelled(reason) if reason == "operator stop"));
}

#[test]
fn context_live_mode_reports_no_cancellation() {
    let ctx = WorkflowContext::new_test();

    assert!(!ctx.is_cancelled());
    assert!(ctx.cancellation_reason().is_none());
    assert!(ctx.check_cancellation().is_ok());
}

#[test]
fn query_registry_does_not_emit_commands() {
    let ctx = WorkflowContext::new_test();
    ctx.register_query("status", || serde_json::json!({"state": "running"}));

    let value = ctx.execute_query("status").expect("query should execute");
    assert_eq!(value, serde_json::json!({"state": "running"}));
    assert!(
        ctx.drain_commands().is_empty(),
        "queries must not emit events"
    );
}

#[test]
fn context_check_cancellation_returns_error_when_cancelled() {
    let mut ctx = WorkflowContext::new_test();
    ctx.cancellation_reason = Some("user request".to_string());
    let result = ctx.check_cancellation();
    match result {
        Err(HarvestError::Cancelled(reason)) => assert_eq!(reason, "user request"),
        _ => panic!("Expected Cancelled error"),
    }
}

#[test]
fn context_check_cancellation_returns_ok_when_not_cancelled() {
    let ctx = WorkflowContext::new_test();
    assert!(ctx.check_cancellation().is_ok());
}

// ── Local activity tests ──────────────────────────────────────────────

#[tokio::test]
async fn execute_local_activity_emits_run_local_command_during_live_execution() {
    let ctx = WorkflowContext::new_test();

    // Race the future against a short sleep — it should suspend (not complete)
    // because no history provides a result.
    let fut = ctx.execute_local_activity_raw("format_data", Value::Null, None, None);
    tokio::pin!(fut);
    tokio::select! {
        _ = &mut fut => panic!("should suspend, not complete"),
        () = tokio::time::sleep(std::time::Duration::from_millis(20)) => {}
    }

    let commands = ctx.drain_commands();
    assert_eq!(commands.len(), 1);
    match &commands[0] {
        WorkflowCommand::RunLocalActivity { name, .. } => {
            assert_eq!(name, "format_data");
        }
        other => panic!("expected RunLocalActivity, got {other:?}"),
    }
}

#[tokio::test]
async fn execute_local_activity_returns_history_result_during_replay() {
    let id = ActivityExecId::new();
    let expected = serde_json::json!({"formatted": "hello"});
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::LocalActivityScheduled {
            activity_id: id,
            name: "format_data".into(),
            input: Value::Null,
            retry_policy: None,
            resolved: false,
            start_to_close_nanos: None,
        },
        WorkflowEvent::LocalActivityCompleted {
            activity_id: id,
            output: expected.clone(),
        },
    ];
    let ctx = WorkflowContext::for_replay(crate::types::ExecutionId::new(), events);
    let result = ctx
        .execute_local_activity_raw("format_data", Value::Null, None, None)
        .await
        .expect("replay should succeed");
    assert_eq!(result, expected);
    assert!(!ctx.is_replaying());
}

#[tokio::test]
async fn execute_local_activity_returns_error_for_exhausted_retries_in_history() {
    let id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::LocalActivityScheduled {
            activity_id: id,
            name: "format_data".into(),
            input: Value::Null,
            retry_policy: None,
            resolved: false,
            start_to_close_nanos: None,
        },
        WorkflowEvent::LocalActivityFailed {
            activity_id: id,
            error: "always fails".into(),
            attempt: 1,
            retry_delay_ms: None,
        },
        // LocalActivityExhausted is the authoritative terminal marker; without
        // it the context would treat this as a crash-between-retries case.
        WorkflowEvent::LocalActivityExhausted {
            activity_id: id,
            error: "always fails".into(),
            attempt: 1,
        },
    ];
    let ctx = WorkflowContext::for_replay(crate::types::ExecutionId::new(), events);
    let result = ctx
        .execute_local_activity_raw("format_data", Value::Null, None, None)
        .await;
    assert!(
        matches!(result, Err(HarvestError::ActivityFailed { attempt: 1, .. })),
        "expected ActivityFailed, got {result:?}"
    );
}

#[tokio::test]
async fn execute_local_activity_divergence_is_nondeterministic() {
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "other_activity".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
    ];
    let ctx = WorkflowContext::for_replay(crate::types::ExecutionId::new(), events);
    let result = ctx
        .execute_local_activity_raw("format_data", Value::Null, None, None)
        .await;
    assert!(matches!(result, Err(HarvestError::NonDeterministic { .. })));
}

// ── Parallel child workflow tests ────────────────────────────────────────

#[tokio::test]
async fn context_live_parallel_children_emit_two_start_commands() {
    // Verify that two concurrent spawn_child_workflow_raw calls both push
    // StartChildWorkflow commands and that the workflow context collects them.
    let ctx = Arc::new(WorkflowContext::new_test());
    let ctx_a = Arc::clone(&ctx);
    let ctx_b = Arc::clone(&ctx);

    // Spawn both children concurrently; the executor will collect both commands.
    let join_a = tokio::spawn(async move {
        ctx_a
            .spawn_child_workflow_raw("child_a", serde_json::json!({"id":"A"}))
            .await
    });
    let join_b = tokio::spawn(async move {
        ctx_b
            .spawn_child_workflow_raw("child_b", serde_json::json!({"id":"B"}))
            .await
    });

    tokio::task::yield_now().await;

    let mut commands = ctx.drain_commands();
    assert_eq!(
        commands.len(),
        2,
        "both children should have queued commands"
    );
    commands.sort_by_key(|c| match c {
        WorkflowCommand::StartChildWorkflow { workflow_name, .. } => workflow_name.clone(),
        _ => String::new(),
    });

    let WorkflowCommand::StartChildWorkflow {
        workflow_name: name_a,
        result_tx: tx_a,
        ..
    } = commands.remove(0)
    else {
        panic!("expected StartChildWorkflow for child_a");
    };
    let WorkflowCommand::StartChildWorkflow {
        workflow_name: name_b,
        result_tx: tx_b,
        ..
    } = commands.remove(0)
    else {
        panic!("expected StartChildWorkflow for child_b");
    };

    assert_eq!(name_a, "child_a");
    assert_eq!(name_b, "child_b");

    tx_a.send(Ok(serde_json::json!({"a":"done"}))).unwrap();
    tx_b.send(Ok(serde_json::json!({"b":"done"}))).unwrap();

    join_a.await.expect("join_a").expect("a should succeed");
    join_b.await.expect("join_b").expect("b should succeed");
}

/// RED: parent wakes after child A completes but child B is still pending.
///
/// With partial history [Started, ChildStarted(A), ChildStarted(B), ChildCompleted(A)],
/// replaying `spawn_child_workflow_raw("b")` should NOT return `NonDeterministic`.
/// Instead it should re-emit a `StartChildWorkflow` command carrying B's existing
/// `child_id` so the worker can re-park the parent without creating a duplicate child.
#[tokio::test]
async fn context_partial_history_parallel_children_re_parks_pending_child() {
    let child_a = ExecutionId::new();
    let child_b = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id: child_a,
            workflow_name: "child_a".into(),
            input: serde_json::json!({"id":"A"}),
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id: child_b,
            workflow_name: "child_b".into(),
            input: serde_json::json!({"id":"B"}),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id: child_a,
            output: serde_json::json!({"a":"done"}),
        },
        // No terminal for child_b yet — parent woke early.
    ];

    let ctx = Arc::new(WorkflowContext::for_replay(ExecutionId::new(), events));
    let ctx_replay = Arc::clone(&ctx);

    let handle = tokio::spawn(async move {
        // child_a should replay from history immediately.
        let a = ctx_replay
            .spawn_child_workflow_raw("child_a", serde_json::json!({"id":"A"}))
            .await
            .expect("child_a should replay from completed history");

        // child_b is still in-progress; the context should re-emit a
        // StartChildWorkflow command (not return NonDeterministic).
        ctx_replay
            .spawn_child_workflow_raw("child_b", serde_json::json!({"id":"B"}))
            .await
            .map(|b| (a, b))
    });

    tokio::task::yield_now().await;

    let commands = ctx.drain_commands();
    assert_eq!(
        commands.len(),
        1,
        "exactly one re-park command for the pending child"
    );

    let WorkflowCommand::StartChildWorkflow {
        child_id: reused_id,
        workflow_name,
        result_tx,
        ..
    } = commands.into_iter().next().unwrap()
    else {
        panic!("expected StartChildWorkflow re-park command");
    };

    assert_eq!(workflow_name, "child_b");
    // The re-emitted command MUST reuse the child_id from history, not
    // mint a new one. The worker uses it to detect that the child exists,
    // so it creates no duplicate execution.
    assert_eq!(
        reused_id, child_b,
        "re-park command must carry the child_id already recorded in history"
    );

    // Drive the result to unblock the spawned task.
    result_tx
        .send(Ok(serde_json::json!({"b":"done"})))
        .expect("receiver must still be alive");

    let (a, b) = handle
        .await
        .expect("task join")
        .expect("both should succeed");
    assert_eq!(a, serde_json::json!({"a":"done"}));
    assert_eq!(b, serde_json::json!({"b":"done"}));
}

// ── execute_child_workflow_timeout / spawn_child_workflow_timeout (issue #779) ──
//
// Deadline-bounded child-workflow awaits: a single mixed
// `StartChildWorkflow + StartTimer` suspension batch races the child's
// terminal against the deadline timer. RED PHASE: the two context methods
// do not exist yet.

fn child_timeout_started_event() -> WorkflowEvent {
    WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }
}

/// Live first cycle (NoMatch): the primitive pushes exactly one
/// `StartChildWorkflow` and one `StartTimer` in a SINGLE suspension batch.
/// A two-phase spawn-then-arm design hangs. Sending the child result
/// resolves the race to `Ok(Some(output))`.
#[tokio::test]
async fn child_timeout_live_pushes_child_and_timer_in_one_batch() {
    let ctx = Arc::new(WorkflowContext::new_test());
    let ctx_task = Arc::clone(&ctx);
    let join = tokio::spawn(async move {
        ctx_task
            .spawn_child_workflow_timeout(
                "process_order",
                serde_json::json!({"id": 42}),
                std::time::Duration::from_secs(300),
            )
            .await
    });
    tokio::task::yield_now().await;

    let commands = ctx.drain_commands();
    assert_eq!(
        commands.len(),
        2,
        "the race must suspend on a single mixed batch: {commands:?}"
    );
    assert!(
        commands
            .iter()
            .any(|c| matches!(c, WorkflowCommand::StartChildWorkflow { .. })),
        "batch must contain the child spawn"
    );
    assert!(
        commands
            .iter()
            .any(|c| matches!(c, WorkflowCommand::StartTimer { .. })),
        "batch must contain the deadline timer (armed AT spawn, not in a later cycle)"
    );

    // Resolve the child so the spawned task can finish and join cleanly.
    let child_tx = commands
        .into_iter()
        .find_map(|c| match c {
            WorkflowCommand::StartChildWorkflow { result_tx, .. } => Some(result_tx),
            _ => None,
        })
        .expect("StartChildWorkflow result channel");
    child_tx
        .send(Ok(serde_json::json!({"processed": true})))
        .expect("receiver must be alive");

    let result = join.await.expect("join").expect("child call ok");
    assert_eq!(result, Some(serde_json::json!({"processed": true})));
}

/// Live batch carries the deterministic `__child_timeout:{seq}:{name}`
/// timer id from a per-context counter distinct from the signal one.
#[tokio::test]
async fn child_timeout_live_timer_id_uses_child_timeout_prefix() {
    let ctx = Arc::new(WorkflowContext::new_test());
    let ctx_task = Arc::clone(&ctx);
    let join = tokio::spawn(async move {
        ctx_task
            .spawn_child_workflow_timeout(
                "process_order",
                serde_json::json!({"id": 1}),
                std::time::Duration::from_secs(30),
            )
            .await
    });
    tokio::task::yield_now().await;

    let commands = ctx.drain_commands();
    let timer_id = commands
        .iter()
        .find_map(|c| match c {
            WorkflowCommand::StartTimer { timer_id, .. } => Some(timer_id.as_str().to_string()),
            _ => None,
        })
        .expect("StartTimer in batch");
    assert_eq!(timer_id, "__child_timeout:1:process_order");

    let child_tx = commands
        .into_iter()
        .find_map(|c| match c {
            WorkflowCommand::StartChildWorkflow { result_tx, .. } => Some(result_tx),
            _ => None,
        })
        .expect("child channel");
    child_tx.send(Ok(serde_json::json!(null))).ok();
    let _ = join.await;
}

/// Sub-second timeouts round the duration UP so a durable timer is still armed.
#[tokio::test]
async fn child_timeout_sub_second_timeout_rounds_up() {
    let ctx = Arc::new(WorkflowContext::new_test());
    let ctx_task = Arc::clone(&ctx);
    let join = tokio::spawn(async move {
        ctx_task
            .spawn_child_workflow_timeout(
                "process_order",
                serde_json::json!({"id": 1}),
                std::time::Duration::from_millis(500),
            )
            .await
    });
    tokio::task::yield_now().await;

    let commands = ctx.drain_commands();
    let duration_secs = commands
        .iter()
        .find_map(|c| match c {
            WorkflowCommand::StartTimer { duration_secs, .. } => Some(*duration_secs),
            _ => None,
        })
        .expect("StartTimer in batch");
    assert_eq!(
        duration_secs, 1,
        "500ms must round up to a 1s durable timer"
    );

    let child_tx = commands
        .into_iter()
        .find_map(|c| match c {
            WorkflowCommand::StartChildWorkflow { result_tx, .. } => Some(result_tx),
            _ => None,
        })
        .expect("child channel");
    child_tx.send(Ok(serde_json::json!(null))).ok();
    let _ = join.await;
}

/// Replay with the child's terminal recorded before the timer fired:
/// resolves to `Ok(Some(output))` synchronously with NO new commands.
#[tokio::test]
async fn child_timeout_replay_child_completed_cancels_the_deadline_timer() {
    let child_id = ExecutionId::new();
    let timer_id = TimerId::new("__child_timeout:1:process_order");
    let events = vec![
        child_timeout_started_event(),
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id": 42}),
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"processed": true}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let result = ctx
        .spawn_child_workflow_timeout(
            "process_order",
            serde_json::json!({"id": 42}),
            std::time::Duration::from_secs(300),
        )
        .await
        .expect("replay resolves");
    assert_eq!(result, Some(serde_json::json!({"processed": true})));

    // Child-win must proactively cancel the still-armed deadline timer so
    // the unfired `harvest_timers` row cannot pin the terminal parent
    // (retention::has_inflight_dependencies). Exactly one bookkeeping-only
    // CancelRaceLosers targeting the race timer, no children/activities.
    let commands = ctx.drain_commands();
    assert_eq!(
        commands.len(),
        1,
        "child-win must push exactly one CancelRaceLosers to tear down the \
             deadline timer: {commands:?}"
    );
    let WorkflowCommand::CancelRaceLosers {
        activities,
        children,
        timers,
        ..
    } = &commands[0]
    else {
        panic!("expected CancelRaceLosers, got {:?}", commands[0]);
    };
    assert_eq!(activities.as_slice(), []);
    assert_eq!(children.as_slice(), []);
    assert_eq!(
        timers,
        &vec![timer_id],
        "the still-armed deadline timer must be targeted for durable deletion"
    );
}

/// Replay with the deadline timer fired first while the child is still
/// running (no loser terminal yet): resolves to `Ok(None)` AND pushes
/// exactly one `CancelRaceLosers { children: [child_id] }`.
#[tokio::test]
async fn child_timeout_replay_timer_won_child_running_pushes_cancel_race_losers() {
    let child_id = ExecutionId::new();
    let timer_id = TimerId::new("__child_timeout:1:process_order");
    let events = vec![
        child_timeout_started_event(),
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id": 42}),
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let result = ctx
        .spawn_child_workflow_timeout(
            "process_order",
            serde_json::json!({"id": 42}),
            std::time::Duration::from_secs(300),
        )
        .await
        .expect("replay resolves");
    assert_eq!(result, None, "deadline fired first → None");

    let commands = ctx.drain_commands();
    assert_eq!(
        commands.len(),
        1,
        "exactly one CancelRaceLosers must be pushed on the resolving cycle: {commands:?}"
    );
    let WorkflowCommand::CancelRaceLosers {
        activities,
        children,
        timers,
        ..
    } = &commands[0]
    else {
        panic!("expected CancelRaceLosers, got {:?}", commands[0]);
    };
    assert_eq!(activities.as_slice(), []);
    assert_eq!(timers.as_slice(), []);
    assert_eq!(
        children,
        &vec![child_id],
        "the still-running loser child must be targeted for cancellation"
    );
}

/// Replay with the deadline timer fired AND the loser child sealed, with
/// its synthetic terminal recorded. It resolves to `Ok(None)` and pushes
/// NO `CancelRaceLosers`. The `child_already_terminal` gate suppresses the
/// bookkeeping command, which would be spurious in strict replay.
#[tokio::test]
async fn child_timeout_replay_timer_won_child_sealed_pushes_no_cancel() {
    let child_id = ExecutionId::new();
    let timer_id = TimerId::new("__child_timeout:1:process_order");
    let events = vec![
        child_timeout_started_event(),
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id": 42}),
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id,
            error: "lost race to a sibling branch".into(),
            error_type: None,
            details: None,
            non_retryable: None,
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let result = ctx
        .spawn_child_workflow_timeout(
            "process_order",
            serde_json::json!({"id": 42}),
            std::time::Duration::from_secs(300),
        )
        .await
        .expect("replay resolves");
    assert_eq!(result, None);
    assert!(
        ctx.drain_commands().is_empty(),
        "an already-sealed loser child must NOT re-push CancelRaceLosers"
    );
}

/// Issue #779: the post-fix recorded order for an over-deadline child
/// **completion** is `[TimerFired, ChildWorkflowCompleted(loser)]`. The
/// wake path orders the due deadline ahead of the out-of-band child
/// terminal via `materialize_due_child_timeout_deadlines`. So
/// recorded-order matching must resolve the race to `None` (deadline won)
/// and consume the loser completion. It must NOT return `Some`. The test
/// asserts this across several independent replay cycles.
#[tokio::test]
async fn child_timeout_replay_timer_won_over_deadline_completion_loser_is_none() {
    let child_id = ExecutionId::new();
    let timer_id = TimerId::new("__child_timeout:1:process_order");
    let events = vec![
        child_timeout_started_event(),
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id": 42}),
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 2,
        },
        // Deadline fired first (parent claimed late), THEN the over-deadline
        // child completion landed as the loser terminal.
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"processed": true}),
        },
    ];

    for cycle in 0..3 {
        let ctx = WorkflowContext::for_replay(ExecutionId::new(), events.clone());
        let result = ctx
            .spawn_child_workflow_timeout(
                "process_order",
                serde_json::json!({"id": 42}),
                std::time::Duration::from_secs(2),
            )
            .await
            .expect("replay resolves");
        assert_eq!(
            result, None,
            "cycle {cycle}: deadline recorded before the over-deadline child \
                 completion → the deadline must win (None), not the child (Some)"
        );
        // The loser child completion is already sealed in history, so the
        // `child_already_terminal` gate suppresses CancelRaceLosers.
        assert!(
            ctx.drain_commands().is_empty(),
            "cycle {cycle}: an already-sealed loser completion must push no CancelRaceLosers"
        );
    }
}

/// Issue #779 failure twin: the post-fix recorded order for an
/// over-deadline child **failure** is `[TimerFired, ChildWorkflowFailed(loser)]`.
/// It must resolve to `None`, NOT surface the child's `Err`. This proves
/// that `wake_parent_for_child_failure` got the same deadline-ordering fix.
#[tokio::test]
async fn child_timeout_replay_timer_won_over_deadline_failure_loser_is_none() {
    let child_id = ExecutionId::new();
    let timer_id = TimerId::new("__child_timeout:1:process_order");
    let events = vec![
        child_timeout_started_event(),
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id": 42}),
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 2,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id,
            error: "downstream 503".into(),
            error_type: None,
            details: None,
            non_retryable: None,
        },
    ];

    for cycle in 0..3 {
        let ctx = WorkflowContext::for_replay(ExecutionId::new(), events.clone());
        let result = ctx
            .spawn_child_workflow_timeout(
                "process_order",
                serde_json::json!({"id": 42}),
                std::time::Duration::from_secs(2),
            )
            .await
            .expect("replay resolves to None, not the child's Err");
        assert_eq!(
            result, None,
            "cycle {cycle}: deadline recorded before the over-deadline child \
                 failure → the deadline must win (None), not surface the child Err"
        );
        assert!(
            ctx.drain_commands().is_empty(),
            "cycle {cycle}: an already-sealed loser failure must push no CancelRaceLosers"
        );
    }
}

/// Replay with the child FAILED before the deadline: surfaces a typed
/// `HarvestError::WorkflowFailed` carrying `error_type`/`details`/`non_retryable`
/// (issue #767 parity with `spawn_child_workflow_raw`).
#[tokio::test]
async fn child_timeout_replay_child_failed_surfaces_typed_error() {
    let child_id = ExecutionId::new();
    let timer_id = TimerId::new("__child_timeout:1:process_order");
    let events = vec![
        child_timeout_started_event(),
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id": 42}),
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id,
            error: "downstream 503".into(),
            error_type: Some("UpstreamUnavailable".into()),
            details: Some(serde_json::json!({"retry_after": 30})),
            non_retryable: Some(true),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let err = ctx
        .spawn_child_workflow_timeout(
            "process_order",
            serde_json::json!({"id": 42}),
            std::time::Duration::from_secs(300),
        )
        .await
        .expect_err("a failed child before the deadline must surface an Err");
    match err {
        HarvestError::WorkflowFailed {
            error_type,
            non_retryable,
            ..
        } => {
            assert_eq!(error_type.as_deref(), Some("UpstreamUnavailable"));
            assert_eq!(non_retryable, Some(true));
        }
        other => panic!("expected typed WorkflowFailed, got {other:?}"),
    }

    // A child win by failure must also tear down the deadline timer, so it
    // cannot pin the terminal parent. Expect exactly one bookkeeping-only
    // CancelRaceLosers that targets the race timer, and no child or activity.
    let commands = ctx.drain_commands();
    assert_eq!(
        commands.len(),
        1,
        "a failed child before the deadline must still push CancelRaceLosers \
             to tear down the timer: {commands:?}"
    );
    let WorkflowCommand::CancelRaceLosers {
        activities,
        children,
        timers,
        ..
    } = &commands[0]
    else {
        panic!("expected CancelRaceLosers, got {:?}", commands[0]);
    };
    assert_eq!(activities.as_slice(), []);
    assert_eq!(children.as_slice(), []);
    assert_eq!(timers, &vec![timer_id]);
}

/// Two `spawn_child_workflow_timeout` calls draw distinct
/// `__child_timeout:{seq}` ids from the per-context counter (SEQUENTIAL seq
/// allocation — the counter increments once per call under its own lock).
///
/// NOTE: this asserts only distinct seq counters and timer ids at the
/// context layer. It does NOT prove that two child-timeouts run
/// *concurrently*. The `tokio::join!` here produces one 2-child + 2-timer
/// suspension batch. The worker's `extract_child_timeout_race` REJECTS it
/// on purpose. See `extract_child_timeout_race_rejects_second_timer_or_signal_wait`
/// in worker.rs. A real workflow runs child-timeouts SEQUENTIALLY, each in
/// its own suspension batch. The DB e2e
/// `two_sequential_child_timeouts_resolve_independently` covers that.
#[tokio::test]
async fn child_timeout_seq_counter_allocates_distinct_ids_per_call() {
    let ctx = Arc::new(WorkflowContext::new_test());
    let ctx_task = Arc::clone(&ctx);
    let join = tokio::spawn(async move {
        tokio::join!(
            ctx_task.spawn_child_workflow_timeout(
                "process_order",
                serde_json::json!({"n": 1}),
                std::time::Duration::from_secs(30),
            ),
            ctx_task.spawn_child_workflow_timeout(
                "process_order",
                serde_json::json!({"n": 2}),
                std::time::Duration::from_secs(30),
            ),
        )
    });
    tokio::task::yield_now().await;

    let commands = ctx.drain_commands();
    let mut timer_ids: Vec<String> = commands
        .iter()
        .filter_map(|c| match c {
            WorkflowCommand::StartTimer { timer_id, .. } => Some(timer_id.as_str().to_string()),
            _ => None,
        })
        .collect();
    timer_ids.sort();
    assert_eq!(
        timer_ids,
        vec![
            "__child_timeout:1:process_order".to_string(),
            "__child_timeout:2:process_order".to_string(),
        ],
        "each concurrent race must carry a distinct deterministic timer id"
    );

    // Unblock both children so the joined task can finish.
    for c in commands {
        if let WorkflowCommand::StartChildWorkflow { result_tx, .. } = c {
            result_tx.send(Ok(serde_json::json!(null))).ok();
        }
    }
    let _ = join.await;
}

/// The typed `execute_child_workflow_timeout::<O>` deserializes the winning
/// child output into `O`, returning `Some(O)`; a fired deadline yields `None`.
#[tokio::test]
async fn child_timeout_typed_returns_deserialized_some() {
    #[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
    struct Report {
        processed: bool,
    }
    let info = make_workflow_info("process_order");
    let child_id = ExecutionId::new();
    let timer_id = TimerId::new("__child_timeout:1:process_order");
    let events = vec![
        child_timeout_started_event(),
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id": 7}),
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"processed": true}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let result: Option<Report> = ctx
        .execute_child_workflow_timeout(
            &info,
            serde_json::json!({"id": 7}),
            std::time::Duration::from_secs(300),
        )
        .await
        .expect("typed replay resolves");
    assert_eq!(result, Some(Report { processed: true }));
}

/// A fresh child-timeout whose serialized input exceeds the workflow-input
/// cap fails with a typed `PayloadTooLarge { ChildWorkflowInput }`. It
/// fails BEFORE any command is pushed, as `spawn_child_workflow_raw` does.
/// So an oversized child input can never wedge the parent (R12).
#[tokio::test]
async fn child_timeout_oversized_input_rejected() {
    let ctx = WorkflowContext::new_test().with_payload_caps(
        1024 * 1024,
        2 * 1024 * 1024,
        256 * 1024,
        2 * 1024 * 1024,
    );
    let oversized = serde_json::json!({ "data": "x".repeat(2 * 1024 * 1024) });

    let err = ctx
        .spawn_child_workflow_timeout(
            "process_order",
            oversized,
            std::time::Duration::from_secs(300),
        )
        .await
        .expect_err("oversized child input must be rejected");
    assert!(
        matches!(
            err,
            HarvestError::PayloadTooLarge {
                kind: PayloadKind::ChildWorkflowInput,
                ..
            }
        ),
        "expected PayloadTooLarge {{ ChildWorkflowInput }}, got {err:?}"
    );
    assert!(
        ctx.drain_commands().is_empty(),
        "a cap failure must push NO command (no StartChildWorkflow / StartTimer)"
    );
}

/// A `Duration::ZERO` timeout arms a 0-second durable timer — exact parity
/// with `wait_for_signal_timeout`, which uses the identical
/// `as_secs() + (subsec_nanos() > 0)` rounding (no implicit floor). The
/// timer is still emitted so the deadline branch can fire on the next poll.
#[tokio::test]
async fn child_timeout_zero_duration_still_arms_timer() {
    let ctx = Arc::new(WorkflowContext::new_test());
    let ctx_task = Arc::clone(&ctx);
    let join = tokio::spawn(async move {
        ctx_task
            .spawn_child_workflow_timeout(
                "process_order",
                serde_json::json!({"id": 1}),
                std::time::Duration::ZERO,
            )
            .await
    });
    tokio::task::yield_now().await;

    let commands = ctx.drain_commands();
    let duration_secs = commands
        .iter()
        .find_map(|c| match c {
            WorkflowCommand::StartTimer { duration_secs, .. } => Some(*duration_secs),
            _ => None,
        })
        .expect("a StartTimer must still be armed for a zero-duration deadline");
    assert_eq!(
        duration_secs, 0,
        "Duration::ZERO must arm a 0s timer, matching wait_for_signal_timeout"
    );

    let child_tx = commands
        .into_iter()
        .find_map(|c| match c {
            WorkflowCommand::StartChildWorkflow { result_tx, .. } => Some(result_tx),
            _ => None,
        })
        .expect("child channel");
    child_tx.send(Ok(serde_json::json!(null))).ok();
    let _ = join.await;
}

// ── upsert_search_attrs tests ─────────────────────────────────────

#[test]
fn upsert_search_attrs_live_emits_command() {
    let ctx = WorkflowContext::new_test();
    ctx.upsert_search_attrs([
        (
            "tenant".to_string(),
            Some(Value::String("acme".to_string())),
        ),
        (
            "phase".to_string(),
            Some(Value::String("awaiting_approval".to_string())),
        ),
    ])
    .expect("should succeed in live mode");

    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1);
    match &cmds[0] {
        WorkflowCommand::UpsertSearchAttributes { patch } => {
            assert_eq!(
                patch.get("tenant"),
                Some(&Some(Value::String("acme".to_string())))
            );
            assert_eq!(
                patch.get("phase"),
                Some(&Some(Value::String("awaiting_approval".to_string())))
            );
        }
        other => panic!("expected UpsertSearchAttributes, got {other:?}"),
    }
}

#[test]
fn upsert_search_attrs_replay_is_noop() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: ActivityExecId::new(),
            name: "step_1".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    assert!(ctx.is_replaying(), "context should be replaying");

    ctx.upsert_search_attrs([("phase".to_string(), Some(Value::String("v1".to_string())))])
        .expect("should succeed silently during replay");

    assert!(
        ctx.drain_commands().is_empty(),
        "no command emitted during replay"
    );
}

#[test]
fn upsert_search_attrs_none_value_means_remove() {
    let ctx = WorkflowContext::new_test();
    ctx.upsert_search_attrs([("old_key".to_string(), None)])
        .expect("removal should succeed");

    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1);
    match &cmds[0] {
        WorkflowCommand::UpsertSearchAttributes { patch } => {
            assert_eq!(patch.get("old_key"), Some(&None));
        }
        other => panic!("expected UpsertSearchAttributes, got {other:?}"),
    }
}

#[test]
fn upsert_search_attrs_rejects_empty_key() {
    let ctx = WorkflowContext::new_test();
    let err = ctx
        .upsert_search_attrs([(String::new(), Some(Value::Bool(true)))])
        .expect_err("empty key must be rejected");
    assert!(matches!(err, HarvestError::InvalidSearchAttribute { .. }));
}

#[test]
fn upsert_search_attrs_rejects_key_too_long() {
    let ctx = WorkflowContext::new_test();
    let long_key = "a".repeat(65);
    let err = ctx
        .upsert_search_attrs([(long_key, Some(Value::Bool(true)))])
        .expect_err("key > 64 chars must be rejected");
    assert!(matches!(err, HarvestError::InvalidSearchAttribute { .. }));
}

#[test]
fn upsert_search_attrs_rejects_invalid_key_chars() {
    let ctx = WorkflowContext::new_test();
    let err = ctx
        .upsert_search_attrs([("bad key!".to_string(), Some(Value::Bool(true)))])
        .expect_err("key with space/special chars must be rejected");
    assert!(matches!(err, HarvestError::InvalidSearchAttribute { .. }));
}

#[test]
fn upsert_search_attrs_rejects_reserved_key() {
    let ctx = WorkflowContext::new_test();
    for key in &["exec_id", "workflow_name", "shard_id", "status", "run_id"] {
        let err = ctx
            .upsert_search_attrs([(key.to_string(), Some(Value::String("x".to_string())))])
            .expect_err(&format!("reserved key '{key}' must be rejected"));
        assert!(
            matches!(err, HarvestError::InvalidSearchAttribute { .. }),
            "key '{key}': expected InvalidSearchAttribute"
        );
    }
}

#[test]
fn upsert_search_attrs_rejects_nd_diagnostic_keys() {
    // Issue #603: a workflow author must never write one of the six
    // replay-non-determinism diagnostic key names. Otherwise the recovery
    // clear of `nd_search_attrs_clear_patch` would silently delete the
    // author's own business data on an unrelated ND-block recovery.
    let ctx = WorkflowContext::new_test();
    for key in &[
        "failure_cause",
        "event_index",
        "expected",
        "actual",
        "workflow_type",
        "build_id",
    ] {
        let err = ctx
            .upsert_search_attrs([(key.to_string(), Some(Value::String("x".to_string())))])
            .expect_err(&format!("ND diagnostic key '{key}' must be rejected"));
        assert!(
            matches!(err, HarvestError::InvalidSearchAttribute { .. }),
            "key '{key}': expected InvalidSearchAttribute"
        );
    }
}

#[test]
fn upsert_search_attrs_rejects_reserved_prefix() {
    let ctx = WorkflowContext::new_test();
    let err = ctx
        .upsert_search_attrs([(
            "_harvest_shard".to_string(),
            Some(Value::String("1".to_string())),
        )])
        .expect_err("key with _harvest prefix must be rejected");
    assert!(matches!(err, HarvestError::InvalidSearchAttribute { .. }));
}

#[test]
fn upsert_search_attrs_rejects_object_value() {
    let ctx = WorkflowContext::new_test();
    let err = ctx
        .upsert_search_attrs([(
            "meta".to_string(),
            Some(serde_json::json!({"nested": "object"})),
        )])
        .expect_err("object value must be rejected");
    assert!(matches!(err, HarvestError::InvalidSearchAttribute { .. }));
}

#[test]
fn upsert_search_attrs_rejects_array_value() {
    let ctx = WorkflowContext::new_test();
    let err = ctx
        .upsert_search_attrs([("tags".to_string(), Some(serde_json::json!(["a", "b"])))])
        .expect_err("array value must be rejected");
    assert!(matches!(err, HarvestError::InvalidSearchAttribute { .. }));
}

#[test]
fn upsert_search_attrs_accepts_primitive_values() {
    let ctx = WorkflowContext::new_test();
    ctx.upsert_search_attrs([
        (
            "str_key".to_string(),
            Some(Value::String("hello".to_string())),
        ),
        ("num_key".to_string(), Some(serde_json::json!(42))),
        ("bool_key".to_string(), Some(Value::Bool(false))),
        ("null_removal".to_string(), None),
    ])
    .expect("primitives and None should be accepted");

    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1);
    match &cmds[0] {
        WorkflowCommand::UpsertSearchAttributes { patch } => {
            assert!(patch.contains_key("str_key"));
            assert!(patch.contains_key("num_key"));
            assert!(patch.contains_key("bool_key"));
            assert!(patch.contains_key("null_removal"));
            assert_eq!(patch["null_removal"], None);
        }
        other => panic!("expected UpsertSearchAttributes, got {other:?}"),
    }
}

#[test]
fn upsert_search_attrs_empty_patch_is_noop() {
    let ctx = WorkflowContext::new_test();
    ctx.upsert_search_attrs(std::iter::empty::<(String, Option<Value>)>())
        .expect("empty patch should succeed");
    assert!(
        ctx.drain_commands().is_empty(),
        "empty patch emits no command"
    );
}

// ── signal_external_workflow tests (issue #330) ───────────────────────

#[tokio::test]
async fn signal_external_workflow_live_mode_emits_command() {
    let target = ExecutionId::new();

    // Signal delivery never happens in live mode without a worker resolving
    // the oneshot. We just want to verify the command is pushed and serialization
    // works. We do this by dropping the context after pushing the command.
    let target_clone = target;
    let (cmds, target_id) = {
        // Spawn a task so we can drive the future without blocking.
        let ctx = WorkflowContext::new_test();
        let ctx_ref = &ctx;
        // Run signal_external_workflow concurrently; collect the command
        // before it awaits.
        let cmd_fut = ctx_ref.signal_external_workflow(
            target_clone,
            "tenant_cancel",
            serde_json::json!({"reason": "billing_lapse"}),
        );
        // The future does not finish without a worker. Only the pushed command matters.
        // Drop the future after yielding once.
        let _ = tokio::time::timeout(std::time::Duration::from_millis(1), cmd_fut).await;
        (ctx.drain_commands(), target_clone)
    };

    assert_eq!(cmds.len(), 1, "one SignalExternalWorkflow command expected");
    match &cmds[0] {
        WorkflowCommand::SignalExternalWorkflow {
            target,
            signal_name,
            already_requested,
            ..
        } => {
            assert_eq!(
                *target,
                crate::types::ExternalTarget::ExecutionId(target_id)
            );
            assert_eq!(signal_name, "tenant_cancel");
            assert!(
                !already_requested,
                "first call should not be already_requested"
            );
        }
        other => panic!("expected SignalExternalWorkflow, got {other:?}"),
    }
}

#[tokio::test]
async fn signal_external_workflow_with_idempotency_threads_key_into_command() {
    // The opt-in key must be carried on the emitted command so the worker
    // persists it into ExternalSignalRequested and dedupes the target's
    // signal insert.
    let target = ExecutionId::new();
    let cmds = {
        let ctx = WorkflowContext::new_test();
        let ctx_ref = &ctx;
        let cmd_fut = ctx_ref.signal_external_workflow_with_idempotency(
            target,
            "tenant_cancel",
            serde_json::json!({"reason": "billing_lapse"}),
            "evt_abc".to_string(),
        );
        let _ = tokio::time::timeout(std::time::Duration::from_millis(1), cmd_fut).await;
        ctx.drain_commands()
    };

    assert_eq!(cmds.len(), 1, "one SignalExternalWorkflow command expected");
    match &cmds[0] {
        WorkflowCommand::SignalExternalWorkflow {
            idempotency_key, ..
        } => {
            assert_eq!(
                idempotency_key.as_deref(),
                Some("evt_abc"),
                "the opt-in key must be threaded onto the command"
            );
        }
        other => panic!("expected SignalExternalWorkflow, got {other:?}"),
    }
}

#[tokio::test]
async fn signal_external_workflow_without_key_has_none_on_command() {
    // The plain (legacy) method must emit a command with no key.
    let target = ExecutionId::new();
    let cmds = {
        let ctx = WorkflowContext::new_test();
        let ctx_ref = &ctx;
        let cmd_fut = ctx_ref.signal_external_workflow(
            target,
            "tenant_cancel",
            serde_json::json!({"reason": "billing_lapse"}),
        );
        let _ = tokio::time::timeout(std::time::Duration::from_millis(1), cmd_fut).await;
        ctx.drain_commands()
    };
    match &cmds[0] {
        WorkflowCommand::SignalExternalWorkflow {
            idempotency_key, ..
        } => assert_eq!(idempotency_key.as_deref(), None),
        other => panic!("expected SignalExternalWorkflow, got {other:?}"),
    }
}

#[tokio::test]
async fn signal_external_workflow_crash_recovery_reuses_recorded_key() {
    // Replay-safety: ExternalSignalRequested is durable, but no terminal
    // event follows because the worker crashed mid-delivery. The
    // re-dispatch must reuse the *recorded* key, even if the current code
    // passes another. Otherwise a code change could diverge an in-flight
    // delivery that the outbox later resolves.
    let signal_id = crate::types::ExternalSignalId::new();
    let target = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target: crate::types::ExternalTarget::ExecutionId(target),
            signal_name: "tenant_cancel".into(),
            payload: serde_json::json!({"reason": "billing_lapse"}),
            idempotency_key: Some("recorded_key".into()),
        },
        // no terminal event → crash-recovery path
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let ctx_ref = &ctx;
    // Current code passes a *different* key; the recorded one must win.
    let cmd_fut = ctx_ref.signal_external_workflow_with_idempotency(
        target,
        "tenant_cancel",
        serde_json::json!({"reason": "billing_lapse"}),
        "different_key".to_string(),
    );
    let _ = tokio::time::timeout(std::time::Duration::from_millis(1), cmd_fut).await;
    let cmds = ctx.drain_commands();

    assert_eq!(cmds.len(), 1, "crash recovery re-emits the signal command");
    match &cmds[0] {
        WorkflowCommand::SignalExternalWorkflow {
            already_requested,
            idempotency_key,
            signal_id: cmd_signal_id,
            ..
        } => {
            assert!(already_requested, "request event already durable");
            assert_eq!(
                idempotency_key.as_deref(),
                Some("recorded_key"),
                "recovery must reuse the recorded key, not the current argument"
            );
            assert_eq!(
                *cmd_signal_id, signal_id,
                "recovery reuses recorded signal_id"
            );
        }
        other => panic!("expected SignalExternalWorkflow, got {other:?}"),
    }
}

#[tokio::test]
async fn signal_external_workflow_replays_delivered_outcome() {
    let signal_id = crate::types::ExternalSignalId::new();
    let target = ExecutionId::new();

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target: crate::types::ExternalTarget::ExecutionId(target),
            signal_name: "tenant_cancel".into(),
            payload: serde_json::json!({"reason": "billing_lapse"}),
            idempotency_key: None,
        },
        WorkflowEvent::ExternalSignalDelivered { signal_id },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx
        .signal_external_workflow(
            target,
            "tenant_cancel",
            serde_json::json!({"reason": "billing_lapse"}),
        )
        .await;

    assert!(result.is_ok(), "delivered history should return Ok(())");
    assert!(ctx.drain_commands().is_empty(), "replay emits no commands");
}

#[tokio::test]
async fn signal_external_workflow_replays_failed_outcome_target_terminal() {
    let signal_id = crate::types::ExternalSignalId::new();
    let target = ExecutionId::new();

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target: crate::types::ExternalTarget::ExecutionId(target),
            signal_name: "cancel".into(),
            payload: Value::Null,
            idempotency_key: None,
        },
        WorkflowEvent::ExternalSignalFailed {
            signal_id,
            reason_code: "target_terminal".into(),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx
        .signal_external_workflow(target, "cancel", serde_json::Value::Null)
        .await;

    assert!(result.is_err(), "failed history should return Err");
    match result.unwrap_err() {
        HarvestError::ExternalSignalFailed { reason_code, .. } => {
            assert_eq!(reason_code, "target_terminal");
        }
        other => panic!("expected ExternalSignalFailed, got {other:?}"),
    }
    assert!(ctx.drain_commands().is_empty(), "replay emits no commands");
}

#[tokio::test]
async fn signal_external_workflow_replays_failed_outcome_target_unknown() {
    let signal_id = crate::types::ExternalSignalId::new();
    let target = ExecutionId::new();

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target: crate::types::ExternalTarget::ExecutionId(target),
            signal_name: "notify".into(),
            payload: Value::Null,
            idempotency_key: None,
        },
        WorkflowEvent::ExternalSignalFailed {
            signal_id,
            reason_code: "target_unknown".into(),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx
        .signal_external_workflow(target, "notify", serde_json::Value::Null)
        .await;

    assert!(result.is_err());
    match result.unwrap_err() {
        HarvestError::ExternalSignalFailed { reason_code, .. } => {
            assert_eq!(reason_code, "target_unknown");
        }
        other => panic!("expected ExternalSignalFailed, got {other:?}"),
    }
}

#[tokio::test]
async fn signal_external_workflow_nondeterminism_wrong_signal_name() {
    let signal_id = crate::types::ExternalSignalId::new();
    let target = ExecutionId::new();

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target: crate::types::ExternalTarget::ExecutionId(target),
            signal_name: "cancel".into(),
            payload: Value::Null,
            idempotency_key: None,
        },
        WorkflowEvent::ExternalSignalDelivered { signal_id },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    // Wrong signal name: should detect non-determinism
    let result = ctx
        .signal_external_workflow(target, "different_signal", serde_json::Value::Null)
        .await;

    assert!(result.is_err());
    match result.unwrap_err() {
        HarvestError::NonDeterministic { reason: msg, .. } => {
            assert!(msg.contains("external signal mismatch"), "msg: {msg}");
        }
        other => panic!("expected NonDeterministic, got {other:?}"),
    }
}

#[tokio::test]
async fn signal_external_workflow_nondeterminism_wrong_target() {
    let signal_id = crate::types::ExternalSignalId::new();
    let target = ExecutionId::new();
    let other_target = ExecutionId::new();

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target: crate::types::ExternalTarget::ExecutionId(target),
            signal_name: "cancel".into(),
            payload: Value::Null,
            idempotency_key: None,
        },
        WorkflowEvent::ExternalSignalDelivered { signal_id },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    // Wrong target: should detect non-determinism
    let result = ctx
        .signal_external_workflow(other_target, "cancel", serde_json::Value::Null)
        .await;

    assert!(result.is_err());
    match result.unwrap_err() {
        HarvestError::NonDeterministic { reason: msg, .. } => {
            assert!(msg.contains("external signal mismatch"), "msg: {msg}");
        }
        other => panic!("expected NonDeterministic, got {other:?}"),
    }
}

#[tokio::test]
async fn signal_external_workflow_after_activity_replays_correctly() {
    let signal_id = crate::types::ExternalSignalId::new();
    let activity_id = ActivityExecId::new();
    let target = ExecutionId::new();

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "step_one".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("done"),
        },
        WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target: crate::types::ExternalTarget::ExecutionId(target),
            signal_name: "cancel".into(),
            payload: Value::Null,
            idempotency_key: None,
        },
        WorkflowEvent::ExternalSignalDelivered { signal_id },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let r = ctx
        .execute_activity_raw("step_one", Value::Null, "default")
        .await
        .expect("activity replay ok");
    assert_eq!(r, "done");

    let sig_result = ctx
        .signal_external_workflow(target, "cancel", serde_json::Value::Null)
        .await;
    assert!(sig_result.is_ok(), "signal after activity should replay Ok");
    assert!(
        ctx.drain_commands().is_empty(),
        "no live commands after full replay"
    );
}

// ── request_cancel_external_workflow tests (issue #492) ──────────────────

#[tokio::test]
async fn cancel_external_workflow_live_mode_emits_command() {
    let target = ExecutionId::new();
    let ctx = WorkflowContext::new_test();
    let ctx_ref = &ctx;
    let target_clone = target;
    let cmd_fut = ctx_ref.request_cancel_external_workflow(target_clone);
    let _ = tokio::time::timeout(std::time::Duration::from_millis(1), cmd_fut).await;
    let cmds = ctx.drain_commands();

    assert_eq!(
        cmds.len(),
        1,
        "one RequestCancelExternalWorkflow command expected"
    );
    match &cmds[0] {
        WorkflowCommand::RequestCancelExternalWorkflow {
            target: t,
            already_requested,
            ..
        } => {
            assert_eq!(*t, crate::types::ExternalTarget::ExecutionId(target_clone));
            assert!(
                !already_requested,
                "first call should not be already_requested"
            );
        }
        other => panic!("expected RequestCancelExternalWorkflow, got {other:?}"),
    }
}

#[tokio::test]
async fn cancel_external_workflow_replays_delivered_outcome() {
    let cancel_id = crate::types::ExternalCancelId::new();
    let target = ExecutionId::new();

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalCancelRequested {
            cancel_id,
            target: crate::types::ExternalTarget::ExecutionId(target),
        },
        WorkflowEvent::ExternalCancelDelivered { cancel_id },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx.request_cancel_external_workflow(target).await;

    assert!(result.is_ok(), "delivered history should return Ok(())");
    assert!(ctx.drain_commands().is_empty(), "replay emits no commands");
}

#[tokio::test]
async fn cancel_external_workflow_replays_failed_outcome_target_unknown() {
    let cancel_id = crate::types::ExternalCancelId::new();
    let target = ExecutionId::new();

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalCancelRequested {
            cancel_id,
            target: crate::types::ExternalTarget::ExecutionId(target),
        },
        WorkflowEvent::ExternalCancelFailed {
            cancel_id,
            reason_code: "target_unknown".into(),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx.request_cancel_external_workflow(target).await;

    assert!(result.is_err(), "failed history should return Err");
    match result.unwrap_err() {
        HarvestError::ExternalCancelFailed { reason_code, .. } => {
            assert_eq!(reason_code, "target_unknown");
        }
        other => panic!("expected ExternalCancelFailed, got {other:?}"),
    }
    assert!(ctx.drain_commands().is_empty(), "replay emits no commands");
}

#[tokio::test]
async fn cancel_external_workflow_nondeterminism_wrong_target() {
    let cancel_id = crate::types::ExternalCancelId::new();
    let target = ExecutionId::new();
    let other_target = ExecutionId::new();

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalCancelRequested {
            cancel_id,
            target: crate::types::ExternalTarget::ExecutionId(target),
        },
        WorkflowEvent::ExternalCancelDelivered { cancel_id },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx.request_cancel_external_workflow(other_target).await;

    assert!(result.is_err());
    match result.unwrap_err() {
        HarvestError::NonDeterministic { reason: msg, .. } => {
            assert!(msg.contains("external cancel mismatch"), "msg: {msg}");
        }
        other => panic!("expected NonDeterministic, got {other:?}"),
    }
}

#[tokio::test]
async fn cancel_external_workflow_self_cancel_rejected() {
    let own_id = ExecutionId::new();
    let ctx = WorkflowContext::for_replay(
        own_id,
        vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
    );
    let result = ctx.request_cancel_external_workflow(own_id).await;
    assert!(result.is_err(), "self-cancel should be rejected");
    match result.unwrap_err() {
        HarvestError::ExternalCancelFailed {
            reason_code,
            target,
            ..
        } => {
            assert_eq!(reason_code, "self_cancel");
            assert_eq!(target, crate::types::ExternalTarget::ExecutionId(own_id));
        }
        other => panic!("expected ExternalCancelFailed(self_cancel), got {other:?}"),
    }
}

// ── workflow_id-targeted signal/cancel tests (issue #751) ────────────────

#[tokio::test]
async fn signal_external_workflow_by_id_self_signal_rejected() {
    let own_id = ExecutionId::new();
    let ctx = WorkflowContext::for_replay(
        own_id,
        vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
    )
    .with_workflow_name("order_flow")
    .with_workflow_id("order-42");

    let result = ctx
        .signal_external_workflow_by_id("order_flow", "order-42", "tenant_cancel", Value::Null)
        .await;

    assert!(result.is_err(), "self-signal by id should be rejected");
    match result.unwrap_err() {
        HarvestError::ExternalSignalFailed {
            reason_code,
            target,
            ..
        } => {
            assert_eq!(reason_code, "self_signal");
            assert_eq!(
                target,
                crate::types::ExternalTarget::from_workflow_id("order_flow", "order-42")
            );
        }
        other => panic!("expected ExternalSignalFailed(self_signal), got {other:?}"),
    }
    assert!(
        ctx.drain_commands().is_empty(),
        "self-signal rejection must record no history / emit no commands"
    );
}

/// AC#6: self-targeting compares the BUSINESS KEY, not `ExecutionId`. A
/// workflow that continued-as-new runs under a fresh `exec_id`. It must
/// still recognise its own `(workflow_name, workflow_id)` as itself.
#[tokio::test]
async fn signal_external_workflow_by_id_self_signal_rejected_across_continue_as_new() {
    // A DIFFERENT exec_id than any "original" -- simulating a
    // continue-as-new successor -- sharing the same business key.
    let successor_exec_id = ExecutionId::new();
    let ctx = WorkflowContext::for_replay(
        successor_exec_id,
        vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
    )
    .with_workflow_name("order_flow")
    .with_workflow_id("order-42");

    let result = ctx
        .signal_external_workflow_by_id("order_flow", "order-42", "tenant_cancel", Value::Null)
        .await;

    assert!(
        result.is_err(),
        "self-signal by id must be rejected even under a different exec_id \
             (continue-as-new), since it is compared by business key"
    );
    match result.unwrap_err() {
        HarvestError::ExternalSignalFailed { reason_code, .. } => {
            assert_eq!(reason_code, "self_signal");
        }
        other => panic!("expected ExternalSignalFailed(self_signal), got {other:?}"),
    }
}

#[tokio::test]
async fn signal_external_workflow_by_id_live_mode_emits_command_with_workflow_id_target() {
    let ctx = WorkflowContext::new_test();
    let cmd_fut = ctx.signal_external_workflow_by_id(
        "billing_reconciliation",
        "tenant-7",
        "tenant_cancel",
        serde_json::json!({"reason": "billing_lapse"}),
    );
    let _ = tokio::time::timeout(std::time::Duration::from_millis(1), cmd_fut).await;
    let cmds = ctx.drain_commands();

    assert_eq!(cmds.len(), 1, "one SignalExternalWorkflow command expected");
    match &cmds[0] {
        WorkflowCommand::SignalExternalWorkflow {
            target,
            signal_name,
            already_requested,
            ..
        } => {
            assert_eq!(
                *target,
                crate::types::ExternalTarget::from_workflow_id(
                    "billing_reconciliation",
                    "tenant-7"
                )
            );
            assert_eq!(signal_name, "tenant_cancel");
            assert!(
                !already_requested,
                "first call should not be already_requested"
            );
        }
        other => panic!("expected SignalExternalWorkflow, got {other:?}"),
    }
}

#[tokio::test]
async fn signal_external_workflow_by_id_replays_delivered_outcome() {
    let signal_id = crate::types::ExternalSignalId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target: crate::types::ExternalTarget::from_workflow_id(
                "billing_reconciliation",
                "tenant-7",
            ),
            signal_name: "tenant_cancel".into(),
            payload: Value::Null,
            idempotency_key: None,
        },
        WorkflowEvent::ExternalSignalDelivered { signal_id },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx
        .signal_external_workflow_by_id(
            "billing_reconciliation",
            "tenant-7",
            "tenant_cancel",
            Value::Null,
        )
        .await;

    assert!(result.is_ok(), "delivered history should return Ok(())");
    assert!(ctx.drain_commands().is_empty(), "replay emits no commands");
}

#[tokio::test]
async fn cancel_external_workflow_by_id_self_cancel_rejected() {
    let own_id = ExecutionId::new();
    let ctx = WorkflowContext::for_replay(
        own_id,
        vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
    )
    .with_workflow_name("order_flow")
    .with_workflow_id("order-42");

    let result = ctx
        .request_cancel_external_workflow_by_id("order_flow", "order-42")
        .await;

    assert!(result.is_err(), "self-cancel by id should be rejected");
    match result.unwrap_err() {
        HarvestError::ExternalCancelFailed {
            reason_code,
            target,
            ..
        } => {
            assert_eq!(reason_code, "self_cancel");
            assert_eq!(
                target,
                crate::types::ExternalTarget::from_workflow_id("order_flow", "order-42")
            );
        }
        other => panic!("expected ExternalCancelFailed(self_cancel), got {other:?}"),
    }
    assert!(
        ctx.drain_commands().is_empty(),
        "self-cancel rejection must record no history / emit no commands"
    );
}

/// Same continue-as-new nuance as
/// `signal_external_workflow_by_id_self_signal_rejected_across_continue_as_new`.
#[tokio::test]
async fn cancel_external_workflow_by_id_self_cancel_rejected_across_continue_as_new() {
    let successor_exec_id = ExecutionId::new();
    let ctx = WorkflowContext::for_replay(
        successor_exec_id,
        vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
    )
    .with_workflow_name("order_flow")
    .with_workflow_id("order-42");

    let result = ctx
        .request_cancel_external_workflow_by_id("order_flow", "order-42")
        .await;

    assert!(
        result.is_err(),
        "self-cancel by id must be rejected even under a different exec_id \
             (continue-as-new), since it is compared by business key"
    );
    match result.unwrap_err() {
        HarvestError::ExternalCancelFailed { reason_code, .. } => {
            assert_eq!(reason_code, "self_cancel");
        }
        other => panic!("expected ExternalCancelFailed(self_cancel), got {other:?}"),
    }
}

#[tokio::test]
async fn cancel_external_workflow_by_id_live_mode_emits_command_with_workflow_id_target() {
    let ctx = WorkflowContext::new_test();
    let cmd_fut = ctx.request_cancel_external_workflow_by_id("billing_reconciliation", "tenant-7");
    let _ = tokio::time::timeout(std::time::Duration::from_millis(1), cmd_fut).await;
    let cmds = ctx.drain_commands();

    assert_eq!(
        cmds.len(),
        1,
        "one RequestCancelExternalWorkflow command expected"
    );
    match &cmds[0] {
        WorkflowCommand::RequestCancelExternalWorkflow {
            target,
            already_requested,
            ..
        } => {
            assert_eq!(
                *target,
                crate::types::ExternalTarget::from_workflow_id(
                    "billing_reconciliation",
                    "tenant-7"
                )
            );
            assert!(
                !already_requested,
                "first call should not be already_requested"
            );
        }
        other => panic!("expected RequestCancelExternalWorkflow, got {other:?}"),
    }
}

#[tokio::test]
async fn cancel_external_workflow_by_id_replays_delivered_outcome() {
    let cancel_id = crate::types::ExternalCancelId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalCancelRequested {
            cancel_id,
            target: crate::types::ExternalTarget::from_workflow_id(
                "billing_reconciliation",
                "tenant-7",
            ),
        },
        WorkflowEvent::ExternalCancelDelivered { cancel_id },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx
        .request_cancel_external_workflow_by_id("billing_reconciliation", "tenant-7")
        .await;

    assert!(result.is_ok(), "delivered history should return Ok(())");
    assert!(ctx.drain_commands().is_empty(), "replay emits no commands");
}

// ── await_external_workflow tests (issue #757) ───────────────────────────

#[tokio::test]
async fn await_external_workflow_live_mode_emits_command() {
    let target = ExecutionId::new();
    let ctx = WorkflowContext::new_test();
    let cmd_fut = ctx.await_external_workflow_value(target);
    let _ = tokio::time::timeout(std::time::Duration::from_millis(1), cmd_fut).await;
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1, "one AwaitExternalWorkflow command expected");
    match &cmds[0] {
        WorkflowCommand::AwaitExternalWorkflow {
            target: t,
            already_requested,
            ..
        } => {
            assert_eq!(*t, target);
            assert!(!already_requested, "first call is not already_requested");
        }
        other => panic!("expected AwaitExternalWorkflow, got {other:?}"),
    }
}

#[tokio::test]
async fn await_external_workflow_self_await_rejected_records_no_history() {
    let own_id = ExecutionId::new();
    let ctx = WorkflowContext::for_replay(
        own_id,
        vec![WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        }],
    );
    let result = ctx.await_external_workflow_value(own_id).await;
    assert!(result.is_err(), "self-await should be rejected");
    match result.unwrap_err() {
        HarvestError::ExternalAwaitFailed {
            reason_code,
            target,
            await_id,
        } => {
            assert_eq!(reason_code, "self_await");
            assert_eq!(target, own_id);
            // Nil sentinel — self-await records no history, so the id is stable.
            assert_eq!(await_id.as_uuid(), uuid::Uuid::nil());
        }
        other => panic!("expected ExternalAwaitFailed(self_await), got {other:?}"),
    }
    assert!(
        ctx.drain_commands().is_empty(),
        "self-await emits no commands"
    );
}

#[tokio::test]
async fn await_external_workflow_replays_resolved_output() {
    let await_id = crate::types::ExternalAwaitId::new();
    let target = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalAwaitRequested { await_id, target },
        WorkflowEvent::ExternalAwaitResolved {
            await_id,
            output: serde_json::json!({ "tracking": "xyz" }),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx.await_external_workflow_value(target).await;
    assert_eq!(result.unwrap(), serde_json::json!({ "tracking": "xyz" }));
    assert!(ctx.drain_commands().is_empty(), "replay emits no commands");
}

#[tokio::test]
async fn await_external_workflow_replays_failed_target_as_typed_workflow_failed() {
    let await_id = crate::types::ExternalAwaitId::new();
    let target = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalAwaitRequested { await_id, target },
        WorkflowEvent::ExternalAwaitFailed {
            await_id,
            reason_code: "target_failed".into(),
            message: Some("card declined".into()),
            error_type: Some("PaymentDeclined".into()),
            details: Some(serde_json::json!({ "code": 402 })),
            non_retryable: Some(true),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let err = ctx.await_external_workflow_value(target).await.unwrap_err();
    // A terminal-not-completed target surfaces as a typed WorkflowFailed.
    assert_eq!(err.workflow_error_type(), Some("PaymentDeclined"));
    assert_eq!(err.workflow_details().unwrap()["code"], 402);
    assert!(err.is_workflow_non_retryable());
    match err {
        HarvestError::WorkflowFailed { name, reason, .. } => {
            assert_eq!(name, format!("external-workflow:{target}"));
            assert_eq!(reason, "card declined");
        }
        other => panic!("expected WorkflowFailed, got {other:?}"),
    }
}

#[tokio::test]
async fn await_external_workflow_replays_target_unknown_as_await_failed() {
    let await_id = crate::types::ExternalAwaitId::new();
    let target = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalAwaitRequested { await_id, target },
        WorkflowEvent::ExternalAwaitFailed {
            await_id,
            reason_code: "target_unknown".into(),
            message: None,
            error_type: None,
            details: None,
            non_retryable: None,
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let err = ctx.await_external_workflow_value(target).await.unwrap_err();
    match err {
        HarvestError::ExternalAwaitFailed { reason_code, .. } => {
            assert_eq!(reason_code, "target_unknown");
        }
        other => panic!("expected ExternalAwaitFailed(target_unknown), got {other:?}"),
    }
}

#[tokio::test]
async fn await_external_workflow_nondeterminism_wrong_target() {
    let await_id = crate::types::ExternalAwaitId::new();
    let target = ExecutionId::new();
    let other_target = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalAwaitRequested { await_id, target },
        WorkflowEvent::ExternalAwaitResolved {
            await_id,
            output: Value::Null,
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let err = ctx
        .await_external_workflow_value(other_target)
        .await
        .unwrap_err();
    match err {
        HarvestError::NonDeterministic { reason: msg, .. } => {
            assert!(msg.contains("external await mismatch"), "msg: {msg}");
        }
        other => panic!("expected NonDeterministic, got {other:?}"),
    }
}

#[tokio::test]
async fn cancel_external_workflow_after_activity_replays_correctly() {
    let cancel_id = crate::types::ExternalCancelId::new();
    let activity_id = ActivityExecId::new();
    let target = ExecutionId::new();

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "step_one".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("done"),
        },
        WorkflowEvent::ExternalCancelRequested {
            cancel_id,
            target: crate::types::ExternalTarget::ExecutionId(target),
        },
        WorkflowEvent::ExternalCancelDelivered { cancel_id },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let r = ctx
        .execute_activity_raw("step_one", Value::Null, "default")
        .await
        .expect("activity replay ok");
    assert_eq!(r, "done");

    let cancel_result = ctx.request_cancel_external_workflow(target).await;
    assert!(
        cancel_result.is_ok(),
        "cancel after activity should replay Ok"
    );
    assert!(
        ctx.drain_commands().is_empty(),
        "no live commands after full replay"
    );
}

#[tokio::test]
async fn cancel_external_workflow_stashes_interleaved_signal() {
    // Regression: a SignalReceived recorded between ExternalCancelRequested and
    // ExternalCancelDelivered must still be observable by a later receive_signal.
    // Previously match_external_cancel skipped the signal transparently, jumping
    // the cursor past it on settle and losing it.
    let cancel_id = crate::types::ExternalCancelId::new();
    let target = ExecutionId::new();

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ExternalCancelRequested {
            cancel_id,
            target: crate::types::ExternalTarget::ExecutionId(target),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
        WorkflowEvent::ExternalCancelDelivered { cancel_id },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let cancel_result = ctx.request_cancel_external_workflow(target).await;
    assert!(cancel_result.is_ok(), "cancel should replay Ok");

    // The interleaved signal must still be observable, not lost to the cursor jump.
    let sig = ctx
        .wait_for_signal("approved")
        .await
        .expect("interleaved signal must be observable after cancel replay");
    assert_eq!(sig, serde_json::json!({"ok": true}));

    assert!(
        ctx.drain_commands().is_empty(),
        "no live commands after full replay"
    );
}

// ── Typed dispatch helper tests ───────────────────────────────────────────

fn make_activity_info(name: &'static str, local: bool) -> crate::info::ActivityInfo {
    crate::info::ActivityInfo {
        name,
        module: "test",
        default_retry_policy: None,
        default_start_to_close: None,
        default_heartbeat_timeout: None,
        default_schedule_to_start: None,
        default_schedule_to_close: None,
        default_queue: None,
        max_concurrent: None,
        concurrency_key: None,
        is_local: local,
        max_input_bytes: None,
        max_result_bytes: None,
        rate_limit_rps: None,
        rate_limit_burst: None,
        rate_limit_key: None,
        rate_limit_key_expr: None,
        circuit_breaker: None,
        requires: None,
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        input_schema: None,
        output_schema: None,
    }
}

fn make_workflow_info(name: &'static str) -> crate::info::WorkflowInfo {
    crate::info::WorkflowInfo {
        mcp_hints: crate::McpHints::DEFAULT,
        quota: None,
        declared_activities: None,
        declared_children: None,
        mcp: false,
        name,
        module: "test",
        handler: |_ctx, input| Box::pin(async move { Ok(input) }),
        execution_timeout: None,
        chain_execution_timeout: None,
        sla: None,
        concurrency: None,

        debounce: None,
        batch: None,
        throttle: None,
        max_input_bytes: None,
        owner: None,
        runbook_url: None,
        severity: None,
        description: None,
        input_schema: None,
        output_schema: None,
        error_schema: None,
        retry_policy: None,
    }
}

/// A typed detached spawn in a scope fails before its input serializes
/// (issue #1984).
#[tokio::test]
async fn a_typed_detached_spawn_in_a_scope_does_not_serialize() {
    struct Counted<'a>(&'a std::sync::atomic::AtomicUsize);
    impl serde::Serialize for Counted<'_> {
        fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            s.serialize_unit()
        }
    }
    let calls = std::sync::atomic::AtomicUsize::new(0);
    let ctx = WorkflowContext::new_test();
    let info = make_workflow_info("audit_trail");
    let spawned = ctx
        .cancellation_scope()
        .run(async {
            ctx.spawn_child_workflow_detached(
                &info,
                Counted(&calls),
                crate::ParentClosePolicy::Abandon,
            )
        })
        .await
        .expect("the scope completes");
    assert!(
        matches!(spawned, Err(HarvestError::Config(_))),
        "{spawned:?}"
    );
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[tokio::test]
async fn execute_activity_typed_replays_completed_output() {
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "greet".into(),
            input: serde_json::json!("Alice"),
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("Hello, Alice"),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let info = make_activity_info("greet", false);
    let result: HarvestResult<String> = ctx.execute_activity(&info, "Alice").await;

    assert_eq!(result.unwrap(), "Hello, Alice");
    assert!(ctx.drain_commands().is_empty());
}

#[tokio::test]
async fn execute_activity_with_opts_uses_default_queue_from_info() {
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "crunch".into(),
            input: serde_json::json!(42u64),
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!(84u64),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let info = make_activity_info("crunch", false);
    let result: HarvestResult<u64> = ctx
        .execute_activity_with_opts(&info, 42u64, None, None, None)
        .await;

    assert_eq!(result.unwrap(), 84u64);
    assert!(ctx.drain_commands().is_empty());
}

#[tokio::test]
async fn execute_local_activity_rejects_non_local_info() {
    let ctx = WorkflowContext::new_test();
    let info = make_activity_info("remote_thing", false);
    let result: HarvestResult<()> = ctx.execute_local_activity(&info, ()).await;

    assert!(matches!(result, Err(HarvestError::Config(_))));
    let msg = result.unwrap_err().to_string();
    assert!(msg.contains("remote_thing"));
    assert!(msg.contains("local"));
}

#[tokio::test]
async fn execute_local_activity_typed_replays_completed_output() {
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::LocalActivityScheduled {
            activity_id,
            name: "checksum".into(),
            input: serde_json::json!("data"),
            retry_policy: None,
            resolved: false,
            start_to_close_nanos: None,
        },
        WorkflowEvent::LocalActivityCompleted {
            activity_id,
            output: serde_json::json!("abc123"),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let info = make_activity_info("checksum", true);
    let result: HarvestResult<String> = ctx.execute_local_activity(&info, "data").await;

    assert_eq!(result.unwrap(), "abc123");
    assert!(ctx.drain_commands().is_empty());
}

#[tokio::test]
async fn spawn_child_workflow_typed_replays_completed_output() {
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "sub_job".into(),
            input: serde_json::json!(7u64),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!("done"),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let info = make_workflow_info("sub_job");
    let result: HarvestResult<String> = ctx.spawn_child_workflow(&info, 7u64).await;

    assert_eq!(result.unwrap(), "done");
    assert!(ctx.drain_commands().is_empty());
}

#[tokio::test]
async fn receive_signal_typed_replays_signal_payload() {
    #[derive(serde::Deserialize, Debug, PartialEq)]
    struct Approval {
        approved: bool,
    }

    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result: HarvestResult<Approval> = ctx.receive_signal("approval").await;

    assert_eq!(result.unwrap(), Approval { approved: true });
    assert!(ctx.drain_commands().is_empty());
}

// ── set_current_details tests (issue #473) ────────────────────────────

/// Helper: extract the last `SetCurrentDetails` value from a command list.
fn last_set_current_details(cmds: &[WorkflowCommand]) -> Option<&str> {
    cmds.iter().rev().find_map(|cmd| {
        if let WorkflowCommand::SetCurrentDetails { value, .. } = cmd {
            Some(value.as_str())
        } else {
            None
        }
    })
}

/// Helper: extract the last `SetCurrentDetails` command's `explicit_clear` flag.
fn last_set_current_details_explicit_clear(cmds: &[WorkflowCommand]) -> Option<bool> {
    cmds.iter().rev().find_map(|cmd| {
        if let WorkflowCommand::SetCurrentDetails { explicit_clear, .. } = cmd {
            Some(*explicit_clear)
        } else {
            None
        }
    })
}

#[test]
fn set_current_details_pushes_set_current_details_command() {
    let ctx = WorkflowContext::new_test();
    ctx.set_current_details("Step 3/5: awaiting vendor approval");
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1, "exactly one command should be pushed");
    assert!(
        matches!(&cmds[0], WorkflowCommand::SetCurrentDetails { value, explicit_clear } if value == "Step 3/5: awaiting vendor approval" && !explicit_clear),
        "command must be SetCurrentDetails with the correct value and explicit_clear=false"
    );
}

#[test]
fn set_current_details_last_write_wins() {
    let ctx = WorkflowContext::new_test();
    ctx.set_current_details("first status");
    ctx.set_current_details("second status");
    ctx.set_current_details("third status");
    let cmds = ctx.drain_commands();
    // The worker takes the LAST SetCurrentDetails command.
    assert_eq!(
        last_set_current_details(&cmds),
        Some("third status"),
        "last-write-wins: the last command value wins"
    );
}

#[test]
fn set_current_details_no_command_when_never_set() {
    let ctx = WorkflowContext::new_test();
    let cmds = ctx.drain_commands();
    assert_eq!(
        last_set_current_details(&cmds),
        None,
        "no SetCurrentDetails command when never set"
    );
}

#[test]
fn set_current_details_suppressed_during_replay() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "some-marker".into(),
            details: Value::Null,
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    assert!(ctx.is_replaying(), "context must be in replay mode");
    ctx.set_current_details("status during replay");
    // During replay, set_current_details is a no-op: zero commands pushed.
    let cmds = ctx.drain_commands();
    assert!(
        cmds.is_empty(),
        "set_current_details must be suppressed during replay: no commands emitted"
    );
}

#[test]
fn set_current_details_cap_truncates_over_limit() {
    let ctx = WorkflowContext::new_test();
    // Build a string just over the 1 KiB default cap.
    let over_cap = "x".repeat(DEFAULT_CURRENT_DETAILS_CAP_BYTES + 10);
    ctx.set_current_details(over_cap);
    let cmds = ctx.drain_commands();
    let stored =
        last_set_current_details(&cmds).expect("SetCurrentDetails command must be present");
    assert!(
        stored.len() <= DEFAULT_CURRENT_DETAILS_CAP_BYTES,
        "stored value length {} exceeds cap {}",
        stored.len(),
        DEFAULT_CURRENT_DETAILS_CAP_BYTES
    );
}

#[test]
fn set_current_details_within_cap_stored_unchanged() {
    let ctx = WorkflowContext::new_test();
    let msg = "Step 2/4: processing payment";
    ctx.set_current_details(msg);
    let cmds = ctx.drain_commands();
    assert_eq!(last_set_current_details(&cmds), Some(msg));
}

#[test]
fn set_current_details_cap_truncates_on_utf8_boundary() {
    // "ä" is U+00E4, encoded as 2 bytes (0xC3 0xA4) in UTF-8.
    // "äää" = 6 bytes. A cap of 5 must not split the 3rd char,
    // so floor_char_boundary(5) = 4 → "ää" is the result.
    let ctx = WorkflowContext::new_test().with_current_details_cap(5);
    ctx.set_current_details("äää");
    let cmds = ctx.drain_commands();
    let stored =
        last_set_current_details(&cmds).expect("SetCurrentDetails command must be present");
    assert_eq!(
        stored, "ää",
        "truncation must land on a valid char boundary"
    );
    assert!(
        stored.len() <= 5,
        "stored length {} exceeds cap 5",
        stored.len()
    );
}

// ── publish_progress (issue #791) ────────────────────────────────────

#[test]
fn publish_progress_suppressed_during_replay() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "some-marker".into(),
            details: Value::Null,
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    assert!(ctx.is_replaying(), "context must be in replay mode");
    let outcome = ctx.publish_progress(serde_json::json!({"pct": 42}));
    assert!(outcome.is_ok(), "publish_progress must not error on replay");
    // On replay, publish_progress is a no-op: zero commands, no seq consumed.
    let cmds = ctx.drain_commands();
    assert!(
        cmds.is_empty(),
        "publish_progress must be suppressed during replay: no commands emitted"
    );
}

#[test]
fn publish_progress_emits_bookkeeping_command_when_live() {
    let ctx = WorkflowContext::new_test();
    ctx.publish_progress(serde_json::json!({"phase": "loading", "pct": 10}))
        .expect("publish_progress must succeed live");
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1, "exactly one PublishProgress command");
    match &cmds[0] {
        WorkflowCommand::PublishProgress { seq, chunk } => {
            assert_eq!(
                *seq, 0,
                "first live chunk in a fresh cycle has local index 0"
            );
            assert_eq!(chunk, &serde_json::json!({"phase": "loading", "pct": 10}));
        }
        other => panic!("expected PublishProgress, got {other:?}"),
    }
}

#[test]
fn publish_progress_local_index_increases_within_cycle() {
    let ctx = WorkflowContext::new_test();
    ctx.publish_progress(serde_json::json!("a")).expect("first");
    ctx.publish_progress(serde_json::json!("b"))
        .expect("second");
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 2, "two PublishProgress commands");
    let seq0 = match &cmds[0] {
        WorkflowCommand::PublishProgress { seq, .. } => *seq,
        other => panic!("expected PublishProgress, got {other:?}"),
    };
    let seq1 = match &cmds[1] {
        WorkflowCommand::PublishProgress { seq, .. } => *seq,
        other => panic!("expected PublishProgress, got {other:?}"),
    };
    assert!(
        seq1 > seq0,
        "seq must strictly increase within a cycle: {seq1} !> {seq0}"
    );
}

#[test]
fn publish_progress_oversize_chunk_becomes_truncation_marker() {
    let ctx = WorkflowContext::new_test();
    // A string whose serialized JSON form far exceeds the chunk cap.
    let huge = "x".repeat(PROGRESS_CHUNK_MAX_BYTES + 500);
    ctx.publish_progress(serde_json::Value::String(huge))
        .expect("oversize publish must still succeed");
    let cmds = ctx.drain_commands();
    assert_eq!(cmds.len(), 1, "one command even for an oversize chunk");
    match &cmds[0] {
        WorkflowCommand::PublishProgress { seq, chunk } => {
            assert_eq!(*seq, 0, "the ordered seq slot must be preserved");
            assert_eq!(
                chunk.get("_harvest_progress_truncated"),
                Some(&serde_json::Value::Bool(true)),
                "an oversize chunk must be REPLACED with a truncation marker, not dropped"
            );
            assert!(
                chunk
                    .get("bytes")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0)
                    > PROGRESS_CHUNK_MAX_BYTES as u64,
                "the truncation marker must report the original byte length"
            );
        }
        other => panic!("expected PublishProgress, got {other:?}"),
    }
}

#[test]
fn encode_progress_seq_is_monotonic_across_epochs() {
    // Epoch = loaded-history length at cycle start. A chunk fires LIVE in a
    // later cycle only past the prior frontier. That needs a longer loaded
    // history, so a higher epoch. So a higher-epoch seq must exceed EVERY
    // lower-epoch seq, whatever the per-cycle local index. That proves
    // execution-lifetime monotonicity (AC6). The plugin test
    // `progress_stream_seq_strictly_increases_across_decision_cycles` in
    // progress_stream_integration.rs proves that the epoch grows across
    // REAL cycles.
    let cycle_n_last = encode_progress_seq(4, PROGRESS_SEQ_LOCAL_MASK);
    let cycle_n_plus_1_first = encode_progress_seq(5, 0);
    assert!(
        cycle_n_plus_1_first > cycle_n_last,
        "a later cycle's first seq ({cycle_n_plus_1_first}) must exceed the \
             prior cycle's last seq ({cycle_n_last})"
    );
    // Within a cycle (fixed epoch) local index strictly increases seq.
    assert!(encode_progress_seq(5, 1) > encode_progress_seq(5, 0));
    // Deterministic on a crash-retry of the same cycle: same inputs → same seq.
    assert_eq!(encode_progress_seq(7, 3), encode_progress_seq(7, 3));
}

// ── Durable output streams (issue #1974) ──────────────────────────

/// Collect every `PublishDurableProgress` command as `(offset, chunk)`.
fn durable_chunks(cmds: &[WorkflowCommand]) -> Vec<(u64, Value)> {
    cmds.iter()
        .filter_map(|cmd| match cmd {
            WorkflowCommand::PublishDurableProgress { offset, chunk } => {
                Some((*offset, chunk.clone()))
            }
            _ => None,
        })
        .collect()
}

#[test]
fn durable_progress_offsets_start_at_zero_and_increase_by_one() {
    let ctx = WorkflowContext::new_test();
    ctx.publish_durable_progress(serde_json::json!("a"))
        .expect("first");
    ctx.publish_durable_progress(serde_json::json!("b"))
        .expect("second");
    let chunks = durable_chunks(&ctx.drain_commands());
    assert_eq!(
        chunks,
        vec![(0, serde_json::json!("a")), (1, serde_json::json!("b"))]
    );
}

#[test]
fn durable_progress_does_not_change_the_best_effort_command() {
    let ctx = WorkflowContext::new_test();
    ctx.publish_progress(serde_json::json!("x")).expect("live");
    let cmds = ctx.drain_commands();
    assert_eq!(durable_chunks(&cmds), Vec::new());
    assert!(matches!(
        cmds.as_slice(),
        [WorkflowCommand::PublishProgress { .. }]
    ));
}

#[test]
fn durable_progress_is_suppressed_during_replay_but_claims_an_offset() {
    let started = WorkflowEvent::workflow_started(serde_json::json!(null), Timestamp::now());
    let side_effect = WorkflowEvent::SideEffectRecorded {
        kind: crate::event::SideEffectKind::Uuid,
        name: None,
        value: serde_json::json!("00000000-0000-7000-8000-000000000000"),
    };
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), vec![started, side_effect]);
    assert!(ctx.is_replaying(), "the side effect is not consumed yet");
    ctx.publish_durable_progress(serde_json::json!("old"))
        .expect("replay call");
    let _ = ctx.new_uuid();
    assert!(!ctx.is_replaying(), "the cycle is at the frontier");
    ctx.publish_durable_progress(serde_json::json!("new"))
        .expect("live call");
    assert_eq!(
        durable_chunks(&ctx.drain_commands()),
        vec![(1, serde_json::json!("new"))],
        "the replayed call pushes nothing but still claims offset 0"
    );
}

#[test]
fn durable_progress_is_live_when_a_buffered_signal_waits_at_the_cursor() {
    // Regression (issue #1974 review). A signal that arrives before the
    // first cycle sits at the cursor. The raw cursor check then reports
    // replay, and the chunks before `wait_for_signal` were never stored.
    let started = WorkflowEvent::workflow_started(serde_json::json!(null), Timestamp::now());
    let signal = WorkflowEvent::SignalReceived {
        signal_name: "go".to_string(),
        payload: serde_json::json!({}),
    };
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), vec![started, signal]);
    ctx.publish_durable_progress(serde_json::json!("first"))
        .expect("publish");
    assert_eq!(
        durable_chunks(&ctx.drain_commands()),
        vec![(0, serde_json::json!("first"))],
        "a buffered signal is not replayed history, so the chunk is live"
    );
}

#[test]
fn durable_progress_does_not_change_is_replaying() {
    // Regression (issue #1974 review). The durable gate must only read
    // the matcher. A gate that moves the cursor makes later code see
    // `is_replaying() == false` early, so a guarded side effect runs twice.
    let started = WorkflowEvent::workflow_started(serde_json::json!(null), Timestamp::now());
    let signal = WorkflowEvent::SignalReceived {
        signal_name: "go".to_string(),
        payload: serde_json::json!({}),
    };
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), vec![started, signal]);
    let before = ctx.is_replaying();
    ctx.publish_durable_progress(serde_json::json!("first"))
        .expect("publish");
    assert_eq!(
        ctx.is_replaying(),
        before,
        "the durable call moved the cursor"
    );
    assert_eq!(
        durable_chunks(&ctx.drain_commands()),
        vec![(0, serde_json::json!("first"))],
        "the chunk is still live"
    );
}

#[test]
fn durable_progress_offset_is_stable_when_the_cycle_appends_an_event() {
    // The ephemeral epoch seq fails this case. The same chunk gets a new
    // value in cycle 2, so the store holds it twice.
    let started = WorkflowEvent::workflow_started(serde_json::json!(null), Timestamp::now());
    let cycle1 = WorkflowContext::for_replay(ExecutionId::new(), vec![started.clone()]);
    cycle1
        .publish_durable_progress(serde_json::json!("A"))
        .expect("A");
    let _ = cycle1.new_uuid();
    cycle1
        .publish_durable_progress(serde_json::json!("B"))
        .expect("B");
    let first = durable_chunks(&cycle1.drain_commands());
    assert_eq!(first.len(), 2, "both chunks are live in cycle 1");

    let side_effect = WorkflowEvent::SideEffectRecorded {
        kind: crate::event::SideEffectKind::Uuid,
        name: None,
        value: serde_json::json!("00000000-0000-7000-8000-000000000000"),
    };
    let cycle2 = WorkflowContext::for_replay(ExecutionId::new(), vec![started, side_effect]);
    cycle2
        .publish_durable_progress(serde_json::json!("A"))
        .expect("A");
    let _ = cycle2.new_uuid();
    cycle2
        .publish_durable_progress(serde_json::json!("B"))
        .expect("B");
    let second = durable_chunks(&cycle2.drain_commands());
    assert_eq!(second.len(), 1, "only B is live in cycle 2");
    assert_eq!(second[0], first[1], "B keeps its offset across cycles");
}

#[test]
fn durable_progress_offset_is_stable_across_a_pause_resume() {
    let started = WorkflowEvent::workflow_started(serde_json::json!(null), Timestamp::now());
    let before = WorkflowContext::for_replay(ExecutionId::new(), vec![started.clone()]);
    before
        .publish_durable_progress(serde_json::json!("waiting"))
        .expect("before");
    let now = Timestamp::now();
    let after = WorkflowContext::for_replay(
        ExecutionId::new(),
        vec![
            started,
            WorkflowEvent::WorkflowExecutionPaused {
                paused_at: now,
                reason: None,
                actor: "operator".to_string(),
            },
            WorkflowEvent::WorkflowExecutionResumed {
                resumed_at: now,
                actor: "operator".to_string(),
            },
        ],
    );
    after
        .publish_durable_progress(serde_json::json!("waiting"))
        .expect("after");
    let before_chunks = durable_chunks(&before.drain_commands());
    assert_eq!(before_chunks.len(), 1, "the chunk is live before the pause");
    assert_eq!(
        before_chunks,
        durable_chunks(&after.drain_commands()),
        "a pause and resume must not move the offset"
    );
}

#[test]
fn durable_progress_offset_continues_across_a_resident_cycle() {
    let ctx = WorkflowContext::new_test();
    ctx.publish_durable_progress(serde_json::json!(0))
        .expect("cycle 1");
    let _ = ctx.drain_commands();
    ctx.begin_resident_cycle(ResidentDelta::Copied(&[]), Vec::new());
    ctx.publish_durable_progress(serde_json::json!(1))
        .expect("cycle 2");
    assert_eq!(
        durable_chunks(&ctx.drain_commands()),
        vec![(1, serde_json::json!(1))],
        "a resident cycle does not re-run the body, so the counter continues"
    );
    ctx.begin_resident_cycle(ResidentDelta::Copied(&[]), Vec::new());
    assert_eq!(
        ctx.durable_progress_queued
            .load(std::sync::atomic::Ordering::Relaxed),
        0,
        "the queue bound is per cycle, so a resident cycle resets it"
    );
}

#[test]
fn durable_progress_in_a_speculative_cycle_reads_the_position() {
    let ctx = WorkflowContext::new_test();
    let (result_tx, _result_rx) = tokio::sync::oneshot::channel();
    ctx.begin_resident_cycle(
        ResidentDelta::Copied(&[]),
        vec![WorkflowCommand::WaitForActivity {
            activity_id: ActivityExecId::new(),
            result_tx,
        }],
    );
    let _ = ctx.drain_commands();
    ctx.publish_durable_progress(serde_json::json!("chunk"))
        .expect("publish");
    assert!(
        durable_chunks(&ctx.drain_commands()).is_empty(),
        "a speculative cycle may be dropped, so it queues no chunk"
    );
    assert!(
        ctx.end_speculation(),
        "the gate reads the replay position, so the resume must decline"
    );
}

#[test]
fn durable_progress_oversize_chunk_becomes_truncation_marker() {
    let ctx = WorkflowContext::new_test();
    let huge = "x".repeat(PROGRESS_CHUNK_MAX_BYTES + 1);
    ctx.publish_durable_progress(Value::String(huge))
        .expect("oversize publish succeeds");
    let chunks = durable_chunks(&ctx.drain_commands());
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].0, 0, "the marker keeps the offset");
    assert_eq!(
        chunks[0].1.get("_harvest_progress_truncated"),
        Some(&Value::Bool(true))
    );
}

#[test]
fn a_failed_serialization_does_not_use_a_queue_slot() {
    // Regression (issue #1974 review). A failed call queues nothing, so it
    // must not use a slot. Otherwise the overflow command is lost and the
    // store never writes its marker.
    let ctx = WorkflowContext::new_test();
    let unserializable: std::collections::BTreeMap<(i32, i32), i32> =
        std::iter::once(((1, 2), 3)).collect();
    assert!(ctx.publish_durable_progress(unserializable).is_err());
    let cap = u64::from(DURABLE_STREAM_MAX_CHUNKS);
    for i in 0..=cap {
        ctx.publish_durable_progress(i).expect("publish");
    }
    let queued = durable_chunks(&ctx.drain_commands()).len();
    assert_eq!(
        u64::try_from(queued).expect("fits"),
        cap + 1,
        "all cap + 1 good chunks are queued"
    );
}

#[test]
fn durable_progress_queue_is_bounded_at_cap_plus_one() {
    let ctx = WorkflowContext::new_test();
    let cap = u64::from(DURABLE_STREAM_MAX_CHUNKS);
    for i in 0..cap + 5 {
        ctx.publish_durable_progress(i).expect("publish");
    }
    let chunks = durable_chunks(&ctx.drain_commands());
    let queued = u64::try_from(chunks.len()).expect("fits");
    assert_eq!(
        queued,
        cap + 1,
        "one extra command lets the store detect overflow and write its marker"
    );
    assert_eq!(chunks.last().map(|c| c.0), Some(cap));
}

// ── Durable workflow logs (issue #790) ────────────────────────────
//
// The durable sink is OPT-IN: with no `WorkflowLogPolicy` threaded in,
// `ctx.logger()` must behave exactly as it did before #790 (tracing-only,
// zero commands). These tests pin both halves of that contract plus the
// exactly-once dedup identity the durable write depends on.

/// Collect every `RecordLog` command as `(seq, level, message)` triples.
fn recorded_logs(cmds: &[WorkflowCommand]) -> Vec<(u64, WorkflowLogLevel, String)> {
    cmds.iter()
        .filter_map(|cmd| match cmd {
            WorkflowCommand::RecordLog {
                seq,
                level,
                message,
            } => Some((*seq, *level, message.clone())),
            _ => None,
        })
        .collect()
}

#[test]
fn logger_pushes_no_command_when_persistence_is_disabled() {
    // AC6 (opt-in / additive): with the sink disabled, the DEFAULT, the
    // logger is tracing-only and emits ZERO commands. So the drained
    // command stream of an existing workflow is byte-for-byte unchanged.
    let ctx = WorkflowContext::new_test();
    ctx.log_info("starting");
    ctx.logger().warn("careful");
    ctx.log_error("boom");
    assert!(
        recorded_logs(&ctx.drain_commands()).is_empty(),
        "with no WorkflowLogPolicy configured the logger must push no \
             RecordLog command at all (opt-in, additive)"
    );
}

#[test]
fn logger_pushes_record_log_command_when_persistence_is_enabled() {
    // AC1: the durable sink persists lines emitted through the EXISTING
    // ctx.logger()/ctx.log_* entry points, keyed by level + message + a
    // deterministic ordering key.
    let ctx = WorkflowContext::new_test().with_log_policy(Some(WorkflowLogPolicy::default()));
    ctx.log_info("one");
    ctx.logger().warn("two");
    ctx.log_error("three");
    let logs = recorded_logs(&ctx.drain_commands());
    assert_eq!(logs.len(), 3, "one RecordLog command per log call");
    assert_eq!(logs[0].1, WorkflowLogLevel::Info);
    assert_eq!(logs[0].2, "one");
    assert_eq!(logs[1].1, WorkflowLogLevel::Warn);
    assert_eq!(logs[1].2, "two");
    assert_eq!(logs[2].1, WorkflowLogLevel::Error);
    assert_eq!(logs[2].2, "three");
}

#[test]
fn logger_is_suppressed_during_replay_even_when_persistence_is_enabled() {
    // AC2: emission already no-ops during replay (issue #379), and the
    // durable write INHERITS that. So a workflow replayed N times yields
    // one copy of each line.
    let events = vec![
        WorkflowEvent::workflow_started(serde_json::json!(null), Timestamp::now()),
        WorkflowEvent::MarkerRecorded {
            name: "m".to_string(),
            details: serde_json::json!(null),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events)
        .with_log_policy(Some(WorkflowLogPolicy::default()));
    assert!(ctx.is_replaying(), "context must be in replay mode");
    ctx.log_info("replayed line");
    assert!(
        recorded_logs(&ctx.drain_commands()).is_empty(),
        "a log emitted during replay must push NO RecordLog command"
    );
}

#[test]
fn record_log_seq_strictly_increases_within_a_cycle() {
    // Ordering key: lines are read back in emission order (AC3), so the
    // seq must strictly increase within one decision cycle.
    let ctx = WorkflowContext::new_test().with_log_policy(Some(WorkflowLogPolicy::default()));
    ctx.log_info("a");
    ctx.log_info("b");
    ctx.log_info("c");
    let logs = recorded_logs(&ctx.drain_commands());
    assert!(
        logs[0].0 < logs[1].0 && logs[1].0 < logs[2].0,
        "seq must strictly increase within a cycle, got {:?}",
        logs.iter().map(|l| l.0).collect::<Vec<_>>()
    );
}

#[test]
fn record_log_seq_is_deterministic_for_a_re_driven_position() {
    // THE exactly-once mechanism (AC2). Replay-suppression alone is NOT
    // enough. A spurious wake can re-drive a cycle that logs and parks,
    // with the history UNCHANGED. `is_replaying()` is then still false,
    // and the line is emitted again. So two contexts over the SAME
    // recorded history must mint the SAME seq, and the durable INSERT
    // dedups on it.
    let history = vec![WorkflowEvent::workflow_started(
        serde_json::json!(null),
        Timestamp::now(),
    )];
    let seqs_for = |events: Vec<WorkflowEvent>| {
        let ctx = WorkflowContext::for_replay(ExecutionId::new(), events)
            .with_log_policy(Some(WorkflowLogPolicy::default()));
        ctx.log_info("first");
        ctx.log_warn("second");
        recorded_logs(&ctx.drain_commands())
            .into_iter()
            .map(|l| l.0)
            .collect::<Vec<_>>()
    };
    let first = seqs_for(history.clone());
    // Non-vacuity guard: `WorkflowStarted` is auto-consumed, so this
    // context IS at the live frontier and MUST have emitted. Without this
    // the equality below would pass trivially on two empty vecs.
    assert_eq!(first.len(), 2, "both lines must actually be emitted live");
    assert_eq!(
        first,
        seqs_for(history),
        "a re-driven position must deterministically re-mint the SAME seq \
             so the durable write dedups instead of duplicating"
    );
}

#[test]
fn record_log_seq_is_stable_when_the_cycle_appends_an_event_before_a_later_log() {
    // Regression (issue #790). The FIRST design keyed `seq` to the
    // loaded-history length at cycle start. That is not an identity. A
    // cycle can append ANY event between two log calls: here a
    // deterministic side effect, but a marker or a version gate also
    // counts. The next cycle then has a longer history. So the second line
    // re-minted a DIFFERENT seq and was stored TWICE.
    //
    //   cycle 1: history=[Started]                  "A"@0  side-effect  "B"@1
    //   cycle 2: history=[Started, SideEffect]  "A" replayed (suppressed), "B" live
    //
    // "B" is the SAME logical line in both cycles and must carry the same
    // seq so the store's UNIQUE(exec, seq) collapses the re-emission.
    let started = WorkflowEvent::workflow_started(serde_json::json!(null), Timestamp::now());

    let cycle1 = WorkflowContext::for_replay(ExecutionId::new(), vec![started.clone()])
        .with_log_policy(Some(WorkflowLogPolicy::default()));
    cycle1.log_info("A");
    let _ = cycle1.new_uuid(); // appends SideEffectRecorded when persisted
    cycle1.log_info("B");
    let first = recorded_logs(&cycle1.drain_commands());
    assert_eq!(first.len(), 2, "both lines must be emitted live in cycle 1");
    let b_seq_cycle1 = first[1].0;

    // Cycle 2 loads the history cycle 1 persisted.
    let side_effect = WorkflowEvent::SideEffectRecorded {
        kind: crate::event::SideEffectKind::Uuid,
        name: None,
        value: serde_json::json!("00000000-0000-7000-8000-000000000000"),
    };
    let cycle2 = WorkflowContext::for_replay(ExecutionId::new(), vec![started, side_effect])
        .with_log_policy(Some(WorkflowLogPolicy::default()));
    cycle2.log_info("A"); // replaying -> suppressed, but still claims its ordinal
    let _ = cycle2.new_uuid(); // consumes the recorded side effect
    assert!(
        !cycle2.is_replaying(),
        "after consuming the recorded side effect the cycle is at the frontier"
    );
    cycle2.log_info("B");
    let second = recorded_logs(&cycle2.drain_commands());
    assert_eq!(
        second.len(),
        1,
        "only the frontier line re-emits; the replayed one stays suppressed"
    );
    assert_eq!(second[0].2, "B", "the re-emitted line is B");
    assert_eq!(
        second[0].0, b_seq_cycle1,
        "the same logical line must re-mint the SAME seq across cycles, or \
             the store cannot dedup it and B is written twice"
    );
}

#[test]
fn record_log_seq_is_stable_across_a_pause_resume() {
    // Regression (issue #790), the second reachable shape.
    // `HistoryMatcher::new` pre-marks `WorkflowExecutionPaused`/`Resumed`
    // as replay-transparent. So after a resume the workflow is at the same
    // logical position, but the loaded history is two events LONGER. The
    // history-length model re-minted a different seq and duplicated the
    // line. Events the workflow never consumes do not move the call
    // ordinal.
    let started = WorkflowEvent::workflow_started(serde_json::json!(null), Timestamp::now());
    let before = WorkflowContext::for_replay(ExecutionId::new(), vec![started.clone()])
        .with_log_policy(Some(WorkflowLogPolicy::default()));
    before.log_info("awaiting approval");
    let before_logs = recorded_logs(&before.drain_commands());
    assert_eq!(before_logs.len(), 1, "the line must be emitted live");

    let now = Timestamp::now();
    let after = WorkflowContext::for_replay(
        ExecutionId::new(),
        vec![
            started,
            WorkflowEvent::WorkflowExecutionPaused {
                paused_at: now,
                reason: None,
                actor: "operator".to_string(),
            },
            WorkflowEvent::WorkflowExecutionResumed {
                resumed_at: now,
                actor: "operator".to_string(),
            },
        ],
    )
    .with_log_policy(Some(WorkflowLogPolicy::default()));
    assert!(
        !after.is_replaying(),
        "pause/resume events are replay-transparent, so the resumed cycle \
             is still at the frontier"
    );
    after.log_info("awaiting approval");
    let after_logs = recorded_logs(&after.drain_commands());
    assert_eq!(after_logs.len(), 1, "the line re-emits after the resume");
    assert_eq!(
        after_logs[0].0, before_logs[0].0,
        "a pause/resume must not shift a line's seq, or resuming a parked \
             workflow duplicates every line it logged before parking"
    );
}

#[test]
fn record_log_seq_advances_for_a_genuinely_new_line_in_a_later_cycle() {
    // The complement of the two regressions above: the ordinal MUST still
    // distinguish a genuinely new line. Cycle 2 replays (and suppresses)
    // the first line, then emits a second -- which must NOT collide with
    // the first line's stored row.
    let started = WorkflowEvent::workflow_started(serde_json::json!(null), Timestamp::now());
    let cycle1 = WorkflowContext::for_replay(ExecutionId::new(), vec![started.clone()])
        .with_log_policy(Some(WorkflowLogPolicy::default()));
    cycle1.log_info("first");
    let first_seq = recorded_logs(&cycle1.drain_commands())[0].0;

    let side_effect = WorkflowEvent::SideEffectRecorded {
        kind: crate::event::SideEffectKind::Uuid,
        name: None,
        value: serde_json::json!("00000000-0000-7000-8000-000000000000"),
    };
    let cycle2 = WorkflowContext::for_replay(ExecutionId::new(), vec![started, side_effect])
        .with_log_policy(Some(WorkflowLogPolicy::default()));
    cycle2.log_info("first"); // suppressed, claims ordinal 0
    let _ = cycle2.new_uuid();
    cycle2.log_info("second"); // live, ordinal 1
    let logs = recorded_logs(&cycle2.drain_commands());
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].2, "second");
    assert_ne!(
        logs[0].0, first_seq,
        "a genuinely new line must not collide with an earlier line's seq"
    );
    assert!(logs[0].0 > first_seq, "and it must sort after it");
}

#[test]
fn record_log_message_is_capped_on_utf8_boundary() {
    // Bounded volume applies per line as well as per execution: an
    // unbounded message must be truncated, never rejected, and never split
    // mid-codepoint.
    let policy = WorkflowLogPolicy::default().with_max_message_bytes(8);
    let ctx = WorkflowContext::new_test().with_log_policy(Some(policy));
    ctx.log_info("😀😀😀😀");
    let logs = recorded_logs(&ctx.drain_commands());
    assert_eq!(logs.len(), 1, "an oversize message is capped, not dropped");
    assert_eq!(
        logs[0].2, "😀😀",
        "truncation must land on a UTF-8 character boundary"
    );
}

#[test]
fn queued_log_commands_are_bounded_by_the_line_cap() {
    // Regression (issue #790). `max_lines` was enforced ONLY at the database
    // write. A workflow could log in a large loop without suspending. It
    // then retained one capped `String` per call in the in-memory command
    // queue for the whole decision cycle. That was hundreds of thousands of
    // strings, despite the advertised 1,000-line cap. The bound must bite at
    // ENQUEUE, before the message is even cloned.
    //
    // The bound is `max_lines + 1`, not `max_lines`. The store admits at
    // most `max_lines` rows from any batch. Queuing exactly `max_lines`
    // would make `admit == lines.len()`, so the truncation marker would
    // never fire. AC4's *visible* overflow would become silent loss. One
    // extra command guarantees `admit < lines.len()` and a visible marker.
    let policy = WorkflowLogPolicy::default().with_max_lines(3);
    let ctx = WorkflowContext::new_test().with_log_policy(Some(policy));
    for i in 0..8 {
        ctx.log_info(&format!("line {i}"));
    }
    let logs = recorded_logs(&ctx.drain_commands());
    assert_eq!(
        logs.len(),
        4,
        "a cycle must queue at most max_lines + 1 RecordLog commands, got {}",
        logs.len()
    );
    // The queued lines are the OLDEST ones (drop-newest, matching the
    // store's own admission rule) and their seqs are a contiguous prefix.
    assert_eq!(
        logs.iter().map(|l| l.2.as_str()).collect::<Vec<_>>(),
        vec!["line 0", "line 1", "line 2", "line 3"],
        "drop-newest: the first lines of a run are the ones that explain it"
    );
    assert_eq!(
        logs.iter().map(|l| l.0).collect::<Vec<_>>(),
        vec![0, 1, 2, 3]
    );
}

#[test]
fn a_dropped_log_call_still_consumes_its_seq_ordinal() {
    // The enqueue bound must NOT disturb the call-ordinal identity that AC2
    // depends on. A call dropped by the bound still claims its slot. A
    // later re-drive may take a shorter path, with fewer early lines. The
    // surviving lines then keep their seqs, because the ordinal counts
    // CALLS, never queued commands.
    let policy = WorkflowLogPolicy::default().with_max_lines(2);
    let ctx = WorkflowContext::new_test().with_log_policy(Some(policy));
    for i in 0..5 {
        ctx.log_info(&format!("line {i}"));
    }
    // Non-vacuity: the bound must actually have dropped calls here, or the
    // assertion below would hold trivially.
    assert_eq!(
        recorded_logs(&ctx.drain_commands()).len(),
        3,
        "max_lines(2) bounds the queue at 3, so 2 of the 5 calls were dropped"
    );
    // 5 calls were made, so the ordinal advanced 5 times even though only
    // 3 commands were queued. Assert on the counter itself, since the
    // dropped calls leave no command to inspect.
    assert_eq!(
        ctx.log_call_ordinal
            .load(std::sync::atomic::Ordering::Relaxed),
        5,
        "every ctx.log_* call must consume an ordinal, queued or not"
    );
}

#[test]
fn queued_log_commands_are_unbounded_when_persistence_is_disabled() {
    // AC6 guard: the bound is a property of the durable sink. With the sink
    // off there is nothing to bound and nothing is queued at all, so the
    // new counter must never change the disabled path.
    let ctx = WorkflowContext::new_test();
    for i in 0..5_000 {
        ctx.log_info(&format!("line {i}"));
    }
    assert!(
        recorded_logs(&ctx.drain_commands()).is_empty(),
        "the disabled sink queues nothing, bound or no bound"
    );
}

#[test]
fn workflow_log_policy_defaults_are_the_documented_values() {
    // `docs/workflow-logs.md` publishes 1,000 lines / 4 KiB per message as
    // THE documented defaults, and AC4 requires the default be documented.
    // Pin them here so a silent change to either breaks the docs contract
    // loudly rather than only surfacing as a behaviour drift in production.
    let policy = WorkflowLogPolicy::default();
    assert_eq!(
        policy.max_lines(),
        DEFAULT_WORKFLOW_LOG_MAX_LINES,
        "the default per-execution line cap is a documented value"
    );
    assert_eq!(
        policy.max_lines(),
        1_000,
        "docs/workflow-logs.md documents 1,000 lines"
    );
    assert_eq!(
        policy.max_message_bytes(),
        DEFAULT_WORKFLOW_LOG_MAX_MESSAGE_BYTES,
        "the default per-message byte cap is a documented value"
    );
    assert_eq!(
        policy.max_message_bytes(),
        4_096,
        "docs/workflow-logs.md documents 4 KiB per message"
    );
}

#[test]
fn workflow_log_policy_clamps_degenerate_caps_to_one() {
    // A zero cap is a footgun, not a feature. `max_lines(0)` would store
    // nothing: silent total loss, the failure that AC4's visible truncation
    // marker exists to prevent. `max_message_bytes(0)` would truncate every
    // message to the empty string. Both clamp UP to 1, so the sink always
    // stores *something* an operator can see.
    assert_eq!(
        WorkflowLogPolicy::default().with_max_lines(0).max_lines(),
        1,
        "a zero line cap must clamp to 1, never store nothing"
    );
    assert_eq!(
        WorkflowLogPolicy::default()
            .with_max_message_bytes(0)
            .max_message_bytes(),
        1,
        "a zero message cap must clamp to 1, never empty every message"
    );
    // A legitimate value is passed through untouched.
    assert_eq!(
        WorkflowLogPolicy::default().with_max_lines(7).max_lines(),
        7
    );
    assert_eq!(
        WorkflowLogPolicy::default()
            .with_max_message_bytes(64)
            .max_message_bytes(),
        64
    );
}

#[test]
fn workflow_log_level_round_trips_through_its_wire_form() {
    // The level is stored as TEXT and filtered on by the read route
    // (`?level=`), so the string form is a wire contract.
    for level in [
        WorkflowLogLevel::Info,
        WorkflowLogLevel::Warn,
        WorkflowLogLevel::Error,
    ] {
        assert_eq!(
            WorkflowLogLevel::from_wire(level.as_str()),
            Some(level),
            "{level:?} must round-trip through its wire form"
        );
    }
    assert_eq!(
        WorkflowLogLevel::from_wire("INFO"),
        Some(WorkflowLogLevel::Info),
        "level parsing is case-insensitive for operator ergonomics"
    );
    assert_eq!(
        WorkflowLogLevel::from_wire("debug"),
        None,
        "an unknown level must be rejected, not silently coerced"
    );
}

#[test]
fn set_current_details_empty_string_pushes_empty_command() {
    // The context only forwards the raw value, capped and replay-gated.
    // The worker reads an empty string as "clear to NULL"
    // (`worker::latest_current_details_update`, issue #593). This test
    // pins that the empty string reaches the drained command list
    // unfiltered, with `explicit_clear = true`. So the context layer never
    // silently drops the worker-side clear signal.
    let ctx = WorkflowContext::new_test();
    ctx.set_current_details("in progress");
    ctx.set_current_details("");
    let cmds = ctx.drain_commands();
    assert_eq!(
        last_set_current_details(&cmds),
        Some(""),
        "an empty-string call must still push a SetCurrentDetails command \
             carrying an empty value, so the worker can resolve it to a clear"
    );
    assert_eq!(
        last_set_current_details_explicit_clear(&cmds),
        Some(true),
        "an author-supplied empty string must be marked explicit_clear"
    );
}

#[test]
fn set_current_details_truncated_to_empty_is_not_marked_explicit_clear() {
    // Issue #593, PR #894: a non-empty status can truncate to an empty
    // string. That happens when current_details_cap is 0, or smaller than
    // the first UTF-8 character of the input. It is NOT an author clear.
    // explicit_clear comes from the pre-truncation input, which was
    // non-empty here.
    let ctx = WorkflowContext::new_test().with_current_details_cap(0);
    ctx.set_current_details("😀 running a very long status");
    let cmds = ctx.drain_commands();
    assert_eq!(
        last_set_current_details(&cmds),
        Some(""),
        "a cap of 0 truncates any non-empty input down to an empty string"
    );
    assert_eq!(
        last_set_current_details_explicit_clear(&cmds),
        Some(false),
        "a non-empty input that truncates to empty must NOT be marked \
             explicit_clear -- only a literal empty-string call should clear"
    );
}

#[test]
fn set_current_details_explicit_empty_under_tiny_cap_is_still_marked_explicit_clear() {
    // An author-issued empty string is still explicit_clear when the cap
    // is degenerate. The flag is set before truncation runs, so the cap
    // does not affect it.
    let ctx = WorkflowContext::new_test().with_current_details_cap(0);
    ctx.set_current_details("");
    let cmds = ctx.drain_commands();
    assert_eq!(last_set_current_details(&cmds), Some(""));
    assert_eq!(last_set_current_details_explicit_clear(&cmds), Some(true));
}

// ── Context headers — WorkflowContext ────────────────────────────────────

#[test]
fn workflow_context_header_returns_set_value() {
    let mut headers = std::collections::HashMap::new();
    headers.insert("tenant_id".to_string(), "acme".to_string());
    let ctx = WorkflowContext::new_test().with_context_headers(headers);
    assert_eq!(ctx.header("tenant_id"), Some("acme"));
}

#[test]
fn workflow_context_header_missing_key_returns_none() {
    let ctx = WorkflowContext::new_test();
    assert!(ctx.header("tenant_id").is_none());
}

#[test]
fn workflow_context_headers_returns_all() {
    let mut headers = std::collections::HashMap::new();
    headers.insert("a".to_string(), "1".to_string());
    headers.insert("b".to_string(), "2".to_string());
    let ctx = WorkflowContext::new_test().with_context_headers(headers);
    let map = ctx.headers();
    assert_eq!(map.get("a").map(String::as_str), Some("1"));
    assert_eq!(map.get("b").map(String::as_str), Some("2"));
    assert_eq!(map.len(), 2);
}

#[test]
fn workflow_context_headers_empty_on_default() {
    let ctx = WorkflowContext::new_test();
    assert!(ctx.headers().is_empty());
}

// ── Context headers — ActivityContext ────────────────────────────────────

#[test]
fn activity_context_header_returns_set_value() {
    let mut headers = std::collections::HashMap::new();
    headers.insert("tenant_id".to_string(), "acme".to_string());
    let ctx = ActivityContext::new_test().with_context_headers(std::sync::Arc::new(headers));
    assert_eq!(ctx.header("tenant_id"), Some("acme"));
}

#[test]
fn activity_context_header_missing_key_returns_none() {
    let ctx = ActivityContext::new_test();
    assert!(ctx.header("tenant_id").is_none());
}

#[test]
fn activity_context_headers_returns_all() {
    let mut headers = std::collections::HashMap::new();
    headers.insert("x".to_string(), "foo".to_string());
    headers.insert("y".to_string(), "bar".to_string());
    let ctx = ActivityContext::new_test().with_context_headers(std::sync::Arc::new(headers));
    let map = ctx.headers();
    assert_eq!(map.get("x").map(String::as_str), Some("foo"));
    assert_eq!(map.get("y").map(String::as_str), Some("bar"));
}

#[test]
fn activity_context_headers_empty_on_default() {
    let ctx = ActivityContext::new_test();
    assert!(ctx.headers().is_empty());
}

// ── Orphaned update handler check tests (issue #536) ──────────────────

#[test]
fn test_unfinished_update_handler_accessors() {
    let update_id1 = UpdateId::new();
    let update_id2 = UpdateId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::UpdateAdmitted {
            update_id: update_id1,
            name: "update_1".into(),
            input: Value::Null,
            timestamp: Timestamp::now(),
        },
        WorkflowEvent::UpdateAdmitted {
            update_id: update_id2,
            name: "update_2".into(),
            input: Value::Null,
            timestamp: Timestamp::now(),
        },
        WorkflowEvent::UpdateCompleted {
            update_id: update_id1,
            output: Value::Null,
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    // We expect update_id2 to be unfinished, while update_id1 is finished.
    assert_eq!(
        ctx.matcher
            .lock()
            .unwrap()
            .unfinished_update_handler_count_at_end(),
        1
    );
    assert!(!ctx.matcher.lock().unwrap().all_handlers_finished_at_end());
}

#[tokio::test]
async fn test_await_all_handlers_finished() {
    let update_id = UpdateId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::UpdateAdmitted {
            update_id,
            name: "update_1".into(),
            input: Value::Null,
            timestamp: Timestamp::now(),
        },
        WorkflowEvent::UpdateCompleted {
            update_id,
            output: Value::Null,
        },
    ];

    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    assert_eq!(ctx.unfinished_update_handler_count(), 0);
    assert!(ctx.all_handlers_finished());
    // Since all handlers are finished, this should resolve immediately
    ctx.await_condition(|| ctx.all_handlers_finished())
        .await
        .unwrap();
}

// ── ctx.race() tests (issue #600) ───────────────────────────────────────

fn race_started_event() -> WorkflowEvent {
    WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }
}

#[tokio::test]
async fn race_rejects_zero_branches() {
    let ctx = WorkflowContext::new_test();
    let err = ctx.race().run().await.unwrap_err();
    assert!(matches!(err, HarvestError::Config(_)));
}

/// Issue #950 made this a supported shape, not a pinned rejection. An
/// activity that races a timer no longer returns `HarvestError::Config`.
/// It dispatches both branches and suspends on the mixed batch that the
/// worker now persists.
#[tokio::test]
async fn race_accepts_mixed_activity_and_timer_shape() {
    let ctx = std::sync::Arc::new(WorkflowContext::new_test());
    let race_ctx = ctx.clone();
    let handle = tokio::spawn(async move {
        race_ctx
            .race()
            .activity_raw("fetch_a", Value::Null, "default")
            .timer(std::time::Duration::from_secs(60))
            .run()
            .await
    });
    let timeout_result = tokio::time::timeout(std::time::Duration::from_millis(50), handle).await;
    assert!(
        timeout_result.is_err(),
        "an activity-vs-timer race must suspend on its mixed batch, not \
             return HarvestError::Config"
    );
    let commands = ctx.drain_commands();
    assert!(
        commands
            .iter()
            .any(|c| matches!(c, WorkflowCommand::ScheduleActivity { .. }))
            && commands
                .iter()
                .any(|c| matches!(c, WorkflowCommand::StartTimer { .. })),
        "both branches must be dispatched in one batch: {commands:?}"
    );
}

/// Regression test (PR #902): a payload-cap failure on a fresh branch must
/// leave no durable trace of the race. The `race:{seq}` open marker must
/// not be queued. Nothing else in this cycle would be recorded to match it
/// on a later replay: no branch's `ScheduleActivity` or `StartChildWorkflow`.
#[tokio::test]
async fn race_rejects_oversized_second_branch_without_queuing_open_marker() {
    let ctx = WorkflowContext::new_test().with_payload_caps(
        1024 * 1024,
        2 * 1024 * 1024,
        256 * 1024,
        2 * 1024 * 1024,
    );
    let oversized = serde_json::json!({ "data": "x".repeat(2 * 1024 * 1024) });

    let err = ctx
        .race()
        .activity_raw("fetch_a", Value::Null, "default")
        .activity_raw("fetch_b", oversized, "default")
        .run()
        .await
        .unwrap_err();
    assert!(
        matches!(err, HarvestError::PayloadTooLarge { .. }),
        "expected PayloadTooLarge, got {err:?}"
    );

    let commands = ctx.drain_commands();
    assert!(
        commands.is_empty(),
        "an aborted race must not have queued the open marker (or any \
             branch dispatch command) -- otherwise replay would find the \
             marker with no corresponding branch event and diverge: \
             {commands:?}"
    );
}

struct FailsToSerialize;

impl serde::Serialize for FailsToSerialize {
    fn serialize<S>(&self, _serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        Err(serde::ser::Error::custom(
            "intentional serialization failure",
        ))
    }
}

#[tokio::test]
async fn race_activity_branch_propagates_serialization_error() {
    let ctx = WorkflowContext::new_test();
    let info = make_activity_info("fetch_a", false);
    let err = ctx
        .race()
        .activity(&info, FailsToSerialize)
        .activity_raw("fetch_b", Value::Null, "default")
        .run()
        .await
        .unwrap_err();
    assert!(
        matches!(err, HarvestError::Serialization(_)),
        "expected Serialization error, got {err:?}"
    );
}

#[tokio::test]
async fn race_child_workflow_branch_propagates_serialization_error() {
    let ctx = WorkflowContext::new_test();
    let info = make_workflow_info("child_wf");
    let err = ctx
        .race()
        .child_workflow(&info, FailsToSerialize)
        .run()
        .await
        .unwrap_err();
    assert!(
        matches!(err, HarvestError::Serialization(_)),
        "expected Serialization error, got {err:?}"
    );
}

#[tokio::test]
async fn race_live_dispatch_emits_open_marker_and_schedules_all_branches() {
    let ctx = std::sync::Arc::new(WorkflowContext::new_test());
    let race_ctx = ctx.clone();
    let handle = tokio::spawn(async move {
        race_ctx
            .race()
            .activity_raw("fetch_a", Value::Null, "default")
            .activity_raw("fetch_b", Value::Null, "default")
            .run()
            .await
    });

    // The race never resolves live in this test (no worker completes the
    // activities), so it suspends -- give it a moment to push commands.
    let timeout_result = tokio::time::timeout(std::time::Duration::from_millis(50), handle).await;
    assert!(
        timeout_result.is_err(),
        "race with no resolution should suspend"
    );

    let commands = ctx.drain_commands();
    assert!(matches!(
        commands.first(),
        Some(WorkflowCommand::RecordMarker { name, .. }) if name == "race:1"
    ));
    let scheduled = commands
        .iter()
        .filter(|c| matches!(c, WorkflowCommand::ScheduleActivity { .. }))
        .count();
    assert_eq!(
        scheduled, 2,
        "both branches must be dispatched: {commands:?}"
    );
}

#[tokio::test]
async fn race_activity_replays_winner_and_records_marker_plus_cancel_losers()
-> Result<(), HarvestError> {
    let loser_id = ActivityExecId::new();
    let winner_id = ActivityExecId::new();
    let winner_output = serde_json::json!({"provider": "b"});

    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: loser_id,
            name: "fetch_a".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: winner_id,
            name: "fetch_b".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: winner_id,
            output: winner_output.clone(),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let winner = ctx
        .race()
        .activity_raw("fetch_a", Value::Null, "default")
        .activity_raw("fetch_b", Value::Null, "default")
        .run()
        .await?;

    assert_eq!(
        winner.index, 1,
        "branch b resolved first in history and must win"
    );
    assert_eq!(winner.value, winner_output);

    let commands = ctx.drain_commands();
    assert!(
        commands.iter().any(|c| matches!(
            c,
            WorkflowCommand::RecordMarker { name, details }
                if name == "race_winner:1" && details.as_u64() == Some(1)
        )),
        "winner marker must be recorded: {commands:?}"
    );
    assert!(
        commands.iter().any(|c| matches!(
            c,
            WorkflowCommand::CancelRaceLosers { activities, .. } if activities == &vec![loser_id]
        )),
        "the still-open loser must be queued for cancellation: {commands:?}"
    );
    Ok(())
}

/// RED reproducer for issue #1126. A `ctx.race()` can resolve while a
/// LOSING activity branch is in flight, with `ActivityStarted` recorded
/// and no terminal yet. It must NOT leave the loser's `ActivityStarted`
/// unconsumed at the matcher cursor. Otherwise ANY follow-on positional
/// durable command in the same cycle diverges on that leftover event:
/// a plain activity, `ctx.mutex(k).acquire()`, a timer. That gives
/// nd-block, then a permanent wedge. This asserts that the follow-on
/// `match_activity` lands cleanly, not `Diverged`. `NoMatch` is a fresh
/// dispatch at the live frontier.
#[tokio::test]
async fn race_with_in_flight_activity_loser_does_not_wedge_a_follow_on_command()
-> Result<(), HarvestError> {
    let winner_id = ActivityExecId::new();
    let loser_id = ActivityExecId::new();
    let winner_output = serde_json::json!({"provider": "a"});

    // Live resolving cycle: the winner (branch 0) completed; the loser
    // (branch 1) was scheduled AND started but has no terminal yet.
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: winner_id,
            name: "fetch_a".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: loser_id,
            name: "fetch_b".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityStarted {
            activity_id: loser_id,
            worker_id: crate::types::WorkerId::new("test-worker"),
        },
        WorkflowEvent::ActivityStarted {
            activity_id: winner_id,
            worker_id: crate::types::WorkerId::new("test-worker"),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: winner_id,
            output: winner_output.clone(),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let winner = ctx
        .race()
        .activity_raw("fetch_a", Value::Null, "default")
        .activity_raw("fetch_b", Value::Null, "default")
        .run()
        .await?;
    assert_eq!(
        winner.index, 0,
        "branch a resolved first in history and must win"
    );
    assert_eq!(winner.value, winner_output);

    // The winner marker + loser cancellation are queued as usual.
    let commands = ctx.drain_commands();
    assert!(
        commands.iter().any(|c| matches!(
            c,
            WorkflowCommand::CancelRaceLosers { activities, .. } if activities == &vec![loser_id]
        )),
        "the still-open loser must be queued for cancellation: {commands:?}"
    );

    // A follow-on positional command in the SAME cycle must land on the
    // live frontier (NoMatch). It must not diverge on the leftover
    // in-flight ActivityStarted of the loser. Pre-fix this is Diverged
    // (expected ActivityScheduled(next_step), actual ActivityStarted).
    let follow_on = ctx.match_history(|m| m.match_activity("next_step"));
    assert!(
        matches!(follow_on, HistoryMatch::NoMatch),
        "issue #1126: a follow-on command after a race with an in-flight \
             loser must land cleanly (NoMatch = fresh dispatch), not diverge on \
             the loser's leftover ActivityStarted: {follow_on:?}"
    );
    Ok(())
}

/// Issue #1126: a single race with MORE THAN ONE in-flight loser resolves
/// cleanly. It exercises the multi-id `contains` loop in
/// `consume_race_loser_frontier`. The `ActivityStarted` events of both
/// losers must be consumed. Then a follow-on command lands at the frontier
/// (`NoMatch`), not on the leftover started event of the first loser.
#[tokio::test]
async fn race_with_multiple_in_flight_losers_does_not_wedge_a_follow_on_command()
-> Result<(), HarvestError> {
    let winner_id = ActivityExecId::new();
    let loser1_id = ActivityExecId::new();
    let loser2_id = ActivityExecId::new();
    let winner_output = serde_json::json!({"provider": "a"});

    // Live resolving cycle: the winner (branch 0) completed; both losers
    // (branches 1 and 2) were scheduled AND started but have no terminal.
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(3u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: winner_id,
            name: "fetch_a".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: loser1_id,
            name: "fetch_b".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: loser2_id,
            name: "fetch_c".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityStarted {
            activity_id: loser1_id,
            worker_id: crate::types::WorkerId::new("test-worker"),
        },
        WorkflowEvent::ActivityStarted {
            activity_id: loser2_id,
            worker_id: crate::types::WorkerId::new("test-worker"),
        },
        WorkflowEvent::ActivityStarted {
            activity_id: winner_id,
            worker_id: crate::types::WorkerId::new("test-worker"),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: winner_id,
            output: winner_output.clone(),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let winner = ctx
        .race()
        .activity_raw("fetch_a", Value::Null, "default")
        .activity_raw("fetch_b", Value::Null, "default")
        .activity_raw("fetch_c", Value::Null, "default")
        .run()
        .await?;
    assert_eq!(winner.index, 0, "branch a resolved first and must win");

    // Both still-open losers are queued for cancellation.
    let commands = ctx.drain_commands();
    assert!(
        commands.iter().any(|c| matches!(
            c,
            WorkflowCommand::CancelRaceLosers { activities, .. }
                if activities.contains(&loser1_id) && activities.contains(&loser2_id)
        )),
        "both still-open losers must be queued for cancellation: {commands:?}"
    );

    // Neither loser's leftover in-flight ActivityStarted may strand the
    // cursor: the follow-on lands cleanly on the live frontier.
    let follow_on = ctx.match_history(|m| m.match_activity("next_step"));
    assert!(
        matches!(follow_on, HistoryMatch::NoMatch),
        "issue #1126: a follow-on command after a race with TWO in-flight \
             losers must land cleanly (NoMatch), not diverge: {follow_on:?}"
    );
    Ok(())
}

/// Issue #1126: two races, each with a live in-flight loser, resolve in
/// the SAME decision cycle (the `futures::join!(race1, race2)` shape).
/// This pins the cursor-advance interaction. `consume_race_loser_frontier`
/// must consume ONLY the loser events of its own race (id-scoped). The
/// cursor must then let the SECOND race match its own marker and branches,
/// and a follow-on command land cleanly. Pre-fix, the stranded loser
/// `ActivityStarted` of race1 wedges the follow-on of race2 (`Diverged` →
/// nd-block).
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn join_of_two_races_each_with_an_in_flight_loser_does_not_wedge_a_follow_on_command()
-> Result<(), HarvestError> {
    let r1_win = ActivityExecId::new();
    let r1_los = ActivityExecId::new();
    let r2_win = ActivityExecId::new();
    let r2_los = ActivityExecId::new();
    let r1_out = serde_json::json!({"race": 1});
    let r2_out = serde_json::json!({"race": 2});

    // `join!`-shape history. Both open markers and all four schedules are
    // recorded up front, in one suspension batch. Then the started and
    // completed events arrive interleaved. Each race's winner completes
    // while its own loser is only started.
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: r1_win,
            name: "r1a".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: r1_los,
            name: "r1b".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "race:2".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: r2_win,
            name: "r2a".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: r2_los,
            name: "r2b".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityStarted {
            activity_id: r1_los,
            worker_id: crate::types::WorkerId::new("test-worker"),
        },
        WorkflowEvent::ActivityStarted {
            activity_id: r1_win,
            worker_id: crate::types::WorkerId::new("test-worker"),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: r1_win,
            output: r1_out.clone(),
        },
        WorkflowEvent::ActivityStarted {
            activity_id: r2_los,
            worker_id: crate::types::WorkerId::new("test-worker"),
        },
        WorkflowEvent::ActivityStarted {
            activity_id: r2_win,
            worker_id: crate::types::WorkerId::new("test-worker"),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: r2_win,
            output: r2_out.clone(),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    // Resolve both races in turn (sequential `.run()` mirrors what `join!`
    // records: each race independently consults the same shared history).
    let w1 = ctx
        .race()
        .activity_raw("r1a", Value::Null, "default")
        .activity_raw("r1b", Value::Null, "default")
        .run()
        .await?;
    assert_eq!(w1.index, 0, "race 1 branch a wins");
    assert_eq!(w1.value, r1_out);

    let w2 = ctx
        .race()
        .activity_raw("r2a", Value::Null, "default")
        .activity_raw("r2b", Value::Null, "default")
        .run()
        .await?;
    assert_eq!(w2.index, 0, "race 2 branch a wins");
    assert_eq!(w2.value, r2_out);

    // Each race must have queued cancellation for its OWN loser only.
    let commands = ctx.drain_commands();
    assert!(
        commands.iter().any(|c| matches!(
            c,
            WorkflowCommand::CancelRaceLosers { activities, .. } if activities == &vec![r1_los]
        )),
        "race 1's loser must be queued for cancellation: {commands:?}"
    );
    assert!(
        commands.iter().any(|c| matches!(
            c,
            WorkflowCommand::CancelRaceLosers { activities, .. } if activities == &vec![r2_los]
        )),
        "race 2's loser must be queued for cancellation: {commands:?}"
    );

    // Neither race's in-flight loser events stranded the cursor: the
    // follow-on command after BOTH races lands cleanly at the frontier.
    let follow_on = ctx.match_history(|m| m.match_activity("next_step"));
    assert!(
        matches!(follow_on, HistoryMatch::NoMatch),
        "issue #1126: a follow-on command after join!(race1, race2) with \
             in-flight losers in both must land cleanly (NoMatch), not diverge \
             on a stranded loser ActivityStarted: {follow_on:?}"
    );
    Ok(())
}

#[tokio::test]
async fn race_activity_verifies_previously_recorded_winner_without_new_commands()
-> Result<(), HarvestError> {
    let loser_id = ActivityExecId::new();
    let winner_id = ActivityExecId::new();
    let winner_output = serde_json::json!({"provider": "b"});

    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: loser_id,
            name: "fetch_a".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: winner_id,
            name: "fetch_b".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: winner_id,
            output: winner_output.clone(),
        },
        // Cancellation of the loser already committed on an earlier cycle,
        // synthesizing its terminal exactly as `apply_race_loser_cancellations` does.
        WorkflowEvent::ActivityFailed {
            activity_id: loser_id,
            error: "lost race to a sibling branch".to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: true,
            details: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "race_winner:1".to_string(),
            details: Value::from(1u64),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let winner = ctx
        .race()
        .activity_raw("fetch_a", Value::Null, "default")
        .activity_raw("fetch_b", Value::Null, "default")
        .run()
        .await?;

    assert_eq!(winner.index, 1);
    assert_eq!(winner.value, winner_output);
    assert!(
        ctx.drain_commands().is_empty(),
        "a fully-resolved race must not re-emit any command on replay"
    );
    Ok(())
}

/// Regression test (PR #902): two `ctx.race()` calls driven
/// concurrently (e.g. via `futures::join!`) interleave their histories.
/// A sibling race's own open marker and branch schedules land, in
/// recorded event order, between this race's own branch schedules and
/// its already-recorded winner marker. The sibling was dispatched on an
/// earlier cycle and has not resolved yet. `peek_u64_marker` must
/// scan past that interleaved sibling data to find `race_winner:1`. The
/// sibling's `race:2` marker sits at the (rewound) cursor. Treating it as
/// a miss would re-emit a duplicate winner marker.
#[tokio::test]
async fn race_verifies_previously_recorded_winner_across_an_interleaved_sibling_race()
-> Result<(), HarvestError> {
    let a1 = ActivityExecId::new();
    let a2 = ActivityExecId::new();
    let b1 = ActivityExecId::new();
    let b2 = ActivityExecId::new();
    let winner_output = serde_json::json!({"provider": "a1"});

    let events = vec![
        race_started_event(),
        // Race #1's own open marker + branch schedules.
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: a1,
            name: "a1".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: a2,
            name: "a2".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        // Race #2 (a sibling driven concurrently via futures::join!) is
        // dispatched but never resolves in this history snapshot.
        WorkflowEvent::MarkerRecorded {
            name: "race:2".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: b1,
            name: "b1".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: b2,
            name: "b2".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        // Race #1 resolves and is fully recorded, all positioned *after*
        // race #2's still-open branch schedules above.
        WorkflowEvent::ActivityCompleted {
            activity_id: a1,
            output: winner_output.clone(),
        },
        WorkflowEvent::MarkerRecorded {
            name: "race_winner:1".to_string(),
            details: Value::from(0u64),
        },
        WorkflowEvent::ActivityFailed {
            activity_id: a2,
            error: "lost race to a sibling branch".to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: true,
            details: None,
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let winner = ctx
        .race()
        .activity_raw("a1", Value::Null, "default")
        .activity_raw("a2", Value::Null, "default")
        .run()
        .await?;

    assert_eq!(winner.index, 0, "a1 completed and must win");
    assert_eq!(winner.value, winner_output);
    let commands = ctx.drain_commands();
    assert!(
        commands.is_empty(),
        "the already-recorded race_winner:1 marker must be found past the \
             interleaved sibling race's events, not re-emitted as a duplicate: \
             {commands:?}"
    );
    Ok(())
}

#[tokio::test]
async fn race_activity_diverges_when_recorded_winner_disagrees_with_replay() {
    let branch_a = ActivityExecId::new();
    let branch_b = ActivityExecId::new();

    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: branch_a,
            name: "fetch_a".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        // branch_a never resolves in this history (still in progress).
        WorkflowEvent::ActivityScheduled {
            activity_id: branch_b,
            name: "fetch_b".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: branch_b,
            output: Value::Null,
        },
        // Recorded winner (branch 0) disagrees with what this replay can
        // actually observe as resolved (only branch 1 has a terminal).
        WorkflowEvent::MarkerRecorded {
            name: "race_winner:1".to_string(),
            details: Value::from(0u64),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let err = ctx
        .race()
        .activity_raw("fetch_a", Value::Null, "default")
        .activity_raw("fetch_b", Value::Null, "default")
        .run()
        .await
        .unwrap_err();
    assert!(matches!(err, HarvestError::NonDeterministic { .. }));
}

#[tokio::test]
async fn race_activity_fingerprint_mismatch_diverges() {
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(3u64), // recorded 3 branches
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    // Current code only supplies 2 branches -- a resize since the recorded run.
    let err = ctx
        .race()
        .activity_raw("fetch_a", Value::Null, "default")
        .activity_raw("fetch_b", Value::Null, "default")
        .run()
        .await
        .unwrap_err();
    assert!(matches!(err, HarvestError::NonDeterministic { .. }));
}

#[tokio::test]
async fn race_activity_failed_winner_propagates_error_after_recording_marker()
-> Result<(), HarvestError> {
    let winner_id = ActivityExecId::new();
    let loser_id = ActivityExecId::new();

    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: winner_id,
            name: "fetch_a".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityFailed {
            activity_id: winner_id,
            error: "upstream 500".to_string(),
            attempt: 1,
            error_type: "Error".to_string(),
            non_retryable: false,
            details: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: loser_id,
            name: "fetch_b".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let err = ctx
        .race()
        .activity_raw("fetch_a", Value::Null, "default")
        .activity_raw("fetch_b", Value::Null, "default")
        .run()
        .await
        .unwrap_err();
    assert!(matches!(err, HarvestError::ActivityFailed { .. }));
    assert!(err.to_string().contains("upstream 500"));

    // The failed branch still legitimately "won" the race (first terminal
    // in history) -- the still-open sibling must be queued for cancellation.
    let commands = ctx.drain_commands();
    assert!(commands.iter().any(|c| matches!(
        c,
        WorkflowCommand::CancelRaceLosers { activities, .. } if activities == &vec![loser_id]
    )));
    Ok(())
}

#[tokio::test]
async fn race_child_workflow_replays_winner() -> Result<(), HarvestError> {
    let loser_id = ExecutionId::new();
    let winner_id = ExecutionId::new();
    let winner_output = serde_json::json!({"report": "done"});

    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id: loser_id,
            workflow_name: "provider_a".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id: winner_id,
            workflow_name: "provider_b".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id: winner_id,
            output: winner_output.clone(),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let winner = ctx
        .race()
        .child_workflow_raw("provider_a", Value::Null)
        .child_workflow_raw("provider_b", Value::Null)
        .run()
        .await?;

    assert_eq!(winner.index, 1);
    assert_eq!(winner.value, winner_output);
    let commands = ctx.drain_commands();
    assert!(commands.iter().any(|c| matches!(
        c,
        WorkflowCommand::CancelRaceLosers { children, .. } if children == &vec![loser_id]
    )));
    Ok(())
}

// ── mixed-kind races (issue #950) ───────────────────────────────────────

/// AC2: `ctx.race()` accepts mixed branch kinds. On the first live cycle,
/// one suspension batch dispatches every branch: an activity schedule, a
/// durable timer, a signal wait and a child start.
#[tokio::test]
async fn race_mixed_kinds_dispatches_every_branch_in_one_batch() {
    let ctx = std::sync::Arc::new(WorkflowContext::new_test());
    let race_ctx = ctx.clone();
    let handle = tokio::spawn(async move {
        race_ctx
            .race()
            .activity_raw("fetch_quote", Value::Null, "default")
            .timer(std::time::Duration::from_secs(30))
            .signal("abort")
            .child_workflow_raw("settle", Value::Null)
            .run()
            .await
    });

    let timeout_result = tokio::time::timeout(std::time::Duration::from_millis(50), handle).await;
    assert!(
        timeout_result.is_err(),
        "a mixed race with no resolution must suspend, not error"
    );

    let commands = ctx.drain_commands();
    assert!(
        matches!(
            commands.first(),
            Some(WorkflowCommand::RecordMarker { name, .. }) if name == "race:1"
        ),
        "the open marker fixes the branch count: {commands:?}"
    );
    assert_eq!(
        commands
            .iter()
            .filter(|c| matches!(c, WorkflowCommand::ScheduleActivity { .. }))
            .count(),
        1,
        "the activity branch must be scheduled: {commands:?}"
    );
    assert_eq!(
        commands
            .iter()
            .filter(|c| matches!(c, WorkflowCommand::StartTimer { .. }))
            .count(),
        1,
        "the timer branch must arm a durable timer: {commands:?}"
    );
    assert_eq!(
        commands
            .iter()
            .filter(|c| matches!(c, WorkflowCommand::WaitForSignal { .. }))
            .count(),
        1,
        "the signal branch must park on a signal wait: {commands:?}"
    );
    assert_eq!(
        commands
            .iter()
            .filter(|c| matches!(c, WorkflowCommand::StartChildWorkflow { .. }))
            .count(),
        1,
        "the child branch must start a child workflow: {commands:?}"
    );
}

/// The timer branch of a mixed race uses a reserved, deterministic id from
/// the race seq + branch index. Every replay re-derives the same id, and
/// the idempotent re-park of the worker recognises the existing row.
#[tokio::test]
async fn race_mixed_timer_branch_uses_a_deterministic_reserved_id() {
    let ctx = std::sync::Arc::new(WorkflowContext::new_test());
    let race_ctx = ctx.clone();
    let handle = tokio::spawn(async move {
        race_ctx
            .race()
            .activity_raw("fetch_quote", Value::Null, "default")
            .timer(std::time::Duration::from_secs(30))
            .run()
            .await
    });
    let _ = tokio::time::timeout(std::time::Duration::from_millis(50), handle).await;

    let commands = ctx.drain_commands();
    let timer_id = commands
        .iter()
        .find_map(|c| match c {
            WorkflowCommand::StartTimer { timer_id, .. } => Some(timer_id.clone()),
            _ => None,
        })
        .expect("the timer branch must push a StartTimer");
    assert_eq!(
        timer_id.as_str(),
        "__race:1:1",
        "race timer ids are `__race:{{seq}}:{{index}}` so they are stable \
             across replays and never collide with a user timer id"
    );
}

/// Activity beats the timer. The recorded terminal of the activity wins,
/// and the winner marker is recorded. `CancelRaceLosers.timers` durably
/// tears down the still-armed loser timer. That is the #600 contract,
/// unchanged for mixed batches.
#[tokio::test]
async fn race_mixed_activity_beats_timer_and_cancels_the_loser_timer() -> Result<(), HarvestError> {
    let activity_id = ActivityExecId::new();
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "fetch_quote".to_string(),
            input: Value::Null,
            queue: "default".to_string(),
            result_cap: None,
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("__race:1:1"),
            duration_secs: 30,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!({"price": 42}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let winner = ctx
        .race()
        .activity_raw("fetch_quote", Value::Null, "default")
        .label("quote")
        .timer(std::time::Duration::from_secs(30))
        .label("deadline")
        .run()
        .await?;

    assert_eq!(winner.index, 0, "the activity branch won");
    assert_eq!(winner.label.as_deref(), Some("quote"));
    assert_eq!(winner.value, serde_json::json!({"price": 42}));

    let commands = ctx.drain_commands();
    assert!(
        commands.iter().any(|c| matches!(
            c,
            WorkflowCommand::RecordMarker { name, details }
                if name == "race_winner:1" && *details == serde_json::json!(0u64)
        )),
        "the winner marker fixes the outcome for every later replay: {commands:?}"
    );
    assert!(
        commands.iter().any(|c| matches!(
            c,
            WorkflowCommand::CancelRaceLosers { timers, .. }
                if timers == &vec![TimerId::new("__race:1:1")]
        )),
        "the losing timer's still-armed durable row must be deleted: {commands:?}"
    );
    Ok(())
}

/// Timer beats the activity: the timer branch resolves to `Value::Null` and
/// the losing activity is durably cancelled.
#[tokio::test]
async fn race_mixed_timer_beats_activity_and_cancels_the_loser_activity() -> Result<(), HarvestError>
{
    let activity_id = ActivityExecId::new();
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "fetch_quote".to_string(),
            input: Value::Null,
            queue: "default".to_string(),
            result_cap: None,
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("__race:1:1"),
            duration_secs: 30,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("__race:1:1"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let winner = ctx
        .race()
        .activity_raw("fetch_quote", Value::Null, "default")
        .timer(std::time::Duration::from_secs(30))
        .run()
        .await?;

    assert_eq!(winner.index, 1, "the timer branch won");
    assert_eq!(winner.value, Value::Null, "a timer branch carries no value");

    let commands = ctx.drain_commands();
    assert!(
        commands.iter().any(|c| matches!(
            c,
            WorkflowCommand::CancelRaceLosers { activities, .. }
                if activities == &vec![activity_id]
        )),
        "the losing activity must be durably cancelled: {commands:?}"
    );
    Ok(())
}

/// An abort signal interrupting a running activity — the composition the
/// issue calls out as blocked today.
#[tokio::test]
async fn race_mixed_signal_beats_activity() -> Result<(), HarvestError> {
    let activity_id = ActivityExecId::new();
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "long_running".to_string(),
            input: Value::Null,
            queue: "default".to_string(),
            result_cap: None,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "abort".to_string(),
            payload: serde_json::json!({"reason": "user"}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let winner = ctx
        .race()
        .activity_raw("long_running", Value::Null, "default")
        .signal("abort")
        .run()
        .await?;

    assert_eq!(winner.index, 1, "the signal branch won");
    assert_eq!(winner.value, serde_json::json!({"reason": "user"}));

    let commands = ctx.drain_commands();
    assert!(
        commands.iter().any(|c| matches!(
            c,
            WorkflowCommand::CancelRaceLosers { activities, timers, .. }
                if activities == &vec![activity_id] && timers.is_empty()
        )),
        "a losing signal needs no teardown, but the losing activity does: {commands:?}"
    );
    Ok(())
}

/// A child workflow raced against a deadline, with an ORDINARY race timer
/// (not the `__child_timeout:` primitive of #779).
#[tokio::test]
async fn race_mixed_child_workflow_beats_timer() -> Result<(), HarvestError> {
    let child_id = ExecutionId::new();
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "settle".to_string(),
            input: Value::Null,
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("__race:1:1"),
            duration_secs: 30,
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"settled": true}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let winner = ctx
        .race()
        .child_workflow_raw("settle", Value::Null)
        .timer(std::time::Duration::from_secs(30))
        .run()
        .await?;

    assert_eq!(winner.index, 0);
    assert_eq!(winner.value, serde_json::json!({"settled": true}));
    Ok(())
}

/// AC6: the #476 exactly-one-timer + exactly-one-signal pair keeps its
/// own `race_timer_signal_impl` path. It keeps the reserved
/// `__signal_timeout:{seq}:{name}` id and the fixed role-based indices. So
/// in-flight executions recorded before this change replay unchanged.
#[tokio::test]
async fn race_timer_signal_pair_still_takes_the_legacy_path() -> Result<(), HarvestError> {
    let ctx = std::sync::Arc::new(WorkflowContext::new_test());
    let race_ctx = ctx.clone();
    let handle = tokio::spawn(async move {
        race_ctx
            .race()
            .timer(std::time::Duration::from_secs(300))
            .signal("approval")
            .run()
            .await
    });
    let _ = tokio::time::timeout(std::time::Duration::from_millis(50), handle).await;

    let commands = ctx.drain_commands();
    let timer_id = commands
        .iter()
        .find_map(|c| match c {
            WorkflowCommand::StartTimer { timer_id, .. } => Some(timer_id.clone()),
            _ => None,
        })
        .expect("the legacy pair must still push a StartTimer");
    assert_eq!(
        timer_id.as_str(),
        "__signal_timeout:1:approval",
        "the timer+signal pair must keep the #476 reserved id, NOT the \
             #950 `__race:` id — otherwise in-flight histories diverge"
    );
    assert!(
        !commands
            .iter()
            .any(|c| matches!(c, WorkflowCommand::RecordMarker { name, .. } if name == "race:1")),
        "the legacy pair records no `race:{{seq}}` open marker: {commands:?}"
    );
    Ok(())
}

/// The branch count recorded in the open marker still guards a code change
/// that adds or removes a branch, for mixed races too.
#[tokio::test]
async fn race_mixed_branch_count_change_is_non_deterministic() {
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let err = ctx
        .race()
        .activity_raw("fetch_quote", Value::Null, "default")
        .timer(std::time::Duration::from_secs(30))
        .signal("abort")
        .run()
        .await
        .unwrap_err();
    assert!(
        matches!(err, HarvestError::NonDeterministic { .. }),
        "growing a mixed race from 2 to 3 branches must be rejected, got {err:?}"
    );
}

/// A race of a single timer branch is still a valid (degenerate) race and
/// must not be mistaken for the legacy timer+signal pair.
#[tokio::test]
async fn race_single_timer_branch_resolves_on_the_recorded_fire() -> Result<(), HarvestError> {
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(1u64),
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("__race:1:0"),
            duration_secs: 5,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("__race:1:0"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let winner = ctx
        .race()
        .timer(std::time::Duration::from_secs(5))
        .run()
        .await?;
    assert_eq!(winner.index, 0);
    Ok(())
}

/// A race re-entered in a loop must derive a FRESH timer id per iteration.
/// `race_timer_id` keys on the race sequence number, so iteration 2 arms
/// `__race:2:{index}`. Without `seq`, iteration 2 would collide with the
/// still-armed row of iteration 1. The new-vs-existing check of the worker
/// would treat it as an idempotent re-park with the STALE `fires_at`. The
/// second deadline would then fire at the instant of the first.
#[tokio::test]
async fn race_timer_ids_are_distinct_per_race_sequence() {
    let ctx = std::sync::Arc::new(WorkflowContext::new_test());

    // Iteration 1.
    let c1 = ctx.clone();
    let h1 = tokio::spawn(async move {
        c1.race()
            .activity_raw("fetch", Value::Null, "default")
            .timer(std::time::Duration::from_secs(30))
            .run()
            .await
    });
    let _ = tokio::time::timeout(std::time::Duration::from_millis(50), h1).await;
    let first = ctx.drain_commands();

    // Iteration 2 on the SAME context (the loop's next pass).
    let c2 = ctx.clone();
    let h2 = tokio::spawn(async move {
        c2.race()
            .activity_raw("fetch", Value::Null, "default")
            .timer(std::time::Duration::from_secs(30))
            .run()
            .await
    });
    let _ = tokio::time::timeout(std::time::Duration::from_millis(50), h2).await;
    let second = ctx.drain_commands();

    let timer_id = |cmds: &[WorkflowCommand]| {
        cmds.iter()
            .find_map(|c| match c {
                WorkflowCommand::StartTimer { timer_id, .. } => Some(timer_id.as_str().to_string()),
                _ => None,
            })
            .expect("each iteration arms a race timer")
    };
    assert_eq!(timer_id(&first), "__race:1:1");
    assert_eq!(
        timer_id(&second),
        "__race:2:1",
        "the second iteration must arm a DISTINCT durable timer id, or it \
             would inherit the first iteration's still-armed row and deadline"
    );
}

// ── mixed-race review regressions (issue #950) ──────────────────────────

/// A signal branch must cross **more than one** sibling event to reach its
/// signal. The normal shape is two: the `ActivityScheduled` of a sibling
/// activity AND its `ActivityStarted`, once the worker picks it up. A scan
/// that bails after the first crossed event parks the race forever on a
/// signal that already arrived.
#[tokio::test]
async fn race_mixed_signal_branch_crosses_multiple_sibling_events() -> Result<(), HarvestError> {
    let activity_id = ActivityExecId::new();
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "long_running".to_string(),
            input: Value::Null,
            queue: "default".to_string(),
            result_cap: None,
        },
        WorkflowEvent::ActivityStarted {
            activity_id,
            worker_id: crate::types::WorkerId::new("worker-a"),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "abort".to_string(),
            payload: serde_json::json!({"reason": "user"}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    // Signal branch declared FIRST — the order that previously bailed.
    let winner = ctx
        .race()
        .signal("abort")
        .activity_raw("long_running", Value::Null, "default")
        .run()
        .await?;
    assert_eq!(winner.index, 0, "the signal branch won");
    assert_eq!(winner.value, serde_json::json!({"reason": "user"}));
    Ok(())
}

/// A **losing** signal branch must never consume a `SignalReceived`
/// delivered AFTER the race settled. That signal belongs to a later
/// `ctx.wait_for_signal`. Otherwise that wait parks on a delivered signal.
#[tokio::test]
async fn race_losing_signal_branch_does_not_steal_a_later_wait() -> Result<(), HarvestError> {
    let activity_id = ActivityExecId::new();
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "fetch".to_string(),
            input: Value::Null,
            queue: "default".to_string(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!({"ok": true}),
        },
        WorkflowEvent::MarkerRecorded {
            name: "race_winner:1".to_string(),
            details: Value::from(0u64),
        },
        // Delivered AFTER the race resolved: it belongs to the plain wait
        // the workflow performs next, not to the race's losing branch.
        WorkflowEvent::SignalReceived {
            signal_name: "go".to_string(),
            payload: serde_json::json!({"n": 7}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let winner = ctx
        .race()
        .activity_raw("fetch", Value::Null, "default")
        .signal("go")
        .run()
        .await?;
    assert_eq!(winner.index, 0, "the activity won the race");

    // The later, unrelated wait must still find its signal.
    let payload = ctx.wait_for_signal("go").await?;
    assert_eq!(
        payload,
        serde_json::json!({"n": 7}),
        "the post-race wait_for_signal must still receive its own signal — a \
             losing race branch must not have consumed it"
    );
    Ok(())
}

/// A push signal handler registered for the same name must not steal the
/// signal a mixed race is waiting to resolve on. (The #476 reservation index
/// keys off the `__signal_timeout:{seq}:{name}` timer id, which a mixed race
/// does not have, so the race claims its signal first instead.)
#[tokio::test]
async fn race_mixed_signal_is_not_stolen_by_a_push_handler() -> Result<(), HarvestError> {
    let activity_id = ActivityExecId::new();
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "long_running".to_string(),
            input: Value::Null,
            queue: "default".to_string(),
            result_cap: None,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "abort".to_string(),
            payload: serde_json::json!({"reason": "user"}),
        },
        WorkflowEvent::MarkerRecorded {
            name: "race_winner:1".to_string(),
            details: Value::from(1u64),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    ctx.register_signal_handler_raw("abort", |_payload: Value| {});

    let winner = ctx
        .race()
        .activity_raw("long_running", Value::Null, "default")
        .signal("abort")
        .run()
        .await?;
    assert_eq!(
        winner.index, 1,
        "the recorded winner is the signal branch; a push handler must not \
             have claimed the signal out from under it"
    );
    Ok(())
}

/// A **signal-only** race must not lose its signal to a push handler
/// registered for the same name.
///
/// `match_history` pumps registered handlers after *every* matcher call,
/// and `race_impl` reads its `race:{seq}` open marker through
/// `match_history` before it evaluates a single branch. So the pump that
/// follows the open-marker read runs while the race is mid-flight, with no
/// branch having had a chance to claim anything yet. Nothing in the
/// history names the signal branches of a race. Only `race:{seq}` and
/// `race_winner:{seq}` are recorded. So no reservation index can protect
/// them, as `__signal_timeout:{seq}:{name}` protects #476 waits. The race
/// must instead hold the pump off across its signal phase.
#[tokio::test]
async fn race_signal_only_is_not_stolen_by_a_push_handler() -> Result<(), HarvestError> {
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(1u64),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "abort".to_string(),
            payload: serde_json::json!({"reason": "user"}),
        },
        WorkflowEvent::MarkerRecorded {
            name: "race_winner:1".to_string(),
            details: Value::from(0u64),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    ctx.register_signal_handler_raw("abort", |_payload: Value| {});

    let winner = ctx.race().signal("abort").run().await?;
    assert_eq!(
        winner.index, 0,
        "the sole branch is the recorded winner; the pump that follows the \
             race's own open-marker read must not have claimed the signal first"
    );
    Ok(())
}

/// The same theft one branch later. Branch 0 scans past the signal of
/// branch 1 without consuming it. The pump after the matcher call of
/// *branch 0* claims it before branch 1 is evaluated. A pump hold for the
/// open-marker read alone leaves this shape broken. So the hold spans the
/// whole branch loop.
#[tokio::test]
async fn race_second_signal_branch_is_not_stolen_by_a_push_handler() -> Result<(), HarvestError> {
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "second".to_string(),
            payload: serde_json::json!({"n": 2}),
        },
        WorkflowEvent::MarkerRecorded {
            name: "race_winner:1".to_string(),
            details: Value::from(1u64),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    ctx.register_signal_handler_raw("second", |_payload: Value| {});

    let winner = ctx.race().signal("first").signal("second").run().await?;
    assert_eq!(
        winner.index, 1,
        "branch 1 is the recorded winner; branch 0's scan crossed its \
             signal without consuming it, and the pump must not claim it in \
             the gap before branch 1 runs"
    );
    Ok(())
}

/// Concurrently-armed race deadlines share one anchor. So firing both must
/// advance the virtual clock to the MAX deadline, never the SUM.
/// Otherwise `ctx.now()` disagrees with `TestRunOutcome::final_now`, which
/// computes the max from the same history. A time-branching workflow
/// would then replay down a different path than it ran.
#[tokio::test]
async fn race_two_timer_branches_advance_the_clock_to_the_max_deadline() -> Result<(), HarvestError>
{
    let events = vec![
        race_started_event(),
        WorkflowEvent::MarkerRecorded {
            name: "race:1".to_string(),
            details: Value::from(2u64),
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("__race:1:0"),
            duration_secs: 30,
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("__race:1:1"),
            duration_secs: 60,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("__race:1:0"),
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("__race:1:1"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events).with_advancing_timer_clock();
    let start = ctx.now();

    let winner = ctx
        .race()
        .timer(std::time::Duration::from_secs(30))
        .timer(std::time::Duration::from_secs(60))
        .run()
        .await?;
    assert_eq!(winner.index, 0, "the lowest-index resolved branch wins");

    let elapsed = (ctx.now() - start).as_secs();
    assert_eq!(
        elapsed, 60,
        "two concurrently-armed race deadlines share an anchor, so the clock \
             must reach the MAX deadline (60s), not the SUM (90s)"
    );
    Ok(())
}

#[tokio::test]
async fn race_timer_signal_pair_signal_branch_wins() -> Result<(), HarvestError> {
    let timer_id = "__signal_timeout:1:approval".to_string();
    let events = vec![
        race_started_event(),
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new(&timer_id),
            duration_secs: 300,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let winner = ctx
        .race()
        .signal("approval")
        .timer(std::time::Duration::from_secs(300))
        .run()
        .await?;

    assert_eq!(
        winner.index, 1,
        "signal branch has the fixed role-based index 1"
    );
    assert_eq!(winner.value, serde_json::json!({"approved": true}));

    let commands = ctx.drain_commands();
    assert!(
        commands.iter().any(|c| matches!(
            c,
            WorkflowCommand::CancelRaceLosers { activities, children, timers, .. }
                if activities.is_empty()
                    && children.is_empty()
                    && timers == &vec![TimerId::new(&timer_id)]
        )),
        "the now-stale still-armed timer must be queued for durable \
             deletion so it doesn't block retention or fire later: {commands:?}"
    );
    // Length-guard the wrapper path against a double-push regression: the
    // signal-win teardown must be emitted exactly once.
    assert_eq!(
        commands
            .iter()
            .filter(|c| matches!(c, WorkflowCommand::CancelRaceLosers { .. }))
            .count(),
        1,
        "exactly one CancelRaceLosers teardown must be pushed on signal-win: {commands:?}"
    );
    Ok(())
}

#[tokio::test]
async fn race_timer_signal_pair_timer_branch_wins() -> Result<(), HarvestError> {
    let timer_id = "__signal_timeout:1:approval".to_string();
    let events = vec![
        race_started_event(),
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new(&timer_id),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new(&timer_id),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let winner = ctx
        .race()
        .signal("approval")
        .timer(std::time::Duration::from_secs(300))
        .run()
        .await?;

    assert_eq!(
        winner.index, 0,
        "timer branch has the fixed role-based index 0"
    );
    assert_eq!(winner.value, Value::Null);

    let commands = ctx.drain_commands();
    assert!(
        !commands
            .iter()
            .any(|c| matches!(c, WorkflowCommand::CancelRaceLosers { .. })),
        "the timer already fired to win -- there is nothing to durably \
             cancel, and the signal branch simply stays observable: {commands:?}"
    );
    Ok(())
}

/// Regression test (PR #902): `RaceWinner.index` for the timer+signal
/// shape must be a fixed role-based value. It must not depend on whether
/// `.timer()` or `.signal()` comes first in the builder chain. Otherwise a
/// pure reorder between deploys, with the same `signal_name` /
/// `duration_secs`, could silently flip the index that an in-flight
/// execution observes on replay. No `NonDeterministic` error would fire.
#[tokio::test]
async fn race_timer_signal_pair_index_is_independent_of_builder_call_order()
-> Result<(), HarvestError> {
    let timer_id = "__signal_timeout:1:approval".to_string();
    let events = vec![
        race_started_event(),
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new(&timer_id),
            duration_secs: 300,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
    ];

    let ctx_signal_first = WorkflowContext::for_replay(ExecutionId::new(), events.clone());
    let winner_signal_first = ctx_signal_first
        .race()
        .signal("approval")
        .timer(std::time::Duration::from_secs(300))
        .run()
        .await?;

    let ctx_timer_first = WorkflowContext::for_replay(ExecutionId::new(), events);
    let winner_timer_first = ctx_timer_first
        .race()
        .timer(std::time::Duration::from_secs(300))
        .signal("approval")
        .run()
        .await?;

    assert_eq!(winner_signal_first.index, winner_timer_first.index);
    assert_eq!(winner_signal_first.value, winner_timer_first.value);
    Ok(())
}

/// Property test (issue #600 success metric). It builds M synthetic
/// histories, each with the winning branch at a different position.
/// Repeated replay of the *same* history always resolves to the *same*
/// winner and the *same* commands, with zero divergences.
/// `CancelRaceLosers` always names exactly the non-winning branches, never
/// the winner.
#[tokio::test]
async fn race_activity_winner_is_stable_across_randomized_completion_positions()
-> Result<(), HarvestError> {
    const BRANCH_COUNT: usize = 5;
    const ITERATIONS: usize = 20;

    for iteration in 0..ITERATIONS {
        let winner_position = iteration % BRANCH_COUNT;
        let ids: Vec<ActivityExecId> = (0..BRANCH_COUNT).map(|_| ActivityExecId::new()).collect();

        let mut events = vec![
            race_started_event(),
            WorkflowEvent::MarkerRecorded {
                name: "race:1".to_string(),
                details: Value::from(BRANCH_COUNT as u64),
            },
        ];
        for (i, id) in ids.iter().enumerate() {
            events.push(WorkflowEvent::ActivityScheduled {
                activity_id: *id,
                name: format!("provider_{i}"),
                input: Value::Null,
                queue: "default".into(),
                result_cap: None,
            });
        }
        // Only the designated winner has a terminal in this history; every
        // other branch is still legitimately in progress.
        events.push(WorkflowEvent::ActivityCompleted {
            activity_id: ids[winner_position],
            output: serde_json::json!({"winner_position": winner_position}),
        });

        let expected_losers: Vec<ActivityExecId> = ids
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != winner_position)
            .map(|(_, id)| *id)
            .collect();

        // Replay the identical history three times -- every run must agree.
        for _ in 0..3 {
            let ctx = WorkflowContext::for_replay(ExecutionId::new(), events.clone());
            let mut builder = ctx.race();
            for i in 0..BRANCH_COUNT {
                builder = builder.activity_raw(&format!("provider_{i}"), Value::Null, "default");
            }
            let winner = builder.run().await?;

            assert_eq!(
                winner.index, winner_position,
                "iteration {iteration}: winner must match the branch with the recorded terminal"
            );

            let commands = ctx.drain_commands();
            let cancelled: Vec<ActivityExecId> = commands
                .iter()
                .find_map(|c| match c {
                    WorkflowCommand::CancelRaceLosers { activities, .. } => {
                        Some(activities.clone())
                    }
                    _ => None,
                })
                .unwrap_or_default();
            let mut cancelled_sorted = cancelled;
            cancelled_sorted.sort_by_key(ActivityExecId::as_uuid);
            let mut expected_sorted = expected_losers.clone();
            expected_sorted.sort_by_key(ActivityExecId::as_uuid);
            assert_eq!(
                cancelled_sorted, expected_sorted,
                "iteration {iteration}: exactly the non-winning branches must be queued for cancellation"
            );
            assert!(
                !cancelled_sorted.contains(&ids[winner_position]),
                "iteration {iteration}: the winner must never be cancelled"
            );
        }
    }
    Ok(())
}

// ── Worker session marker resolution tests (issue #606) ──────────────────

#[test]
fn next_session_seq_increments_monotonically() {
    let ctx = WorkflowContext::new_test();
    assert_eq!(ctx.next_session_seq(), 1);
    assert_eq!(ctx.next_session_seq(), 2);
    assert_eq!(ctx.next_session_seq(), 3);
}

#[test]
fn resolve_session_id_on_live_execution_generates_and_records_marker() {
    let ctx = WorkflowContext::new_test();
    let session_id = ctx.resolve_session_id(1).expect("live resolve succeeds");

    let commands = ctx.drain_commands();
    let recorded = commands.iter().find_map(|c| match c {
        WorkflowCommand::RecordMarker { name, details } if name == "session:1" => {
            Some(details.clone())
        }
        _ => None,
    });
    let recorded = recorded.expect("a session:1 marker must be recorded on live dispatch");
    assert_eq!(recorded, Value::from(session_id.to_string()));
}

#[test]
fn resolve_session_id_generates_distinct_ids_per_seq() {
    let ctx = WorkflowContext::new_test();
    let a = ctx.resolve_session_id(1).unwrap();
    let b = ctx.resolve_session_id(2).unwrap();
    assert_ne!(a, b);
}

#[test]
fn resolve_session_id_on_replay_recovers_recorded_id() {
    let session_uuid = uuid::Uuid::new_v4();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "session:1".into(),
            details: Value::from(session_uuid.to_string()),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let resolved = ctx.resolve_session_id(1).expect("replay resolve succeeds");
    assert_eq!(resolved, SessionId::from_uuid(session_uuid));

    // Replay must not re-push a RecordMarker command — the marker was
    // already recorded.
    let commands = ctx.drain_commands();
    assert!(
        !commands.iter().any(
            |c| matches!(c, WorkflowCommand::RecordMarker { name, .. } if name == "session:1")
        ),
        "replay must not re-record an already-recorded session marker"
    );
}

#[test]
fn resolve_session_id_diverges_when_history_disagrees() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("unrelated"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx.resolve_session_id(1);
    assert!(matches!(result, Err(HarvestError::NonDeterministic { .. })));
}

#[test]
fn resolve_session_id_two_sessions_get_distinct_markers_on_replay() {
    let uuid1 = uuid::Uuid::new_v4();
    let uuid2 = uuid::Uuid::new_v4();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "session:1".into(),
            details: Value::from(uuid1.to_string()),
        },
        WorkflowEvent::MarkerRecorded {
            name: "session:2".into(),
            details: Value::from(uuid2.to_string()),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    assert_eq!(
        ctx.resolve_session_id(1).unwrap(),
        SessionId::from_uuid(uuid1)
    );
    assert_eq!(
        ctx.resolve_session_id(2).unwrap(),
        SessionId::from_uuid(uuid2)
    );
}

// ── ctx.create_session() / Session tests (issue #606) ────────────────────

#[test]
fn session_options_default_queue_and_timeout() {
    let opts = SessionOptions::new("gpu-workers");
    assert_eq!(opts.queue, "gpu-workers");
    assert_eq!(
        opts.acquisition_timeout,
        DEFAULT_SESSION_ACQUISITION_TIMEOUT
    );
}

#[test]
fn session_options_with_acquisition_timeout_overrides_default() {
    let opts =
        SessionOptions::new("default").with_acquisition_timeout(std::time::Duration::from_secs(5));
    assert_eq!(opts.acquisition_timeout, std::time::Duration::from_secs(5));
}

#[test]
fn session_options_impl_default_uses_default_queue() {
    let opts = SessionOptions::default();
    assert_eq!(opts.queue, "default");
}

#[tokio::test]
async fn create_session_live_emits_marker_then_acquire_activity_and_suspends() {
    let ctx = WorkflowContext::new_test();
    let opts = SessionOptions::new("gpu-workers")
        .with_acquisition_timeout(std::time::Duration::from_secs(45));

    let fut = ctx.create_session(opts);
    tokio::pin!(fut);
    tokio::select! {
        _ = &mut fut => panic!("create_session should suspend, not complete, with no acquire result in history"),
        () = tokio::time::sleep(std::time::Duration::from_millis(20)) => {}
    }

    let commands = ctx.drain_commands();
    assert_eq!(
        commands.len(),
        2,
        "expected exactly [RecordMarker, ScheduleActivity]"
    );
    match &commands[0] {
        WorkflowCommand::RecordMarker { name, .. } => assert_eq!(name, "session:1"),
        other => panic!("expected RecordMarker first, got {other:?}"),
    }
    match &commands[1] {
        WorkflowCommand::ScheduleActivity {
            name,
            queue,
            session_id,
            session_worker_id,
            schedule_to_start_override,
            ..
        } => {
            assert_eq!(name, SESSION_ACQUIRE_ACTIVITY_NAME);
            assert_eq!(queue, "gpu-workers");
            // The acquire task itself is never hard-pinned. It has no
            // resolved host yet, and dispatching it is what resolves one.
            assert_eq!(*session_id, None);
            assert_eq!(*session_worker_id, None);
            assert_eq!(
                *schedule_to_start_override,
                Some(std::time::Duration::from_secs(45))
            );
        }
        other => panic!("expected ScheduleActivity second, got {other:?}"),
    }
}

#[tokio::test]
async fn create_session_replay_recovers_host_worker_id_from_acquire_output() {
    let session_uuid = uuid::Uuid::new_v4();
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "session:1".into(),
            details: Value::from(session_uuid.to_string()),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: SESSION_ACQUIRE_ACTIVITY_NAME.to_string(),
            input: Value::Null,
            queue: "gpu-workers".to_string(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("worker-42"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let session = ctx
        .create_session(SessionOptions::new("gpu-workers"))
        .await
        .expect("replay resolves the session from recorded history");

    assert_eq!(session.id(), SessionId::from_uuid(session_uuid));
    assert_eq!(session.host_worker_id(), "worker-42");
}

#[tokio::test]
async fn create_session_maps_schedule_to_start_timeout_to_session_acquire_timeout() {
    let session_uuid = uuid::Uuid::new_v4();
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "session:1".into(),
            details: Value::from(session_uuid.to_string()),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: SESSION_ACQUIRE_ACTIVITY_NAME.to_string(),
            input: Value::Null,
            queue: "gpu-workers".to_string(),
            result_cap: None,
        },
        WorkflowEvent::ActivityTimedOut {
            activity_id,
            timeout_type: crate::error::TimeoutType::ScheduleToStart,
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let Err(err) = ctx.create_session(SessionOptions::new("gpu-workers")).await else {
        panic!("expected create_session to fail with SessionAcquireTimeout");
    };
    match err {
        HarvestError::SessionAcquireTimeout {
            session_id, queue, ..
        } => {
            assert_eq!(session_id, SessionId::from_uuid(session_uuid));
            assert_eq!(queue, "gpu-workers");
        }
        other => panic!("expected SessionAcquireTimeout, got {other}"),
    }
}

/// Test double counting `record_session_acquisition` calls by outcome.
#[derive(Default)]
struct SessionAcquisitionCounter {
    acquired: std::sync::atomic::AtomicUsize,
    timed_out: std::sync::atomic::AtomicUsize,
    broken: std::sync::atomic::AtomicUsize,
}

impl crate::telemetry::MetricsRecorder for SessionAcquisitionCounter {
    fn record_session_acquisition(
        &self,
        _queue: &str,
        outcome: crate::telemetry::SessionAcquisitionOutcome,
    ) {
        use crate::telemetry::SessionAcquisitionOutcome as O;
        let counter = match outcome {
            O::Acquired => &self.acquired,
            O::TimedOut => &self.timed_out,
            O::Broken => &self.broken,
        };
        counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// The `TimedOut` metric fires when the `ActivityTimedOut` event is the
/// tail of recorded history. That is the cycle that first discovers it,
/// where `is_replaying()` becomes `false` right after the match. This
/// mirrors the exactly-once-on-the-live-frontier contract of
/// `ctx.metrics()` (issue #532).
#[tokio::test]
async fn create_session_emits_timed_out_metric_on_first_discovery() {
    let session_uuid = uuid::Uuid::new_v4();
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "session:1".into(),
            details: Value::from(session_uuid.to_string()),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: SESSION_ACQUIRE_ACTIVITY_NAME.to_string(),
            input: Value::Null,
            queue: "gpu-workers".to_string(),
            result_cap: None,
        },
        WorkflowEvent::ActivityTimedOut {
            activity_id,
            timeout_type: crate::error::TimeoutType::ScheduleToStart,
        },
    ];
    let recorder = std::sync::Arc::new(SessionAcquisitionCounter::default());
    let ctx =
        WorkflowContext::for_replay(ExecutionId::new(), events).with_metrics(recorder.clone());
    let result = ctx.create_session(SessionOptions::new("gpu-workers")).await;
    assert!(matches!(
        result,
        Err(HarvestError::SessionAcquireTimeout { .. })
    ));
    assert_eq!(
        recorder.timed_out.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        recorder.acquired.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert_eq!(recorder.broken.load(std::sync::atomic::Ordering::SeqCst), 0);
}

/// A later replay of a history with a further event past the timeout must
/// not re-increment the metric. The cursor still has more to consume at
/// the match point. So `is_replaying()` is `true`, and the guard
/// suppresses it.
#[tokio::test]
async fn create_session_does_not_reemit_timed_out_metric_on_later_replay() {
    let session_uuid = uuid::Uuid::new_v4();
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "session:1".into(),
            details: Value::from(session_uuid.to_string()),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: SESSION_ACQUIRE_ACTIVITY_NAME.to_string(),
            input: Value::Null,
            queue: "gpu-workers".to_string(),
            result_cap: None,
        },
        WorkflowEvent::ActivityTimedOut {
            activity_id,
            timeout_type: crate::error::TimeoutType::ScheduleToStart,
        },
        // A further recorded event past the timeout -- proves this
        // history has already progressed beyond the point where the
        // timeout was first discovered.
        WorkflowEvent::workflow_failed("session acquisition timed out".to_string()),
    ];
    let recorder = std::sync::Arc::new(SessionAcquisitionCounter::default());
    let ctx =
        WorkflowContext::for_replay(ExecutionId::new(), events).with_metrics(recorder.clone());
    let _ = ctx.create_session(SessionOptions::new("gpu-workers")).await;
    assert_eq!(
        recorder.timed_out.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "a replay that still has further recorded history ahead must not \
             re-increment the metric"
    );
}

#[tokio::test]
async fn session_execute_activity_raw_hard_pins_to_host_worker() {
    let host_activity_id = ActivityExecId::new();
    let session_uuid = uuid::Uuid::new_v4();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "session:1".into(),
            details: Value::from(session_uuid.to_string()),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: host_activity_id,
            name: SESSION_ACQUIRE_ACTIVITY_NAME.to_string(),
            input: Value::Null,
            queue: "gpu-workers".to_string(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: host_activity_id,
            output: serde_json::json!("worker-42"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let session = ctx
        .create_session(SessionOptions::new("gpu-workers"))
        .await
        .unwrap();

    let fut = session.execute_activity_raw("transcode_chunk", Value::Null, "gpu-workers");
    tokio::pin!(fut);
    tokio::select! {
        _ = &mut fut => panic!("member activity should suspend, not complete"),
        () = tokio::time::sleep(std::time::Duration::from_millis(20)) => {}
    }

    let commands = ctx.drain_commands();
    assert_eq!(commands.len(), 1);
    match &commands[0] {
        WorkflowCommand::ScheduleActivity {
            name,
            session_id,
            session_worker_id,
            ..
        } => {
            assert_eq!(name, "transcode_chunk");
            assert_eq!(*session_id, Some(SessionId::from_uuid(session_uuid)));
            assert_eq!(session_worker_id.as_deref(), Some("worker-42"));
        }
        other => panic!("expected ScheduleActivity, got {other:?}"),
    }
}

#[tokio::test]
async fn session_complete_dispatches_release_activity_hard_pinned_to_host() {
    let host_activity_id = ActivityExecId::new();
    let session_uuid = uuid::Uuid::new_v4();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "session:1".into(),
            details: Value::from(session_uuid.to_string()),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: host_activity_id,
            name: SESSION_ACQUIRE_ACTIVITY_NAME.to_string(),
            input: Value::Null,
            queue: "gpu-workers".to_string(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: host_activity_id,
            output: serde_json::json!("worker-42"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let session = ctx
        .create_session(SessionOptions::new("gpu-workers"))
        .await
        .unwrap();

    let fut = session.complete();
    tokio::pin!(fut);
    tokio::select! {
        _ = &mut fut => panic!("complete() should suspend, not complete"),
        () = tokio::time::sleep(std::time::Duration::from_millis(20)) => {}
    }

    let commands = ctx.drain_commands();
    assert_eq!(commands.len(), 1);
    match &commands[0] {
        WorkflowCommand::ScheduleActivity {
            name,
            session_id,
            session_worker_id,
            ..
        } => {
            assert_eq!(name, SESSION_RELEASE_ACTIVITY_NAME);
            assert_eq!(*session_id, Some(SessionId::from_uuid(session_uuid)));
            assert_eq!(session_worker_id.as_deref(), Some("worker-42"));
        }
        other => panic!("expected ScheduleActivity, got {other:?}"),
    }
}

// ── Release on drop (issue #2193) ────────────────────────────────────

/// History of a run that holds one open session on `gpu-workers`.
fn open_session_history(session_uuid: uuid::Uuid) -> Vec<WorkflowEvent> {
    let acquire_id = ActivityExecId::new();
    vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "session:1".into(),
            details: Value::from(session_uuid.to_string()),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: acquire_id,
            name: SESSION_ACQUIRE_ACTIVITY_NAME.to_string(),
            input: Value::Null,
            queue: "gpu-workers".to_string(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: acquire_id,
            output: serde_json::json!("worker-42"),
        },
    ]
}

/// The drop releases among `commands`.
fn drop_releases(commands: &[WorkflowCommand]) -> Vec<&WorkflowCommand> {
    commands
        .iter()
        .filter(|cmd| {
            matches!(
                cmd,
                WorkflowCommand::ScheduleActivity { name, .. }
                    if name == SESSION_DROP_RELEASE_ACTIVITY_NAME
            )
        })
        .collect()
}

#[tokio::test]
async fn dropping_a_session_issues_one_pinned_release() {
    let session_uuid = uuid::Uuid::new_v4();
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), open_session_history(session_uuid));
    let session = ctx
        .create_session(SessionOptions::new("gpu-workers"))
        .await
        .unwrap();

    drop(session);

    let commands = ctx.drain_commands();
    let releases = drop_releases(&commands);
    assert_eq!(releases.len(), 1, "one release per dropped session");
    let WorkflowCommand::ScheduleActivity {
        queue,
        input,
        session_id,
        session_worker_id,
        ..
    } = releases[0]
    else {
        unreachable!()
    };
    assert_eq!(queue, "gpu-workers");
    assert_eq!(input, &Value::from(session_uuid.to_string()));
    assert_eq!(*session_id, Some(SessionId::from_uuid(session_uuid)));
    assert_eq!(session_worker_id.as_deref(), Some("worker-42"));
    assert!(
        !releases[0].awaits_result(),
        "no body awaits a drop release"
    );
}

#[tokio::test]
async fn a_completed_session_issues_no_drop_release() {
    let session_uuid = uuid::Uuid::new_v4();
    let release_id = ActivityExecId::new();
    let mut events = open_session_history(session_uuid);
    events.push(WorkflowEvent::ActivityScheduled {
        activity_id: release_id,
        name: SESSION_RELEASE_ACTIVITY_NAME.to_string(),
        input: Value::from(session_uuid.to_string()),
        queue: "gpu-workers".to_string(),
        result_cap: None,
    });
    events.push(WorkflowEvent::ActivityCompleted {
        activity_id: release_id,
        output: Value::Null,
    });
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let session = ctx
        .create_session(SessionOptions::new("gpu-workers"))
        .await
        .unwrap();

    session.complete().await.unwrap();

    assert!(drop_releases(&ctx.drain_commands()).is_empty());
}

#[tokio::test]
async fn a_dropped_complete_future_releases_the_session() {
    let session_uuid = uuid::Uuid::new_v4();
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), open_session_history(session_uuid));
    let session = ctx
        .create_session(SessionOptions::new("gpu-workers"))
        .await
        .unwrap();

    let result =
        tokio::time::timeout(std::time::Duration::from_millis(20), session.complete()).await;
    assert!(result.is_err(), "complete() must still be waiting");

    let commands = ctx.drain_commands();
    assert_eq!(drop_releases(&commands).len(), 1);
}

#[tokio::test]
async fn a_suspending_cycle_issues_no_drop_release() {
    let session_uuid = uuid::Uuid::new_v4();
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), open_session_history(session_uuid));
    let session = ctx
        .create_session(SessionOptions::new("gpu-workers"))
        .await
        .unwrap();

    ctx.set_suspending(true);
    drop(session);

    assert!(drop_releases(&ctx.drain_commands()).is_empty());
}

#[tokio::test]
async fn a_panic_that_unwinds_a_session_issues_no_drop_release() {
    let session_uuid = uuid::Uuid::new_v4();
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), open_session_history(session_uuid));
    let session = ctx
        .create_session(SessionOptions::new("gpu-workers"))
        .await
        .unwrap();

    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _held = session;
        panic!("workflow panic");
    }));

    assert!(unwound.is_err());
    assert!(drop_releases(&ctx.drain_commands()).is_empty());
}

#[tokio::test]
async fn a_dropped_complete_future_after_its_release_was_scheduled_still_releases() {
    let session_uuid = uuid::Uuid::new_v4();
    let release_id = ActivityExecId::new();
    let mut events = open_session_history(session_uuid);
    events.push(WorkflowEvent::ActivityScheduled {
        activity_id: release_id,
        name: SESSION_RELEASE_ACTIVITY_NAME.to_string(),
        input: Value::from(session_uuid.to_string()),
        queue: "gpu-workers".to_string(),
        result_cap: None,
    });
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let session = ctx
        .create_session(SessionOptions::new("gpu-workers"))
        .await
        .unwrap();

    let result =
        tokio::time::timeout(std::time::Duration::from_millis(20), session.complete()).await;
    assert!(result.is_err(), "the release has no result yet");

    // The host handler is idempotent, so a second release is safe.
    assert_eq!(drop_releases(&ctx.drain_commands()).len(), 1);
}

#[tokio::test]
async fn the_drop_release_is_a_reserved_name() {
    assert!(is_reserved_session_activity_name(
        SESSION_DROP_RELEASE_ACTIVITY_NAME
    ));
}

#[tokio::test]
async fn a_recorded_drop_release_is_not_issued_again() {
    let session_uuid = uuid::Uuid::new_v4();
    let release_id = ActivityExecId::new();
    let mut events = open_session_history(session_uuid);
    events.push(WorkflowEvent::ActivityScheduled {
        activity_id: release_id,
        name: SESSION_DROP_RELEASE_ACTIVITY_NAME.to_string(),
        input: Value::from(session_uuid.to_string()),
        queue: "gpu-workers".to_string(),
        result_cap: None,
    });
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let session = ctx
        .create_session(SessionOptions::new("gpu-workers"))
        .await
        .unwrap();

    drop(session);

    assert!(drop_releases(&ctx.drain_commands()).is_empty());
}

#[tokio::test]
async fn create_session_checks_cancellation_before_dispatch() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::WorkflowCancelled {
            reason: "operator cancel".into(),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    let result = ctx.create_session(SessionOptions::new("default")).await;
    assert!(matches!(result, Err(HarvestError::Cancelled(_))));
    // Cancellation must be checked before any command is pushed.
    assert!(ctx.drain_commands().is_empty());
}

// ── Saga compensation observability (issue #801) ─────────────────────

/// Test double counting the two saga counters and capturing their labels.
#[derive(Default)]
struct SagaMetricCounter {
    compensated: std::sync::Mutex<Vec<(String, String)>>,
    failed: std::sync::Mutex<Vec<(String, String)>>,
}

impl crate::telemetry::MetricsRecorder for SagaMetricCounter {
    fn record_saga_compensated(&self, workflow_name: &str, queue: &str) {
        self.compensated
            .lock()
            .unwrap()
            .push((workflow_name.to_owned(), queue.to_owned()));
    }

    fn record_saga_compensation_failed(&self, workflow_name: &str, queue: &str) {
        self.failed
            .lock()
            .unwrap()
            .push((workflow_name.to_owned(), queue.to_owned()));
    }
}

fn started_history() -> Vec<WorkflowEvent> {
    vec![WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }]
}

#[test]
fn observe_saga_unwind_start_emits_once_live_then_never_on_replay() {
    // Cycle 1 — live frontier: exactly one emission plus a durable
    // RecordMarker command in the same batch as the unwind's dispatch.
    let recorder = std::sync::Arc::new(SagaMetricCounter::default());
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), started_history())
        .with_metrics(recorder.clone());
    let obs = ctx.observe_saga_unwind_start(3);
    assert_eq!(obs.seq, 1);
    assert!(obs.counted, "a live-frontier unwind is counted");
    assert_eq!(recorder.compensated.lock().unwrap().len(), 1);
    let commands = ctx.drain_commands();
    assert_eq!(commands.len(), 1);
    match &commands[0] {
        WorkflowCommand::RecordMarker { name, details } => {
            assert_eq!(name, "saga_compensated:1");
            assert_eq!(*details, Value::from(3u64));
        }
        other => panic!("expected RecordMarker, got {other:?}"),
    }

    // Cycle 2: replay with the marker in history, because the worker
    // persisted the batch of cycle 1. The same recorder sees no new sample
    // and no new marker command.
    let mut history = started_history();
    history.push(WorkflowEvent::MarkerRecorded {
        name: "saga_compensated:1".into(),
        details: Value::from(3u64),
    });
    let ctx2 =
        WorkflowContext::for_replay(ExecutionId::new(), history).with_metrics(recorder.clone());
    let obs2 = ctx2.observe_saga_unwind_start(3);
    assert_eq!(obs2.seq, 1, "seq allocation is deterministic per call site");
    assert!(obs2.counted, "a replayed recorded unwind is still counted");
    assert_eq!(
        recorder.compensated.lock().unwrap().len(),
        1,
        "a replayed unwind must not re-emit the counter"
    );
    assert!(ctx2.drain_commands().is_empty());
}

#[test]
fn observe_saga_unwind_failed_emits_once_live_then_never_on_replay() {
    let recorder = std::sync::Arc::new(SagaMetricCounter::default());
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), started_history())
        .with_metrics(recorder.clone());
    let obs = ctx.observe_saga_unwind_start(2);
    ctx.observe_saga_unwind_failed(obs, 1);
    assert_eq!(recorder.failed.lock().unwrap().len(), 1);
    let commands = ctx.drain_commands();
    assert_eq!(commands.len(), 2);
    match &commands[1] {
        WorkflowCommand::RecordMarker { name, details } => {
            assert_eq!(name, "saga_compensation_failed:1");
            assert_eq!(*details, Value::from(1u64));
        }
        other => panic!("expected RecordMarker, got {other:?}"),
    }

    // Replay with both markers recorded — no new samples.
    let mut history = started_history();
    history.push(WorkflowEvent::MarkerRecorded {
        name: "saga_compensated:1".into(),
        details: Value::from(2u64),
    });
    history.push(WorkflowEvent::MarkerRecorded {
        name: "saga_compensation_failed:1".into(),
        details: Value::from(1u64),
    });
    let ctx2 =
        WorkflowContext::for_replay(ExecutionId::new(), history).with_metrics(recorder.clone());
    let obs2 = ctx2.observe_saga_unwind_start(2);
    ctx2.observe_saga_unwind_failed(obs2, 1);
    assert_eq!(recorder.compensated.lock().unwrap().len(), 1);
    assert_eq!(recorder.failed.lock().unwrap().len(), 1);
    assert!(ctx2.drain_commands().is_empty());
}

#[test]
fn observe_saga_unwind_uses_workflow_and_queue_labels() {
    let recorder = std::sync::Arc::new(SagaMetricCounter::default());
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), started_history())
        .with_workflow_name("book_trip")
        .with_queue_name("payments")
        .with_metrics(recorder.clone());
    let obs = ctx.observe_saga_unwind_start(1);
    ctx.observe_saga_unwind_failed(obs, 1);
    assert_eq!(
        recorder.compensated.lock().unwrap().as_slice(),
        &[("book_trip".to_owned(), "payments".to_owned())]
    );
    assert_eq!(
        recorder.failed.lock().unwrap().as_slice(),
        &[("book_trip".to_owned(), "payments".to_owned())]
    );
}

#[test]
fn observe_saga_unwind_failed_records_past_a_drained_trailing_signal_when_counted() {
    // A counted unwind can observe its failure with a trailing un-awaited
    // signal at the cursor. It must still record and emit. The failure
    // marker lands past the drained signal.
    let mut history = started_history();
    history.push(WorkflowEvent::MarkerRecorded {
        name: "saga_compensated:1".into(),
        details: Value::from(1u64),
    });
    history.push(WorkflowEvent::SignalReceived {
        signal_name: "dup_cancel".into(),
        payload: Value::Null,
    });

    let recorder = std::sync::Arc::new(SagaMetricCounter::default());
    let ctx =
        WorkflowContext::for_replay(ExecutionId::new(), history).with_metrics(recorder.clone());
    let obs = ctx.observe_saga_unwind_start(1);
    assert!(
        obs.counted,
        "the recorded marker means the unwind is counted"
    );
    ctx.observe_saga_unwind_failed(obs, 1);
    assert_eq!(
        recorder.failed.lock().unwrap().len(),
        1,
        "a trailing un-awaited signal must not suppress the failure counter"
    );
    let commands = ctx.drain_commands();
    assert_eq!(commands.len(), 1);
    match &commands[0] {
        WorkflowCommand::RecordMarker { name, .. } => {
            assert_eq!(name, "saga_compensation_failed:1");
        }
        other => panic!("expected RecordMarker, got {other:?}"),
    }
}

#[test]
fn observe_saga_unwind_failed_follows_an_uncounted_unwind() {
    // The signal-with-start shape. The unwind starts at a drained-signal
    // frontier and is conservatively uncounted. Its failure must follow
    // that disposition: never failed=1 with compensated=0, never an
    // asymmetric marker set.
    let mut history = started_history();
    history.push(WorkflowEvent::SignalReceived {
        signal_name: "kick".into(),
        payload: Value::Null,
    });

    let recorder = std::sync::Arc::new(SagaMetricCounter::default());
    let ctx =
        WorkflowContext::for_replay(ExecutionId::new(), history).with_metrics(recorder.clone());
    let obs = ctx.observe_saga_unwind_start(1);
    assert!(
        !obs.counted,
        "a drained-signal-frontier unwind is uncounted"
    );
    ctx.observe_saga_unwind_failed(obs, 1);
    assert_eq!(recorder.compensated.lock().unwrap().len(), 0);
    assert_eq!(
        recorder.failed.lock().unwrap().len(),
        0,
        "an uncounted unwind's failure stays uncounted"
    );
    assert!(ctx.drain_commands().is_empty());
}

#[test]
fn observe_saga_unwind_counts_the_cancel_and_compensate_frontier() {
    // The cancel-and-compensate pattern. WorkflowCancelled has no
    // workflow-command counterpart and never leaves the cursor. So the
    // unwind of a freshly-cancelled run must still count. The docs rely on
    // this claim for in-Saga emission.
    let mut history = started_history();
    history.push(WorkflowEvent::WorkflowCancelled {
        reason: "operator shutdown".into(),
    });

    let recorder = std::sync::Arc::new(SagaMetricCounter::default());
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), history.clone())
        .with_metrics(recorder.clone());
    let obs = ctx.observe_saga_unwind_start(2);
    assert!(obs.counted);
    assert_eq!(recorder.compensated.lock().unwrap().len(), 1);
    let commands = ctx.drain_commands();
    assert_eq!(commands.len(), 1);

    // Next cycle: the marker persisted after the cancellation event —
    // found out-of-order, no re-emit.
    history.push(WorkflowEvent::MarkerRecorded {
        name: "saga_compensated:1".into(),
        details: Value::from(2u64),
    });
    let ctx2 =
        WorkflowContext::for_replay(ExecutionId::new(), history).with_metrics(recorder.clone());
    let obs2 = ctx2.observe_saga_unwind_start(2);
    assert!(obs2.counted);
    assert_eq!(
        recorder.compensated.lock().unwrap().len(),
        1,
        "the cancel-frontier unwind must not re-emit once its marker is recorded"
    );
    assert!(ctx2.drain_commands().is_empty());
}

#[test]
fn observe_saga_unwind_is_silent_in_a_strict_replay_probe_at_the_cancel_frontier() {
    // PR #973: a pre-#801 cancelled history ends in a marker-less
    // `WorkflowCancelled`. In the ENGINE that shape is the live
    // cancel-and-compensate cycle and must count, as the previous test
    // shows. In a `WorkflowReplayer` probe (strict/canary), the same shape
    // is a pure read of an old terminal run and must stay silent. It adds
    // no retroactive count and no fresh marker command mid-replay.
    let mut history = started_history();
    history.push(WorkflowEvent::WorkflowCancelled {
        reason: "operator shutdown".into(),
    });

    let recorder = std::sync::Arc::new(SagaMetricCounter::default());
    let ctx = WorkflowContext::for_replay_strict(ExecutionId::new(), history)
        .with_metrics(recorder.clone());
    let obs = ctx.observe_saga_unwind_start(2);
    assert!(
        !obs.counted,
        "a replay probe must never count a marker-less frontier"
    );
    ctx.observe_saga_unwind_failed(obs, 1);
    assert_eq!(recorder.compensated.lock().unwrap().len(), 0);
    assert_eq!(recorder.failed.lock().unwrap().len(), 0);
    assert!(
        ctx.drain_commands().is_empty(),
        "a replay probe must never push fresh marker commands"
    );
}

#[test]
fn observe_saga_unwind_probe_still_reads_recorded_markers_as_counted() {
    // The probe gate must not disturb the recorded arm. A strict probe
    // still reads a marker-bearing history as `counted`, but emits and
    // pushes nothing. So the coupling logic of the failed counter sees
    // the disposition that the engine saw.
    let mut history = started_history();
    history.push(WorkflowEvent::WorkflowCancelled {
        reason: "operator shutdown".into(),
    });
    history.push(WorkflowEvent::MarkerRecorded {
        name: "saga_compensated:1".into(),
        details: Value::from(2u64),
    });

    let recorder = std::sync::Arc::new(SagaMetricCounter::default());
    let ctx = WorkflowContext::for_replay_strict(ExecutionId::new(), history)
        .with_metrics(recorder.clone());
    let obs = ctx.observe_saga_unwind_start(2);
    assert!(obs.counted, "a recorded marker is counted even in a probe");
    assert_eq!(recorder.compensated.lock().unwrap().len(), 0);
    assert!(ctx.drain_commands().is_empty());
}

// ── unhandled_signals (issue #684) ────────────────────────────────────
//
// The terminal arms of the executor read this map and carry it on the
// WorkflowOutcome. The WORKER emits harvest.signal.unhandled from it, so
// it inherits the suppression discipline of #519. These tests check that
// the pure reader reflects the consumed-set of the driven matcher.

fn started_then_signal(signal: &str) -> Vec<WorkflowEvent> {
    vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::SignalReceived {
            signal_name: signal.into(),
            payload: Value::Null,
        },
    ]
}

#[test]
fn unhandled_signals_reports_an_undrained_signal_by_name() {
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), started_then_signal("approve"));
    let by_name = ctx.unhandled_signals();
    assert_eq!(by_name.get("approve"), Some(&1));
    assert_eq!(by_name.len(), 1);
}

#[tokio::test]
async fn unhandled_signals_is_empty_when_signal_is_consumed() {
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), started_then_signal("go"));
    // Consume the signal exactly as a workflow body would.
    let _ = ctx.wait_for_signal("go").await.expect("signal present");
    assert!(
        ctx.unhandled_signals().is_empty(),
        "a consumed signal must not be reported as unhandled"
    );
}

// ── Run metadata: ctx.info() (issue #698) ──────────────────────────────

/// AC1 + AC4 (core): `info()` returns the documented fields for a bare
/// `new_test()` context, and the returned `execution_id` string equals the
/// context's own `execution_id()`.
#[test]
fn info_reports_all_fields_for_new_test_context() {
    let ctx = WorkflowContext::new_test();
    let info = ctx.info();

    assert_eq!(info.execution_id, ctx.execution_id());
    assert_eq!(info.workflow_id, ""); // empty for a bare test context
    assert_eq!(info.workflow_type, "");
    assert_eq!(info.start_time, ctx.start_time());
    assert_eq!(info.history_event_count, 0);
    assert!(!info.is_replaying);
    assert_eq!(info.parent_execution_id, None);
}

/// AC1: `info()` on a query/update throwaway `new_for_handler` context does
/// not panic and reports empty ids / no parent (graceful).
#[test]
fn info_is_graceful_for_new_for_handler_context() {
    let exec_id = ExecutionId::new();
    let ctx =
        WorkflowContext::new_for_handler(exec_id, Timestamp::now(), None, empty_shared_state());
    let info = ctx.info();
    assert_eq!(info.execution_id, exec_id);
    assert_eq!(info.workflow_id, "");
    assert_eq!(info.workflow_type, "");
    assert_eq!(info.parent_execution_id, None);
}

/// AC3 (`start_time` trap): `start_time()` / `info().start_time` returns the
/// RAW frozen `WorkflowStarted` timestamp, not the advancing virtual clock.
#[test]
fn start_time_returns_raw_frozen_start_not_virtual_clock() {
    let frozen = "2026-06-15T07:07:04Z".parse::<Timestamp>().unwrap();
    let events = vec![WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: frozen,
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);
    assert_eq!(ctx.start_time(), frozen);
    assert_eq!(ctx.info().start_time, frozen);
}

/// AC3 (`start_time` trap, advancing clock): advancing the virtual timer clock
/// (`ctx.now()` moves) must NOT change `info().start_time` / `start_time()`.
///
/// A recorded `TimerFired` replayed through `ctx.timer(...)` GENUINELY
/// advances the clock (`advance_timer_clock` on a `Matched` fire).
/// `start_timer(...)` alone does NOT move the clock. That made an earlier
/// version of this test vacuous. The mutation
/// `info.start_time = self.now()` survived, because
/// `now() == start_time()`. The guard assertion establishes the
/// divergence before it checks that `start_time` is immune.
#[cfg(any(test, feature = "testing"))]
#[tokio::test]
async fn info_start_time_is_immune_to_advancing_virtual_clock() {
    let frozen = "2026-06-15T07:07:04Z".parse::<Timestamp>().unwrap();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: frozen,
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        timer_started_event("t", 3600),
        WorkflowEvent::TimerFired {
            timer_id: crate::types::TimerId::new("t"),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events).with_advancing_timer_clock();
    // Replay the recorded 1-hour timer fire so the virtual clock genuinely
    // advances by its duration.
    ctx.timer("t", 3600)
        .await
        .expect("recorded timer must replay-match");
    // Guard: if the clock did not advance, this test proves nothing (the
    // mutation `info().start_time = self.now()` would survive).
    assert!(
        ctx.now() > frozen,
        "guard: virtual clock must have advanced — otherwise this test is vacuous"
    );
    // now() moved, but start_time() must stay frozen at the WorkflowStarted ts.
    assert_eq!(ctx.start_time(), frozen, "start_time must stay frozen");
    assert_eq!(ctx.info().start_time, frozen);
}

/// AC2: a threaded parent is reported; the default is `None` ("no parent");
/// and the parent is replay-stable across two rebuilds of the same fixture.
#[test]
fn info_reports_configured_parent_execution_id() {
    let parent = ExecutionId::new();
    let ctx = WorkflowContext::new_test().with_parent_execution_id(Some(parent));
    assert_eq!(ctx.info().parent_execution_id, Some(parent));
    assert_eq!(ctx.parent_execution_id(), Some(parent));

    // Default is None.
    let orphan = WorkflowContext::new_test();
    assert_eq!(orphan.info().parent_execution_id, None);
    assert_eq!(orphan.parent_execution_id(), None);
}

/// Issue #2082: the default start provenance is unknown and has no predecessor.
#[test]
fn info_start_provenance_defaults_to_unknown() {
    let info = WorkflowContext::new_test().info();
    assert_eq!(info.start_source, StartSource::Unknown);
    assert_eq!(info.continued_from, None);
}

/// Issue #2082: a threaded provenance shows in `info()` and the accessors.
/// Two contexts built from the same input report the same provenance.
#[test]
fn info_reports_configured_start_provenance() {
    let predecessor = ExecutionId::new();
    let provenance = StartProvenance::continued_from(predecessor);
    let build = || WorkflowContext::new_test().with_start_provenance(provenance);
    let ctx = build();
    assert_eq!(ctx.info().start_source, StartSource::ContinueAsNew);
    assert_eq!(ctx.info().continued_from, Some(predecessor));
    assert_eq!(ctx.start_source(), StartSource::ContinueAsNew);
    assert_eq!(ctx.continued_from(), Some(predecessor));
    let again = build().info();
    assert_eq!(again.start_source, ctx.info().start_source);
    assert_eq!(again.continued_from, ctx.info().continued_from);
}

/// AC5/AC6 (zero footprint): calling `info()` emits no commands and leaves
/// the event history unchanged — the same leave-no-trace property as queries.
#[test]
fn info_emits_no_commands_and_no_events() {
    let ctx = WorkflowContext::new_test();
    let before = ctx.history_event_count();
    let _ = ctx.info();
    let _ = ctx.info();
    let cmds = ctx.drain_commands();
    assert!(cmds.is_empty(), "info() must not emit any commands");
    assert_eq!(
        ctx.history_event_count(),
        before,
        "info() must not append events"
    );
}

/// AC5 (zero footprint, hardening): `info()` must NOT dispatch a
/// registered push signal handler (issue #546) nor claim a reachable
/// `SignalReceived`. Before the non-pumping read path, `info()` routed
/// through `history_event_count()` → `match_history()` →
/// `pump_signal_handlers()`. So a read-only `info()` fired the handler and
/// consumed the signal. That mutated handler-captured state and control
/// flow. The `info_emits_no_commands_and_no_events` test used a context
/// with NO handlers, so it passed vacuously.
#[test]
fn info_does_not_pump_signal_handlers_or_claim_signals() {
    let events = vec![
        started_event(),
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!({"reason": "user_requested"}),
        },
    ];
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), events);

    let fired: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(vec![]));
    let fired_clone = fired.clone();
    ctx.register_signal_handler_raw("cancel", move |payload: Value| {
        fired_clone.lock().unwrap().push(payload);
    });

    // Read-only snapshot: must not fire the handler.
    let _ = ctx.info();
    let _ = ctx.info();
    assert!(
        fired.lock().unwrap().is_empty(),
        "info() must not dispatch a registered signal handler"
    );

    // The signal must still be reachable. A later flush, the trigger that
    // every other history-consulting call provides, delivers it exactly
    // once. So info() did not consume or claim it.
    ctx.flush_pending_signal_handlers();
    assert_eq!(
        *fired.lock().unwrap(),
        vec![serde_json::json!({"reason": "user_requested"})],
        "info() must not consume the signal — it stays claimable for a later dispatch"
    );
}

/// AC4: the `execution_id` a workflow reads via `info()` is exactly the
/// string the management API `{exec_id}` path key uses, round-tripping
/// through `ExecutionId`'s `FromStr`.
#[test]
fn info_execution_id_string_round_trips_to_the_same_id() {
    let exec_id = ExecutionId::new();
    let ctx = WorkflowContext::for_replay(exec_id, vec![started_event()]);
    let info = ctx.info();
    assert_eq!(info.execution_id.to_string(), exec_id.to_string());
    let parsed: ExecutionId = info
        .execution_id
        .to_string()
        .parse()
        .expect("execution id string must parse back");
    assert_eq!(parsed, exec_id);
}

/// AC3 + Success Metric: rebuilding the context N = 1,000 times from ONE
/// fixture with identical threaded metadata yields byte-identical `info()`
/// every time (0 divergences).
#[test]
fn info_is_replay_deterministic_across_1000_rebuilds() {
    let exec_id = ExecutionId::new();
    let parent = ExecutionId::new();
    let frozen = "2026-06-15T07:07:04Z".parse::<Timestamp>().unwrap();
    let fixture = vec![
        WorkflowEvent::WorkflowStarted {
            input: serde_json::json!({"cart": "cart-42"}),
            timestamp: frozen,
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        timer_started_event("t", 1),
        WorkflowEvent::TimerFired {
            timer_id: crate::types::TimerId::new("t"),
        },
    ];

    // A freshly-loaded replay context with unconsumed recorded history is
    // replaying. Assert the `true` case, because every other info() test
    // asserts `is_replaying == false`. `info()` reports it without
    // consuming the history.
    assert!(
        WorkflowContext::for_replay(exec_id, fixture.clone())
            .info()
            .is_replaying,
        "a fresh replay context with unconsumed history must report is_replaying = true"
    );

    let build = || {
        WorkflowContext::for_replay(exec_id, fixture.clone())
            .with_workflow_name("checkout")
            .with_workflow_id("cart-42")
            .with_parent_execution_id(Some(parent))
            .info()
    };

    let baseline = build();
    for _ in 0..1000 {
        assert_eq!(build(), baseline, "info() must be replay-deterministic");
    }
    // Sanity: the fixture-derived fields are what we threaded.
    assert_eq!(baseline.execution_id, exec_id);
    assert_eq!(baseline.workflow_id, "cart-42");
    assert_eq!(baseline.workflow_type, "checkout");
    assert_eq!(baseline.start_time, frozen);
    // `history_event_count` is the matcher's CONSUMED cursor position, not the
    // loaded total. At construction, `for_replay` moves the cursor past the
    // leading `WorkflowStarted` lifecycle event. So a fresh replay context
    // is at position 1 before the workflow consumes any command event,
    // whatever the loaded history length.
    // `info_history_event_count_is_consumed_position_replay_stable` guards
    // replay-stability across histories of different sizes.
    assert_eq!(
        baseline.history_event_count, 1,
        "history_event_count is the consumed cursor position (1 after WorkflowStarted)"
    );
    assert_eq!(baseline.parent_execution_id, Some(parent));
}

/// AC3 (replay-stability): `info().history_event_count` is the CONSUMED
/// cursor position of the matcher, NOT the total loaded history length.
/// The total grows across workflow tasks. A run replayed on task 2 loads a
/// larger history than it did live on task 1. With the total, `info()`
/// would return different values live and on replay at one code position.
/// That is a false non-determinism. This is the decisive repro. Two
/// contexts for the SAME execution at the SAME cursor position must
/// report EQUAL `history_event_count`. One loads a short history, and one
/// loads a longer one.
#[cfg(any(test, feature = "testing"))]
#[tokio::test]
async fn info_history_event_count_is_consumed_position_replay_stable() {
    let exec_id = ExecutionId::new();
    let activity_id = ActivityExecId::new();
    let started = WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    };
    let sched = WorkflowEvent::ActivityScheduled {
        activity_id,
        name: "step".into(),
        input: Value::Null,
        queue: "default".into(),
        result_cap: None,
    };
    let completed = WorkflowEvent::ActivityCompleted {
        activity_id,
        output: serde_json::json!("done"),
    };

    // Task 1 ("live"): minimal history — just the started event and the
    // in-flight activity scheduled/completed pair the workflow consumes.
    let short = vec![started.clone(), sched.clone(), completed.clone()];
    // Task 2 ("replay"): the SAME prefix plus a larger tail (a second
    // scheduled activity not yet consumed) — the growing-history case.
    let activity_id2 = ActivityExecId::new();
    let long = vec![
        started,
        sched,
        completed,
        WorkflowEvent::ActivityScheduled {
            activity_id: activity_id2,
            name: "step2".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
    ];

    let ctx_short = WorkflowContext::for_replay(exec_id, short);
    let ctx_long = WorkflowContext::for_replay(exec_id, long);

    // Drive BOTH to the identical cursor position: replay the single "step"
    // activity, advancing the cursor past WorkflowStarted + the activity pair.
    ctx_short
        .execute_activity_raw("step", Value::Null, "default")
        .await
        .expect("short replay must match");
    ctx_long
        .execute_activity_raw("step", Value::Null, "default")
        .await
        .expect("long replay must match");

    let short_count = ctx_short.info().history_event_count;
    let long_count = ctx_long.info().history_event_count;
    assert_eq!(
        short_count, long_count,
        "history_event_count must be the consumed cursor position, equal at the \
             same code point regardless of total loaded history length"
    );
    // And it must be the consumed position, not the total: > 0 (some history
    // consumed) and < the long history's total length (4).
    assert!(
        short_count > 0,
        "expected a non-zero consumed position after replaying one activity, got {short_count}"
    );
    assert!(
        long_count < 4,
        "consumed position ({long_count}) must be below the long history total (4), \
             i.e. the total was not reported"
    );
}

/// `WorkflowExecutionInfo` derives `Clone`/`PartialEq` so tests and author
/// code can compare and stash it.
#[test]
fn workflow_execution_info_is_clone_and_eq() {
    let ctx = WorkflowContext::new_test();
    let info = ctx.info();
    let cloned = info.clone();
    assert_eq!(info, cloned);
}

// ── Agent reversibility counters (issue #3009) ────────────────────

/// Collects each agent reversibility sample as `(kind, count)`.
#[derive(Default)]
struct RevSamples(std::sync::Mutex<Vec<(String, u64)>>);

impl crate::telemetry::MetricsRecorder for RevSamples {
    fn record_agent_reversibility_event(&self, _mode: &str, kind: &str, count: u64) {
        self.0
            .lock()
            .expect("samples lock")
            .push((kind.to_owned(), count));
    }
}

impl RevSamples {
    fn take(&self) -> Vec<(String, u64)> {
        std::mem::take(&mut *self.0.lock().expect("samples lock"))
    }
}

#[test]
fn agent_reversibility_metrics_are_suppressed_during_replay() {
    let started = WorkflowEvent::workflow_started(serde_json::json!(null), Timestamp::now());
    let side_effect = WorkflowEvent::SideEffectRecorded {
        kind: crate::event::SideEffectKind::Uuid,
        name: None,
        value: serde_json::json!("00000000-0000-7000-8000-000000000000"),
    };
    let samples = std::sync::Arc::new(RevSamples::default());
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), vec![started, side_effect])
        .with_metrics(samples.clone());
    let replayed = ctx.agent_reversibility_metrics();
    assert!(!replayed.is_live());
    replayed.event("shadow", "start", 1);
    assert_eq!(samples.take(), Vec::new(), "a replay sends nothing");

    let _ = ctx.new_uuid();
    let live = ctx.agent_reversibility_metrics();
    assert!(live.is_live());
    live.event("shadow", "start", 1);
    live.event("shadow", "unit_opened", 0);
    assert_eq!(
        samples.take(),
        vec![("start".to_owned(), 1)],
        "the frontier sends each non-zero count once"
    );
}

#[test]
fn agent_reversibility_metrics_are_live_when_a_buffered_signal_waits_at_the_cursor() {
    // A durable agent ends an op while its next op signal waits in
    // history. `ctx.metrics()` reads that as replay. The durable gate
    // does not, so the op-end emit is kept.
    let started = WorkflowEvent::workflow_started(serde_json::json!(null), Timestamp::now());
    let signal = WorkflowEvent::SignalReceived {
        signal_name: "harvest.entity.op".to_string(),
        payload: serde_json::json!({}),
    };
    let samples = std::sync::Arc::new(RevSamples::default());
    let ctx = WorkflowContext::for_replay(ExecutionId::new(), vec![started, signal])
        .with_metrics(samples.clone());
    assert!(ctx.is_replaying(), "the raw check sees the signal");
    let before = ctx.is_replaying();
    ctx.agent_reversibility_metrics()
        .event("shadow", "start", 2);
    assert_eq!(samples.take(), vec![("start".to_owned(), 2)]);
    assert_eq!(ctx.is_replaying(), before, "the gate moves no cursor");
}

#[test]
fn agent_reversibility_metrics_with_telemetry_off_are_not_live() {
    let ctx = WorkflowContext::new_test();
    assert!(!ctx.agent_reversibility_metrics().is_live());
}

#[test]
fn earlier_starts_is_attempt_minus_one_when_no_backend_counts() {
    assert_eq!(ActivityContext::new_test().earlier_starts(), 0);
    let retry = ActivityContext::new_test().with_attempt(3);
    assert_eq!(retry.earlier_starts(), 2);
}

#[test]
fn earlier_starts_takes_a_larger_backend_count() {
    // A redriven row is at attempt 1, and its history holds two starts.
    let redriven = ActivityContext::new_test()
        .with_attempt(1)
        .with_earlier_starts(2);
    assert_eq!(redriven.earlier_starts(), 2);
}

#[test]
fn earlier_starts_never_reports_fewer_than_attempt_minus_one() {
    // A by-id start counts no events, so the attempt sets the floor.
    let reclaimed = ActivityContext::new_test()
        .with_attempt(4)
        .with_earlier_starts(0);
    assert_eq!(reclaimed.earlier_starts(), 3);
    let first = ActivityContext::new_test()
        .with_attempt(0)
        .with_earlier_starts(0);
    assert_eq!(first.earlier_starts(), 0);
}

/// Issue #3235: a DAG node name `<activity>@<id>` reads the input cap
/// override of its activity. An unrelated name keeps the global cap.
#[test]
fn a_dag_node_name_reads_the_input_cap_override_of_its_activity() {
    let ctx = WorkflowContext::new_test().with_activity_input_override("proxy", 4096);
    assert_eq!(ctx.activity_input_override("proxy"), Some(4096));
    assert_eq!(ctx.activity_input_override("proxy@list"), Some(4096));
    assert_eq!(ctx.activity_input_override("proxy_more@list"), None);
    assert_eq!(ctx.activity_input_override("other"), None);
}
