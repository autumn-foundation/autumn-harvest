//! Unit tests of the replay matcher.

use super::external_stash::{StashedAwaitTerminal, StashedCancelTerminal};
use super::*;
use crate::error::TimeoutType;
use crate::event::SideEffectKind;
use crate::types::{
    ActivityExecId, ExecutionId, ExternalActivityToken, ExternalAwaitId, ExternalCancelId,
    ExternalSignalId, ParentClosePolicy, TimerId, WorkerId,
};
use jiff::Timestamp;

fn update_done(update_id: UpdateId, n: u64) -> WorkflowEvent {
    WorkflowEvent::UpdateCompleted {
        update_id,
        output: serde_json::json!(n),
    }
}

/// the index answers like a scan, before and after it builds.
#[test]
fn match_update_indexed_lookup_equals_the_scan() {
    let ids: Vec<UpdateId> = (0..8).map(|_| UpdateId::new()).collect();
    let failed = ids[3];
    let mut events: Vec<WorkflowEvent> = ids
        .iter()
        .enumerate()
        .map(|(n, id)| update_done(*id, n as u64))
        .collect();
    events[3] = WorkflowEvent::UpdateFailed {
        update_id: failed,
        error: "boom".into(),
    };
    // A second result for the first update must lose to the first one.
    events.push(update_done(ids[0], 99));
    let matcher = HistoryMatcher::new(events);
    for _ in 0..4 {
        for (n, id) in ids.iter().enumerate() {
            match matcher.match_update(*id) {
                HistoryMatch::Matched { output } => {
                    assert_eq!(output, serde_json::json!(n as u64));
                }
                HistoryMatch::Failed { error, .. } => {
                    assert_eq!((n, error.as_str()), (3, "boom"));
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        assert!(matches!(
            matcher.match_update(UpdateId::new()),
            HistoryMatch::NoMatch
        ));
    }
}

/// an appended result and a cut view stay visible and hidden.
#[test]
fn match_update_index_follows_append_and_cut() {
    let (first, second) = (UpdateId::new(), UpdateId::new());
    let mut matcher = HistoryMatcher::new(vec![update_done(first, 1)]);
    for _ in 0..3 {
        assert!(matches!(
            matcher.match_update(first),
            HistoryMatch::Matched { .. }
        ));
    }
    assert!(matches!(
        matcher.match_update(second),
        HistoryMatch::NoMatch
    ));
    matcher.append_consumed(&[update_done(second, 2)]);
    assert!(matches!(
        matcher.match_update(second),
        HistoryMatch::Matched { .. }
    ));
    let cut = matcher.cut_view(1).expect("the cut hides an event");
    assert!(matches!(
        matcher.match_update(second),
        HistoryMatch::NoMatch
    ));
    assert!(matches!(
        matcher.match_update(first),
        HistoryMatch::Matched { .. }
    ));
    matcher.restore_view(cut);
    assert!(matches!(
        matcher.match_update(second),
        HistoryMatch::Matched { .. }
    ));
}

/// Helper: build a minimal activity lifecycle (Scheduled -> Completed).
fn activity_completed_events(name: &str, output: Value) -> (ActivityExecId, Vec<WorkflowEvent>) {
    let id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id: id,
            name: name.into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output,
        },
    ];
    (id, events)
}

/// Helper: build an activity lifecycle with failure.
fn activity_failed_events(
    name: &str,
    error: &str,
    attempt: u32,
) -> (ActivityExecId, Vec<WorkflowEvent>) {
    let id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id: id,
            name: name.into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityFailed {
            activity_id: id,
            error: error.into(),
            attempt,
            error_type: "Error".into(),
            non_retryable: false,
            details: None,
        },
    ];
    (id, events)
}

#[test]
fn matcher_replays_completed_activity() {
    let output = serde_json::json!({"email_id": "msg-001"});
    let (_id, events) = activity_completed_events("send_email", output.clone());

    let mut matcher = HistoryMatcher::new(events);
    assert!(matcher.is_replaying());
    assert_eq!(matcher.position(), 0);

    let result = matcher.match_activity("send_email");
    assert_eq!(result, HistoryMatch::Matched { output });
    assert_eq!(matcher.position(), 2);
    assert!(!matcher.is_replaying());
}

/// The stored form of each event. `WorkflowEvent` has no `PartialEq`.
fn stored_form(events: &[WorkflowEvent]) -> Vec<Value> {
    events
        .iter()
        .map(|event| serde_json::to_value(event).expect("an event serializes"))
        .collect()
}

/// A lent matcher gives the workflow the recorded output and keeps the
/// event whole. The caller then gets back the history that it lent.
#[test]
fn a_lent_matcher_returns_its_events_unchanged() {
    let output = serde_json::json!({"email_id": "msg-001", "tags": ["a", "b"]});
    let (_id, events) = activity_completed_events("send_email", output.clone());
    let lent = stored_form(&events);

    let mut matcher = HistoryMatcher::new(events);
    matcher.lend_events();
    let result = matcher.match_activity("send_email");

    assert_eq!(result, HistoryMatch::Matched { output });
    let returned = matcher.reclaim_events().expect("the events come back");
    assert_eq!(stored_form(&returned), lent);
    assert!(matcher.reclaim_events().is_none(), "only once");
}

/// A matcher that owns its events moves the output out, and gives no
/// event back. This is the path of every other caller.
#[test]
fn an_owned_matcher_moves_the_output_and_returns_nothing() {
    let output = serde_json::json!({"email_id": "msg-001"});
    let (_id, events) = activity_completed_events("send_email", output.clone());

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_activity("send_email");

    assert_eq!(result, HistoryMatch::Matched { output });
    assert!(matches!(
        &matcher.events[1],
        WorkflowEvent::ActivityCompleted { output, .. } if output.is_null()
    ));
    assert!(matcher.reclaim_events().is_none());
}

/// A view cut hides a tail of the lent events. The matcher gives them
/// back only when the cut is closed again.
#[test]
fn a_lent_matcher_returns_nothing_under_an_open_cut() {
    let (_id, events) = activity_completed_events("send_email", Value::Null);
    let lent = stored_form(&events);

    let mut open = HistoryMatcher::new(events.clone());
    open.lend_events();
    let _cut = open.cut_view(1).expect("the cut hides an event");
    assert!(open.reclaim_events().is_none(), "a tail is hidden");

    let mut closed = HistoryMatcher::new(events);
    closed.lend_events();
    let cut = closed.cut_view(1).expect("the cut hides an event");
    closed.restore_view(cut);
    let returned = closed.reclaim_events().expect("the cut is closed");
    assert_eq!(stored_form(&returned), lent);
}

/// A workflow that stays resident keeps its matcher with no events. The
/// driver lends them again for the next drive, with the new events on
/// top, and gets them all back.
#[test]
fn a_released_matcher_takes_its_events_again() {
    let output = serde_json::json!({"email_id": "msg-001"});
    let (_first, events) = activity_completed_events("send_email", output.clone());
    let (second, later) = activity_completed_events("log_email", serde_json::json!("kept"));
    let lent_form = stored_form(&events);

    let mut matcher = HistoryMatcher::new(events);
    matcher.lend_events();
    assert_eq!(
        matcher.match_activity("send_email"),
        HistoryMatch::Matched { output }
    );
    let held = matcher.reclaim_events().expect("the events come back");
    assert!(matcher.events_released());
    assert!(matcher.events.is_empty());
    let position = matcher.position();

    matcher.restore_events(held).expect("the same events fit");
    assert!(!matcher.events_released());
    assert_eq!(matcher.position(), position, "the cursor did not move");
    matcher.append_consumed_owned(later);
    assert_eq!(matcher.position(), 4, "the new events are consumed");

    let returned = matcher.reclaim_events().expect("all events come back");
    assert_eq!(stored_form(&returned[..2]), lent_form);
    assert!(matches!(
        &returned[3],
        WorkflowEvent::ActivityCompleted { activity_id, output }
            if *activity_id == second && output == "kept"
    ));
}

/// A released matcher takes only the events that it gave back. A history
/// of another length, or a matcher that holds its events, refuses.
#[test]
fn restore_refuses_events_that_the_matcher_did_not_release() {
    let (_id, events) = activity_completed_events("send_email", Value::Null);

    let mut owning = HistoryMatcher::new(events.clone());
    assert!(!owning.events_released());
    let refused = owning.restore_events(events.clone()).unwrap_err();
    assert_eq!(refused.len(), events.len(), "the events come back");

    let mut released = HistoryMatcher::new(events);
    released.lend_events();
    let held = released.reclaim_events().expect("the events come back");
    let shorter = held[..1].to_vec();
    assert_eq!(released.restore_events(shorter).unwrap_err().len(), 1);
    assert!(released.events_released(), "a refusal changes nothing");
    released.restore_events(held).expect("the full events fit");
}

/// The loaded bytes of `events`, counted by a fresh matcher.
fn fresh_loaded_bytes(events: &[WorkflowEvent]) -> u64 {
    HistoryMatcher::new(events.to_vec()).loaded_bytes()
}

/// A resident drive counts only the events after its last count. The sum
/// is the count of the whole history (issue #1975).
#[test]
fn a_resident_drive_counts_the_same_loaded_bytes_as_a_cold_one() {
    let (_first, events) = activity_completed_events("send_email", serde_json::json!("a"));
    let (_second, later) = activity_completed_events("log_email", serde_json::json!({"k": "v"}));
    let all: Vec<WorkflowEvent> = events.iter().chain(&later).cloned().collect();

    let mut matcher = HistoryMatcher::new(events.clone());
    matcher.lend_events();
    assert_eq!(matcher.loaded_bytes(), fresh_loaded_bytes(&events));
    let held = matcher.reclaim_events().expect("the events come back");
    matcher.restore_events(held).expect("the same events fit");
    matcher.append_consumed_owned(later);

    assert_eq!(matcher.loaded_bytes(), fresh_loaded_bytes(&all));
    assert_eq!(
        matcher.lent_prefix_bytes.map(|(count, _)| count),
        Some(all.len())
    );
}

/// A matcher that gave its events back reports its kept count, but only
/// for the number of events that came back.
#[test]
fn a_released_matcher_reports_its_kept_count() {
    let (_id, events) = activity_completed_events("send_email", serde_json::json!("a"));
    let mut matcher = HistoryMatcher::new(events.clone());
    matcher.lend_events();
    let bytes = matcher.loaded_bytes();
    assert_eq!(
        matcher.released_prefix_bytes(events.len()),
        None,
        "still held"
    );

    let _held = matcher.reclaim_events().expect("the events come back");

    assert_eq!(
        matcher.released_prefix_bytes(events.len()),
        Some((events.len(), bytes))
    );
    assert_eq!(matcher.released_prefix_bytes(events.len() + 1), None);
    assert_eq!(matcher.released_prefix_bytes(events.len() - 1), None);
}

/// A cold matcher that takes the count of a declined resident counts only
/// the events after it. The sum equals a fresh count of the whole history.
#[test]
fn a_seeded_matcher_counts_the_same_loaded_bytes_as_a_fresh_one() {
    let (_first, events) = activity_completed_events("send_email", serde_json::json!("a"));
    let (_second, later) = activity_completed_events("log_email", serde_json::json!({"k": "v"}));
    let all: Vec<WorkflowEvent> = events.iter().chain(&later).cloned().collect();
    let prefix = (events.len(), fresh_loaded_bytes(&events));

    let mut cold = HistoryMatcher::new(all.clone());
    cold.lend_events();
    cold.seed_prefix_bytes(prefix);

    assert_eq!(cold.lent_prefix_bytes, Some(prefix), "the seed is kept");
    assert_eq!(cold.loaded_bytes(), fresh_loaded_bytes(&all));
    assert_eq!(
        cold.lent_prefix_bytes.map(|(count, _)| count),
        Some(all.len())
    );
}

/// An owned matcher, or a count of more events than the matcher holds,
/// keeps no seed.
#[test]
fn a_matcher_refuses_a_seed_that_it_cannot_keep() {
    let (_id, events) = activity_completed_events("send_email", serde_json::json!("a"));
    let mut owned = HistoryMatcher::new(events.clone());
    owned.seed_prefix_bytes((1, 1));
    assert!(owned.lent_prefix_bytes.is_none(), "an owned matcher");

    let mut lent = HistoryMatcher::new(events.clone());
    lent.lend_events();
    lent.seed_prefix_bytes((events.len() + 1, 1));
    assert!(lent.lent_prefix_bytes.is_none(), "a count past the end");
    assert_eq!(lent.loaded_bytes(), fresh_loaded_bytes(&events));
}

/// An owned matcher moves a matched output out of its event. It counts
/// again on each call, so the count shows the event as it is now.
#[test]
fn an_owned_matcher_counts_its_events_as_they_are_now() {
    let output = serde_json::json!({"email_id": "msg-001"});
    let (_id, events) = activity_completed_events("send_email", output);
    let mut matcher = HistoryMatcher::new(events.clone());
    let before = matcher.loaded_bytes();
    assert_eq!(before, fresh_loaded_bytes(&events));

    let _ = matcher.match_activity("send_email");

    assert!(matcher.loaded_bytes() < before, "the output is gone");
    assert_eq!(matcher.loaded_bytes(), fresh_loaded_bytes(&matcher.events));
    assert!(matcher.lent_prefix_bytes.is_none());
}

/// Only an owned matcher with an activity output can count fewer bytes
/// later. A caller can delay every other count.
#[test]
fn only_an_owned_activity_output_can_shrink_the_loaded_bytes() {
    let (_id, events) = activity_completed_events("send_email", serde_json::json!("a"));
    let without_output = HistoryMatcher::new(events[..1].to_vec());
    assert!(!without_output.loaded_bytes_can_shrink());

    let mut matcher = HistoryMatcher::new(events);
    assert!(matcher.loaded_bytes_can_shrink());
    matcher.lend_events();
    assert!(!matcher.loaded_bytes_can_shrink());
    let before = matcher.loaded_bytes();
    let _ = matcher.match_activity("send_email");
    assert_eq!(matcher.loaded_bytes(), before, "a lent output stays");
}

/// A view cut drops the kept count. The count after the cut and after its
/// restore matches a fresh count of the same events.
#[test]
fn a_view_cut_counts_only_the_events_in_view() {
    let (_id, events) = activity_completed_events("send_email", serde_json::json!("a"));
    let mut matcher = HistoryMatcher::new(events.clone());
    matcher.lend_events();
    assert_eq!(matcher.loaded_bytes(), fresh_loaded_bytes(&events));

    let cut = matcher.cut_view(1).expect("the cut hides an event");
    assert_eq!(matcher.loaded_bytes(), fresh_loaded_bytes(&events[..1]));
    matcher.restore_view(cut);
    assert_eq!(matcher.loaded_bytes(), fresh_loaded_bytes(&events));
}

/// A failed reclaim gives the events to the matcher. It drops the kept
/// count, because it may now change its events.
#[test]
fn a_failed_reclaim_drops_the_kept_count() {
    let (id, events) = activity_completed_events("send_email", Value::Null);
    let mut matcher = HistoryMatcher::new(events);
    matcher.lend_events();
    let _ = matcher.loaded_bytes();
    matcher.append_consumed(&[WorkflowEvent::ActivityCompleted {
        activity_id: id,
        output: Value::Null,
    }]);

    assert!(matcher.reclaim_events().is_none(), "the count changed");
    assert!(matcher.lent_prefix_bytes.is_none());
}

/// A cloning resident append adds events that the caller did not lend.
#[test]
fn a_lent_matcher_returns_nothing_after_an_append() {
    let (id, events) = activity_completed_events("send_email", Value::Null);
    let mut matcher = HistoryMatcher::new(events);
    matcher.lend_events();

    matcher.append_consumed(&[WorkflowEvent::ActivityCompleted {
        activity_id: id,
        output: Value::Null,
    }]);

    assert!(matcher.reclaim_events().is_none());
}

#[test]
fn matcher_replays_failed_activity() {
    let (_id, events) = activity_failed_events("send_email", "SMTP connection refused", 3);

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_activity("send_email");
    assert_eq!(
        result,
        HistoryMatch::Failed {
            error: "SMTP connection refused".into(),
            attempt: 3,
            error_type: "Error".into(),
            details: None,
            non_retryable: false,
        }
    );
}

#[test]
fn matcher_replays_timed_out_activity() {
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityTimedOut {
            activity_id,
            timeout_type: TimeoutType::Heartbeat,
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_activity("send_email");
    assert_eq!(
        result,
        HistoryMatch::TimedOut {
            timeout_type: TimeoutType::Heartbeat,
        }
    );
}

#[test]
fn matcher_returns_no_match_at_end_of_history() {
    let mut matcher = HistoryMatcher::new(vec![]);
    assert!(!matcher.is_replaying());
    assert_eq!(matcher.position(), 0);

    let result = matcher.match_activity("send_email");
    assert_eq!(result, HistoryMatch::NoMatch);
}

#[test]
fn matcher_detects_non_determinism_wrong_event_type() {
    // History has a TimerStarted where we expect ActivityScheduled
    let events = vec![WorkflowEvent::TimerStarted {
        timer_id: TimerId::new("t1"),
        duration_secs: 60,
    }];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_activity("send_email");
    assert!(matches!(result, HistoryMatch::Diverged { .. }));

    if let HistoryMatch::Diverged {
        expected, actual, ..
    } = result
    {
        assert!(expected.contains("send_email"));
        assert!(actual.contains("TimerStarted"));
    }
}

#[test]
fn matcher_detects_non_determinism_wrong_activity_name() {
    let id = ActivityExecId::new();
    let events = vec![WorkflowEvent::ActivityScheduled {
        activity_id: id,
        name: "charge_payment".into(),
        input: Value::Null,
        queue: "default".into(),
        result_cap: None,
    }];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_activity("send_email");

    assert!(matches!(result, HistoryMatch::Diverged { .. }));
    if let HistoryMatch::Diverged {
        expected, actual, ..
    } = result
    {
        assert!(expected.contains("send_email"));
        assert!(actual.contains("charge_payment"));
    }
}

#[test]
fn matcher_skips_heartbeats_during_replay() {
    let id = ActivityExecId::new();
    let output = serde_json::json!({"rows": 1000});

    let events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id: id,
            name: "import_data".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityStarted {
            activity_id: id,
            worker_id: WorkerId::new("worker-1"),
        },
        WorkflowEvent::ActivityHeartbeat {
            activity_id: id,
            details: serde_json::json!({"progress": 25}),
        },
        WorkflowEvent::ActivityHeartbeat {
            activity_id: id,
            details: serde_json::json!({"progress": 50}),
        },
        WorkflowEvent::ActivityHeartbeat {
            activity_id: id,
            details: serde_json::json!({"progress": 75}),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output: output.clone(),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_activity("import_data");
    assert_eq!(result, HistoryMatch::Matched { output });
    // Cursor should be past all 6 events
    assert_eq!(matcher.position(), 6);
    assert!(!matcher.is_replaying());
}

#[test]
fn matcher_replays_timer() {
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("cooldown"),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("cooldown"),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_timer("cooldown");
    assert_eq!(
        result,
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(matcher.position(), 2);
}

#[test]
fn matcher_timer_no_match_at_end() {
    let mut matcher = HistoryMatcher::new(vec![]);
    let result = matcher.match_timer("t1");
    assert_eq!(result, HistoryMatch::NoMatch);
}

// ── Cancellable / renewable durable timers (issue #768) ──────────────────

fn ts(id: &str, dur: u64) -> WorkflowEvent {
    WorkflowEvent::TimerStarted {
        timer_id: TimerId::new(id),
        duration_secs: dur,
    }
}
fn tf(id: &str) -> WorkflowEvent {
    WorkflowEvent::TimerFired {
        timer_id: TimerId::new(id),
    }
}
fn tc(id: &str) -> WorkflowEvent {
    WorkflowEvent::TimerCancelled {
        timer_id: TimerId::new(id),
    }
}

#[test]
fn matcher_timer_arm_consumes_started() {
    let mut m = HistoryMatcher::new(vec![ts("idle", 300)]);
    assert_eq!(
        m.match_timer_arm("idle", 300),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(m.position(), 1);
}

#[test]
fn matcher_timer_arm_no_match_past_end() {
    let mut m = HistoryMatcher::new(vec![]);
    assert_eq!(m.match_timer_arm("idle", 300), HistoryMatch::NoMatch);
}

#[test]
fn matcher_timer_arm_diverges_on_duration() {
    let mut m = HistoryMatcher::new(vec![ts("idle", 300)]);
    assert!(matches!(
        m.match_timer_arm("idle", 600),
        HistoryMatch::Diverged { .. }
    ));
}

#[test]
fn matcher_timer_cancel_finds_and_consumes() {
    let mut m = HistoryMatcher::new(vec![ts("idle", 300), tc("idle")]);
    assert!(matches!(
        m.match_timer_arm("idle", 300),
        HistoryMatch::Matched { .. }
    ));
    assert!(matches!(
        m.match_timer_cancel("idle"),
        HistoryMatch::Matched { .. }
    ));
}

#[test]
fn matcher_timer_cancel_no_match_when_absent() {
    let mut m = HistoryMatcher::new(vec![ts("idle", 300)]);
    assert!(matches!(
        m.match_timer_arm("idle", 300),
        HistoryMatch::Matched { .. }
    ));
    assert_eq!(m.match_timer_cancel("idle"), HistoryMatch::NoMatch);
}

#[test]
fn matcher_timer_or_cancel_fired() {
    let mut m = HistoryMatcher::new(vec![ts("idle", 300), tf("idle")]);
    assert!(matches!(
        m.match_timer_arm("idle", 300),
        HistoryMatch::Matched { .. }
    ));
    assert_eq!(m.match_timer_or_cancel("idle"), TimerFireMatch::Fired);
}

#[test]
fn matcher_timer_or_cancel_cancelled() {
    let mut m = HistoryMatcher::new(vec![ts("idle", 300), tc("idle")]);
    assert!(matches!(
        m.match_timer_arm("idle", 300),
        HistoryMatch::Matched { .. }
    ));
    assert_eq!(m.match_timer_or_cancel("idle"), TimerFireMatch::Cancelled);
}

#[test]
fn matcher_timer_or_cancel_fire_wins_over_later_cancel() {
    let mut m = HistoryMatcher::new(vec![ts("idle", 300), tf("idle"), tc("idle")]);
    assert!(matches!(
        m.match_timer_arm("idle", 300),
        HistoryMatch::Matched { .. }
    ));
    assert_eq!(m.match_timer_or_cancel("idle"), TimerFireMatch::Fired);
}

#[test]
fn matcher_timer_or_cancel_cancel_wins_over_later_fire() {
    let mut m = HistoryMatcher::new(vec![ts("idle", 300), tc("idle"), tf("idle")]);
    assert!(matches!(
        m.match_timer_arm("idle", 300),
        HistoryMatch::Matched { .. }
    ));
    assert_eq!(m.match_timer_or_cancel("idle"), TimerFireMatch::Cancelled);
}

#[test]
fn matcher_timer_or_cancel_no_match_when_unresolved() {
    let mut m = HistoryMatcher::new(vec![ts("idle", 300)]);
    assert!(matches!(
        m.match_timer_arm("idle", 300),
        HistoryMatch::Matched { .. }
    ));
    assert_eq!(m.match_timer_or_cancel("idle"), TimerFireMatch::NoMatch);
}

#[test]
fn matcher_timer_or_cancel_crosses_foreign_sibling_fire() {
    // Concurrent `join!(slow.await_fire(), fast.await_fire())`: both timers
    // armed, `fast` fires first, then `slow`. On replay the `slow` branch is
    // polled first. Its outcome scan must CROSS the unconsumed foreign
    // `TimerFired(fast)` and claim its own `TimerFired(slow)`. Fast's fire
    // stays for fast's own scan (issue #768). Before the fix the foreign
    // `TimerFired` STOPPED the scan → NoMatch → false divergence.
    let mut m = HistoryMatcher::new(vec![
        ts("slow", 300),
        ts("fast", 60),
        tf("fast"),
        tf("slow"),
    ]);
    assert!(matches!(
        m.match_timer_arm("slow", 300),
        HistoryMatch::Matched { .. }
    ));
    assert!(matches!(
        m.match_timer_arm("fast", 60),
        HistoryMatch::Matched { .. }
    ));
    // slow polled first must cross the foreign fast fire and resolve Fired.
    assert_eq!(m.match_timer_or_cancel("slow"), TimerFireMatch::Fired);
    assert!(
        !m.timer_scan_stopped_at_command(),
        "crossing a foreign sibling fire must NOT set the blocked-scan flag"
    );
    // fast's own fire is still claimable afterward (crossed non-consumingly).
    assert_eq!(m.match_timer_or_cancel("fast"), TimerFireMatch::Fired);
}

#[test]
fn matcher_timer_cancel_crosses_foreign_sibling_fire() {
    // The shared crossable set applies to the cancel scan too. A concurrent
    // sibling `await_fire` can fire while this timer is being cancelled. The
    // scan must cross that fire non-consumingly (issue #768).
    let mut m = HistoryMatcher::new(vec![
        ts("keep", 300),
        ts("drop", 60),
        tf("keep"),
        tc("drop"),
    ]);
    assert!(matches!(
        m.match_timer_arm("keep", 300),
        HistoryMatch::Matched { .. }
    ));
    assert!(matches!(
        m.match_timer_arm("drop", 60),
        HistoryMatch::Matched { .. }
    ));
    // The cancel scan for `drop` must cross the foreign `TimerFired(keep)`.
    assert!(matches!(
        m.match_timer_cancel("drop"),
        HistoryMatch::Matched { .. }
    ));
    assert!(!m.timer_scan_stopped_at_command());
    // keep's own fire is still claimable.
    assert_eq!(m.match_timer_or_cancel("keep"), TimerFireMatch::Fired);
}

#[test]
fn matcher_timer_or_cancel_still_stops_at_foreign_command() {
    // A foreign `TimerFired` now crosses, but a genuine command (an activity)
    // still STOPS the outcome scan. The soundness gate holds: a timer claim
    // never crosses a real command-ordering point (issue #768).
    let aid = ActivityExecId::new();
    let mut m = HistoryMatcher::new(vec![
        ts("idle", 300),
        WorkflowEvent::ActivityScheduled {
            activity_id: aid,
            name: "work".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        tf("idle"),
    ]);
    assert!(matches!(
        m.match_timer_arm("idle", 300),
        HistoryMatch::Matched { .. }
    ));
    // await_fire BEFORE the recorded activity → scan STOPS at the activity.
    assert_eq!(m.match_timer_or_cancel("idle"), TimerFireMatch::NoMatch);
    assert!(
        m.timer_scan_stopped_at_command(),
        "a genuine command must still stop the scan"
    );
}

#[test]
fn matcher_activity_scan_skips_interleaved_timer_cancel() {
    // A TimerCancelled interleaved between an activity's Scheduled and
    // Completed events must not break the activity scan, and must remain
    // claimable afterward (transparent, non-consuming skip).
    let aid = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id: aid,
            name: "work".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        tc("idle"),
        WorkflowEvent::ActivityCompleted {
            activity_id: aid,
            output: serde_json::json!("done"),
        },
    ];
    let mut m = HistoryMatcher::new(events);
    assert_eq!(
        m.match_activity("work"),
        HistoryMatch::Matched {
            output: serde_json::json!("done")
        }
    );
    // The interleaved cancel is still claimable afterward.
    assert!(matches!(
        m.match_timer_cancel("idle"),
        HistoryMatch::Matched { .. }
    ));
}

#[test]
fn matcher_signal_scan_skips_interleaved_timer_cancel() {
    // A `[CancelTimer, WaitForSignal]` batch (a cancel_timer()/
    // reset() in the same cycle as a wait_for_signal, or a push signal
    // handler cancelling a timer) records `[TimerCancelled, SignalReceived]`.
    // The signal scan must step over the interleaved TimerCancelled and
    // still match the signal — before the fix it hit the `other =>` arm and
    // diverged.
    let events = vec![
        tc("idle"),
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
    ];
    let mut m = HistoryMatcher::new(events);
    assert_eq!(
        m.match_signal("approved"),
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true})
        },
        "signal scan must step over an interleaved TimerCancelled"
    );
    // The interleaved cancel stays claimable afterward (non-consuming skip).
    assert!(matches!(
        m.match_timer_cancel("idle"),
        HistoryMatch::Matched { .. }
    ));
}

#[test]
fn matcher_activity_scan_skips_interleaved_timer_started() {
    // Symmetry with the interleaved-TimerCancelled case. A reset
    // interleaved with an activity records `[TimerCancelled,
    // TimerStarted]` between Scheduled and Completed. The activity scan must
    // step over BOTH and still match the terminal. Before the fix it rewound
    // on TimerCancelled but broke on TimerStarted → ActivityInProgress.
    let aid = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id: aid,
            name: "work".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        tc("idle"),
        ts("idle", 300),
        WorkflowEvent::ActivityCompleted {
            activity_id: aid,
            output: serde_json::json!("done"),
        },
    ];
    let mut m = HistoryMatcher::new(events);
    assert_eq!(
        m.match_activity("work"),
        HistoryMatch::Matched {
            output: serde_json::json!("done")
        },
        "activity scan must step over an interleaved reset's TimerStarted"
    );
}

#[test]
fn matcher_timer_detects_divergence() {
    let id = ActivityExecId::new();
    let events = vec![WorkflowEvent::ActivityScheduled {
        activity_id: id,
        name: "foo".into(),
        input: Value::Null,
        queue: "default".into(),
        result_cap: None,
    }];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_timer("t1");
    assert!(matches!(result, HistoryMatch::Diverged { .. }));
}

#[test]
fn matcher_replays_continue_as_new() {
    let payload = serde_json::json!({"phase": "next"});
    let events = vec![WorkflowEvent::WorkflowContinuedAsNew {
        new_exec_id: ExecutionId::new(),
        input: payload.clone(),
        new_workflow_type: None,
    }];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_continue_as_new(&payload, None);
    assert_eq!(result, HistoryMatch::Matched { output: payload });
    assert_eq!(matcher.position(), 1);
    assert!(!matcher.is_replaying());
}

#[test]
fn matcher_continue_as_new_input_mismatch_diverges() {
    let events = vec![WorkflowEvent::WorkflowContinuedAsNew {
        new_exec_id: ExecutionId::new(),
        input: serde_json::json!({"phase": "next"}),
        new_workflow_type: None,
    }];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_continue_as_new(&serde_json::json!({"phase": "later"}), None);
    assert!(matches!(result, HistoryMatch::Diverged { .. }));
    assert_eq!(matcher.position(), 0);
}

#[test]
fn matcher_continue_as_new_wrong_event_diverges() {
    let events = vec![WorkflowEvent::TimerStarted {
        timer_id: TimerId::new("t1"),
        duration_secs: 60,
    }];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_continue_as_new(&serde_json::json!({"phase": "next"}), None);
    assert!(matches!(result, HistoryMatch::Diverged { .. }));
    assert_eq!(matcher.position(), 0);
}

// ── Cross-type continue-as-new matching (issue #803) ────────────────

/// AC6: a recorded cross-type continuation replays to the same successor
/// type it was recorded with.
#[test]
fn matcher_replays_cross_type_continue_as_new() {
    let payload = serde_json::json!({"tier": "paid"});
    let events = vec![WorkflowEvent::WorkflowContinuedAsNew {
        new_exec_id: ExecutionId::new(),
        input: payload.clone(),
        new_workflow_type: Some("paid_subscription".to_string()),
    }];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_continue_as_new(&payload, Some("paid_subscription"));
    assert_eq!(result, HistoryMatch::Matched { output: payload });
    assert_eq!(matcher.position(), 1);
}

/// AC6: redirecting a continuation to a *different* type is a code change
/// that the recorded history cannot satisfy. It must surface as divergence,
/// not silently fork the chain into another phase.
#[test]
fn matcher_continue_as_new_type_mismatch_diverges() {
    let payload = serde_json::json!({"tier": "paid"});
    let events = vec![WorkflowEvent::WorkflowContinuedAsNew {
        new_exec_id: ExecutionId::new(),
        input: payload.clone(),
        new_workflow_type: Some("paid_subscription".to_string()),
    }];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_continue_as_new(&payload, Some("churned"));
    match result {
        HistoryMatch::Diverged {
            expected, actual, ..
        } => {
            assert!(expected.contains("churned"), "got {expected}");
            assert!(actual.contains("paid_subscription"), "got {actual}");
        }
        other => panic!("expected divergence, got {other:?}"),
    }
    assert_eq!(matcher.position(), 0, "a divergence must not advance");
}

/// `None` (same type) and `Some(t)` are distinct recorded intents:
/// *adding* a cross-type call over a same-type history diverges…
#[test]
fn matcher_same_type_history_diverges_against_a_cross_type_call() {
    let payload = serde_json::json!({"cycle": 2});
    let events = vec![WorkflowEvent::WorkflowContinuedAsNew {
        new_exec_id: ExecutionId::new(),
        input: payload.clone(),
        new_workflow_type: None,
    }];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_continue_as_new(&payload, Some("paid_subscription"));
    assert!(matches!(result, HistoryMatch::Diverged { .. }));
    assert_eq!(matcher.position(), 0);
}

/// …and *removing* it over a cross-type history diverges too.
#[test]
fn matcher_cross_type_history_diverges_against_a_same_type_call() {
    let payload = serde_json::json!({"cycle": 2});
    let events = vec![WorkflowEvent::WorkflowContinuedAsNew {
        new_exec_id: ExecutionId::new(),
        input: payload.clone(),
        new_workflow_type: Some("paid_subscription".to_string()),
    }];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_continue_as_new(&payload, None);
    assert!(matches!(result, HistoryMatch::Diverged { .. }));
    assert_eq!(matcher.position(), 0);
}

/// The type is compared **before** the input, so a run that changed both
/// reports the type divergence — the actionable one for a phase redirect.
#[test]
fn matcher_continue_as_new_reports_type_divergence_before_input() {
    let events = vec![WorkflowEvent::WorkflowContinuedAsNew {
        new_exec_id: ExecutionId::new(),
        input: serde_json::json!({"a": 1}),
        new_workflow_type: Some("paid_subscription".to_string()),
    }];

    let mut matcher = HistoryMatcher::new(events);
    match matcher.match_continue_as_new(&serde_json::json!({"b": 2}), Some("churned")) {
        HistoryMatch::Diverged { expected, .. } => {
            assert!(expected.contains("Type"), "got {expected}");
        }
        other => panic!("expected divergence, got {other:?}"),
    }
}

#[test]
fn matcher_replays_version_marker() {
    let events = vec![WorkflowEvent::MarkerRecorded {
        name: "version:billing_v2".into(),
        details: serde_json::json!(2),
    }];

    let mut matcher = HistoryMatcher::new(events);
    let version = matcher.match_version("billing_v2", 1, 3);
    assert_eq!(version, 2);
    assert_eq!(matcher.position(), 1);
}

#[test]
fn matcher_version_returns_min_for_old_workflow() {
    // Old workflow has a different event at this position — no marker
    let events = vec![WorkflowEvent::WorkflowStarted {
        input: Value::Null,
        timestamp: Timestamp::now(),
        last_completion_result: None,
        last_error: None,
        scheduled_time: None,
    }];

    let mut matcher = HistoryMatcher::new(events);
    let version = matcher.match_version("billing_v2", 1, 3);
    assert_eq!(version, 1);
    // Cursor should NOT advance — the event is not consumed
    assert_eq!(matcher.position(), 0);
}

#[test]
fn matcher_version_returns_max_past_history() {
    let mut matcher = HistoryMatcher::new(vec![]);
    let version = matcher.match_version("billing_v2", 1, 3);
    assert_eq!(version, 3);
}

// ── Patch markers (issue #687) ────────────────────────────────────────

#[test]
fn matcher_patch_marker_recorded_at_cursor() {
    let events = vec![WorkflowEvent::MarkerRecorded {
        name: "patch:billing_v2".into(),
        details: serde_json::json!(1),
    }];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_patch_marker("billing_v2");
    assert_eq!(result, PatchMarkerMatch::Recorded);
    assert_eq!(matcher.position(), 1);
}

#[test]
fn matcher_patch_marker_absent_returns_absent_without_advancing() {
    // Pre-patch history: a timer where the patched() call would look.
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("t1"),
            duration_secs: 60,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("t1"),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_patch_marker("billing_v2");
    assert_eq!(result, PatchMarkerMatch::Absent);
    // Cursor must NOT advance — the event is not consumed …
    assert_eq!(matcher.position(), 0);
    // … so the actual event at the cursor still matches cleanly.
    let timer = matcher.match_timer("t1");
    assert!(matches!(timer, HistoryMatch::Matched { .. }));
}

#[test]
fn matcher_patch_marker_past_history_is_newly_patched() {
    let mut matcher = HistoryMatcher::new(vec![]);
    let result = matcher.match_patch_marker("billing_v2");
    assert_eq!(result, PatchMarkerMatch::NewlyPatched);
}

#[test]
fn matcher_patch_marker_interop_consumes_version_marker() {
    // A run that recorded a `version:` marker under the old ctx.version()
    // API is observed as patched, regardless of the recorded number.
    let events = vec![WorkflowEvent::MarkerRecorded {
        name: "version:billing_v2".into(),
        details: serde_json::json!(2),
    }];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_patch_marker("billing_v2");
    assert_eq!(result, PatchMarkerMatch::Recorded);
    assert_eq!(matcher.position(), 1);
}

#[test]
fn matcher_deprecate_patch_marks_all_matching_markers_consumed() {
    // Two markers for the same id (patched() called twice in phase 1).
    // One of them is *later* in history than the cursor when deprecation
    // runs. Both must become transparent.
    let events = vec![
        WorkflowEvent::MarkerRecorded {
            name: "patch:x".into(),
            details: serde_json::json!(1),
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("t1"),
            duration_secs: 60,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("t1"),
        },
        WorkflowEvent::MarkerRecorded {
            name: "patch:x".into(),
            details: serde_json::json!(1),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    assert!(matcher.deprecate_patch("x"));
    // The first marker is transparent — the timer matches at the cursor.
    let timer = matcher.match_timer("t1");
    assert!(matches!(timer, HistoryMatch::Matched { .. }));
    // The trailing marker is transparent too — history is fully consumed.
    assert!(!matcher.is_replaying());
    // Idempotent: a second call reports the same memoized presence.
    assert!(matcher.deprecate_patch("x"));
}

#[test]
fn matcher_deprecated_patch_memo_drives_match_patch_marker() {
    // (a) History WITH a marker: deprecate first, then a residual
    // patched() call → Recorded, without any cursor movement.
    let events = vec![WorkflowEvent::MarkerRecorded {
        name: "patch:x".into(),
        details: serde_json::json!(1),
    }];
    let mut matcher = HistoryMatcher::new(events);
    assert!(matcher.deprecate_patch("x"));
    let pos_before = matcher.position();
    assert_eq!(matcher.match_patch_marker("x"), PatchMarkerMatch::Recorded);
    assert_eq!(matcher.position(), pos_before);

    // (b) History WITHOUT a marker: memoized absence → Absent, even on
    // the live frontier (no fresh marker may be recorded).
    let mut matcher = HistoryMatcher::new(vec![]);
    assert!(!matcher.deprecate_patch("x"));
    assert_eq!(matcher.match_patch_marker("x"), PatchMarkerMatch::Absent);
}

#[test]
fn matcher_patch_marker_trailing_signal_history_is_absent() {
    // Pinned deliberately (exact parity with match_version). Take a fresh
    // execution whose first-task history ends in un-awaited signals at the
    // gate point. Canonically that is EVERY signal-with-start run, since the
    // signal is staged before first dispatch. It drains the signal and lands
    // past cursor-based history. It must conservatively take the OLD branch
    // (Absent, no marker recorded). The history is ambiguous with a phase-0
    // run parked at a first-line wait_for_signal, so this is not treated as
    // a live frontier.
    let events = vec![WorkflowEvent::SignalReceived {
        signal_name: "kick".into(),
        payload: serde_json::json!({"n": 1}),
    }];

    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_patch_marker("billing_v2"),
        PatchMarkerMatch::Absent,
        "a trailing-signal history must be treated as a recorded, \
         unpatched position — never as the live frontier"
    );
}

#[test]
fn matcher_patch_marker_later_marker_does_not_match_at_cursor() {
    // Positional-semantics pin: the marker lookup is
    // cursor-based, not a whole-history scan. A `patch:x` marker recorded
    // LATER in history must not satisfy a patched() call at an earlier
    // position.
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("t1"),
            duration_secs: 60,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("t1"),
        },
        WorkflowEvent::MarkerRecorded {
            name: "patch:x".into(),
            details: serde_json::json!(1),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(matcher.match_patch_marker("x"), PatchMarkerMatch::Absent);
    // Cursor untouched — the timer at position 0 still matches.
    assert_eq!(matcher.position(), 0);
    let timer = matcher.match_timer("t1");
    assert!(matches!(timer, HistoryMatch::Matched { .. }));
    // The trailing marker was left unconsumed: a patched() call at ITS
    // position still consumes it.
    assert_eq!(matcher.match_patch_marker("x"), PatchMarkerMatch::Recorded);
    assert_eq!(matcher.position(), 3);
}

#[test]
fn matcher_deprecate_patch_sees_marker_recorded_this_cycle() {
    // The sandwich flip: on the LIVE cycle a `patched(id)` call records
    // its marker only as a pending WorkflowCommand. A later
    // `deprecate_patch(id)`'s full-history scan cannot see it. Without the
    // this-cycle latch the memo latches `false`. Then a residual
    // `patched(id)` returns false on the live pass and true on every
    // replay pass → permanent nd-block.
    let mut matcher = HistoryMatcher::new(vec![]);
    assert_eq!(
        matcher.match_patch_marker("x"),
        PatchMarkerMatch::NewlyPatched
    );
    assert!(
        matcher.deprecate_patch("x"),
        "deprecate_patch must see a marker recorded earlier in the SAME cycle"
    );
    assert_eq!(
        matcher.match_patch_marker("x"),
        PatchMarkerMatch::Recorded,
        "the residual patched() call must agree with every replay cycle"
    );
}

#[test]
fn matcher_deprecate_patch_sees_version_marker_recorded_this_cycle() {
    // Version-interop variant of the sandwich flip. A live
    // `ctx.version(id, ..)` call that returns max makes the context push a
    // `version:{id}` marker command. A same-cycle `deprecate_patch(id)`
    // must observe it as present.
    let mut matcher = HistoryMatcher::new(vec![]);
    assert_eq!(matcher.match_version("x", 1, 2), 2);
    assert!(
        matcher.deprecate_patch("x"),
        "deprecate_patch must see a version marker recorded this cycle"
    );
    assert_eq!(matcher.match_patch_marker("x"), PatchMarkerMatch::Recorded);
}

// ── Saga compensation markers (issue #801) ───────────────────────────

#[test]
fn matcher_saga_marker_live_frontier_on_empty_history() {
    // Past the end of history — the first live unwind. The caller records
    // a fresh marker and emits the counter exactly here.
    let mut matcher = HistoryMatcher::new(vec![]);
    assert_eq!(
        matcher.match_saga_marker("saga_compensated:1"),
        SagaMarkerMatch::LiveFrontier
    );
}

#[test]
fn matcher_saga_marker_recorded_consumes_marker() {
    // A previously recorded marker at the cursor is consumed and reported
    // as Recorded — the caller stays silent (no re-emit on replay).
    let events = vec![WorkflowEvent::MarkerRecorded {
        name: "saga_compensated:1".into(),
        details: serde_json::json!(3),
    }];

    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_saga_marker("saga_compensated:1"),
        SagaMarkerMatch::Recorded
    );
    assert_eq!(matcher.position(), 1);
}

#[test]
fn matcher_saga_marker_absent_on_foreign_event_leaves_cursor() {
    // Backward-compat money arm: a pre-#801 history holds the unwind's
    // first compensation activity where the marker would sit. The match
    // must be non-mutating so the recorded event still matches the next
    // command cleanly — never a divergence, never an emit.
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "release_reservation".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: Value::Null,
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_saga_marker("saga_compensated:1"),
        SagaMarkerMatch::Absent
    );
    // Cursor must NOT advance — the event is not consumed …
    assert_eq!(matcher.position(), 0);
    // … so the compensation activity at the cursor still matches cleanly.
    let activity = matcher.match_activity("release_reservation");
    assert!(matches!(activity, HistoryMatch::Matched { .. }));
}

#[test]
fn matcher_saga_marker_drained_signal_frontier_after_trailing_signals() {
    // Post-drain arm: a history whose tail is un-awaited signals at the
    // unwind point reports the distinguishable drained-signal frontier.
    // The CALLER resolves it against the unwind's disposition. The start
    // observe is conservative, and the failed observe is coupled.
    let events = vec![WorkflowEvent::SignalReceived {
        signal_name: "kick".into(),
        payload: serde_json::json!({"n": 1}),
    }];

    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_saga_marker("saga_compensated:1"),
        SagaMarkerMatch::DrainedSignalFrontier,
        "a trailing-signal history is a drained-signal frontier, \
         never a plain live frontier and never a plain Absent"
    );
}

#[test]
fn matcher_saga_marker_recorded_past_drained_trailing_signal() {
    // The shape that `observe_saga_unwind_failed` persists for a counted
    // unwind. The next cycle must find (and consume) the failure marker
    // recorded past a drained trailing signal, so the counter never
    // re-emits.
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "dup_cancel".into(),
            payload: serde_json::json!({"n": 1}),
        },
        WorkflowEvent::MarkerRecorded {
            name: "saga_compensation_failed:1".into(),
            details: serde_json::json!(1),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_saga_marker("saga_compensation_failed:1"),
        SagaMarkerMatch::Recorded
    );
}

#[test]
fn matcher_saga_marker_live_frontier_past_trailing_cancellation_event() {
    // Cancel-and-compensate: WorkflowCancelled has no workflow-command
    // counterpart, and no matcher ever consumes it. So it must not hide
    // the frontier from a metrics-only marker. The unwind of a
    // freshly-cancelled run IS the live frontier.
    let events = vec![WorkflowEvent::WorkflowCancelled {
        reason: "operator shutdown".into(),
    }];

    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_saga_marker("saga_compensated:1"),
        SagaMarkerMatch::LiveFrontier,
        "a trailing WorkflowCancelled must not suppress the cancel-and-compensate count"
    );
    // Non-destructive: the cancellation event is not consumed.
    assert_eq!(matcher.position(), 0);
}

#[test]
fn matcher_saga_marker_recorded_out_of_order_past_cancellation_event() {
    // Next cycle of the cancel-and-compensate shape: the marker persisted
    // AFTER the (never-consumed) cancellation event must be found and
    // consumed out-of-order, leaving the cursor untouched.
    let events = vec![
        WorkflowEvent::WorkflowCancelled {
            reason: "operator shutdown".into(),
        },
        WorkflowEvent::MarkerRecorded {
            name: "saga_compensated:1".into(),
            details: serde_json::json!(2),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_saga_marker("saga_compensated:1"),
        SagaMarkerMatch::Recorded
    );
    assert_eq!(
        matcher.position(),
        0,
        "out-of-order consumption must leave the cursor at the cancellation event"
    );
    // Idempotent across a second unwind lookup for a different seq: the
    // consumed marker is skipped, the frontier is still reported.
    assert_eq!(
        matcher.match_saga_marker("saga_compensated:2"),
        SagaMarkerMatch::LiveFrontier
    );
}

#[test]
fn matcher_saga_marker_absent_at_terminal_event_after_cancellation() {
    // A fully-recorded terminal run must stay uncounted, for example a
    // WorkflowReplayer fixture of a pre-#801 cancelled run. The lookahead
    // stops at the terminal event, so a retroactive count never happens.
    let events = vec![
        WorkflowEvent::WorkflowCancelled {
            reason: "operator shutdown".into(),
        },
        WorkflowEvent::WorkflowCompleted {
            output: Value::Null,
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_saga_marker("saga_compensated:1"),
        SagaMarkerMatch::Absent
    );
    assert_eq!(matcher.position(), 0);
}

#[test]
fn matcher_saga_marker_distinguishes_seq_by_name() {
    // Two unwinds in one workflow get distinct seq-numbered markers; a
    // lookup for seq 2 must not consume seq 1's marker.
    let events = vec![WorkflowEvent::MarkerRecorded {
        name: "saga_compensated:1".into(),
        details: serde_json::json!(2),
    }];

    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_saga_marker("saga_compensated:2"),
        SagaMarkerMatch::Absent
    );
    assert_eq!(matcher.position(), 0);
    // The correctly-named lookup still consumes it.
    assert_eq!(
        matcher.match_saga_marker("saga_compensated:1"),
        SagaMarkerMatch::Recorded
    );
    assert_eq!(matcher.position(), 1);
}

#[test]
fn matcher_replays_child_workflow_completion() {
    let child_id = crate::types::ExecutionId::new();
    let output = serde_json::json!({"result": "ok"});
    let events = vec![
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id": 42}),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: output.clone(),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_child_workflow("process_order", &serde_json::json!({"id": 42}));
    assert_eq!(result, HistoryMatch::Matched { output });
    assert_eq!(matcher.position(), 2);
}

#[test]
fn matcher_replays_child_workflow_failure() {
    let child_id = crate::types::ExecutionId::new();
    let events = vec![
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: Value::Null,
        },
        WorkflowEvent::child_workflow_failed(child_id, "child failed"),
    ];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_child_workflow("process_order", &Value::Null);
    assert_eq!(
        result,
        HistoryMatch::Failed {
            error: "child failed".into(),
            attempt: 1,
            error_type: "Error".into(),
            details: None,
            non_retryable: false,
        }
    );
}

#[test]
fn matcher_replays_typed_child_workflow_failure() {
    // A child that failed with a typed `WorkflowFailure` surfaces its
    // error_type / details / non_retryable through `HistoryMatch::Failed`
    // (issue #767).
    let child_id = crate::types::ExecutionId::new();
    let decoded = crate::failure::DecodedWorkflowFailure {
        message: "card declined".into(),
        error_type: Some("ValidationRejected".into()),
        details: Some(serde_json::json!({ "code": 402 })),
        non_retryable: Some(true),
    };
    let events = vec![
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "charge_card".into(),
            input: Value::Null,
        },
        WorkflowEvent::child_workflow_failed_typed(child_id, &decoded),
    ];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_child_workflow("charge_card", &Value::Null);
    assert_eq!(
        result,
        HistoryMatch::Failed {
            error: "card declined".into(),
            attempt: 1,
            error_type: "ValidationRejected".into(),
            details: Some(serde_json::json!({ "code": 402 })),
            non_retryable: true,
        }
    );
}

#[test]
fn matcher_child_workflow_without_terminal_returns_child_in_progress() {
    let child_id = crate::types::ExecutionId::new();
    let events = vec![WorkflowEvent::ChildWorkflowStarted {
        child_id,
        workflow_name: "process_order".into(),
        input: Value::Null,
    }];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_child_workflow("process_order", &Value::Null);
    assert!(
        matches!(result, HistoryMatch::ChildInProgress { child_id: id } if id == child_id),
        "should be ChildInProgress with the known child_id, got {result:?}"
    );
    // Cursor advances past the ChildWorkflowStarted event so subsequent
    // commands (e.g. other parallel children) can be matched correctly.
    assert_eq!(
        matcher.position(),
        1,
        "cursor must advance past started event"
    );
}

#[test]
fn matcher_child_workflow_scans_past_interleaved_events() {
    let child_a = crate::types::ExecutionId::new();
    let child_b = crate::types::ExecutionId::new();
    let events = vec![
        WorkflowEvent::ChildWorkflowStarted {
            child_id: child_a,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id": 1}),
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id: child_b,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id": 2}),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id: child_a,
            output: serde_json::json!({"ok": true}),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_child_workflow("process_order", &serde_json::json!({"id": 1}));
    assert_eq!(
        result,
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true}),
        }
    );
    assert_eq!(matcher.position(), 1);
}

#[test]
fn matcher_child_workflow_input_mismatch_diverges() {
    let child_id = crate::types::ExecutionId::new();
    let events = vec![
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"sku":"book"}),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"ok": true}),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let result =
        matcher.match_child_workflow("process_order", &serde_json::json!({"sku":"magazine"}));
    assert!(matches!(result, HistoryMatch::Diverged { .. }));
    assert_eq!(matcher.position(), 0);
}

#[test]
fn matcher_child_workflow_keeps_interleaved_starts_replayable() {
    let child_a = crate::types::ExecutionId::new();
    let child_b = crate::types::ExecutionId::new();
    let events = vec![
        WorkflowEvent::ChildWorkflowStarted {
            child_id: child_a,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id": "A"}),
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id: child_b,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id": "B"}),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id: child_a,
            output: serde_json::json!({"id": "A", "ok": true}),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id: child_b,
            output: serde_json::json!({"id": "B", "ok": true}),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let a = matcher.match_child_workflow("process_order", &serde_json::json!({"id":"A"}));
    assert_eq!(
        a,
        HistoryMatch::Matched {
            output: serde_json::json!({"id": "A", "ok": true}),
        }
    );
    // Cursor should stay at Started(B), not advance past it.
    assert_eq!(matcher.position(), 1);

    let b = matcher.match_child_workflow("process_order", &serde_json::json!({"id":"B"}));
    assert_eq!(
        b,
        HistoryMatch::Matched {
            output: serde_json::json!({"id": "B", "ok": true}),
        }
    );
    assert_eq!(matcher.position(), 4);
}

#[test]
fn matcher_child_workflow_keeps_interleaved_activity_replayable() {
    let child_a = crate::types::ExecutionId::new();
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::ChildWorkflowStarted {
            child_id: child_a,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id": "A"}),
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
            output: serde_json::json!({"sent": true}),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id: child_a,
            output: serde_json::json!({"id": "A", "ok": true}),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let child = matcher.match_child_workflow("process_order", &serde_json::json!({"id":"A"}));
    assert!(matches!(child, HistoryMatch::Matched { .. }));
    // Cursor should remain at the interleaved activity schedule.
    assert_eq!(matcher.position(), 1);

    let activity = matcher.match_activity("send_email");
    assert_eq!(
        activity,
        HistoryMatch::Matched {
            output: serde_json::json!({"sent": true}),
        }
    );
    // The consumed child terminal event is skipped automatically.
    assert_eq!(matcher.position(), 4);
}

#[test]
fn matcher_activity_scan_skips_consumed_interleaved_child_terminal() {
    let child_id = crate::types::ExecutionId::new();
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id": "A"}),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: serde_json::json!({"id":"A"}),
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"id": "A", "ok": true}),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!({"sent": true}),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let child = matcher.match_child_workflow("process_order", &serde_json::json!({"id":"A"}));
    assert!(matches!(child, HistoryMatch::Matched { .. }));
    assert_eq!(matcher.position(), 1);

    let activity = matcher.match_activity("send_email");
    assert_eq!(
        activity,
        HistoryMatch::Matched {
            output: serde_json::json!({"sent": true}),
        }
    );
    assert_eq!(matcher.position(), 4);
}

#[test]
fn matcher_activity_scan_skips_interleaved_child_start() {
    let child_id = crate::types::ExecutionId::new();
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: serde_json::json!({"id":"A"}),
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id":"A"}),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!({"sent": true}),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let activity = matcher.match_activity("send_email");
    assert_eq!(
        activity,
        HistoryMatch::Matched {
            output: serde_json::json!({"sent": true}),
        }
    );
    // Cursor stays at interleaved child start so child replay remains deterministic.
    assert_eq!(matcher.position(), 1);
}

#[test]
fn matcher_activity_replay_preserves_interleaved_child_start_for_later_child_match() {
    let child_id = crate::types::ExecutionId::new();
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: serde_json::json!({"id":"A"}),
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id":"A"}),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!({"sent": true}),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"id":"A","ok": true}),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let activity = matcher.match_activity("send_email");
    assert!(matches!(activity, HistoryMatch::Matched { .. }));
    // Cursor should stay on ChildWorkflowStarted for later child replay.
    assert_eq!(matcher.position(), 1);

    let child = matcher.match_child_workflow("process_order", &serde_json::json!({"id":"A"}));
    assert!(matches!(child, HistoryMatch::Matched { .. }));
    assert_eq!(matcher.position(), 4);
}

#[test]
fn matcher_timer_scan_skips_consumed_interleaved_child_terminal() {
    let child_id = crate::types::ExecutionId::new();
    let timer_id = TimerId::new("cooldown");
    let events = vec![
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id":"A"}),
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 30,
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"ok": true}),
        },
        WorkflowEvent::TimerFired { timer_id },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let child = matcher.match_child_workflow("process_order", &serde_json::json!({"id":"A"}));
    assert!(matches!(child, HistoryMatch::Matched { .. }));
    assert_eq!(matcher.position(), 1);

    let timer = matcher.match_timer("cooldown");
    assert_eq!(
        timer,
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(matcher.position(), 4);
}

#[test]
fn matcher_timer_replay_preserves_interleaved_child_start_for_later_child_match() {
    let child_id = crate::types::ExecutionId::new();
    let timer_id = TimerId::new("cooldown");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 30,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "process_order".into(),
            input: serde_json::json!({"id":"A"}),
        },
        WorkflowEvent::TimerFired { timer_id },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"id":"A","ok": true}),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let timer = matcher.match_timer("cooldown");
    assert!(matches!(timer, HistoryMatch::Matched { .. }));
    // Cursor should stay on ChildWorkflowStarted for later child replay.
    assert_eq!(matcher.position(), 1);

    let child = matcher.match_child_workflow("process_order", &serde_json::json!({"id":"A"}));
    assert!(matches!(child, HistoryMatch::Matched { .. }));
    assert_eq!(matcher.position(), 4);
}

#[test]
fn advance_skips_current_event() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::WorkflowCompleted {
            output: serde_json::json!({"done": true}),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(matcher.position(), 0);

    matcher.advance();
    assert_eq!(matcher.position(), 1);

    matcher.advance();
    assert_eq!(matcher.position(), 2);
    assert!(!matcher.is_replaying());

    // Advance past end is a no-op
    matcher.advance();
    assert_eq!(matcher.position(), 2);
}

#[test]
fn matcher_replays_multiple_activities_in_sequence() {
    let id1 = ActivityExecId::new();
    let id2 = ActivityExecId::new();
    let output1 = serde_json::json!({"email_id": "msg-001"});
    let output2 = serde_json::json!({"charge_id": "ch-999"});

    let events = vec![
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

    let mut matcher = HistoryMatcher::new(events);

    let r1 = matcher.match_activity("send_email");
    assert_eq!(r1, HistoryMatch::Matched { output: output1 });

    let r2 = matcher.match_activity("charge_payment");
    assert_eq!(r2, HistoryMatch::Matched { output: output2 });

    assert!(!matcher.is_replaying());
}

#[test]
fn matcher_rewinds_to_later_sibling_when_earlier_activity_is_in_progress() {
    let earlier_id = ActivityExecId::new();
    let later_id = ActivityExecId::new();
    let later_output = serde_json::json!({"done": "later"});

    let events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id: earlier_id,
            name: "slow_task".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityStarted {
            activity_id: earlier_id,
            worker_id: WorkerId::new("worker-a"),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: later_id,
            name: "fast_task".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: later_id,
            output: later_output.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    assert_eq!(
        matcher.match_activity("slow_task"),
        HistoryMatch::ActivityInProgress {
            activity_id: earlier_id
        }
    );
    assert_eq!(
        matcher.position(),
        2,
        "in-progress replay must rewind to the first interleaved sibling command"
    );

    assert_eq!(
        matcher.match_activity("fast_task"),
        HistoryMatch::Matched {
            output: later_output
        }
    );
    assert!(!matcher.is_replaying());
}

#[test]
fn matcher_treats_reset_fork_marker_as_informational() {
    let activity_id = ActivityExecId::new();
    let output = serde_json::json!({"ok": true});
    let events = vec![
        WorkflowEvent::WorkflowResetFork {
            reset_from_exec_id: ExecutionId::new(),
            reset_to_event_id: 0,
            reason: "bad deploy".into(),
            operator_id: "oncall".into(),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "resume_work".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: output.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_activity("resume_work");
    assert_eq!(result, HistoryMatch::Matched { output });
    assert!(!matcher.is_replaying());
}

#[test]
fn matcher_timer_peek_respects_unconsumed_marker_and_preserves_signal() {
    let mut matcher = HistoryMatcher::new(vec![
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: Value::Bool(true),
        },
        update_done(UpdateId::new(), 1),
        WorkflowEvent::ExternalSignalDelivered {
            signal_id: ExternalSignalId::new(),
        },
        WorkflowEvent::MarkerRecorded {
            name: "patch:x".into(),
            details: serde_json::json!(1),
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("deadline"),
            duration_secs: 30,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("deadline"),
        },
    ]);

    assert!(!matcher.is_timer_started_next("deadline"));
    assert!(matcher.deprecate_patch("x"));
    assert!(!matcher.is_timer_started_next("other"));
    assert!(matcher.is_timer_started_next("deadline"));
    assert_eq!(matcher.position(), 0);
    assert!(matches!(
        matcher.match_timer("deadline"),
        HistoryMatch::Matched { .. }
    ));
    assert_eq!(
        matcher.match_signal("approved"),
        HistoryMatch::Matched {
            output: Value::Bool(true)
        }
    );
}

#[test]
fn matcher_timer_started_peek_skips_detached_spawn() {
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::ChildWorkflowSpawnedDetached {
            child_id,
            workflow_name: "condition_sidecar".into(),
            input: Value::Null,
            parent_close_policy: ParentClosePolicy::Abandon,
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("condition-timeout"),
            duration_secs: 30,
        },
    ];
    let matcher = HistoryMatcher::new(events);

    assert!(
        matcher.is_timer_started_next("condition-timeout"),
        "timer peek should skip an unconsumed detached-spawn event"
    );
}

#[test]
fn matcher_history_contains_timer_started_scans_whole_history() {
    // Present regardless of cursor position or consumption.
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"ok": true}),
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("__signal_timeout:1:approval"),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("__signal_timeout:1:approval"),
        },
    ];
    let matcher = HistoryMatcher::new(events);
    assert!(
        matcher.history_contains_timer_started("__signal_timeout:1:approval"),
        "the armed deadline timer must be found anywhere in history"
    );
    assert!(
        !matcher.history_contains_timer_started("__signal_timeout:1:other"),
        "a different timer id must not match"
    );
}

#[test]
fn matcher_history_contains_timer_started_false_when_never_armed() {
    // The stashed-signal short-circuit case: a signal arrived before the
    // race started, so no TimerStarted was ever recorded.
    let events = vec![WorkflowEvent::SignalReceived {
        signal_name: "approval".into(),
        payload: serde_json::json!({"approved": false}),
    }];
    let matcher = HistoryMatcher::new(events);
    assert!(
        !matcher.history_contains_timer_started("__signal_timeout:1:approval"),
        "no teardown target exists when the deadline timer was never armed"
    );
}

#[test]
fn matcher_replays_signal_payload() {
    let events = vec![WorkflowEvent::SignalReceived {
        signal_name: "approved".into(),
        payload: serde_json::json!({"ok": true}),
    }];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_signal("approved");
    assert_eq!(
        result,
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true}),
        }
    );
}

#[test]
fn matcher_skips_unrelated_signals_while_waiting() {
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!({"reason": "manual"}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_signal("approved");
    assert_eq!(
        result,
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true}),
        }
    );
    assert_eq!(
        matcher.position(),
        2,
        "cursor should advance beyond matched signal to avoid stale divergences"
    );
}

#[test]
fn matcher_preserves_unrelated_signal_for_later_wait() {
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!({"reason": "manual"}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let approved = matcher.match_signal("approved");
    assert_eq!(
        approved,
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true}),
        }
    );

    let cancel = matcher.match_signal("cancel");
    assert_eq!(
        cancel,
        HistoryMatch::Matched {
            output: serde_json::json!({"reason": "manual"}),
        }
    );
}

// ── claim_pending_signal (issue #546: push-based signal handlers) ──────

/// Strips event indices for assertions that only care about payloads.
fn payloads_only(claimed: Vec<(usize, Value)>) -> Vec<Value> {
    claimed.into_iter().map(|(_, payload)| payload).collect()
}

#[test]
fn claim_pending_signal_returns_matching_payloads_in_order() {
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!({"seq": 1}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!({"seq": 2}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let claimed = payloads_only(matcher.claim_pending_signal("cancel"));
    assert_eq!(
        claimed,
        vec![serde_json::json!({"seq": 1}), serde_json::json!({"seq": 2})]
    );
}

#[test]
fn claim_pending_signal_ignores_other_names() {
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!({"reason": "manual"}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let claimed = payloads_only(matcher.claim_pending_signal("cancel"));
    assert_eq!(claimed, vec![serde_json::json!({"reason": "manual"})]);
}

#[test]
fn claim_pending_signal_is_idempotent_within_one_matcher() {
    let events = vec![WorkflowEvent::SignalReceived {
        signal_name: "cancel".into(),
        payload: serde_json::json!({"reason": "manual"}),
    }];
    let mut matcher = HistoryMatcher::new(events);
    let first = payloads_only(matcher.claim_pending_signal("cancel"));
    assert_eq!(first, vec![serde_json::json!({"reason": "manual"})]);

    // Calling again must not re-deliver the same event.
    let second = matcher.claim_pending_signal("cancel");
    assert_eq!(second, [] as [(usize, serde_json::Value); 0]);
}

#[test]
fn claim_pending_signal_claims_events_already_stashed_by_another_scan() {
    // An earlier scan for an unrelated activity stashes the "cancel" signal
    // into `pending_signals` on its way past it. `claim_pending_signal` must
    // still find it there even though it never appeared at the raw scan
    // position the claim itself would have looked at.
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!({"reason": "manual"}),
        },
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
    ];
    let mut matcher = HistoryMatcher::new(events);
    // Scanning for the activity stashes the interleaved "cancel" signal.
    let activity_result = matcher.match_activity("send_email");
    assert!(matches!(activity_result, HistoryMatch::Matched { .. }));

    let claimed = payloads_only(matcher.claim_pending_signal("cancel"));
    assert_eq!(claimed, vec![serde_json::json!({"reason": "manual"})]);
}

#[test]
fn claim_pending_signal_does_not_advance_past_an_unconsumed_activity() {
    // The core regression this refactor fixes (PR #890 review, "eager
    // dispatch ignores history order"). Take a signal recorded AFTER an
    // ActivityScheduled/Completed pair the workflow has not reached yet in
    // this replay cycle. It must NOT be visible to a push handler. Only
    // once the workflow's own code actually matches that activity (and
    // the cursor advances past it) does the signal become claimable.
    let activity_id = ActivityExecId::new();
    let events = vec![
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
    let mut matcher = HistoryMatcher::new(events);

    // Registering (and pumping) a handler before the workflow body has
    // matched the activity must see nothing yet.
    let claimed = matcher.claim_pending_signal("cancel");
    assert!(
        claimed.is_empty(),
        "must not claim a signal recorded after an unconsumed activity: {claimed:?}"
    );

    // The workflow body now actually reaches the activity call.
    let activity_result = matcher.match_activity("send_email");
    assert!(matches!(activity_result, HistoryMatch::Matched { .. }));

    // Only now is the trailing signal visible.
    let claimed = payloads_only(matcher.claim_pending_signal("cancel"));
    assert_eq!(claimed, vec![serde_json::json!({"reason": "manual"})]);
}

#[test]
fn claim_pending_signal_does_not_steal_from_pull_based_wait() {
    // A later `wait_for_signal`/`match_signal` call for the same name must
    // never see an event that a prior `claim_pending_signal` call already
    // claimed. Issue #546 AC: no double-delivery between push and pull.
    let events = vec![WorkflowEvent::SignalReceived {
        signal_name: "cancel".into(),
        payload: serde_json::json!({"reason": "manual"}),
    }];
    let mut matcher = HistoryMatcher::new(events);
    let claimed = payloads_only(matcher.claim_pending_signal("cancel"));
    assert_eq!(claimed, vec![serde_json::json!({"reason": "manual"})]);

    let pulled = matcher.match_signal("cancel");
    assert_eq!(
        pulled,
        HistoryMatch::NoMatch,
        "the signal was already claimed by the push handler"
    );
}

#[test]
fn match_signal_does_not_steal_from_a_prior_claim() {
    // Symmetric to the above: once `match_signal` (pull) has consumed an
    // event, a later `claim_pending_signal` call for the same name must not
    // see it again either.
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!({"seq": 1}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!({"seq": 2}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let pulled = matcher.match_signal("cancel");
    assert_eq!(
        pulled,
        HistoryMatch::Matched {
            output: serde_json::json!({"seq": 1})
        }
    );

    let claimed = payloads_only(matcher.claim_pending_signal("cancel"));
    assert_eq!(
        claimed,
        vec![serde_json::json!({"seq": 2})],
        "only the not-yet-pulled event should be delivered to the handler"
    );
}

#[test]
fn claim_pending_signal_returns_empty_when_none_recorded() {
    let events = vec![WorkflowEvent::SignalReceived {
        signal_name: "approved".into(),
        payload: serde_json::json!({"ok": true}),
    }];
    let mut matcher = HistoryMatcher::new(events);
    let claimed = matcher.claim_pending_signal("cancel");
    assert_eq!(claimed, [] as [(usize, serde_json::Value); 0]);
}

#[test]
fn claim_pending_signal_does_not_steal_from_an_open_signal_timeout_race() {
    // Regression: a push handler registered for the same name as an
    // in-flight signal-or-deadline race (issue #476) must not claim the
    // race's own signal. Doing so used to silently flip the race outcome
    // from SignalWon to TimerWon, even though the signal genuinely arrived
    // before the deadline.
    let timer_id = "__signal_timeout:1:approval";
    let events = vec![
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

    // A push handler registered first (the idiomatic top-of-function
    // ordering) must not be able to claim the race's own signal. The
    // still-open race's own TimerStarted also hard-blocks the cursor
    // from reaching it at all. So this test checks the belt-and-suspenders
    // reservation independently of that blocking behavior.
    let mut matcher = HistoryMatcher::new(events);
    let claimed = matcher.claim_pending_signal("approval");
    assert!(
        claimed.is_empty(),
        "the signal is reserved for the open race and must not be claimed: {claimed:?}"
    );

    // The race must still resolve exactly as it would with no push
    // handler involved at all.
    let result = matcher.match_signal_or_timer("approval", timer_id, Some(300));
    assert_eq!(
        result,
        SignalOrTimerMatch::SignalWon {
            payload: serde_json::json!({"approved": true})
        },
        "the race must still see its own signal after a push-handler claim attempt"
    );
}

#[test]
fn claim_pending_signal_reserves_only_the_racing_occurrence_not_other_signals() {
    // A second, unrelated "approval" delivery, recorded well after the
    // race already resolved, is a separate signal. It must still be freely
    // available to a push handler once the workflow's own code has driven
    // the cursor past the resolved race.
    let timer_id = "__signal_timeout:1:approval";
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new(timer_id),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new(timer_id),
        },
        // Arrives only after the race already resolved (TimerWon) --
        // an ordinary, unreserved signal for a push handler to claim.
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true, "late": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_signal_or_timer("approval", timer_id, Some(300));
    assert_eq!(result, SignalOrTimerMatch::TimerWon);

    let claimed = payloads_only(matcher.claim_pending_signal("approval"));
    assert_eq!(
        claimed,
        vec![serde_json::json!({"approved": true, "late": true})],
        "a signal recorded after the race already resolved is not reserved"
    );
}

#[test]
fn claim_pending_signal_claims_signals_unrelated_to_any_race() {
    // A push handler for a name that has no signal-or-timer race at all
    // must be entirely unaffected by the reservation check.
    let events = vec![WorkflowEvent::SignalReceived {
        signal_name: "cancel".into(),
        payload: serde_json::json!({"reason": "manual"}),
    }];
    let mut matcher = HistoryMatcher::new(events);
    let claimed = payloads_only(matcher.claim_pending_signal("cancel"));
    assert_eq!(claimed, vec![serde_json::json!({"reason": "manual"})]);
}

#[test]
fn claim_pending_signal_only_reserves_the_first_racing_signal_not_a_later_one() {
    // Regression (PR #890): the race resolves at the FIRST matching
    // signal (match_signal_or_timer never looks past it), so only that
    // occurrence is reserved. A second same-name delivery recorded before
    // the timer fires is unrelated to the race. It becomes claimable once
    // the race has resolved and the cursor has moved past it.
    let timer_id = "__signal_timeout:1:approval";
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new(timer_id),
            duration_secs: 300,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"seq": 1}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"seq": 2}),
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new(timer_id),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_signal_or_timer("approval", timer_id, Some(300));
    assert_eq!(
        result,
        SignalOrTimerMatch::SignalWon {
            payload: serde_json::json!({"seq": 1})
        },
        "the race must resolve on its own (first) signal"
    );

    let claimed = payloads_only(matcher.claim_pending_signal("approval"));
    assert_eq!(
        claimed,
        vec![serde_json::json!({"seq": 2})],
        "only the first occurrence was reserved for the race; the second is ordinary"
    );
}

#[test]
fn claim_pending_signal_reserves_one_occurrence_per_concurrent_race() {
    // Regression (PR #890): two CONCURRENT signal-or-deadline races for
    // the same name each need their OWN signal occurrence, in start order.
    // During replay, match_signal_or_timer's scan for the first-started race
    // runs first. So it consumes the first available occurrence and leaves
    // the second for the race started second. The old code closed every
    // open race for the name on the first resolving signal, not just the
    // oldest. That let a push handler steal the second race's own signal.
    let timer_a = "__signal_timeout:1:approval";
    let timer_b = "__signal_timeout:2:approval";
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new(timer_a),
            duration_secs: 300,
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new(timer_b),
            duration_secs: 300,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"seq": 1}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"seq": 2}),
        },
    ];

    let mut matcher = HistoryMatcher::new(events);
    let claimed = matcher.claim_pending_signal("approval");
    assert!(
        claimed.is_empty(),
        "both signals are reserved -- one per concurrent race, neither available to a push handler: {claimed:?}"
    );
}

// ── try_claim_pending_signal (issue #775: non-blocking signal drain) ────

#[test]
fn try_claim_pending_signal_returns_oldest_only_leaving_rest() {
    // The single-claim sibling of `claim_pending_signal`. It must return
    // exactly the OLDEST buffered matching signal (FIFO recorded-history
    // order). Every later occurrence must stay claimable by a following
    // call. This is the matcher-level engine for `try_receive_signal`.
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "event".into(),
            payload: serde_json::json!({"seq": 1}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "event".into(),
            payload: serde_json::json!({"seq": 2}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let first = matcher.try_claim_pending_signal("event");
    assert_eq!(first, Some(serde_json::json!({"seq": 1})));

    // The remaining occurrence is still available to the next call — a
    // single try-claim never drains more than one.
    let rest = payloads_only(matcher.claim_pending_signal("event"));
    assert_eq!(rest, vec![serde_json::json!({"seq": 2})]);

    // And a third call sees nothing.
    assert_eq!(matcher.try_claim_pending_signal("event"), None);
}

#[test]
fn try_claim_pending_signal_returns_none_when_none() {
    let events = vec![WorkflowEvent::SignalReceived {
        signal_name: "other".into(),
        payload: serde_json::json!({"ok": true}),
    }];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(matcher.try_claim_pending_signal("event"), None);
}

#[test]
fn try_claim_pending_signal_skips_an_open_signal_timeout_race() {
    // Symmetric to `claim_pending_signal_does_not_steal_from_an_open_signal_timeout_race`:
    // the non-blocking try-claim must never resolve a signal reserved for
    // an in-flight signal-or-deadline race (issue #476). The race's own
    // unconsumed `TimerStarted` also blocks the cursor from reaching the
    // signal, so this asserts the belt-and-suspenders reservation guard.
    let timer_id = "__signal_timeout:1:approval";
    let events = vec![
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
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.try_claim_pending_signal("approval"),
        None,
        "the signal is reserved for the open race and must not be try-claimed"
    );

    // The race must still resolve exactly as it would with no drain attempt.
    let result = matcher.match_signal_or_timer("approval", timer_id, Some(300));
    assert_eq!(
        result,
        SignalOrTimerMatch::SignalWon {
            payload: serde_json::json!({"approved": true})
        }
    );
}

#[test]
fn try_claim_pending_signal_does_not_advance_past_an_unconsumed_activity() {
    // Mirrors `claim_pending_signal_does_not_advance_past_an_unconsumed_activity`:
    // a signal recorded AFTER an activity the workflow has not reached yet
    // in this replay cycle is invisible to a non-blocking try-claim.
    let activity_id = ActivityExecId::new();
    let events = vec![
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
    let mut matcher = HistoryMatcher::new(events);

    assert_eq!(
        matcher.try_claim_pending_signal("event"),
        None,
        "must not claim a signal recorded after an unconsumed activity"
    );

    // Once the workflow's own code matches the activity and the cursor
    // advances past it, the trailing signal becomes claimable.
    let activity_result = matcher.match_activity("send_email");
    assert!(matches!(activity_result, HistoryMatch::Matched { .. }));

    assert_eq!(
        matcher.try_claim_pending_signal("event"),
        Some(serde_json::json!({"seq": 1}))
    );
}

#[test]
fn try_claim_then_claim_all_no_double_delivery() {
    // A try-claim (single) followed by a claim-all (rest) must never
    // re-deliver the already-claimed occurrence.
    let events = vec![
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
    let mut matcher = HistoryMatcher::new(events);

    let first = matcher.try_claim_pending_signal("event");
    assert_eq!(first, Some(serde_json::json!({"seq": 1})));

    let rest = payloads_only(matcher.claim_pending_signal("event"));
    assert_eq!(
        rest,
        vec![serde_json::json!({"seq": 2}), serde_json::json!({"seq": 3})],
        "the try-claimed occurrence must not reappear in the drain-all"
    );
}

#[test]
fn try_claim_pending_signal_drains_a_signal_that_lost_a_resolved_timer_race() {
    // The AC7 "already lost a resolved TimerWon race is fair game" claim,
    // made concrete for the non-blocking drain. Here a signal is recorded
    // AFTER its race timer FIRED (TimerStarted, TimerFired, then
    // SignalReceived). It never reserved the occurrence, because the timer
    // resolved the race before the signal arrived. So it is drainable once
    // the workflow's own code has driven the cursor past the resolved race.
    let timer_id = "__signal_timeout:0:approval";
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new(timer_id),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new(timer_id),
        },
        // The late loser: recorded after the race already resolved TimerWon.
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true, "late": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    // The reservation index build never reserved this occurrence — the
    // resolved timer is not in `open_race_timers` when the signal is seen.
    assert!(
        matcher.race_reserved_signal_events.is_empty(),
        "a signal recorded after its race timer fired must not be reserved"
    );

    // Resolve the race exactly as the workflow's own code would (TimerWon).
    let result = matcher.match_signal_or_timer("approval", timer_id, Some(300));
    assert_eq!(result, SignalOrTimerMatch::TimerWon);

    // The late loser is now drainable via the non-blocking try-claim.
    assert_eq!(
        matcher.try_claim_pending_signal("approval"),
        Some(serde_json::json!({"approved": true, "late": true})),
        "a signal that lost a resolved TimerWon race is fair game for a drain"
    );
}

#[test]
fn matcher_allows_non_signal_command_after_out_of_order_signal_match() {
    let timer_id = TimerId::new("cooldown");
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!({"reason": "manual"}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 5,
        },
        WorkflowEvent::TimerFired { timer_id },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let approved = matcher.match_signal("approved");
    assert!(matches!(approved, HistoryMatch::Matched { .. }));

    let timer = matcher.match_timer("cooldown");
    assert_eq!(
        timer,
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
}

#[test]
fn matcher_activity_skips_signal_ingested_before_activity_scheduled() {
    // A signal arrives before the workflow runs its first activity.
    // ingest_pending_signals would place SignalReceived at position 0
    // (the first position after WorkflowStarted is skipped).
    // match_activity must buffer the early signal and still find
    // ActivityScheduled + ActivityCompleted.
    let activity_id = ActivityExecId::new();
    let output = serde_json::json!({"email_id": "msg-001"});
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "send_email".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: output.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let activity = matcher.match_activity("send_email");
    assert_eq!(
        activity,
        HistoryMatch::Matched { output },
        "match_activity should skip the early signal and replay the activity"
    );

    // The buffered signal must be deliverable via a subsequent match_signal call.
    let signal = matcher.match_signal("approved");
    assert_eq!(
        signal,
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true})
        },
        "signal buffered during match_activity should be returned by match_signal"
    );
}

#[test]
fn matcher_timer_skips_signal_ingested_before_timer_started() {
    // Same scenario as above but for a timer: signal arrives before the
    // timer is started, so it sits before TimerStarted in history.
    let timer_id = TimerId::new("cooldown");
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 30,
        },
        WorkflowEvent::TimerFired { timer_id },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let timer = matcher.match_timer("cooldown");
    assert_eq!(
        timer,
        HistoryMatch::Matched {
            output: Value::Null
        },
        "match_timer should skip the early signal and replay the timer"
    );

    let signal = matcher.match_signal("approved");
    assert_eq!(
        signal,
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true})
        },
        "signal buffered during match_timer should be returned by match_signal"
    );
}

#[test]
fn matcher_timer_skips_signal_interleaved_between_started_and_fired() {
    // A signal is recorded while the timer is pending (between TimerStarted
    // and TimerFired in history). match_timer must skip it and still find
    // TimerFired.
    let timer_id = TimerId::new("cooldown");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 30,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
        WorkflowEvent::TimerFired { timer_id },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let timer = matcher.match_timer("cooldown");
    assert_eq!(
        timer,
        HistoryMatch::Matched {
            output: Value::Null
        },
        "match_timer should skip signals between TimerStarted and TimerFired"
    );

    let signal = matcher.match_signal("approved");
    assert_eq!(
        signal,
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true})
        },
        "signal buffered during timer scan should be returned by match_signal"
    );
}

#[test]
fn matcher_timer_reaches_fire_past_interleaved_reset() {
    // Issue #768: a sibling branch `reset()` of another timer records
    // `[TimerCancelled(idle), TimerStarted(idle)]` between this
    // `ctx.timer("sleep")`'s own TimerStarted and its TimerFired. The fire
    // scan must step over BOTH the cancel AND the paired re-arm and still
    // reach the fire. Skipping only the cancel would STOP on the re-arm and
    // return NoMatch. That fails strict replay and re-parks a fired timer.
    let events = vec![ts("sleep", 30), tc("idle"), ts("idle", 300), tf("sleep")];
    let mut m = HistoryMatcher::new(events);
    assert_eq!(
        m.match_timer("sleep"),
        HistoryMatch::Matched {
            output: Value::Null
        },
        "the primary timer must reach its fire past an interleaved reset"
    );
    // The interleaved reset stays claimable afterward, in order (the reset's
    // cancel then its re-arm) — both were skipped without being consumed.
    assert!(
        matches!(m.match_timer_cancel("idle"), HistoryMatch::Matched { .. }),
        "reset's TimerCancelled must still be claimable"
    );
    assert!(
        matches!(m.match_timer_arm("idle", 300), HistoryMatch::Matched { .. }),
        "reset's re-arm TimerStarted must still be claimable"
    );
}

#[test]
fn matcher_signal_scan_skips_interleaved_reset() {
    // Issue #768: a `wait_for_signal` polled before a same-cycle
    // `reset()` branch sees `[TimerCancelled(idle), TimerStarted(idle),
    // SignalReceived]`. The signal scan must step over BOTH timer events and
    // still match the signal. Skipping only the cancel would STOP on the
    // re-arm and wrongly report a missing signal.
    let events = vec![
        tc("idle"),
        ts("idle", 300),
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
    ];
    let mut m = HistoryMatcher::new(events);
    assert_eq!(
        m.match_signal("approved"),
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true})
        },
        "signal scan must step over an interleaved reset's [TimerCancelled, TimerStarted]"
    );
    // The interleaved reset stays claimable afterward (non-consuming skip).
    assert!(matches!(
        m.match_timer_cancel("idle"),
        HistoryMatch::Matched { .. }
    ));
    assert!(matches!(
        m.match_timer_arm("idle", 300),
        HistoryMatch::Matched { .. }
    ));
}

#[test]
fn matcher_signal_scan_leaves_a_stray_timer_unconsumed_for_the_cycle_guard() {
    // Take a `wait_for_signal` over a history carrying a STRAY, unconsumed
    // `TimerStarted` and no matching signal. Issue #768 requires that it
    // nd-blocks. It must not park forever on a signal that never arrives
    // (#603).
    //
    // Issue #950 moved WHERE that is decided. The matcher used to diverge
    // here. But at scan time a stray timer looks exactly like the timer of
    // an advertised `join!(wait_for_signal, ctx.timer)` mixed batch. The
    // sibling branch of that batch has not been polled yet. So diverging here
    // nd-blocked a supported composition on its first wake (PR #1245). The
    // scan now returns `NoMatch` and, crucially, leaves the event
    // UNCONSUMED. The end-of-cycle drift guard in `executor.rs` sees
    // that nothing claimed it and fails the cycle.
    //
    // So this asserts the two halves the cycle guard needs, not a verdict:
    // park, and the stray event still unclaimed. Two integration tests pin
    // the issue #768 outcome end to end:
    //
    // - `interleaved_sibling_signal_stray_timer_started_still_diverges`
    //   pins strict replay (`history_has_unconsumed_events()`).
    // - `stray_timer_before_signal_wait_blocks_instead_of_parking` pins the
    //   worker path (`first_unconsumed_command_event()`, issue #1791).
    let events = vec![ts("timer-1", 10)];
    let mut m = HistoryMatcher::new(events);
    assert_eq!(
        m.match_signal("my-signal"),
        HistoryMatch::NoMatch,
        "the scan must park rather than guess; the stray timer is caught at \
         the end of the cycle"
    );
    assert!(
        !m.is_consumed(0),
        "the stray timer must be left UNCONSUMED. Both end-of-cycle drift \
         guards key on it"
    );
    assert_eq!(
        m.first_unconsumed_command_event(),
        Some((0, "TimerStarted(timer-1)".to_string())),
        "the worker-path guard must see the same stray timer (issue #1791)"
    );
}

#[test]
fn matcher_signal_scan_parks_on_lone_open_deadline_timer() {
    // Issue #1071: a LONE reserved signal-or-deadline race timer
    // (`__signal_timeout:{seq}:{name}`, issue #476) has NO matching
    // `TimerFired` and NO signal. It represents a legitimate concurrent OPEN
    // `receive_signal_timeout` race whose signal has not arrived yet. A
    // plain `match_signal` over that history must return `NoMatch` (park
    // until the signal arrives), NOT `Diverged`.
    // The reserved-timer arm crosses it WITHOUT setting
    // `first_interleaved_command`. So the issue #768 stray-`TimerStarted`
    // park-forever guard does not falsely nd-block the open race.
    let events = vec![ts("__signal_timeout:0:go", 300)];
    let mut m = HistoryMatcher::new(events);
    assert_eq!(
        m.match_signal("go"),
        HistoryMatch::NoMatch,
        "a lone open signal-or-deadline race deadline timer must park (NoMatch), not diverge"
    );
}

#[test]
fn matcher_signal_scan_sequential_reset_then_signal_matches() {
    // Legit case: a sequential
    // `reset_timer(); receive_signal().await` records
    // `[TimerCancelled, TimerStarted, SignalReceived]`. The reset's own
    // matchers run FIRST and consume the two timer events. So when the
    // signal scan runs, they are already `is_consumed` (skipped at the top
    // of the loop). The signal must still be found → Matched.
    let events = vec![
        tc("idle"),
        ts("idle", 300),
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
    ];
    let mut m = HistoryMatcher::new(events);
    // The reset's matchers claim the timer events first (sequential order).
    assert!(matches!(
        m.match_timer_cancel("idle"),
        HistoryMatch::Matched { .. }
    ));
    assert!(matches!(
        m.match_timer_arm("idle", 300),
        HistoryMatch::Matched { .. }
    ));
    assert_eq!(
        m.match_signal("approved"),
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true})
        },
        "sequential reset then wait_for_signal with a later signal must match"
    );
}

#[test]
fn matcher_signal_scan_sequential_reset_no_signal_suspends() {
    // Legit suspend case: a sequential `reset_timer(); receive_signal()`
    // where the signal has NOT yet arrived records only
    // `[TimerCancelled, TimerStarted]`. The reset's matchers consume both
    // timer events first. So the signal scan crosses NOTHING unconsumed. It
    // must return `NoMatch` (a genuine suspend), NOT a false `Diverged`.
    let events = vec![tc("idle"), ts("idle", 300)];
    let mut m = HistoryMatcher::new(events);
    assert!(matches!(
        m.match_timer_cancel("idle"),
        HistoryMatch::Matched { .. }
    ));
    assert!(matches!(
        m.match_timer_arm("idle", 300),
        HistoryMatch::Matched { .. }
    ));
    assert_eq!(
        m.match_signal("approved"),
        HistoryMatch::NoMatch,
        "a consumed reset's timers with no signal yet must suspend, not diverge"
    );
}

// ── Pause/Resume replay transparency (issue #383) ─────────────────────

#[test]
fn matcher_timer_skips_pause_resume_between_started_and_fired() {
    // The operator paused while the workflow was waiting on a timer, then
    // resumed; the timer fired on resume. The pause/resume pair is recorded
    // between TimerStarted and TimerFired. match_timer must treat them as
    // no-ops and still find TimerFired — replay determinism is unchanged.
    let timer_id = TimerId::new("cooldown");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 30,
        },
        WorkflowEvent::WorkflowExecutionPaused {
            paused_at: jiff::Timestamp::now(),
            reason: Some("incident".into()),
            actor: "oncall".into(),
        },
        WorkflowEvent::WorkflowExecutionResumed {
            resumed_at: jiff::Timestamp::now(),
            actor: "oncall".into(),
        },
        WorkflowEvent::TimerFired { timer_id },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let timer = matcher.match_timer("cooldown");
    assert_eq!(
        timer,
        HistoryMatch::Matched {
            output: Value::Null
        },
        "match_timer must skip pause/resume events and still find TimerFired"
    );
}

#[test]
fn matcher_pause_resume_are_not_unconsumed_history() {
    // A trailing pause/resume pair (e.g. paused-and-resumed with no pending
    // work) must not be reported as unconsumed history. Otherwise the
    // executor would flag spurious non-determinism / never-settle.
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::WorkflowExecutionPaused {
            paused_at: jiff::Timestamp::now(),
            reason: None,
            actor: "oncall".into(),
        },
        WorkflowEvent::WorkflowExecutionResumed {
            resumed_at: jiff::Timestamp::now(),
            actor: "oncall".into(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    matcher.advance(); // skip WorkflowStarted
    assert!(
        !matcher.has_non_lifecycle_unconsumed(),
        "pause/resume events must be transparent to unconsumed-history checks"
    );
}

#[test]
fn matcher_activity_skips_pause_resume_between_scheduled_and_completed() {
    // Pause/resume recorded while an activity was in flight.
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::WorkflowExecutionPaused {
            paused_at: jiff::Timestamp::now(),
            reason: None,
            actor: "oncall".into(),
        },
        WorkflowEvent::WorkflowExecutionResumed {
            resumed_at: jiff::Timestamp::now(),
            actor: "oncall".into(),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!({"charged": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_activity("charge");
    assert_eq!(
        result,
        HistoryMatch::Matched {
            output: serde_json::json!({"charged": true})
        },
        "match_activity must skip pause/resume and find the recorded completion"
    );
}

// ── DLQ redrive transparency tests (issue #510) ───────────────────────

#[test]
fn redrive_marks_superseded_failed_and_redrive_transparent() {
    // History: started → activity scheduled+failed → WorkflowFailed (sealed
    // at quarantine) → WorkflowRedriven (operator reactivation). Both the
    // superseded WorkflowFailed (index 3) and the WorkflowRedriven (index 4)
    // must be transparent so command dispatch advances past them.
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
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityFailed {
            activity_id,
            error: "downstream down".into(),
            attempt: 3,
            error_type: "Error".into(),
            details: None,
            non_retryable: false,
        },
        WorkflowEvent::workflow_failed("downstream down"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: Some("downstream fixed".into()),
            activity_quarantine: false,
        },
    ];
    let matcher = HistoryMatcher::new(events);
    assert!(
        matcher.is_consumed(3),
        "the WorkflowFailed superseded by a redrive must be transparent"
    );
    assert!(
        matcher.is_consumed(4),
        "the WorkflowRedriven event must be transparent"
    );
    // The unrelated ActivityFailed must NOT be made transparent.
    assert!(
        !matcher.is_consumed(2),
        "only the immediately-preceding WorkflowFailed is superseded"
    );
}

#[test]
fn redrive_pair_passes_unconsumed_check() {
    // WorkflowRedriven is NOT a terminal-lifecycle event, so without the
    // transparency marking it would be flagged as unconsumed non-lifecycle
    // history. The redrive-anchored transparency excuses it.
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::workflow_failed("boom"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    matcher.advance(); // past WorkflowStarted
    assert!(
        !matcher.has_non_lifecycle_unconsumed(),
        "a redriven tail must be transparent to the unconsumed-history check"
    );
}

// ── Terminal-failure tail transparency tests (issue #952) ─────────────

/// Superseded by issue #952: a bare trailing `WorkflowFailed` used to stay
/// opaque. That made every in-progress `match_*` on a failed run diverge
/// (see the two known-limitation tests in `tests/integration/replayer_tests.rs`).
/// It is now transparent. A failing cycle's history is truncated by
/// construction, so nothing past the failure point needs verifying.
#[test]
fn bare_trailing_failed_is_transparent() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::workflow_failed("boom"),
    ];
    let matcher = HistoryMatcher::new(events);
    assert!(
        matcher.is_consumed(1),
        "a bare trailing WorkflowFailed must be transparent to in-progress matches"
    );
    assert!(matcher.has_terminal_failure_tail());
}

#[test]
fn in_progress_match_past_a_trailing_failed_is_no_match_not_diverged() {
    // The whole point of the tail: a workflow that issues a match attempt
    // and only then fails must observe "the run is failing" (NoMatch). It
    // must not observe a divergence. The failure is a payload-cap /
    // missing-handler / missing-store check.
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::workflow_failed("payload too large"),
    ];
    let mut matcher = HistoryMatcher::new(events);
    matcher.advance(); // past WorkflowStarted
    assert_eq!(
        matcher.match_child_workflow("some_child", &Value::Null),
        HistoryMatch::NoMatch,
        "a match attempt at the failing frontier must not diverge"
    );
    assert!(
        matcher.at_terminal_failure_frontier(),
        "all pre-terminal events consumed → the cursor is at the failing frontier"
    );
}

#[test]
fn terminal_failure_tail_spans_post_terminal_bookkeeping() {
    // A workflow-level retry (#523) appends WorkflowRetryScheduled AFTER the
    // sealed run's WorkflowFailed. The tail must still be recognised, and
    // every event in it transparent, or the retried run's history would keep
    // false-flagging.
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::workflow_failed("boom"),
        WorkflowEvent::WorkflowRetryScheduled {
            retry_exec_id: ExecutionId::new(),
            attempt: 2,
            fire_at: jiff::Timestamp::now(),
        },
    ];
    let matcher = HistoryMatcher::new(events);
    assert!(
        matcher.is_consumed(1),
        "the WorkflowFailed must be transparent"
    );
    assert!(
        matcher.is_consumed(2),
        "post-terminal bookkeeping in the tail must be transparent too"
    );
}

#[test]
fn a_failed_event_followed_by_real_history_is_not_a_tail() {
    // Guard against over-reach: only the LAST terminal block is transparent.
    // A WorkflowFailed with genuine command history after it must keep
    // today's behaviour. That is the #510 redrive shape, here without the
    // redrive marker. The redrive-anchored rule decides, not the tail rule.
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::workflow_failed("boom"),
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
    ];
    let matcher = HistoryMatcher::new(events);
    assert!(
        !matcher.is_consumed(1),
        "a WorkflowFailed with real history after it is not a terminal tail"
    );
    assert!(!matcher.has_terminal_failure_tail());
}

#[test]
fn completed_and_cancelled_tails_are_not_terminal_failure_tails() {
    // The relaxation is failure-only. A COMPLETED history is verified in
    // full, so its terminal event must stay opaque. An extra command at
    // that cursor is a genuine early-completion divergence.
    for terminal in [
        WorkflowEvent::WorkflowCompleted {
            output: Value::Null,
        },
        WorkflowEvent::WorkflowCancelled {
            reason: "operator".into(),
        },
    ] {
        let events = vec![
            WorkflowEvent::WorkflowStarted {
                input: Value::Null,
                timestamp: jiff::Timestamp::now(),
                last_completion_result: None,
                last_error: None,
                scheduled_time: None,
            },
            terminal,
        ];
        let matcher = HistoryMatcher::new(events);
        assert!(
            !matcher.has_terminal_failure_tail(),
            "only WorkflowFailed opens a terminal-failure tail"
        );
        assert!(!matcher.is_consumed(1));
    }
}

#[test]
fn redrive_tail_is_not_a_terminal_failure_tail() {
    // A redriven run is REOPENED, not failing. The #510 rule already makes
    // its superseded terminal transparent. The failing-frontier relaxations
    // (which suppress strict-replay divergence reporting) must NOT apply
    // to it.
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::workflow_failed("boom"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let matcher = HistoryMatcher::new(events);
    assert!(
        !matcher.has_terminal_failure_tail(),
        "a redrive reopens the run; it is not a failing tail"
    );
    assert!(
        matcher.is_consumed(1) && matcher.is_consumed(2),
        "the #510 redrive-anchored transparency is unchanged"
    );
}

/// A history with one drop release of `session` and an activity `charge`
/// after it. The release has a started and a completed event.
fn drop_release_history(session: uuid::Uuid) -> Vec<WorkflowEvent> {
    let release_id = ActivityExecId::new();
    let charge_id = ActivityExecId::new();
    vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: release_id,
            name: crate::context::SESSION_DROP_RELEASE_ACTIVITY_NAME.into(),
            input: Value::from(session.to_string()),
            queue: "gpu".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: charge_id,
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityStarted {
            activity_id: release_id,
            worker_id: crate::types::WorkerId::new("w"),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: release_id,
            output: Value::Null,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: charge_id,
            output: Value::from("ok"),
        },
    ]
}

/// Issue #2193: a drop release has no awaiter, so replay passes over its
/// records. The next activity still matches at its own position.
#[test]
fn a_drop_release_record_is_transparent_to_the_matcher() {
    let session = uuid::Uuid::new_v4();
    let mut matcher = HistoryMatcher::new(drop_release_history(session));
    for idx in [1, 3, 4] {
        assert!(
            matcher.is_consumed(idx),
            "event {idx} of the drop release must be transparent"
        );
    }
    assert!(!matcher.is_consumed(2), "an ordinary activity stays opaque");
    matcher.advance(); // past WorkflowStarted
    assert_eq!(
        matcher.match_activity("charge"),
        HistoryMatch::Matched {
            output: Value::from("ok")
        }
    );
    assert!(!matcher.has_non_lifecycle_unconsumed());
}

/// Issue #2193: a retried, timed-out or beating release stays transparent.
#[test]
fn every_record_shape_of_a_drop_release_is_transparent() {
    let session = uuid::Uuid::new_v4();
    let extra: [fn(ActivityExecId) -> WorkflowEvent; 3] = [
        |activity_id| WorkflowEvent::ActivityHeartbeat {
            activity_id,
            details: Value::Null,
        },
        |activity_id| WorkflowEvent::ActivityFailed {
            activity_id,
            error: "host gone".into(),
            attempt: 1,
            error_type: "Error".into(),
            details: None,
            non_retryable: false,
        },
        |activity_id| WorkflowEvent::ActivityTimedOut {
            activity_id,
            timeout_type: crate::error::TimeoutType::StartToClose,
        },
    ];
    for make in extra {
        let mut events = drop_release_history(session);
        let release_id = match &events[1] {
            WorkflowEvent::ActivityScheduled { activity_id, .. } => *activity_id,
            other => panic!("expected the release, got {other:?}"),
        };
        events.insert(4, make(release_id));
        let mut matcher = HistoryMatcher::new(events);
        assert!(
            matcher.is_consumed(4),
            "the extra record must be transparent"
        );
        matcher.advance(); // past WorkflowStarted
        assert!(matches!(
            matcher.match_activity("charge"),
            HistoryMatch::Matched { .. }
        ));
        assert!(!matcher.has_non_lifecycle_unconsumed());
    }
}

/// Issue #2193: the matcher reports which sessions history already
/// released, so a replayed drop issues nothing.
#[test]
fn the_matcher_reports_a_session_that_history_released() {
    let session = uuid::Uuid::new_v4();
    let matcher = HistoryMatcher::new(drop_release_history(session));
    assert!(matcher.has_drop_release(crate::types::SessionId::from_uuid(session)));
    assert!(!matcher.has_drop_release(crate::types::SessionId::from_uuid(uuid::Uuid::new_v4())));
}

/// Issue #952 x #510: a redrive REOPENS the run. So the abandoned-dispatch
/// records its failing cycle wrote must become transparent. Otherwise the
/// reopened cycle reads back "this dispatch failed" and can never re-issue
/// the work the operator redrove it to complete.
#[test]
fn a_redrive_makes_abandoned_dispatch_records_transparent() {
    let child_id = ExecutionId::new();
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "worker_child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            error_type: None,
            details: None,
            non_retryable: Some(true),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityFailed {
            activity_id,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            attempt: 1,
            error_type: "Error".into(),
            details: None,
            non_retryable: true,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    for idx in 1..=4 {
        assert!(
            matcher.is_consumed(idx),
            "event {idx} of the abandoned pair must be transparent after a redrive"
        );
    }
    matcher.advance(); // past WorkflowStarted
    assert_eq!(
        matcher.match_child_workflow("worker_child", &Value::Null),
        HistoryMatch::NoMatch,
        "the reopened run must re-dispatch the child live"
    );
}

/// Issue #1262: a failing cycle can record more than an abandoned
/// dispatch pair before it fails. Here it also records a
/// `MarkerRecorded` event after the dispatch. The marker is not an
/// abandoned-dispatch shape, so it needs its own transparency rule.
/// Without one, the cursor lands on the marker and reports `Diverged`
/// instead of allowing a live re-dispatch.
#[test]
fn a_marker_recorded_after_an_abandoned_dispatch_still_re_dispatches_live() {
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "worker_child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            error_type: None,
            details: None,
            non_retryable: Some(true),
        },
        WorkflowEvent::MarkerRecorded {
            name: "m".into(),
            details: Value::Null,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert!(
        matcher.is_consumed(3),
        "the marker the failing cycle wrote after the dispatch must be transparent too"
    );
    matcher.advance(); // past WorkflowStarted
    assert_eq!(
        matcher.match_child_workflow("worker_child", &Value::Null),
        HistoryMatch::NoMatch,
        "a durable record trailing the abandoned dispatch must not block re-dispatch"
    );
}

/// Issue #1262: the same defect occurs with no abandoned-dispatch pair
/// at all. A failing cycle can record a plain marker and then fail,
/// with no dispatch in between. The marker alone must not block the
/// redrive.
#[test]
fn a_bare_marker_before_a_redriven_terminal_still_re_dispatches_live() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "m".into(),
            details: Value::Null,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert!(
        matcher.is_consumed(1),
        "a bare marker recorded by the failing cycle must be transparent on redrive"
    );
    matcher.advance(); // past WorkflowStarted
    assert_eq!(
        matcher.match_child_workflow("worker_child", &Value::Null),
        HistoryMatch::NoMatch,
        "the reopened run must re-dispatch live instead of diverging on the marker"
    );
}

/// Negative control (issue #1262): a marker from an earlier,
/// non-superseded cycle must stay opaque across the redrive. That
/// cycle's own dispatch already completed before the failing cycle
/// started. If the walk swallows this marker instead, it silently
/// breaks `ctx.version()` and `ctx.patched()` positional matching for
/// a cycle the redrive never touched.
#[test]
fn a_marker_from_an_earlier_completed_cycle_stays_opaque_across_a_redrive() {
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "version:early".into(),
            details: Value::Null,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        // This completion ends the earlier cycle: everything before it,
        // including the marker above, is settled, non-superseded history.
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: Value::Null,
        },
        WorkflowEvent::MarkerRecorded {
            name: "m".into(),
            details: Value::Null,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let matcher = HistoryMatcher::new(events);
    assert!(
        !matcher.is_consumed(1),
        "the earlier cycle's own marker must stay positionally matchable"
    );
    assert!(
        matcher.is_consumed(4),
        "the failing cycle's own marker, past the last completion, must be transparent"
    );
}

/// Issue #1262, stronger negative control: an earlier cycle's version
/// marker must not just stay unconsumed. It must still answer
/// `match_version` with the recorded value after a redrive. A silent
/// value flip would be worse than a divergence: `match_version` never
/// reports `Diverged`, so a bug here has no loud symptom.
#[test]
fn a_redriven_run_still_reads_an_earlier_cycles_version_marker() {
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::MarkerRecorded {
            name: "version:early".into(),
            details: serde_json::json!(1),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        // This completion ends the earlier cycle: the version marker
        // above is settled, non-superseded history.
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: Value::Null,
        },
        WorkflowEvent::MarkerRecorded {
            name: "m".into(),
            details: Value::Null,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    matcher.advance(); // past WorkflowStarted, cursor at the version marker
    assert_eq!(
        matcher.match_version("early", 1, 1),
        1,
        "the earlier cycle's own version marker must still be read positionally"
    );
}

/// Issue #1262: `SideEffectRecorded` needs the same transparency as
/// `MarkerRecorded`. Both are durable, completion-free records. A
/// failing cycle can write either after the dispatch a redrive
/// re-issues.
#[test]
fn a_side_effect_recorded_after_an_abandoned_dispatch_still_re_dispatches_live() {
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "worker_child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            error_type: None,
            details: None,
            non_retryable: Some(true),
        },
        WorkflowEvent::SideEffectRecorded {
            kind: SideEffectKind::Uuid,
            name: None,
            value: serde_json::json!("11111111-1111-1111-1111-111111111111"),
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert!(
        matcher.is_consumed(3),
        "a side effect the failing cycle wrote after the dispatch must be transparent too"
    );
    matcher.advance(); // past WorkflowStarted
    assert_eq!(
        matcher.match_child_workflow("worker_child", &Value::Null),
        HistoryMatch::NoMatch,
        "a trailing side effect must not block re-dispatch"
    );
}

/// Issue #1262: the failing cycle can write more than one trailing
/// record. The walk must swallow the whole run, not just the last one.
#[test]
fn a_run_of_several_markers_after_an_abandoned_dispatch_is_fully_swallowed() {
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "worker_child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            error_type: None,
            details: None,
            non_retryable: Some(true),
        },
        WorkflowEvent::MarkerRecorded {
            name: "m1".into(),
            details: Value::Null,
        },
        WorkflowEvent::MarkerRecorded {
            name: "m2".into(),
            details: Value::Null,
        },
        WorkflowEvent::MarkerRecorded {
            name: "m3".into(),
            details: Value::Null,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    for idx in [3_usize, 4, 5] {
        assert!(
            matcher.is_consumed(idx),
            "marker {idx} in the trailing run must be transparent"
        );
    }
    matcher.advance(); // past WorkflowStarted
    assert_eq!(
        matcher.match_child_workflow("worker_child", &Value::Null),
        HistoryMatch::NoMatch,
        "a run of trailing markers must not block re-dispatch"
    );
}

/// Issue #1262: a marker sandwiched between two abandoned-dispatch
/// pairs. The walk must skip over the already-transparent second pair
/// to keep swallowing the marker behind it, not stop at the first
/// already-transparent index it meets.
#[test]
fn a_marker_sandwiched_between_two_abandoned_dispatch_pairs_is_swallowed() {
    let first_child = ExecutionId::new();
    let second_child = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id: first_child,
            workflow_name: "worker_child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id: first_child,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            error_type: None,
            details: None,
            non_retryable: Some(true),
        },
        WorkflowEvent::MarkerRecorded {
            name: "m".into(),
            details: Value::Null,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id: second_child,
            workflow_name: "worker_child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id: second_child,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            error_type: None,
            details: None,
            non_retryable: Some(true),
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    for idx in 1..=6 {
        assert!(
            matcher.is_consumed(idx),
            "event {idx} must be transparent: two abandoned pairs sandwiching a marker"
        );
    }
    matcher.advance(); // past WorkflowStarted
    assert_eq!(
        matcher.match_child_workflow("worker_child", &Value::Null),
        HistoryMatch::NoMatch,
        "the sandwiched marker must not block re-dispatch of either child"
    );
}

/// Issue #1262: an abandoned ACTIVITY dispatch, not a child workflow,
/// with a trailing marker. The new transparency rule is shape-agnostic,
/// so it must cover this event kind too.
#[test]
fn a_marker_after_an_abandoned_activity_dispatch_still_re_dispatches_live() {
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
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityFailed {
            activity_id,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            attempt: 1,
            error_type: "Error".into(),
            details: None,
            non_retryable: true,
        },
        WorkflowEvent::MarkerRecorded {
            name: "m".into(),
            details: Value::Null,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert!(
        matcher.is_consumed(3),
        "the marker trailing an abandoned activity dispatch must be transparent too"
    );
    matcher.advance(); // past WorkflowStarted
    assert_eq!(
        matcher.match_activity("charge"),
        HistoryMatch::NoMatch,
        "a trailing marker must not block re-dispatch of an abandoned activity"
    );
}

/// Issue #1262: a SECOND failing cycle, after the first redrive, writes
/// its own abandoned pair and marker. Those belong to the newest
/// terminal-failure tail, not the superseded cycle the first redrive
/// reopened, so they must stay positionally matchable.
#[test]
fn a_marker_written_after_the_last_redrive_stays_opaque() {
    let superseded_child = ExecutionId::new();
    let latest_child = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id: superseded_child,
            workflow_name: "worker_child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id: superseded_child,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            error_type: None,
            details: None,
            non_retryable: Some(true),
        },
        WorkflowEvent::MarkerRecorded {
            name: "m".into(),
            details: Value::Null,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id: latest_child,
            workflow_name: "worker_child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id: latest_child,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            error_type: None,
            details: None,
            non_retryable: Some(true),
        },
        WorkflowEvent::MarkerRecorded {
            name: "m2".into(),
            details: Value::Null,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
    ];
    let matcher = HistoryMatcher::new(events);
    for idx in [1_usize, 2, 3] {
        assert!(
            matcher.is_consumed(idx),
            "event {idx} preceded the redrive, so it must be transparent"
        );
    }
    for idx in [6_usize, 7, 8] {
        assert!(
            !matcher.is_consumed(idx),
            "event {idx} was written by the cycle that failed AFTER the \
             redrive, so it must stay positionally matchable"
        );
    }
}

/// Issue #1262: `TimerStarted`, `TimerCancelled`, and
/// `ChildWorkflowSpawnedDetached` are the other event kinds
/// `worker::terminal_command_policy` classifies `PreTerminalEvent` —
/// the same class as `MarkerRecorded` / `SideEffectRecorded`. A
/// failing cycle can write any of them after the dispatch a redrive
/// re-issues, and the walk must swallow them too.
#[test]
fn timer_and_detached_spawn_records_after_an_abandoned_dispatch_are_swallowed() {
    let child_id = ExecutionId::new();
    let detached_child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "worker_child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            error_type: None,
            details: None,
            non_retryable: Some(true),
        },
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("cooldown"),
            duration_secs: 30,
        },
        WorkflowEvent::TimerCancelled {
            timer_id: TimerId::new("cooldown"),
        },
        WorkflowEvent::ChildWorkflowSpawnedDetached {
            child_id: detached_child_id,
            workflow_name: "fire_and_forget".into(),
            input: Value::Null,
            parent_close_policy: crate::types::ParentClosePolicy::Abandon,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    for idx in 1..=6 {
        assert!(
            matcher.is_consumed(idx),
            "event {idx} must be transparent: a timer/detached-spawn tail"
        );
    }
    matcher.advance(); // past WorkflowStarted
    assert_eq!(
        matcher.match_child_workflow("worker_child", &Value::Null),
        HistoryMatch::NoMatch,
        "a trailing timer/detached-spawn run must not block re-dispatch"
    );
}

/// A redrive reopens only the cycles it superseded (issue #952 x #510). A
/// run that was redriven and then failed AGAIN wrote fresh
/// abandoned-dispatch records *after* that redrive. Those belong to the
/// terminal-failure tail's own cycle, so they stay positionally matchable.
/// The replay resolves the branch from its synthetic terminal. It does not
/// park on a dispatch that will never resolve.
#[test]
fn abandoned_records_written_after_the_last_redrive_stay_opaque() {
    let superseded_child = ExecutionId::new();
    let latest_child = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id: superseded_child,
            workflow_name: "worker_child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id: superseded_child,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            error_type: None,
            details: None,
            non_retryable: Some(true),
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id: latest_child,
            workflow_name: "worker_child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id: latest_child,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            error_type: None,
            details: None,
            non_retryable: Some(true),
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
    ];
    let mut matcher = HistoryMatcher::new(events);
    for idx in [1_usize, 2] {
        assert!(
            matcher.is_consumed(idx),
            "event {idx} preceded the redrive, so it must be transparent"
        );
    }
    for idx in [5_usize, 6] {
        assert!(
            !matcher.is_consumed(idx),
            "event {idx} was written by the cycle that failed AFTER the \
             redrive, so it must stay positionally matchable"
        );
    }
    matcher.advance(); // past WorkflowStarted
    assert!(
        matches!(
            matcher.match_child_workflow("worker_child", &Value::Null),
            HistoryMatch::Failed { ref error, .. } if error == crate::event::ABANDONED_DISPATCH_REASON
        ),
        "the re-dispatched child must resolve from its own synthetic terminal"
    );
}

/// An ACTIVITY's error string is the activity author's own message, so the
/// reserved reason alone can be produced by ordinary user code. Only the full
/// shape the engine writes counts as synthetic. A genuine failure that
/// happens to carry the same message keeps its real terminal. A redriven run
/// replays it, and does not re-dispatch the activity and repeat its side
/// effects.
#[test]
fn a_genuine_activity_failure_quoting_the_reason_is_not_an_abandoned_record() {
    let engine_written = ActivityExecId::new();
    let author_written = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: author_written,
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        // Same message, but a real activity terminal: a retried attempt,
        // retryable, and carrying structured details.
        WorkflowEvent::ActivityFailed {
            activity_id: author_written,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            attempt: 2,
            error_type: "Error".into(),
            details: Some(serde_json::json!({"code": 42})),
            non_retryable: false,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: engine_written,
            name: "refund".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityFailed {
            activity_id: engine_written,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            attempt: 1,
            error_type: "Error".into(),
            details: None,
            non_retryable: true,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let matcher = HistoryMatcher::new(events);
    for idx in [1_usize, 2] {
        assert!(
            !matcher.is_consumed(idx),
            "event {idx} is a genuine activity failure and must stay matchable"
        );
    }
    for idx in [3_usize, 4] {
        assert!(
            matcher.is_consumed(idx),
            "event {idx} carries the engine's exact abandoned shape, so a redrive \
             must make it transparent"
        );
    }
}

/// A genuine activity failure can quote the reserved reason. It can also
/// land on attempt 1, non-retryable, with no details — the full shape
/// the matcher checks (issue #1265). The synthetic path never writes an
/// `ActivityStarted` between the schedule and the failure: an abandoned
/// dispatch never actually ran. An intervening `ActivityStarted` is proof
/// this is a real terminal, and it must stay matchable. Otherwise a
/// redrive marks it transparent, the real `ActivityStarted` stays opaque,
/// and the reopened run parks on it instead of re-dispatching.
#[test]
fn a_genuine_activity_failure_with_an_intervening_started_is_not_an_abandoned_record() {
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
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityStarted {
            activity_id,
            worker_id: WorkerId::new("worker-1"),
        },
        // Quotes the engine's exact abandoned shape, but a real activity
        // ran and failed this way on its own.
        WorkflowEvent::ActivityFailed {
            activity_id,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            attempt: 1,
            error_type: "Error".into(),
            details: None,
            non_retryable: true,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let matcher = HistoryMatcher::new(events);
    for idx in [1_usize, 2, 3] {
        assert!(
            !matcher.is_consumed(idx),
            "event {idx} is a genuine activity failure and must stay matchable"
        );
    }
}

/// Two redrives, each with an activity, must not cross-contaminate (issue
/// #1265). Activity ids are fresh per dispatch. A real `ActivityStarted`
/// for one activity must never suppress the synthetic pair of an
/// unrelated, earlier one, even across a redrive boundary.
#[test]
fn a_later_genuine_activity_does_not_mask_an_earlier_synthetic_pair() {
    let synthetic_activity = ActivityExecId::new();
    let genuine_activity = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: synthetic_activity,
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityFailed {
            activity_id: synthetic_activity,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            attempt: 1,
            error_type: "Error".into(),
            details: None,
            non_retryable: true,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: genuine_activity,
            name: "refund".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityStarted {
            activity_id: genuine_activity,
            worker_id: WorkerId::new("worker-1"),
        },
        WorkflowEvent::ActivityFailed {
            activity_id: genuine_activity,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            attempt: 1,
            error_type: "Error".into(),
            details: None,
            non_retryable: true,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let matcher = HistoryMatcher::new(events);
    for idx in [1_usize, 2] {
        assert!(
            matcher.is_consumed(idx),
            "event {idx} is the pre-redrive synthetic pair and must stay transparent"
        );
    }
    for idx in [5_usize, 6, 7] {
        assert!(
            !matcher.is_consumed(idx),
            "event {idx} is a genuine activity failure and must stay matchable"
        );
    }
}

/// Without a redrive the same records are ordinary, positionally-matched
/// history: they are what makes a failing cycle's own replay resolvable.
#[test]
fn abandoned_dispatch_records_stay_opaque_without_a_redrive() {
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "worker_child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            error_type: None,
            details: None,
            non_retryable: Some(true),
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert!(!matcher.is_consumed(1) && !matcher.is_consumed(2));
    matcher.advance();
    assert!(
        matches!(
            matcher.match_child_workflow("worker_child", &Value::Null),
            HistoryMatch::Failed { .. }
        ),
        "the failing cycle's own replay resolves the branch from its record"
    );
}

/// A retried-then-redriven run: the redrive scan must skip the
/// post-terminal `WorkflowRetryScheduled` to reach the terminal it
/// supersedes.
#[test]
fn a_redrive_after_a_workflow_retry_still_supersedes_the_terminal() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::workflow_failed("boom"),
        WorkflowEvent::WorkflowRetryScheduled {
            retry_exec_id: ExecutionId::new(),
            attempt: 2,
            fire_at: jiff::Timestamp::now(),
        },
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let matcher = HistoryMatcher::new(events);
    assert!(
        matcher.is_consumed(1),
        "the superseded terminal must be transparent even behind a retry record"
    );
}

/// Issue #1262: post-terminal bookkeeping (`WorkflowRetryScheduled`,
/// `ChildWorkflowCascadeApplied`) carries no workflow command. The
/// workflow function never consumes it. It must be transparent on its
/// own, not only while a redrive searches for its superseded
/// terminal. A bare retry-then-redrive history with nothing else in
/// between must not diverge on the bookkeeping event itself.
#[test]
fn a_retry_then_redrive_with_no_dispatch_still_re_dispatches_live() {
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::workflow_failed("boom"),
        WorkflowEvent::WorkflowRetryScheduled {
            retry_exec_id: ExecutionId::new(),
            attempt: 2,
            fire_at: jiff::Timestamp::now(),
        },
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert!(
        matcher.is_consumed(2),
        "post-terminal bookkeeping must be transparent on its own"
    );
    matcher.advance(); // past WorkflowStarted
    assert_eq!(
        matcher.match_activity("charge"),
        HistoryMatch::NoMatch,
        "a retry record between the terminal and the redrive must not block re-dispatch"
    );
}

/// Issue #1262: the exact combination that motivated the fix above. A
/// failing cycle records an abandoned dispatch and a trailing marker.
/// The sealed run also picks up a workflow-level retry record before
/// the operator redrives it. The bookkeeping event must not stop the
/// tail walk before it reaches the marker behind it.
#[test]
fn a_marker_behind_retry_bookkeeping_still_re_dispatches_live() {
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "worker_child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id,
            error: crate::event::ABANDONED_DISPATCH_REASON.to_string(),
            error_type: None,
            details: None,
            non_retryable: Some(true),
        },
        WorkflowEvent::MarkerRecorded {
            name: "m".into(),
            details: Value::Null,
        },
        WorkflowEvent::workflow_failed("budget exceeded"),
        WorkflowEvent::WorkflowRetryScheduled {
            retry_exec_id: ExecutionId::new(),
            attempt: 2,
            fire_at: jiff::Timestamp::now(),
        },
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    for idx in 1..=5 {
        assert!(
            matcher.is_consumed(idx),
            "event {idx} must be transparent behind the retry bookkeeping too"
        );
    }
    matcher.advance(); // past WorkflowStarted
    assert_eq!(
        matcher.match_child_workflow("worker_child", &Value::Null),
        HistoryMatch::NoMatch,
        "retry bookkeeping must not stop the walk before it reaches the marker"
    );
}

#[test]
fn failing_frontier_requires_every_pre_terminal_event_consumed() {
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
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: Value::Null,
        },
        WorkflowEvent::workflow_failed("boom"),
    ];
    let mut matcher = HistoryMatcher::new(events);
    matcher.advance(); // past WorkflowStarted
    assert!(
        !matcher.at_terminal_failure_frontier(),
        "the recorded activity is still unconsumed — not at the frontier"
    );
    assert!(matches!(
        matcher.match_activity("charge"),
        HistoryMatch::Matched { .. }
    ));
    assert!(
        matcher.at_terminal_failure_frontier(),
        "with the activity consumed the cursor sits in the transparent tail"
    );
}

#[test]
fn command_dispatch_past_redriven_tail_is_live_not_diverged() {
    // After a redrive, the re-enqueued task re-issues the next command. With
    // the redriven tail transparent the cursor runs off the end → not
    // replaying → NoMatch (execute live), never a divergence against the
    // reopened terminal.
    let events = vec![
        WorkflowEvent::WorkflowStarted {
            input: Value::Null,
            timestamp: jiff::Timestamp::now(),
            last_completion_result: None,
            last_error: None,
            scheduled_time: None,
        },
        WorkflowEvent::workflow_failed("boom"),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    matcher.advance(); // past WorkflowStarted; transparent tail is skipped
    assert_eq!(
        matcher.match_activity("retry_me"),
        HistoryMatch::NoMatch,
        "a command re-issued past the redriven tail must execute live"
    );
}

// ── Local activity tests ──────────────────────────────────────────────

#[test]
fn matcher_replays_completed_local_activity() {
    let id = ActivityExecId::new();
    let output = serde_json::json!({"formatted": "hello"});
    let events = vec![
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
            output: output.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_local_activity("format_data");
    assert_eq!(result, HistoryMatch::Matched { output });
    assert_eq!(matcher.position(), 2);
    assert!(!matcher.is_replaying());
}

#[test]
fn matcher_local_activity_with_recorded_failures_returns_in_progress() {
    // The replay engine does not know max_attempts. So it always returns
    // LocalActivityInProgress when there is no completion event, even if
    // all retries may be exhausted. The worker checks max_attempts and
    // either returns last_error immediately or runs the next attempt.
    let id = ActivityExecId::new();
    let events = vec![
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
            error: "transient".into(),
            attempt: 1,
            retry_delay_ms: None,
        },
        WorkflowEvent::LocalActivityFailed {
            activity_id: id,
            error: "still failing".into(),
            attempt: 2,
            retry_delay_ms: None,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_local_activity("format_data");
    assert!(
        matches!(
            &result,
            HistoryMatch::LocalActivityInProgress {
                activity_id: rid,
                failed_attempts: 2,
                last_error: Some(e),
            } if *rid == id && e == "still failing"
        ),
        "expected LocalActivityInProgress with 2 failed attempts, got {result:?}"
    );
}

#[test]
fn matcher_local_activity_exhausted_event_returns_failed() {
    // LocalActivityExhausted is the authoritative terminal marker. Replay
    // must return Failed regardless of any current retry-policy value.
    let id = ActivityExecId::new();
    let events = vec![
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
            error: "transient".into(),
            attempt: 1,
            retry_delay_ms: None,
        },
        WorkflowEvent::LocalActivityExhausted {
            activity_id: id,
            error: "transient".into(),
            attempt: 1,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_local_activity("format_data");
    assert_eq!(
        result,
        HistoryMatch::Failed {
            error: "transient".into(),
            attempt: 1,
            error_type: "Error".into(),
            details: None,
            non_retryable: false,
        }
    );
}

#[test]
fn matcher_local_activity_skips_intermediate_failures_and_returns_completion() {
    let id = ActivityExecId::new();
    let output = serde_json::json!({"ok": true});
    let events = vec![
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
            error: "transient".into(),
            attempt: 1,
            retry_delay_ms: None,
        },
        WorkflowEvent::LocalActivityFailed {
            activity_id: id,
            error: "still transient".into(),
            attempt: 2,
            retry_delay_ms: None,
        },
        WorkflowEvent::LocalActivityCompleted {
            activity_id: id,
            output: output.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_local_activity("format_data");
    assert_eq!(result, HistoryMatch::Matched { output });
    assert_eq!(matcher.position(), 4);
}

#[test]
fn matcher_local_activity_no_match_at_end_of_history() {
    let mut matcher = HistoryMatcher::new(vec![]);
    let result = matcher.match_local_activity("format_data");
    assert_eq!(result, HistoryMatch::NoMatch);
}

#[test]
fn matcher_local_activity_detects_divergence_wrong_event_type() {
    let timer_id = TimerId::new("t1");
    let events = vec![WorkflowEvent::TimerStarted {
        timer_id,
        duration_secs: 10,
    }];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_local_activity("format_data");
    assert!(matches!(result, HistoryMatch::Diverged { .. }));
    if let HistoryMatch::Diverged {
        expected, actual, ..
    } = result
    {
        assert!(expected.contains("format_data"));
        assert!(actual.contains("TimerStarted"));
    }
}

#[test]
fn matcher_local_activity_detects_divergence_wrong_name() {
    let id = ActivityExecId::new();
    let events = vec![WorkflowEvent::LocalActivityScheduled {
        activity_id: id,
        name: "other_activity".into(),
        input: Value::Null,
        retry_policy: None,
        resolved: false,
        start_to_close_nanos: None,
    }];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_local_activity("format_data");
    assert!(matches!(result, HistoryMatch::Diverged { .. }));
    if let HistoryMatch::Diverged {
        expected, actual, ..
    } = result
    {
        assert!(expected.contains("format_data"));
        assert!(actual.contains("other_activity"));
    }
}

#[test]
fn matcher_local_activity_stashes_signals_during_retry_scan() {
    let id = ActivityExecId::new();
    let output = serde_json::json!({"ok": true});
    let events = vec![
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
            error: "transient".into(),
            attempt: 1,
            retry_delay_ms: None,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "abort".into(),
            payload: serde_json::json!({"reason": "user"}),
        },
        WorkflowEvent::LocalActivityCompleted {
            activity_id: id,
            output: output.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_local_activity("format_data");
    assert_eq!(result, HistoryMatch::Matched { output });

    // Signal buffered during scan must be deliverable later.
    let signal = matcher.match_signal("abort");
    assert_eq!(
        signal,
        HistoryMatch::Matched {
            output: serde_json::json!({"reason": "user"})
        }
    );
}

#[test]
fn matcher_replays_sequential_local_and_regular_activities() {
    let local_id = ActivityExecId::new();
    let regular_id = ActivityExecId::new();
    let local_out = serde_json::json!("formatted");
    let regular_out = serde_json::json!({"sent": true});
    let events = vec![
        WorkflowEvent::LocalActivityScheduled {
            activity_id: local_id,
            name: "format_data".into(),
            input: Value::Null,
            retry_policy: None,
            resolved: false,
            start_to_close_nanos: None,
        },
        WorkflowEvent::LocalActivityCompleted {
            activity_id: local_id,
            output: local_out.clone(),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id: regular_id,
            name: "send_email".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: regular_id,
            output: regular_out.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let r1 = matcher.match_local_activity("format_data");
    assert_eq!(r1, HistoryMatch::Matched { output: local_out });

    let r2 = matcher.match_activity("send_email");
    assert_eq!(
        r2,
        HistoryMatch::Matched {
            output: regular_out
        }
    );
    assert!(!matcher.is_replaying());
}

#[test]
fn matcher_activity_skips_signal_interleaved_between_scheduled_and_completed() {
    // A signal arrives while an activity is running (between ActivityScheduled
    // and ActivityCompleted in history). match_activity must skip it and find
    // ActivityCompleted.
    let activity_id = ActivityExecId::new();
    let output = serde_json::json!({"rows": 100});
    let events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "import_data".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "cancel".into(),
            payload: serde_json::json!({"reason": "manual"}),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: output.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let activity = matcher.match_activity("import_data");
    assert_eq!(
        activity,
        HistoryMatch::Matched { output },
        "match_activity should skip signals interleaved during activity execution"
    );

    let signal = matcher.match_signal("cancel");
    assert_eq!(
        signal,
        HistoryMatch::Matched {
            output: serde_json::json!({"reason": "manual"})
        },
        "signal buffered during activity scan should be returned by match_signal"
    );
}

#[test]
fn matcher_activity_preserves_detached_spawn_interleaved_before_completion() {
    let activity_id = ActivityExecId::new();
    let child_id = ExecutionId::new();
    let output = serde_json::json!({"rows": 100});
    let events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "import_data".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ChildWorkflowSpawnedDetached {
            child_id,
            workflow_name: "monitor".into(),
            input: Value::Null,
            parent_close_policy: ParentClosePolicy::Abandon,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: output.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    assert_eq!(
        matcher.match_activity("import_data"),
        HistoryMatch::Matched { output }
    );
    assert_eq!(
        matcher.match_detached_child_spawn("monitor", &Value::Null, ParentClosePolicy::Abandon,),
        HistoryMatch::DetachedChildSpawned { child_id }
    );
    assert!(!matcher.is_replaying());
}

#[test]
fn matcher_timer_preserves_detached_spawn_interleaved_before_fire() {
    let timer_id = TimerId::new("cooldown");
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 30,
        },
        WorkflowEvent::ChildWorkflowSpawnedDetached {
            child_id,
            workflow_name: "monitor".into(),
            input: Value::Null,
            parent_close_policy: ParentClosePolicy::Abandon,
        },
        WorkflowEvent::TimerFired { timer_id },
    ];
    let mut matcher = HistoryMatcher::new(events);

    assert_eq!(
        matcher.match_timer("cooldown"),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(
        matcher.match_detached_child_spawn("monitor", &Value::Null, ParentClosePolicy::Abandon,),
        HistoryMatch::DetachedChildSpawned { child_id }
    );
}

#[test]
fn matcher_local_activity_preserves_detached_spawn_interleaved_before_completion() {
    let activity_id = ActivityExecId::new();
    let child_id = ExecutionId::new();
    let output = serde_json::json!({"formatted": true});
    let events = vec![
        WorkflowEvent::LocalActivityScheduled {
            activity_id,
            name: "format_data".into(),
            input: Value::Null,
            retry_policy: None,
            resolved: false,
            start_to_close_nanos: None,
        },
        WorkflowEvent::ChildWorkflowSpawnedDetached {
            child_id,
            workflow_name: "monitor".into(),
            input: Value::Null,
            parent_close_policy: ParentClosePolicy::Abandon,
        },
        WorkflowEvent::LocalActivityCompleted {
            activity_id,
            output: output.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    assert_eq!(
        matcher.match_local_activity("format_data"),
        HistoryMatch::Matched { output }
    );
    assert_eq!(
        matcher.match_detached_child_spawn("monitor", &Value::Null, ParentClosePolicy::Abandon,),
        HistoryMatch::DetachedChildSpawned { child_id }
    );
}

#[test]
fn matcher_signal_wait_preserves_detached_spawn_before_later_signal() {
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::ChildWorkflowSpawnedDetached {
            child_id,
            workflow_name: "monitor".into(),
            input: Value::Null,
            parent_close_policy: ParentClosePolicy::Abandon,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    assert_eq!(
        matcher.match_signal("approved"),
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true})
        }
    );
    assert_eq!(
        matcher.match_detached_child_spawn("monitor", &Value::Null, ParentClosePolicy::Abandon,),
        HistoryMatch::DetachedChildSpawned { child_id }
    );
}

#[test]
fn matcher_external_activity_preserves_detached_spawn_before_external_completion() {
    let activity_id = ActivityExecId::new();
    let token = ExternalActivityToken::new();
    let child_id = ExecutionId::new();
    let output = serde_json::json!({"accepted": true});
    let events = vec![
        WorkflowEvent::ActivityAwaitingExternal {
            activity_id,
            token,
            name: "ship_order".into(),
            input: Value::Null,
            queue: "fulfillment".into(),
            schedule_to_close_secs: 60,
        },
        WorkflowEvent::ChildWorkflowSpawnedDetached {
            child_id,
            workflow_name: "monitor".into(),
            input: Value::Null,
            parent_close_policy: ParentClosePolicy::Abandon,
        },
        WorkflowEvent::ActivityCompletedExternally {
            activity_id,
            token,
            output: output.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    assert_eq!(
        matcher.match_external_activity("ship_order"),
        HistoryMatch::Matched { output }
    );
    assert_eq!(
        matcher.match_detached_child_spawn("monitor", &Value::Null, ParentClosePolicy::Abandon,),
        HistoryMatch::DetachedChildSpawned { child_id }
    );
}

/// One pending external activity, the event `between`, then its result.
fn external_with(between: WorkflowEvent, output: &Value) -> Vec<WorkflowEvent> {
    let activity_id = ActivityExecId::new();
    let token = ExternalActivityToken::new();
    vec![
        WorkflowEvent::ActivityAwaitingExternal {
            activity_id,
            token,
            name: "ship_order".into(),
            input: Value::Null,
            queue: "fulfillment".into(),
            schedule_to_close_secs: 60,
        },
        between,
        WorkflowEvent::ActivityCompletedExternally {
            activity_id,
            token,
            output: output.clone(),
        },
    ]
}

#[test]
fn match_external_activity_reads_past_a_side_effect() {
    let output = serde_json::json!({"accepted": true});
    let side_effect = WorkflowEvent::SideEffectRecorded {
        kind: SideEffectKind::Custom,
        name: Some("tag".into()),
        value: serde_json::json!(7),
    };
    let mut matcher = HistoryMatcher::new(external_with(side_effect, &output));

    assert_eq!(
        matcher.match_external_activity("ship_order"),
        HistoryMatch::Matched { output }
    );
    assert_eq!(
        matcher.match_side_effect("tag"),
        HistoryMatch::Matched {
            output: serde_json::json!(7)
        }
    );
    assert_eq!(matcher.first_unconsumed_command_event(), None);
}

#[test]
fn match_external_activity_reads_past_a_marker() {
    let output = serde_json::json!("done");
    let marker = WorkflowEvent::MarkerRecorded {
        name: "version:v1".into(),
        details: serde_json::json!(2),
    };
    let mut matcher = HistoryMatcher::new(external_with(marker, &output));

    assert_eq!(
        matcher.match_external_activity("ship_order"),
        HistoryMatch::Matched { output }
    );
    assert_eq!(matcher.match_version("v1", 1, 3), 2);
}

#[test]
fn match_external_activity_reads_past_a_sibling_timer_fire() {
    let output = serde_json::json!(1);
    let fired = WorkflowEvent::TimerFired {
        timer_id: TimerId::new("gate"),
    };
    let mut matcher = HistoryMatcher::new(external_with(fired, &output));

    assert_eq!(
        matcher.match_external_activity("ship_order"),
        HistoryMatch::Matched { output }
    );
    assert_eq!(matcher.match_timer_or_cancel("gate"), TimerFireMatch::Fired);
    assert_eq!(matcher.first_unconsumed_command_event(), None);
}

#[test]
fn a_pending_external_activity_rewinds_to_a_crossed_side_effect() {
    let mut events = external_with(
        WorkflowEvent::SideEffectRecorded {
            kind: SideEffectKind::Custom,
            name: Some("tag".into()),
            value: serde_json::json!(7),
        },
        &Value::Null,
    );
    events.pop();
    let mut matcher = HistoryMatcher::new(events);

    assert!(matches!(
        matcher.match_external_activity("ship_order"),
        HistoryMatch::AwaitingExternalCompletion { .. }
    ));
    assert_eq!(
        matcher.match_side_effect("tag"),
        HistoryMatch::Matched {
            output: serde_json::json!(7)
        }
    );
}

#[test]
fn matcher_external_signal_preserves_detached_spawn_before_delivery() {
    let signal_id = ExternalSignalId::new();
    let target = ExecutionId::new();
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target: crate::types::ExternalTarget::ExecutionId(target),
            signal_name: "poke".into(),
            payload: serde_json::json!({"n": 1}),
            idempotency_key: None,
        },
        WorkflowEvent::ChildWorkflowSpawnedDetached {
            child_id,
            workflow_name: "monitor".into(),
            input: Value::Null,
            parent_close_policy: ParentClosePolicy::Abandon,
        },
        WorkflowEvent::ExternalSignalDelivered { signal_id },
    ];
    let mut matcher = HistoryMatcher::new(events);

    assert_eq!(
        matcher.match_external_signal(&crate::types::ExternalTarget::ExecutionId(target), "poke"),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(
        matcher.match_detached_child_spawn("monitor", &Value::Null, ParentClosePolicy::Abandon,),
        HistoryMatch::DetachedChildSpawned { child_id }
    );
}

// ── match_signal_or_timer (issue #476) ────────────────────────────────

#[test]
fn signal_or_timer_signal_wins_when_recorded_before_timer_fired() {
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
    assert_eq!(
        result,
        SignalOrTimerMatch::SignalWon {
            payload: serde_json::json!({"approved": true})
        }
    );
}

#[test]
fn signal_or_timer_signal_win_consumes_stray_timer_fired() {
    // The durable timer fires after the signal already won. The stray
    // TimerFired must be consumed so subsequent matches do not diverge.
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
    assert_eq!(
        result,
        SignalOrTimerMatch::SignalWon {
            payload: serde_json::json!({"approved": true})
        }
    );
    assert!(
        !matcher.is_replaying(),
        "stray TimerFired must be consumed after the signal wins"
    );
}

#[test]
fn signal_or_timer_timer_wins_when_fired_first() {
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
    assert_eq!(result, SignalOrTimerMatch::TimerWon);
}

#[test]
fn signal_or_timer_timer_win_does_not_consume_late_signal() {
    // The signal arrives after the timer already fired: the timer wins and
    // the late signal stays observable for a subsequent match_signal.
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
    assert_eq!(result, SignalOrTimerMatch::TimerWon);

    let late = matcher.match_signal("approval");
    assert_eq!(
        late,
        HistoryMatch::Matched {
            output: serde_json::json!({"approved": true})
        },
        "a signal that lost the race must remain observable later"
    );
}

#[test]
fn signal_or_timer_signal_wins_when_received_before_race_started() {
    // The signal was ingested before the race point — no timer was ever
    // started on the corresponding live run.
    let events = vec![WorkflowEvent::SignalReceived {
        signal_name: "approval".into(),
        payload: serde_json::json!({"approved": false}),
    }];
    let mut matcher = HistoryMatcher::new(events);

    let result =
        matcher.match_signal_or_timer("approval", "__signal_timeout:1:approval", Some(300));
    assert_eq!(
        result,
        SignalOrTimerMatch::SignalWon {
            payload: serde_json::json!({"approved": false})
        }
    );
}

#[test]
fn signal_or_timer_no_match_on_empty_history() {
    let mut matcher = HistoryMatcher::new(vec![]);
    let result =
        matcher.match_signal_or_timer("approval", "__signal_timeout:1:approval", Some(300));
    assert_eq!(result, SignalOrTimerMatch::NoMatch);
}

#[test]
fn signal_or_timer_in_progress_when_neither_resolution_recorded() {
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let events = vec![WorkflowEvent::TimerStarted {
        timer_id: timer_id.clone(),
        duration_secs: 300,
    }];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
    assert_eq!(result, SignalOrTimerMatch::InProgress);
}

#[test]
fn signal_or_timer_diverges_on_unrelated_event() {
    let events = vec![WorkflowEvent::ActivityScheduled {
        activity_id: ActivityExecId::new(),
        name: "send_email".into(),
        input: Value::Null,
        queue: "default".into(),
        result_cap: None,
    }];
    let mut matcher = HistoryMatcher::new(events);

    let result =
        matcher.match_signal_or_timer("approval", "__signal_timeout:1:approval", Some(300));
    assert!(matches!(result, SignalOrTimerMatch::Diverged { .. }));
}

#[test]
fn signal_or_timer_diverges_on_duration_change() {
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(600));
    assert!(matches!(result, SignalOrTimerMatch::Diverged { .. }));
}

#[test]
fn signal_or_timer_stashes_non_matching_signals_during_scan() {
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "other".into(),
            payload: serde_json::json!(1),
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
    assert_eq!(result, SignalOrTimerMatch::TimerWon);

    let other = matcher.match_signal("other");
    assert_eq!(
        other,
        HistoryMatch::Matched {
            output: serde_json::json!(1)
        },
        "non-matching signals scanned during the race must be stashed"
    );
}

#[test]
fn signal_or_timer_signal_wins_across_interleaved_activity() {
    // tokio::join!(receive_signal_timeout, execute_activity): the sibling
    // activity's Scheduled event is interleaved between TimerStarted and
    // the race resolution. The scan must skip it (tracking it as the next
    // replay cursor) instead of reporting the race as still in progress.
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "audit_log".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("logged"),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
    assert_eq!(
        result,
        SignalOrTimerMatch::SignalWon {
            payload: serde_json::json!({"approved": true})
        }
    );

    // The cursor must rewind to the interleaved command so the join
    // sibling can match its own activity.
    let activity = matcher.match_activity("audit_log");
    assert_eq!(
        activity,
        HistoryMatch::Matched {
            output: serde_json::json!("logged")
        }
    );
}

#[test]
fn signal_or_timer_timer_wins_across_interleaved_activity() {
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "audit_log".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("logged"),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
    assert_eq!(result, SignalOrTimerMatch::TimerWon);

    let activity = matcher.match_activity("audit_log");
    assert_eq!(
        activity,
        HistoryMatch::Matched {
            output: serde_json::json!("logged")
        }
    );
}

#[test]
fn signal_or_timer_in_progress_rewinds_to_interleaved_command() {
    // The race is unresolved, but a concurrent activity already has events
    // in history. InProgress must leave the cursor on the interleaved
    // command, so the sibling matcher still finds it.
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "audit_log".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("logged"),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
    assert_eq!(result, SignalOrTimerMatch::InProgress);

    let activity = matcher.match_activity("audit_log");
    assert_eq!(
        activity,
        HistoryMatch::Matched {
            output: serde_json::json!("logged")
        }
    );
}

#[test]
fn signal_or_timer_scans_past_interleaved_bookkeeping_and_sibling_timer() {
    // Markers, side effects, and a sibling timer from concurrent branches
    // must not hide the race resolution.
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let sibling_timer = TimerId::new("cooldown");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::MarkerRecorded {
            name: "fan_out:1".into(),
            details: Value::Null,
        },
        WorkflowEvent::TimerStarted {
            timer_id: sibling_timer.clone(),
            duration_secs: 60,
        },
        WorkflowEvent::TimerFired {
            timer_id: sibling_timer,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
    assert_eq!(
        result,
        SignalOrTimerMatch::SignalWon {
            payload: serde_json::json!({"approved": true})
        }
    );
}

#[test]
fn signal_or_timer_timer_win_late_signal_is_not_flagged_unconsumed() {
    // Timeout branch with a late approval that the workflow intentionally
    // ignores (the documented auto-reject case). The strict replay check
    // must not report the leftover signal as early-completion
    // non-determinism.
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
    assert_eq!(result, SignalOrTimerMatch::TimerWon);

    assert!(
        !matcher.has_non_lifecycle_unconsumed(),
        "a late signal that lost the race must not flag the completed history"
    );
}

#[test]
fn signal_or_timer_timer_win_late_signal_exemption_survives_stashing() {
    // After the timeout branch, a subsequent matcher scan stashes the late
    // signal into the pending buffer. The exemption must still apply.
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "notify".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("sent"),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
    assert_eq!(result, SignalOrTimerMatch::TimerWon);

    // The next command's prepare_match drains the late signal into the
    // pending stash before matching the activity.
    let activity = matcher.match_activity("notify");
    assert_eq!(
        activity,
        HistoryMatch::Matched {
            output: serde_json::json!("sent")
        }
    );

    assert!(
        !matcher.has_non_lifecycle_unconsumed(),
        "a stashed late race signal must not flag the completed history"
    );
}

// ── unconsumed_signals_by_name (issue #684) ───────────────────────────

#[test]
fn unconsumed_signals_by_name_counts_an_undrained_signal() {
    let events = vec![WorkflowEvent::SignalReceived {
        signal_name: "approve".into(),
        payload: serde_json::json!({"ok": true}),
    }];
    let matcher = HistoryMatcher::new(events);
    let counts = matcher.unconsumed_signals_by_name();
    assert_eq!(counts.get("approve"), Some(&1));
    assert_eq!(counts.len(), 1);
}

#[test]
fn unconsumed_signals_by_name_omits_a_signal_consumed_by_wait() {
    let events = vec![WorkflowEvent::SignalReceived {
        signal_name: "approve".into(),
        payload: serde_json::json!({"ok": true}),
    }];
    let mut matcher = HistoryMatcher::new(events);
    // A wait_for_signal consumes it.
    assert!(matches!(
        matcher.match_signal("approve"),
        HistoryMatch::Matched { .. }
    ));
    assert!(
        matcher.unconsumed_signals_by_name().is_empty(),
        "a signal consumed by wait_for_signal must not be reported unhandled"
    );
}

#[test]
fn unconsumed_signals_by_name_omits_a_signal_consumed_by_push_handler() {
    // Issue #546: a push-based signal handler claims the buffered signal.
    let events = vec![WorkflowEvent::SignalReceived {
        signal_name: "cancel".into(),
        payload: serde_json::json!({"reason": "fraud"}),
    }];
    let mut matcher = HistoryMatcher::new(events);
    let claimed = matcher.claim_pending_signal("cancel");
    assert_eq!(claimed.len(), 1, "the push handler must claim the signal");
    assert!(
        matcher.unconsumed_signals_by_name().is_empty(),
        "a signal claimed by a push handler must not be reported unhandled"
    );
}

#[test]
fn unconsumed_signals_by_name_respects_lost_race_carve_out() {
    // Issue #476: the timeout branch won; the late-arriving signal is
    // deliberately never consumed and must not count as unhandled.
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300)),
        SignalOrTimerMatch::TimerWon
    );
    assert!(
        matcher.unconsumed_signals_by_name().is_empty(),
        "a signal that lost a signal-or-deadline race must not be reported unhandled"
    );
}

#[test]
fn unconsumed_signals_by_name_counts_multiple_same_name_signals() {
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "tick".into(),
            payload: Value::Null,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "tick".into(),
            payload: Value::Null,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "tick".into(),
            payload: Value::Null,
        },
    ];
    let matcher = HistoryMatcher::new(events);
    let counts = matcher.unconsumed_signals_by_name();
    assert_eq!(counts.get("tick"), Some(&3));
}

#[test]
fn unconsumed_signals_by_name_counts_a_stashed_but_unconsumed_signal() {
    // A signal drained into pending_signals by a subsequent match that is
    // never consumed by a wait/push must still be reported unhandled.
    let activity_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "extra".into(),
            payload: Value::Null,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "work".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("done"),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    // match_activity's prepare_match drains the leading signal into the
    // pending stash (index now < cursor), so it is only reachable via the
    // pending_signals source.
    assert!(matches!(
        matcher.match_activity("work"),
        HistoryMatch::Matched { .. }
    ));
    let counts = matcher.unconsumed_signals_by_name();
    assert_eq!(counts.get("extra"), Some(&1));
}

#[test]
fn late_race_exemption_is_scoped_to_one_occurrence() {
    // One race loss excuses exactly one unconsumed signal of that name. A
    // second same-name signal whose wait was removed/skipped must still be
    // reported as non-determinism.
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"n": 1}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"n": 2}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
    assert_eq!(result, SignalOrTimerMatch::TimerWon);

    assert!(
        matcher.has_non_lifecycle_unconsumed(),
        "only one approval lost the race — the second unconsumed approval must flag"
    );
}

#[test]
fn late_race_exemption_is_voided_when_loser_is_consumed() {
    // The exemption tracks the exact event that lost the race. If a later
    // wait consumes that signal, the exemption is spent with it. A second
    // same-name unconsumed signal (e.g. from a removed/skipped wait) must
    // still be reported as non-determinism.
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"n": 1}),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"n": 2}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
    assert_eq!(result, SignalOrTimerMatch::TimerWon);

    // The wait consumes the front-most approval — the one that lost the
    // race — so the exemption travels with it.
    let consumed = matcher.match_signal("approval");
    assert_eq!(
        consumed,
        HistoryMatch::Matched {
            output: serde_json::json!({"n": 1})
        }
    );

    assert!(
        matcher.has_non_lifecycle_unconsumed(),
        "the second approval is not excused once the race loser was consumed"
    );
}

#[test]
fn unraced_unconsumed_signal_still_flags_history() {
    // The late-race exemption must not weaken the existing removed-wait
    // detection for signals that never lost a race.
    let events = vec![WorkflowEvent::SignalReceived {
        signal_name: "approval".into(),
        payload: serde_json::json!({"approved": true}),
    }];
    let matcher = HistoryMatcher::new(events);

    assert!(
        matcher.has_non_lifecycle_unconsumed(),
        "an unconsumed signal with no race must still be flagged"
    );
}

#[test]
fn signal_or_timer_stashed_signal_after_fire_does_not_win() {
    // A sibling race's scan stashes an "approval" that was recorded AFTER
    // this race's TimerFired. The stash must not override recorded history
    // order: the timer won, and the late approval stays deliverable.
    let r1 = TimerId::new("__signal_timeout:1:other");
    let r2 = TimerId::new("__signal_timeout:2:approval");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: r1.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerStarted {
            timer_id: r2.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: r2.clone(),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
        WorkflowEvent::TimerFired {
            timer_id: r1.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    // Race 1 ("other") scans across the whole history, stashing the
    // non-matching "approval" recorded at index 3.
    let first = matcher.match_signal_or_timer("other", r1.as_str(), Some(300));
    assert_eq!(first, SignalOrTimerMatch::TimerWon);

    // Race 2 ("approval"): its TimerFired (index 2) precedes the stashed
    // approval (index 3) — the timer won by history order.
    let second = matcher.match_signal_or_timer("approval", r2.as_str(), Some(300));
    assert_eq!(second, SignalOrTimerMatch::TimerWon);

    // The late approval remains deliverable to a subsequent wait.
    let late = matcher.match_signal("approval");
    assert_eq!(
        late,
        HistoryMatch::Matched {
            output: serde_json::json!({"approved": true})
        }
    );
}

#[test]
fn signal_or_timer_stashed_signal_before_fire_still_wins() {
    // The mirror case: the stashed approval was recorded BEFORE this
    // race's TimerFired. So the signal branch wins, even though a sibling
    // scan moved the event into the pending stash.
    let r1 = TimerId::new("__signal_timeout:1:other");
    let r2 = TimerId::new("__signal_timeout:2:approval");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: r1.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerStarted {
            timer_id: r2.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
        WorkflowEvent::TimerFired {
            timer_id: r2.clone(),
        },
        WorkflowEvent::TimerFired {
            timer_id: r1.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let first = matcher.match_signal_or_timer("other", r1.as_str(), Some(300));
    assert_eq!(first, SignalOrTimerMatch::TimerWon);

    let second = matcher.match_signal_or_timer("approval", r2.as_str(), Some(300));
    assert_eq!(
        second,
        SignalOrTimerMatch::SignalWon {
            payload: serde_json::json!({"approved": true})
        }
    );
    assert!(
        !matcher.has_non_lifecycle_unconsumed(),
        "winning signal and both timer events must all be settled"
    );
}

#[test]
fn signal_or_timer_replays_same_branch_when_both_events_exist() {
    // Whichever event was recorded first wins on every replay regardless
    // of wall-clock timing on the replaying worker.
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
    ];

    for _ in 0..3 {
        let mut matcher = HistoryMatcher::new(events.clone());
        let result = matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300));
        assert_eq!(
            result,
            SignalOrTimerMatch::SignalWon {
                payload: serde_json::json!({"approved": true})
            }
        );
    }
}

// ── match_child_or_timer (issue #779) ─────────────────────────────────
//
// Deadline-bounded child-workflow awaits, mirroring match_signal_or_timer.
// The race composes ChildWorkflowStarted/Completed/Failed with
// TimerStarted/TimerFired — no new event variant. Winner = earliest
// recorded history index. RED PHASE: ChildOrTimerMatch and
// HistoryMatcher::match_child_or_timer do not exist yet.

fn child_timer_id() -> TimerId {
    TimerId::new("__child_timeout:1:process_order")
}

fn child_started_event(child_id: ExecutionId) -> WorkflowEvent {
    WorkflowEvent::ChildWorkflowStarted {
        child_id,
        workflow_name: "process_order".into(),
        input: serde_json::json!({"id": 42}),
    }
}

#[test]
fn child_or_timer_child_completes_before_timer_fired_wins() {
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"processed": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        timer_id.as_str(),
        Some(300),
    );
    assert_eq!(
        result,
        ChildOrTimerMatch::ChildCompleted {
            output: serde_json::json!({"processed": true})
        }
    );
}

#[test]
fn child_or_timer_child_win_consumes_stray_timer_fired() {
    // The durable deadline timer fires after the child already won. The
    // stray TimerFired must be consumed so subsequent matches do not
    // diverge and the strict unconsumed check passes.
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"processed": true}),
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        timer_id.as_str(),
        Some(300),
    );
    assert_eq!(
        result,
        ChildOrTimerMatch::ChildCompleted {
            output: serde_json::json!({"processed": true})
        }
    );
    assert!(
        !matcher.has_non_lifecycle_unconsumed(),
        "stray deadline TimerFired must be consumed after the child wins"
    );
}

#[test]
fn child_or_timer_child_terminal_only_wins() {
    // A completed child with no timer ever fired resolves to ChildCompleted.
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!("done"),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        timer_id.as_str(),
        Some(300),
    );
    assert_eq!(
        result,
        ChildOrTimerMatch::ChildCompleted {
            output: serde_json::json!("done")
        }
    );
}

#[test]
fn child_or_timer_timer_wins_when_fired_before_child_terminal() {
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        timer_id.as_str(),
        Some(300),
    );
    assert_eq!(
        result,
        ChildOrTimerMatch::TimerFired {
            child_id,
            child_already_terminal: false,
        },
        "timer wins and the still-running child is not yet terminal, so the \
         caller must push CancelRaceLosers on this cycle"
    );
}

#[test]
fn child_or_timer_timer_win_consumes_loser_child_terminal() {
    // Timer fired first, then the losing child's terminal (a synthetic
    // ChildWorkflowFailed from the race-loser cancellation) was recorded.
    // The matcher must genuinely consume that loser terminal (it is
    // deliverable to nobody) and report child_already_terminal = true so
    // the caller does NOT re-push CancelRaceLosers.
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let events = vec![
        child_started_event(child_id),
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
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        timer_id.as_str(),
        Some(300),
    );
    assert_eq!(
        result,
        ChildOrTimerMatch::TimerFired {
            child_id,
            child_already_terminal: true,
        }
    );
    assert!(
        !matcher.has_non_lifecycle_unconsumed(),
        "the losing child terminal must be genuinely consumed on timer-win"
    );
}

#[test]
fn child_or_timer_late_child_terminal_after_timer_win_is_preserved_not_corrupted() {
    // The timer wins; a child terminal recorded AFTER the fire is the
    // losing child being sealed. It is consumed (transparent), and the
    // race still resolves to TimerFired — the late terminal must not flip
    // the winner or trip a divergence.
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!("raced-but-lost"),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        timer_id.as_str(),
        Some(300),
    );
    assert_eq!(
        result,
        ChildOrTimerMatch::TimerFired {
            child_id,
            child_already_terminal: true,
        }
    );
    assert!(
        !matcher.has_non_lifecycle_unconsumed(),
        "a late losing child terminal after timer-win must be consumed, not left dangling"
    );
}

#[test]
fn child_or_timer_child_fails_before_deadline_returns_typed_fields() {
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let events = vec![
        child_started_event(child_id),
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
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        timer_id.as_str(),
        Some(300),
    );
    assert_eq!(
        result,
        ChildOrTimerMatch::ChildFailed {
            error: "downstream 503".into(),
            error_type: "UpstreamUnavailable".into(),
            details: Some(serde_json::json!({"retry_after": 30})),
            non_retryable: true,
        }
    );
}

#[test]
fn child_or_timer_legacy_child_failure_maps_error_type_sentinel() {
    // A pre-#767 / untyped child failure decodes to the "Error" sentinel
    // with no details and not non-retryable, mirroring match_child_workflow.
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::ChildWorkflowFailed {
            child_id,
            error: "boom".into(),
            error_type: None,
            details: None,
            non_retryable: None,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        timer_id.as_str(),
        Some(300),
    );
    assert_eq!(
        result,
        ChildOrTimerMatch::ChildFailed {
            error: "boom".into(),
            error_type: "Error".into(),
            details: None,
            non_retryable: false,
        }
    );
}

#[test]
fn child_or_timer_no_match_on_empty_history() {
    // Child not started yet — first live execution of the race.
    let mut matcher = HistoryMatcher::new(vec![]);
    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        "__child_timeout:1:process_order",
        Some(300),
    );
    assert_eq!(result, ChildOrTimerMatch::NoMatch);
}

#[test]
fn child_or_timer_in_progress_when_both_started_but_neither_resolved() {
    // ChildWorkflowStarted + TimerStarted recorded, but no terminal and no
    // TimerFired yet: the caller must re-park. InProgress carries the
    // recorded child_id so the re-emitted StartChildWorkflow reuses it.
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        timer_id.as_str(),
        Some(300),
    );
    assert_eq!(
        result,
        ChildOrTimerMatch::InProgress { child_id },
        "InProgress must return the recorded child_id for the re-park"
    );
}

#[test]
fn child_or_timer_diverges_on_wrong_child_start() {
    let events = vec![WorkflowEvent::ActivityScheduled {
        activity_id: ActivityExecId::new(),
        name: "send_email".into(),
        input: Value::Null,
        queue: "default".into(),
        result_cap: None,
    }];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        "__child_timeout:1:process_order",
        Some(300),
    );
    assert!(matches!(result, ChildOrTimerMatch::Diverged { .. }));
}

#[test]
fn child_or_timer_diverges_on_wrong_timer_id() {
    let child_id = ExecutionId::new();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("__child_timeout:99:process_order"),
            duration_secs: 300,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        "__child_timeout:1:process_order",
        Some(300),
    );
    assert!(matches!(result, ChildOrTimerMatch::Diverged { .. }));
}

#[test]
fn child_or_timer_diverges_on_duration_change() {
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        timer_id.as_str(),
        Some(600),
    );
    assert!(matches!(result, ChildOrTimerMatch::Diverged { .. }));
}

#[test]
fn child_or_timer_diverges_on_wrong_child_input() {
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 999}),
        timer_id.as_str(),
        Some(300),
    );
    assert!(matches!(result, ChildOrTimerMatch::Diverged { .. }));
}

#[test]
fn child_or_timer_child_win_across_interleaved_sibling_activity() {
    // A concurrent sibling activity's events are interleaved between the
    // child/timer start pair and the child's terminal. The scan must skip
    // them (transparent) instead of reporting the race in progress, and
    // rewind to the interleaved command so the sibling's own matcher runs.
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let activity_id = ActivityExecId::new();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "audit_log".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"processed": true}),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!("logged"),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        timer_id.as_str(),
        Some(300),
    );
    assert_eq!(
        result,
        ChildOrTimerMatch::ChildCompleted {
            output: serde_json::json!({"processed": true})
        }
    );
    // The interleaved sibling activity must still be matchable afterwards.
    let activity = matcher.match_activity("audit_log");
    assert_eq!(
        activity,
        HistoryMatch::Matched {
            output: serde_json::json!("logged")
        }
    );
}

#[test]
fn child_or_timer_child_win_across_interleaved_signal_is_transparent() {
    // A signal recorded between the child/timer start pair and the child's
    // terminal must be STASHED (transparent to the race scan). This is the
    // #476 "ignored late signal" analog. The race still resolves to
    // ChildCompleted, and a later signal-wait can still observe the signal.
    // It must NOT flip the winner or trip a divergence.
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"ok": true}),
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"processed": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);

    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        timer_id.as_str(),
        Some(300),
    );
    assert_eq!(
        result,
        ChildOrTimerMatch::ChildCompleted {
            output: serde_json::json!({"processed": true})
        },
        "an interleaved signal must not flip the child-win outcome"
    );
    // The stashed signal is still deliverable to a later signal wait.
    assert_eq!(
        matcher.match_signal("approval"),
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true}),
        },
        "the interleaved signal must remain observable after the race resolves"
    );
    assert!(
        !matcher.has_non_lifecycle_unconsumed(),
        "no dangling unconsumed events after the race + signal are matched"
    );
}

#[test]
fn child_or_timer_replays_same_branch_when_both_events_exist() {
    // Whichever resolution event was recorded first wins on every replay,
    // regardless of wall-clock timing (R4: deterministic by history index).
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"processed": true}),
        },
        WorkflowEvent::TimerFired {
            timer_id: timer_id.clone(),
        },
    ];

    for _ in 0..3 {
        let mut matcher = HistoryMatcher::new(events.clone());
        let result = matcher.match_child_or_timer(
            "process_order",
            &serde_json::json!({"id": 42}),
            timer_id.as_str(),
            Some(300),
        );
        assert_eq!(
            result,
            ChildOrTimerMatch::ChildCompleted {
                output: serde_json::json!({"processed": true})
            }
        );
    }
}

// ── ctx.race() marker matcher (issue #600) ──────────────────────────────

#[test]
fn match_u64_marker_no_match_on_empty_history() {
    let mut matcher = HistoryMatcher::new(vec![]);
    assert_eq!(matcher.match_u64_marker("race:1", 2), HistoryMatch::NoMatch);
}

#[test]
fn match_u64_marker_matches_recorded_value() {
    let events = vec![WorkflowEvent::MarkerRecorded {
        name: "race:1".into(),
        details: serde_json::json!(2),
    }];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_u64_marker("race:1", 2),
        HistoryMatch::Matched {
            output: serde_json::json!(2)
        }
    );
}

#[test]
fn match_u64_marker_diverges_on_value_mismatch() {
    let events = vec![WorkflowEvent::MarkerRecorded {
        name: "race:1".into(),
        details: serde_json::json!(2),
    }];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_u64_marker("race:1", 3);
    assert!(matches!(result, HistoryMatch::Diverged { .. }));
}

#[test]
fn match_u64_marker_diverges_on_name_mismatch() {
    let events = vec![WorkflowEvent::MarkerRecorded {
        name: "race:1".into(),
        details: serde_json::json!(2),
    }];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_u64_marker("race:2", 2);
    assert!(matches!(result, HistoryMatch::Diverged { .. }));
}

#[test]
fn match_u64_marker_diverges_on_unexpected_event() {
    let events = vec![WorkflowEvent::TimerFired {
        timer_id: TimerId::new("t1"),
    }];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_u64_marker("race:1", 2);
    assert!(matches!(result, HistoryMatch::Diverged { .. }));
}

#[test]
fn match_u64_marker_advances_cursor_past_marker() {
    let events = vec![
        WorkflowEvent::MarkerRecorded {
            name: "race:1".into(),
            details: serde_json::json!(2),
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("t1"),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_u64_marker("race:1", 2),
        HistoryMatch::Matched {
            output: serde_json::json!(2)
        }
    );
    // Cursor should now sit at the TimerFired event, ready for the next matcher.
    assert_eq!(matcher.cursor, 1);
}

// ── Worker session identity marker (issue #606) ─────────────────────────

#[test]
fn match_session_marker_no_match_on_empty_history() {
    let mut matcher = HistoryMatcher::new(vec![]);
    assert_eq!(matcher.match_session_marker(1), HistoryMatch::NoMatch);
}

#[test]
fn match_session_marker_matches_recorded_uuid() {
    let session_uuid = uuid::Uuid::new_v4();
    let events = vec![WorkflowEvent::MarkerRecorded {
        name: "session:1".into(),
        details: serde_json::json!(session_uuid.to_string()),
    }];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_session_marker(1),
        HistoryMatch::Matched {
            output: serde_json::json!(session_uuid.to_string())
        }
    );
}

#[test]
fn match_session_marker_diverges_on_name_mismatch() {
    let events = vec![WorkflowEvent::MarkerRecorded {
        name: "session:2".into(),
        details: serde_json::json!(uuid::Uuid::new_v4().to_string()),
    }];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_session_marker(1);
    assert!(matches!(result, HistoryMatch::Diverged { .. }));
}

#[test]
fn match_session_marker_diverges_on_unexpected_event() {
    let events = vec![WorkflowEvent::TimerFired {
        timer_id: TimerId::new("t1"),
    }];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_session_marker(1);
    assert!(matches!(result, HistoryMatch::Diverged { .. }));
}

#[test]
fn match_session_marker_diverges_on_non_uuid_payload() {
    let events = vec![WorkflowEvent::MarkerRecorded {
        name: "session:1".into(),
        details: serde_json::json!("not-a-uuid"),
    }];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_session_marker(1);
    assert!(matches!(result, HistoryMatch::Diverged { .. }));
}

#[test]
fn match_session_marker_advances_cursor_past_marker() {
    let session_uuid = uuid::Uuid::new_v4();
    let events = vec![
        WorkflowEvent::MarkerRecorded {
            name: "session:1".into(),
            details: serde_json::json!(session_uuid.to_string()),
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("t1"),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_session_marker(1),
        HistoryMatch::Matched {
            output: serde_json::json!(session_uuid.to_string())
        }
    );
    assert_eq!(matcher.cursor, 1);
}

#[test]
fn match_session_marker_distinguishes_by_seq() {
    // Two distinct sessions opened in one workflow must never collide on
    // marker name, mirroring fan_out:{seq}/race:{seq} numbering.
    let uuid1 = uuid::Uuid::new_v4();
    let uuid2 = uuid::Uuid::new_v4();
    let events = vec![
        WorkflowEvent::MarkerRecorded {
            name: "session:1".into(),
            details: serde_json::json!(uuid1.to_string()),
        },
        WorkflowEvent::MarkerRecorded {
            name: "session:2".into(),
            details: serde_json::json!(uuid2.to_string()),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_session_marker(1),
        HistoryMatch::Matched {
            output: serde_json::json!(uuid1.to_string())
        }
    );
    assert_eq!(
        matcher.match_session_marker(2),
        HistoryMatch::Matched {
            output: serde_json::json!(uuid2.to_string())
        }
    );
}

// ── Tolerant deadline clock read (issue #772 Finding 1) ─────────────────

#[test]
fn match_side_effect_now_tolerant_matches_recorded_probe_now() {
    let mut matcher = HistoryMatcher::new(vec![WorkflowEvent::SideEffectRecorded {
        kind: SideEffectKind::Now,
        name: Some(DEADLINE_PROBE_SIDE_EFFECT_NAME.to_string()),
        value: serde_json::json!(1_700_000_000_123_i64),
    }]);
    assert_eq!(
        matcher.match_side_effect_now_tolerant(),
        SideEffectNowMatch::Matched {
            millis: 1_700_000_000_123
        }
    );
    // Cursor consumed the event.
    assert!(!matcher.is_replaying());
}

/// Migration-path fix (issue #772): a user-side `system_now()` Now
/// (`{ kind: Now, name: None }`) at the cursor is NOT the probe's read. The
/// tolerant matcher must leave it untouched (`NotRecorded`). Then the
/// user's own strict `system_now()` read consumes it, and the probe does
/// not steal it.
#[test]
fn match_side_effect_now_tolerant_does_not_consume_a_user_now() {
    let mut matcher = HistoryMatcher::new(vec![WorkflowEvent::SideEffectRecorded {
        kind: SideEffectKind::Now,
        name: None,
        value: serde_json::json!(1_700_000_000_123_i64),
    }]);
    let before = matcher.position();
    assert_eq!(
        matcher.match_side_effect_now_tolerant(),
        SideEffectNowMatch::NotRecorded
    );
    // Cursor NOT advanced: the user's system_now() will match it next.
    assert_eq!(matcher.position(), before);
    assert!(matcher.is_replaying());
}

/// A `Now` recorded under a *different* name (neither the probe sentinel nor
/// a bare user `Now`) is likewise not the probe's read: `NotRecorded`,
/// cursor untouched.
#[test]
fn match_side_effect_now_tolerant_does_not_consume_a_differently_named_now() {
    let mut matcher = HistoryMatcher::new(vec![WorkflowEvent::SideEffectRecorded {
        kind: SideEffectKind::Now,
        name: Some("some_other_name".to_string()),
        value: serde_json::json!(1_700_000_000_123_i64),
    }]);
    let before = matcher.position();
    assert_eq!(
        matcher.match_side_effect_now_tolerant(),
        SideEffectNowMatch::NotRecorded
    );
    assert_eq!(matcher.position(), before);
}

#[test]
fn match_side_effect_now_tolerant_not_recorded_for_non_now_event_leaves_cursor() {
    let mut matcher = HistoryMatcher::new(vec![WorkflowEvent::TimerStarted {
        timer_id: TimerId::new("t"),
        duration_secs: 60,
    }]);
    let before = matcher.position();
    assert_eq!(
        matcher.match_side_effect_now_tolerant(),
        SideEffectNowMatch::NotRecorded
    );
    // Cursor NOT advanced: the next real match sees the TimerStarted.
    assert_eq!(matcher.position(), before);
    assert!(matcher.is_replaying());
}

#[test]
fn match_side_effect_now_tolerant_not_recorded_for_other_side_effect_kind() {
    let mut matcher = HistoryMatcher::new(vec![WorkflowEvent::SideEffectRecorded {
        kind: SideEffectKind::Uuid,
        name: None,
        value: serde_json::json!("some-uuid"),
    }]);
    let before = matcher.position();
    assert_eq!(
        matcher.match_side_effect_now_tolerant(),
        SideEffectNowMatch::NotRecorded
    );
    assert_eq!(matcher.position(), before);
}

#[test]
fn match_side_effect_now_tolerant_frontier_past_end() {
    let mut matcher = HistoryMatcher::new(vec![]);
    assert_eq!(
        matcher.match_side_effect_now_tolerant(),
        SideEffectNowMatch::Frontier
    );
}

// ── match_external_await tests (issue #757) ───────────────────────────

#[test]
fn match_external_await_no_history_is_no_match() {
    let target = ExecutionId::new();
    // Empty history: the first live await returns NoMatch.
    let mut matcher = HistoryMatcher::new(vec![]);
    assert_eq!(matcher.match_external_await(target), HistoryMatch::NoMatch);
}

#[test]
fn match_external_await_resolved_returns_matched_with_output() {
    let target = ExecutionId::new();
    let await_id = ExternalAwaitId::new();
    let output = serde_json::json!({"tracking": "abc123"});
    let mut matcher = HistoryMatcher::new(vec![
        WorkflowEvent::ExternalAwaitRequested { await_id, target },
        WorkflowEvent::ExternalAwaitResolved {
            await_id,
            output: output.clone(),
        },
    ]);
    assert_eq!(
        matcher.match_external_await(target),
        HistoryMatch::Matched { output }
    );
}

#[test]
fn match_external_await_failed_returns_typed_fields() {
    let target = ExecutionId::new();
    let await_id = ExternalAwaitId::new();
    let mut matcher = HistoryMatcher::new(vec![
        WorkflowEvent::ExternalAwaitRequested { await_id, target },
        WorkflowEvent::ExternalAwaitFailed {
            await_id,
            reason_code: "target_failed".into(),
            message: Some("payment declined".into()),
            error_type: Some("PaymentDeclined".into()),
            details: Some(serde_json::json!({"code": 402})),
            non_retryable: Some(true),
        },
    ]);
    match matcher.match_external_await(target) {
        HistoryMatch::ExternalAwaitFailed {
            await_id: aid,
            reason_code,
            message,
            error_type,
            details,
            non_retryable,
        } => {
            assert_eq!(aid, await_id);
            assert_eq!(reason_code, "target_failed");
            assert_eq!(message.as_deref(), Some("payment declined"));
            assert_eq!(error_type.as_deref(), Some("PaymentDeclined"));
            assert_eq!(details.unwrap()["code"], 402);
            assert_eq!(non_retryable, Some(true));
        }
        other => panic!("expected ExternalAwaitFailed, got {other:?}"),
    }
}

#[test]
fn match_external_await_requested_no_terminal_is_in_progress() {
    let target = ExecutionId::new();
    let await_id = ExternalAwaitId::new();
    let mut matcher = HistoryMatcher::new(vec![WorkflowEvent::ExternalAwaitRequested {
        await_id,
        target,
    }]);
    assert_eq!(
        matcher.match_external_await(target),
        HistoryMatch::ExternalAwaitInProgress { await_id }
    );
}

#[test]
fn match_external_await_wrong_target_diverges() {
    let recorded_target = ExecutionId::new();
    let requested_target = ExecutionId::new();
    let await_id = ExternalAwaitId::new();
    let mut matcher = HistoryMatcher::new(vec![WorkflowEvent::ExternalAwaitRequested {
        await_id,
        target: recorded_target,
    }]);
    assert!(matches!(
        matcher.match_external_await(requested_target),
        HistoryMatch::Diverged { .. }
    ));
}

#[test]
fn match_external_await_concurrent_with_activity_replays_both() {
    // A workflow that awaits an external target concurrently with an
    // activity: the await's Requested + Resolved events are interleaved
    // around the activity's Scheduled/Completed. The activity scan must
    // transparently stash the await triplet, and vice versa — neither
    // diverges. (Regression test for a missed stash triplet.)
    let target = ExecutionId::new();
    let await_id = ExternalAwaitId::new();
    let act_id = ActivityExecId::new();
    let events = vec![
        WorkflowEvent::ExternalAwaitRequested { await_id, target },
        WorkflowEvent::ActivityScheduled {
            activity_id: act_id,
            name: "compute".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ExternalAwaitResolved {
            await_id,
            output: serde_json::json!({"ok": true}),
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: act_id,
            output: serde_json::json!(7),
        },
    ];
    // Match the activity first (interleaved await events must be stashed,
    // not break the scan).
    let mut matcher = HistoryMatcher::new(events.clone());
    assert_eq!(
        matcher.match_activity("compute"),
        HistoryMatch::Matched {
            output: serde_json::json!(7)
        }
    );
    // Then the await resolves from the stash.
    assert_eq!(
        matcher.match_external_await(target),
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true})
        }
    );

    // Reverse order: the await future is polled first, before the activity
    // future scans past the interleaved `ActivityScheduled`. The look-ahead
    // still finds the await's own terminal (issue #2026). Each cycle builds
    // a fresh matcher and polls the await first again, so an in-progress
    // answer here would park the await permanently.
    let mut matcher2 = HistoryMatcher::new(events);
    assert_eq!(
        matcher2.match_external_await(target),
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true})
        }
    );
    assert_eq!(
        matcher2.match_activity("compute"),
        HistoryMatch::Matched {
            output: serde_json::json!(7)
        }
    );
}

#[test]
fn match_external_await_resolves_past_a_sibling_child() {
    // Issue #2026: `join!(await_external_workflow, spawn_child_workflow)`.
    // The child ends before the awaited target, so the await's terminal
    // lands after the child's events. The await, polled first, must still
    // resolve, and the child must still match.
    let target = ExecutionId::new();
    let await_id = ExternalAwaitId::new();
    let child_id = ExecutionId::new();
    let events = vec![
        WorkflowEvent::ExternalAwaitRequested { await_id, target },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!(4),
        },
        WorkflowEvent::ExternalAwaitResolved {
            await_id,
            output: serde_json::json!("ready"),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_external_await(target),
        HistoryMatch::Matched {
            output: serde_json::json!("ready")
        }
    );
    assert_eq!(
        matcher.match_child_workflow("child", &Value::Null),
        HistoryMatch::Matched {
            output: serde_json::json!(4)
        }
    );
    assert!(!matcher.has_non_lifecycle_unconsumed());
}

// ── Issue #1338: characterization tests for the 10 sites consolidated onto
// `stash_transparent_external_event`. Before this suite, no test covered
// `ExternalCancel` triplet transparency (issue #492) directly at any of the
// 10 sites. `ExternalAwait` triplet transparency (issue #757) was covered
// only at `scan_activity_terminal` (the test above). These tests pin
// per-site behavior. So a future event-family addition that misses a site
// is caught here, not only in production. Issue #1338 documents that exact
// failure class from `33595ff5`. ───────────────

/// Builds a fresh `ExternalCancelRequested` + `ExternalCancelDelivered`
/// pair for the characterization tests below. It returns the two events to
/// splice into a test's own history, plus the id/target that the test
/// needs for its own follow-up `match_external_cancel` assertion.
fn external_cancel_triplet() -> (
    ExternalCancelId,
    crate::types::ExternalTarget,
    WorkflowEvent,
    WorkflowEvent,
) {
    let cancel_id = ExternalCancelId::new();
    let target = crate::types::ExternalTarget::ExecutionId(ExecutionId::new());
    let requested = WorkflowEvent::ExternalCancelRequested {
        cancel_id,
        target: target.clone(),
    };
    let delivered = WorkflowEvent::ExternalCancelDelivered { cancel_id };
    (cancel_id, target, requested, delivered)
}

/// Builds a fresh `ExternalAwaitRequested` + `ExternalAwaitResolved` pair,
/// mirroring `external_cancel_triplet` for issue #757's event family.
fn external_await_triplet() -> (ExternalAwaitId, ExecutionId, WorkflowEvent, WorkflowEvent) {
    let await_id = ExternalAwaitId::new();
    let target = ExecutionId::new();
    let requested = WorkflowEvent::ExternalAwaitRequested { await_id, target };
    let resolved = WorkflowEvent::ExternalAwaitResolved {
        await_id,
        output: serde_json::json!({"done": true}),
    };
    (await_id, target, requested, resolved)
}

#[test]
fn scan_activity_terminal_stashes_interleaved_external_cancel_triplet() {
    let activity_id = ActivityExecId::new();
    let (_, target, requested, delivered) = external_cancel_triplet();
    let events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "compute".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        requested,
        delivered,
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!(7),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_activity("compute"),
        HistoryMatch::Matched {
            output: serde_json::json!(7)
        }
    );
    assert_eq!(
        matcher.match_external_cancel(&target),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
}

#[test]
fn scan_local_activity_terminal_stashes_interleaved_external_cancel_triplet() {
    let activity_id = ActivityExecId::new();
    let (_, target, requested, delivered) = external_cancel_triplet();
    let output = serde_json::json!({"ok": true});
    let events = vec![
        WorkflowEvent::LocalActivityScheduled {
            activity_id,
            name: "format_data".into(),
            input: Value::Null,
            retry_policy: None,
            resolved: false,
            start_to_close_nanos: None,
        },
        requested,
        delivered,
        WorkflowEvent::LocalActivityCompleted {
            activity_id,
            output: output.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_local_activity("format_data"),
        HistoryMatch::Matched { output }
    );
    assert_eq!(
        matcher.match_external_cancel(&target),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
}

#[test]
fn scan_local_activity_terminal_stashes_interleaved_external_await_triplet() {
    let activity_id = ActivityExecId::new();
    let (_, target, requested, resolved) = external_await_triplet();
    let output = serde_json::json!({"ok": true});
    let events = vec![
        WorkflowEvent::LocalActivityScheduled {
            activity_id,
            name: "format_data".into(),
            input: Value::Null,
            retry_policy: None,
            resolved: false,
            start_to_close_nanos: None,
        },
        requested,
        resolved,
        WorkflowEvent::LocalActivityCompleted {
            activity_id,
            output: output.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_local_activity("format_data"),
        HistoryMatch::Matched { output }
    );
    assert_eq!(
        matcher.match_external_await(target),
        HistoryMatch::Matched {
            output: serde_json::json!({"done": true})
        }
    );
}

#[test]
fn drain_early_signals_stashes_interleaved_external_cancel_triplet() {
    // Direct unit test of `drain_early_signals` (Site 3, issue #1338).
    // This call site mutates `self.cursor` in place (not a local
    // scan_cursor) and does an extra `advance_to_next_unconsumed_event()`
    // per arm. So it is pinned directly, not only through a public wrapper
    // that might resolve the pair via a different site first.
    let (cancel_id, _, requested, delivered) = external_cancel_triplet();
    let events = vec![requested, delivered];
    let mut matcher = HistoryMatcher::new(events);
    matcher.drain_early_signals();
    assert_eq!(matcher.cursor, 2);
    assert_eq!(matcher.external.cancels.len(), 1);
    assert_eq!(matcher.external.cancels[0].cancel_id, cancel_id);
    assert!(matches!(
        matcher.external.cancels[0].terminal,
        Some(StashedCancelTerminal::Delivered)
    ));
}

#[test]
fn drain_early_signals_stashes_interleaved_external_await_triplet() {
    // Direct unit test of `drain_early_signals` (Site 3, issue #1338) for
    // the `ExternalAwait` family (issue #757), mirroring the cancel test
    // above.
    let (await_id, _, requested, resolved) = external_await_triplet();
    let events = vec![requested, resolved];
    let mut matcher = HistoryMatcher::new(events);
    matcher.drain_early_signals();
    assert_eq!(matcher.cursor, 2);
    assert_eq!(matcher.external.awaits.len(), 1);
    assert_eq!(matcher.external.awaits[0].await_id, await_id);
    assert!(matches!(
        matcher.external.awaits[0].terminal,
        Some(StashedAwaitTerminal::Resolved(_))
    ));
}

#[test]
fn match_external_activity_stashes_interleaved_external_cancel_triplet() {
    let activity_id = ActivityExecId::new();
    let token = ExternalActivityToken::new();
    let (_, target, requested, delivered) = external_cancel_triplet();
    let output = serde_json::json!({"accepted": true});
    let events = vec![
        WorkflowEvent::ActivityAwaitingExternal {
            activity_id,
            token,
            name: "ship_order".into(),
            input: Value::Null,
            queue: "fulfillment".into(),
            schedule_to_close_secs: 60,
        },
        requested,
        delivered,
        WorkflowEvent::ActivityCompletedExternally {
            activity_id,
            token,
            output: output.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_external_activity("ship_order"),
        HistoryMatch::Matched { output }
    );
    assert_eq!(
        matcher.match_external_cancel(&target),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
}

#[test]
fn match_external_activity_stashes_interleaved_external_await_triplet() {
    let activity_id = ActivityExecId::new();
    let token = ExternalActivityToken::new();
    let (_, target, requested, resolved) = external_await_triplet();
    let output = serde_json::json!({"accepted": true});
    let events = vec![
        WorkflowEvent::ActivityAwaitingExternal {
            activity_id,
            token,
            name: "ship_order".into(),
            input: Value::Null,
            queue: "fulfillment".into(),
            schedule_to_close_secs: 60,
        },
        requested,
        resolved,
        WorkflowEvent::ActivityCompletedExternally {
            activity_id,
            token,
            output: output.clone(),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_external_activity("ship_order"),
        HistoryMatch::Matched { output }
    );
    assert_eq!(
        matcher.match_external_await(target),
        HistoryMatch::Matched {
            output: serde_json::json!({"done": true})
        }
    );
}

#[test]
fn match_external_signal_stashes_interleaved_external_cancel_triplet() {
    let signal_id = ExternalSignalId::new();
    let signal_target = ExecutionId::new();
    let (_, cancel_target, requested, delivered) = external_cancel_triplet();
    let events = vec![
        WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target: crate::types::ExternalTarget::ExecutionId(signal_target),
            signal_name: "poke".into(),
            payload: serde_json::json!({"n": 1}),
            idempotency_key: None,
        },
        requested,
        delivered,
        WorkflowEvent::ExternalSignalDelivered { signal_id },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_external_signal(
            &crate::types::ExternalTarget::ExecutionId(signal_target),
            "poke"
        ),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(
        matcher.match_external_cancel(&cancel_target),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
}

#[test]
fn match_external_signal_stashes_interleaved_external_await_triplet() {
    let signal_id = ExternalSignalId::new();
    let signal_target = ExecutionId::new();
    let (_, await_target, requested, resolved) = external_await_triplet();
    let events = vec![
        WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target: crate::types::ExternalTarget::ExecutionId(signal_target),
            signal_name: "poke".into(),
            payload: serde_json::json!({"n": 1}),
            idempotency_key: None,
        },
        requested,
        resolved,
        WorkflowEvent::ExternalSignalDelivered { signal_id },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_external_signal(
            &crate::types::ExternalTarget::ExecutionId(signal_target),
            "poke"
        ),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(
        matcher.match_external_await(await_target),
        HistoryMatch::Matched {
            output: serde_json::json!({"done": true})
        }
    );
}

#[test]
fn match_timer_strict_stashes_interleaved_external_cancel_triplet() {
    let timer_id = TimerId::new("cooldown");
    let (_, target, requested, delivered) = external_cancel_triplet();
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 30,
        },
        requested,
        delivered,
        WorkflowEvent::TimerFired { timer_id },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_timer("cooldown"),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(
        matcher.match_external_cancel(&target),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
}

#[test]
fn match_timer_strict_stashes_interleaved_external_await_triplet() {
    let timer_id = TimerId::new("cooldown");
    let (_, target, requested, resolved) = external_await_triplet();
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 30,
        },
        requested,
        resolved,
        WorkflowEvent::TimerFired { timer_id },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_timer("cooldown"),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(
        matcher.match_external_await(target),
        HistoryMatch::Matched {
            output: serde_json::json!({"done": true})
        }
    );
}

#[test]
fn timer_scan_cross_or_stop_stashes_interleaved_external_cancel_triplet() {
    let timer_id = TimerId::new("idle");
    let (_, target, requested, delivered) = external_cancel_triplet();
    let events = vec![
        requested,
        delivered,
        WorkflowEvent::TimerCancelled { timer_id },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_timer_cancel("idle"),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(
        matcher.match_external_cancel(&target),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
}

#[test]
fn timer_scan_cross_or_stop_stashes_interleaved_external_await_triplet() {
    let timer_id = TimerId::new("idle");
    let (_, target, requested, resolved) = external_await_triplet();
    let events = vec![
        requested,
        resolved,
        WorkflowEvent::TimerCancelled { timer_id },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_timer_cancel("idle"),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(
        matcher.match_external_await(target),
        HistoryMatch::Matched {
            output: serde_json::json!({"done": true})
        }
    );
}

#[test]
fn match_signal_inner_stashes_interleaved_external_cancel_triplet() {
    let timer_id = TimerId::new("distractor");
    let (_, target, requested, delivered) = external_cancel_triplet();
    let events = vec![
        // A non-transparent event first, so drain_early_signals halts here
        // and match_signal_inner's own scan is what crosses the pair below.
        WorkflowEvent::TimerCancelled { timer_id },
        requested,
        delivered,
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_signal("approved"),
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true})
        }
    );
    assert_eq!(
        matcher.match_external_cancel(&target),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
}

#[test]
fn match_signal_inner_stashes_interleaved_external_await_triplet() {
    let timer_id = TimerId::new("distractor");
    let (_, target, requested, resolved) = external_await_triplet();
    let events = vec![
        WorkflowEvent::TimerCancelled { timer_id },
        requested,
        resolved,
        WorkflowEvent::SignalReceived {
            signal_name: "approved".into(),
            payload: serde_json::json!({"ok": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_signal("approved"),
        HistoryMatch::Matched {
            output: serde_json::json!({"ok": true})
        }
    );
    assert_eq!(
        matcher.match_external_await(target),
        HistoryMatch::Matched {
            output: serde_json::json!({"done": true})
        }
    );
}

#[test]
fn signal_or_timer_stashes_interleaved_external_cancel_triplet() {
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let (_, target, requested, delivered) = external_cancel_triplet();
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        requested,
        delivered,
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300)),
        SignalOrTimerMatch::SignalWon {
            payload: serde_json::json!({"approved": true})
        }
    );
    assert_eq!(
        matcher.match_external_cancel(&target),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
}

#[test]
fn signal_or_timer_stashes_interleaved_external_await_triplet() {
    let timer_id = TimerId::new("__signal_timeout:1:approval");
    let (_, target, requested, resolved) = external_await_triplet();
    let events = vec![
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        requested,
        resolved,
        WorkflowEvent::SignalReceived {
            signal_name: "approval".into(),
            payload: serde_json::json!({"approved": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_signal_or_timer("approval", timer_id.as_str(), Some(300)),
        SignalOrTimerMatch::SignalWon {
            payload: serde_json::json!({"approved": true})
        }
    );
    assert_eq!(
        matcher.match_external_await(target),
        HistoryMatch::Matched {
            output: serde_json::json!({"done": true})
        }
    );
}

#[test]
fn child_or_timer_stashes_interleaved_external_cancel_triplet() {
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let (_, target, requested, delivered) = external_cancel_triplet();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        requested,
        delivered,
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"processed": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        timer_id.as_str(),
        Some(300),
    );
    assert_eq!(
        result,
        ChildOrTimerMatch::ChildCompleted {
            output: serde_json::json!({"processed": true})
        }
    );
    assert_eq!(
        matcher.match_external_cancel(&target),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
}

#[test]
fn child_or_timer_stashes_interleaved_external_await_triplet() {
    let timer_id = child_timer_id();
    let child_id = ExecutionId::new();
    let (_, target, requested, resolved) = external_await_triplet();
    let events = vec![
        child_started_event(child_id),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
        requested,
        resolved,
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!({"processed": true}),
        },
    ];
    let mut matcher = HistoryMatcher::new(events);
    let result = matcher.match_child_or_timer(
        "process_order",
        &serde_json::json!({"id": 42}),
        timer_id.as_str(),
        Some(300),
    );
    assert_eq!(
        result,
        ChildOrTimerMatch::ChildCompleted {
            output: serde_json::json!({"processed": true})
        }
    );
    assert_eq!(
        matcher.match_external_await(target),
        HistoryMatch::Matched {
            output: serde_json::json!({"done": true})
        }
    );
}

// ── The transparent external event set (Echo clone class) ─────────────
//
// Several replay scans restate the set that `is_transparent_external_event`
// names. These tests pin that set, and the scans that do not have their own
// characterization test above.

/// Builds a fresh `ExternalSignalRequested` + `ExternalSignalDelivered`
/// pair. It mirrors `external_cancel_triplet` for issue #492's signal family.
fn external_signal_triplet() -> (ExecutionId, WorkflowEvent, WorkflowEvent) {
    let signal_id = ExternalSignalId::new();
    let target = ExecutionId::new();
    let requested = WorkflowEvent::ExternalSignalRequested {
        signal_id,
        target: crate::types::ExternalTarget::ExecutionId(target),
        signal_name: "poke".into(),
        payload: serde_json::json!({"n": 1}),
        idempotency_key: None,
    };
    let delivered = WorkflowEvent::ExternalSignalDelivered { signal_id };
    (target, requested, delivered)
}

/// Builds one event of each transparent family, in a fixed order.
fn every_transparent_family() -> (
    crate::types::ExternalTarget,
    ExecutionId,
    ExecutionId,
    Vec<WorkflowEvent>,
) {
    let (signal_target, signal_requested, signal_delivered) = external_signal_triplet();
    let (_, cancel_target, cancel_requested, cancel_delivered) = external_cancel_triplet();
    let (_, await_target, await_requested, await_resolved) = external_await_triplet();
    let events = vec![
        WorkflowEvent::SignalReceived {
            signal_name: "nudge".into(),
            payload: serde_json::json!({"k": 1}),
        },
        signal_requested,
        signal_delivered,
        cancel_requested,
        cancel_delivered,
        await_requested,
        await_resolved,
    ];
    (cancel_target, await_target, signal_target, events)
}

#[test]
fn the_transparent_external_event_set_is_signals_and_the_external_families() {
    let (signal_target, signal_requested, signal_delivered) = external_signal_triplet();
    let signal_id = match &signal_requested {
        WorkflowEvent::ExternalSignalRequested { signal_id, .. } => *signal_id,
        _ => unreachable!("the helper builds a request"),
    };
    let (cancel_id, _, cancel_requested, cancel_delivered) = external_cancel_triplet();
    let (await_id, await_target, await_requested, await_resolved) = external_await_triplet();
    let inside = [
        WorkflowEvent::SignalReceived {
            signal_name: "nudge".into(),
            payload: Value::Null,
        },
        signal_requested,
        signal_delivered,
        WorkflowEvent::ExternalSignalFailed {
            signal_id,
            reason_code: "gone".into(),
        },
        cancel_requested,
        cancel_delivered,
        WorkflowEvent::ExternalCancelFailed {
            cancel_id,
            reason_code: "gone".into(),
        },
        await_requested,
        await_resolved,
        WorkflowEvent::ExternalAwaitFailed {
            await_id,
            reason_code: "gone".into(),
            message: None,
            error_type: None,
            details: None,
            non_retryable: None,
        },
    ];
    for event in &inside {
        assert!(
            HistoryMatcher::is_transparent_external_event(event),
            "{event:?} must be transparent"
        );
        // The stash handles each event that the predicate admits.
        let mut matcher = HistoryMatcher::new(vec![event.clone()]);
        matcher.stash_transparent_external_event(0);
    }
    let outside = [
        WorkflowEvent::TimerStarted {
            timer_id: TimerId::new("t"),
            duration_secs: 1,
        },
        WorkflowEvent::TimerFired {
            timer_id: TimerId::new("t"),
        },
        WorkflowEvent::TimerCancelled {
            timer_id: TimerId::new("t"),
        },
        child_started_event(signal_target),
        WorkflowEvent::ChildWorkflowSpawnedDetached {
            child_id: await_target,
            workflow_name: "monitor".into(),
            input: Value::Null,
            parent_close_policy: ParentClosePolicy::Abandon,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: ActivityExecId::new(),
            output: Value::Null,
        },
        update_done(UpdateId::new(), 1),
    ];
    for event in &outside {
        assert!(
            !HistoryMatcher::is_transparent_external_event(event),
            "{event:?} must not be transparent"
        );
    }
}

#[test]
fn timer_cancel_scan_crosses_every_transparent_family() {
    let (cancel_target, await_target, _, family) = every_transparent_family();
    let mut events = vec![WorkflowEvent::TimerStarted {
        timer_id: TimerId::new("other"),
        duration_secs: 60,
    }];
    events.extend(family);
    events.push(WorkflowEvent::TimerCancelled {
        timer_id: TimerId::new("idle"),
    });
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(
        matcher.match_timer_cancel("idle"),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(
        matcher.match_external_cancel(&cancel_target),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(
        matcher.match_external_await(await_target),
        HistoryMatch::Matched {
            output: serde_json::json!({"done": true})
        }
    );
}

#[test]
fn timer_fire_scan_crosses_every_transparent_family() {
    let (cancel_target, await_target, _, family) = every_transparent_family();
    let mut events = vec![WorkflowEvent::TimerStarted {
        timer_id: TimerId::new("other"),
        duration_secs: 60,
    }];
    events.extend(family);
    events.push(WorkflowEvent::TimerFired {
        timer_id: TimerId::new("idle"),
    });
    let mut matcher = HistoryMatcher::new(events);
    assert_eq!(matcher.match_timer_or_cancel("idle"), TimerFireMatch::Fired);
    assert_eq!(
        matcher.match_external_cancel(&cancel_target),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(
        matcher.match_external_await(await_target),
        HistoryMatch::Matched {
            output: serde_json::json!({"done": true})
        }
    );
}

#[test]
fn child_start_peek_skips_every_transparent_family() {
    let timer_id = child_timer_id();
    let (_, _, _, family) = every_transparent_family();
    let mut events = family.clone();
    events.push(child_started_event(ExecutionId::new()));
    events.extend(family);
    events.push(WorkflowEvent::TimerStarted {
        timer_id: timer_id.clone(),
        duration_secs: 300,
    });
    let matcher = HistoryMatcher::new(events);
    assert!(matcher.peek_child_start_at_cursor(timer_id.as_str()));
    assert!(!matcher.peek_child_start_at_cursor("__child_timeout:2:other"));
}

#[test]
fn child_start_peek_stops_at_a_structural_event() {
    let timer_id = child_timer_id();
    let events = vec![
        WorkflowEvent::MarkerRecorded {
            name: "m".into(),
            details: Value::Null,
        },
        child_started_event(ExecutionId::new()),
        WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 300,
        },
    ];
    let matcher = HistoryMatcher::new(events);
    assert!(!matcher.peek_child_start_at_cursor(timer_id.as_str()));
}

// ── End-of-cycle command drift check (issue #1791) ────────────────────

fn scheduled(name: &str) -> WorkflowEvent {
    WorkflowEvent::ActivityScheduled {
        activity_id: ActivityExecId::new(),
        name: name.into(),
        input: Value::Null,
        queue: "default".into(),
        result_cap: None,
    }
}

fn signal(name: &str) -> WorkflowEvent {
    WorkflowEvent::SignalReceived {
        signal_name: name.into(),
        payload: Value::Null,
    }
}

#[test]
fn first_unconsumed_command_event_reports_a_trailing_activity() {
    let mut m = HistoryMatcher::new(vec![scheduled("a"), scheduled("b")]);
    assert!(
        !matches!(m.match_activity("a"), HistoryMatch::Diverged { .. }),
        "the setup must match activity a"
    );
    assert_eq!(
        m.first_unconsumed_command_event(),
        Some((1, "ActivityScheduled(b)".to_string())),
        "the code dropped activity b, so its event is drift"
    );
}

#[test]
fn first_unconsumed_command_event_ignores_events_from_outside_the_code() {
    // A live history can hold a signal, a fired timer or a result that
    // the code has not awaited yet. None of them is drift.
    let m = HistoryMatcher::new(vec![
        signal("go"),
        tf("t"),
        WorkflowEvent::ActivityCompleted {
            activity_id: ActivityExecId::new(),
            output: Value::Null,
        },
    ]);
    assert_eq!(m.first_unconsumed_command_event(), None);
}

#[test]
fn first_unconsumed_command_event_is_none_after_a_full_replay() {
    let mut m = HistoryMatcher::new(vec![ts("t", 10), tf("t")]);
    assert!(matches!(m.match_timer("t"), HistoryMatch::Matched { .. }));
    assert_eq!(m.first_unconsumed_command_event(), None);
}

#[test]
fn first_unconsumed_command_event_reports_a_stray_timer_before_a_signal() {
    // The signal scan crosses the stray timer and does not consume it.
    let mut m = HistoryMatcher::new(vec![ts("t", 10), tf("t"), signal("go")]);
    assert!(matches!(m.match_signal("go"), HistoryMatch::Matched { .. }));
    assert_eq!(
        m.first_unconsumed_command_event(),
        Some((0, "TimerStarted(t)".to_string()))
    );
}

#[test]
fn first_unconsumed_command_event_reports_an_external_activity_and_a_mutex_grant() {
    // Both events anchor a replayed call: `execute_activity_external()`
    // and `mutex(key).acquire()`. A dropped call leaves them unconsumed.
    let external = WorkflowEvent::ActivityAwaitingExternal {
        activity_id: ActivityExecId::new(),
        token: crate::types::ExternalActivityToken::new(),
        name: "approve".into(),
        input: Value::Null,
        queue: "default".into(),
        schedule_to_close_secs: 60,
    };
    let grant = WorkflowEvent::MutexGranted {
        key: "account-1".into(),
        lock_seq: 1,
        acquired_at: Timestamp::now(),
    };
    let m = HistoryMatcher::new(vec![external]);
    assert_eq!(
        m.first_unconsumed_command_event(),
        Some((0, "ActivityAwaitingExternal(approve)".to_string()))
    );
    let mut m = HistoryMatcher::new(vec![grant]);
    assert_eq!(
        m.first_unconsumed_command_event(),
        Some((0, "MutexGranted(account-1)".to_string()))
    );
    assert!(matches!(
        m.match_mutex_granted("account-1"),
        MutexGrantMatch::Granted { .. }
    ));
    assert_eq!(m.first_unconsumed_command_event(), None);
}

#[test]
fn first_unconsumed_command_event_ignores_a_duplicate_external_anchor() {
    // A signal wake while an external activity is pending writes a
    // duplicate anchor for the same activity. The scan consumes it.
    let awaiting = WorkflowEvent::ActivityAwaitingExternal {
        activity_id: ActivityExecId::new(),
        token: crate::types::ExternalActivityToken::new(),
        name: "approve".into(),
        input: Value::Null,
        queue: "default".into(),
        schedule_to_close_secs: 60,
    };
    let mut m = HistoryMatcher::new(vec![awaiting.clone(), signal("nudge"), awaiting]);
    assert!(matches!(
        m.match_external_activity("approve"),
        HistoryMatch::AwaitingExternalCompletion { .. }
    ));
    assert_eq!(m.first_unconsumed_command_event(), None);
}

#[test]
fn first_unconsumed_command_event_reports_an_unclaimed_stashed_request() {
    // An early drain marks the request consumed and stashes it. Only
    // the stash shows that no command claimed it.
    let signal_id = ExternalSignalId::new();
    let target = crate::types::ExternalTarget::ExecutionId(ExecutionId::new());
    let mut m = HistoryMatcher::new(vec![
        WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target: target.clone(),
            signal_name: "poke".into(),
            payload: Value::Null,
            idempotency_key: None,
        },
        WorkflowEvent::ExternalSignalDelivered { signal_id },
    ]);
    m.prepare_match();
    assert_eq!(
        m.first_unconsumed_command_event(),
        Some((0, "ExternalSignalRequested".to_string()))
    );
    assert!(matches!(
        m.match_external_signal(&target, "poke"),
        HistoryMatch::Matched { .. }
    ));
    assert_eq!(m.first_unconsumed_command_event(), None);
}

// ── Decision-boundary transparency tests (issue #1833) ────────────────

fn decision_boundary() -> WorkflowEvent {
    WorkflowEvent::DecisionCommitted {
        build_id: crate::types::BuildId::new("build-a"),
        worker_id: crate::types::WorkerId::new("worker-a"),
    }
}

/// Puts a `DecisionCommitted` after every event, as a worst case.
fn with_boundaries(events: &[WorkflowEvent]) -> Vec<WorkflowEvent> {
    events
        .iter()
        .flat_map(|event| [event.clone(), decision_boundary()])
        .collect()
}

fn started_event() -> WorkflowEvent {
    WorkflowEvent::workflow_started(Value::Null, jiff::Timestamp::now())
}

/// One history that uses each main command kind once.
fn mixed_history(child_id: ExecutionId) -> Vec<WorkflowEvent> {
    let activity_id = ActivityExecId::new();
    vec![
        started_event(),
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id,
            output: serde_json::json!({"charged": true}),
        },
        WorkflowEvent::TimerStarted {
            timer_id: crate::types::TimerId::new("t-1"),
            duration_secs: 60,
        },
        WorkflowEvent::TimerFired {
            timer_id: crate::types::TimerId::new("t-1"),
        },
        WorkflowEvent::SignalReceived {
            signal_name: "approve".into(),
            payload: serde_json::json!({"ok": true}),
        },
        WorkflowEvent::ChildWorkflowStarted {
            child_id,
            workflow_name: "child".into(),
            input: Value::Null,
        },
        WorkflowEvent::ChildWorkflowCompleted {
            child_id,
            output: serde_json::json!(7),
        },
        WorkflowEvent::SideEffectRecorded {
            kind: SideEffectKind::Custom,
            name: Some("token".into()),
            value: serde_json::json!("abc"),
        },
        WorkflowEvent::WorkflowCompleted {
            output: serde_json::json!("done"),
        },
    ]
}

/// Runs the commands of `mixed_history` and records each answer.
fn drive_mixed(matcher: &mut HistoryMatcher) -> Vec<HistoryMatch> {
    matcher.advance(); // WorkflowStarted
    vec![
        matcher.match_activity("charge"),
        matcher.match_timer("t-1"),
        matcher.match_signal("approve"),
        matcher.match_child_workflow("child", &Value::Null),
        matcher.match_side_effect("token"),
    ]
}

#[test]
fn decision_boundaries_do_not_change_any_match_result() {
    let child_id = ExecutionId::new();
    let plain = mixed_history(child_id);
    let mut without = HistoryMatcher::new(plain.clone());
    let mut with = HistoryMatcher::new(with_boundaries(&plain));

    let expected = drive_mixed(&mut without);
    assert!(
        expected
            .iter()
            .all(|m| matches!(m, HistoryMatch::Matched { .. })),
        "fixture must match cleanly without boundaries: {expected:?}"
    );
    assert_eq!(drive_mixed(&mut with), expected);
    assert!(!with.has_non_lifecycle_unconsumed());
    assert_eq!(with.first_unconsumed_command_event(), None);
}

#[test]
fn decision_boundaries_keep_event_indices() {
    let events = with_boundaries(&[started_event()]);
    let matcher = HistoryMatcher::new(events);
    assert_eq!(matcher.event_count(), 2, "a boundary still counts");
    assert!(matcher.is_consumed(1), "a boundary is pre-consumed");
}

#[test]
fn trailing_boundary_after_completion_is_not_unconsumed() {
    let events = vec![
        started_event(),
        WorkflowEvent::WorkflowCompleted {
            output: Value::Null,
        },
        decision_boundary(),
    ];
    let mut matcher = HistoryMatcher::new(events);
    matcher.advance();
    assert!(!matcher.has_non_lifecycle_unconsumed());
}

#[test]
fn trailing_boundary_keeps_the_terminal_failure_tail() {
    let events = vec![
        started_event(),
        WorkflowEvent::workflow_failed("boom"),
        decision_boundary(),
    ];
    assert_eq!(
        HistoryMatcher::terminal_failure_tail_start(&events),
        Some(1)
    );
    let matcher = HistoryMatcher::new(events);
    assert!(matcher.has_terminal_failure_tail());
    assert!(matcher.is_consumed(1));
}

#[test]
fn boundary_between_failed_and_redrive_keeps_redrive_transparency() {
    let events = vec![
        started_event(),
        WorkflowEvent::workflow_failed("boom"),
        decision_boundary(),
        WorkflowEvent::WorkflowRedriven {
            redriven_at: jiff::Timestamp::now(),
            dead_letter_id: uuid::Uuid::new_v4(),
            reason: None,
            activity_quarantine: false,
        },
    ];
    let matcher = HistoryMatcher::new(events);
    assert!(matcher.is_consumed(1), "superseded WorkflowFailed");
    assert!(matcher.is_consumed(3), "WorkflowRedriven");
}

// ── match_signal_where (issue #1985) ─────────────────────────────────────

fn order_signal(id: u64) -> WorkflowEvent {
    WorkflowEvent::SignalReceived {
        signal_name: "order".into(),
        payload: serde_json::json!({ "id": id }),
    }
}

fn order_id_is(id: u64) -> impl Fn(&Value) -> bool {
    move |payload: &Value| payload["id"] == id
}

#[test]
fn next_signal_candidate_walks_candidates_in_match_order() {
    let mut matcher = HistoryMatcher::new(vec![order_signal(7), order_signal(8), order_signal(9)]);
    // A rejected 7 is buffered, so it comes before the recorded 8 and 9.
    let _ = matcher.match_signal_where("order", &order_id_is(99));
    let mut ids = Vec::new();
    let mut cursor = SignalCandidateCursor::default();
    while let Some((next, _, payload)) = matcher.next_signal_candidate("order", cursor) {
        ids.push(payload["id"].clone());
        cursor = next;
    }
    assert_eq!(
        ids,
        vec![
            serde_json::json!(7),
            serde_json::json!(8),
            serde_json::json!(9)
        ]
    );
    assert!(
        matcher
            .next_signal_candidate("other", SignalCandidateCursor::default())
            .is_none()
    );
}

#[test]
fn match_signal_where_skips_a_rejected_payload_and_takes_a_later_match() {
    let mut matcher = HistoryMatcher::new(vec![order_signal(41), order_signal(42)]);
    let result = matcher.match_signal_where("order", &order_id_is(42));
    assert_eq!(
        result,
        HistoryMatch::Matched {
            output: serde_json::json!({ "id": 42 })
        }
    );
}

#[test]
fn match_signal_where_keeps_a_rejected_payload_for_a_later_wait() {
    let mut matcher = HistoryMatcher::new(vec![order_signal(41), order_signal(42)]);
    let _ = matcher.match_signal_where("order", &order_id_is(42));
    assert_eq!(
        matcher.match_signal("order"),
        HistoryMatch::Matched {
            output: serde_json::json!({ "id": 41 })
        }
    );
    assert!(!matcher.has_non_lifecycle_unconsumed());
}

#[test]
fn match_signal_where_takes_a_buffered_match_before_scanning() {
    let mut matcher = HistoryMatcher::new(vec![order_signal(7), order_signal(8)]);
    let _ = matcher.match_signal_where("order", &order_id_is(8));
    assert_eq!(
        matcher.match_signal_where("order", &order_id_is(7)),
        HistoryMatch::Matched {
            output: serde_json::json!({ "id": 7 })
        }
    );
}

#[test]
fn match_signal_where_parks_when_no_payload_matches() {
    let mut matcher = HistoryMatcher::new(vec![order_signal(41)]);
    assert_eq!(
        matcher.match_signal_where("order", &order_id_is(42)),
        HistoryMatch::NoMatch
    );
}

#[test]
fn a_rejected_signal_is_excused_from_the_unconsumed_history_check() {
    let mut matcher = HistoryMatcher::new(vec![order_signal(41)]);
    let _ = matcher.match_signal_where("order", &order_id_is(42));
    assert!(
        !matcher.has_non_lifecycle_unconsumed(),
        "a payload that a predicate examined and rejected is not drift"
    );
}

#[test]
fn a_rejected_signal_still_counts_as_unhandled() {
    let mut matcher = HistoryMatcher::new(vec![order_signal(41)]);
    let _ = matcher.match_signal_where("order", &order_id_is(42));
    let counts = matcher.unconsumed_signals_by_name();
    assert_eq!(counts.get("order"), Some(&1));
}

#[test]
fn an_unexamined_signal_still_flags_after_a_predicate_wait() {
    let mut matcher = HistoryMatcher::new(vec![order_signal(42), order_signal(43)]);
    let _ = matcher.match_signal_where("order", &order_id_is(42));
    assert!(
        matcher.has_non_lifecycle_unconsumed(),
        "the predicate never examined order 43, so it still flags"
    );
}

#[test]
fn has_unconsumed_signal_where_ignores_rejected_payloads() {
    let mut matcher = HistoryMatcher::new(vec![order_signal(41)]);
    let _ = matcher.match_signal_where("order", &order_id_is(42));
    assert!(!matcher.has_unconsumed_signal_where("order", &order_id_is(42)));
    assert!(matcher.has_unconsumed_signal_where("order", &order_id_is(41)));
}

// Characterization tests for `unfinished_update_handlers_at_index`,
// `unfinished_update_handler_count_at_index` and
// `all_handlers_finished_at_index`. The three pin one scan of the event
// slice: the set of `UpdateAdmitted` ids with no paired `UpdateCompleted`
// or `UpdateFailed` before `index`.

fn update_admitted(update_id: UpdateId) -> WorkflowEvent {
    WorkflowEvent::UpdateAdmitted {
        update_id,
        name: "handler".into(),
        input: Value::Null,
        timestamp: Timestamp::now(),
    }
}

fn update_completed(update_id: UpdateId) -> WorkflowEvent {
    WorkflowEvent::UpdateCompleted {
        update_id,
        output: Value::Null,
    }
}

fn update_failed(update_id: UpdateId) -> WorkflowEvent {
    WorkflowEvent::UpdateFailed {
        update_id,
        error: "boom".into(),
    }
}

#[test]
fn no_events_leaves_no_unfinished_handlers() {
    let matcher = HistoryMatcher::new(vec![]);
    assert_eq!(matcher.unfinished_update_handlers_at_index(0), Vec::new());
    assert_eq!(matcher.unfinished_update_handler_count_at_index(0), 0);
    assert!(matcher.all_handlers_finished_at_index(0));
}

#[test]
fn events_with_no_updates_leave_no_unfinished_handlers() {
    let matcher = HistoryMatcher::new(vec![order_signal(1)]);
    assert_eq!(matcher.unfinished_update_handlers_at_index(1), Vec::new());
    assert_eq!(matcher.unfinished_update_handler_count_at_index(1), 0);
    assert!(matcher.all_handlers_finished_at_index(1));
}

#[test]
fn an_admitted_update_is_unfinished_until_it_resolves() {
    let id = UpdateId::new();
    let matcher = HistoryMatcher::new(vec![update_admitted(id)]);

    assert_eq!(matcher.unfinished_update_handlers_at_index(1), vec![id]);
    assert_eq!(matcher.unfinished_update_handler_count_at_index(1), 1);
    assert!(!matcher.all_handlers_finished_at_index(1));
}

#[test]
fn a_completed_update_is_no_longer_unfinished() {
    let id = UpdateId::new();
    let matcher = HistoryMatcher::new(vec![update_admitted(id), update_completed(id)]);

    assert_eq!(matcher.unfinished_update_handlers_at_index(2), Vec::new());
    assert_eq!(matcher.unfinished_update_handler_count_at_index(2), 0);
    assert!(matcher.all_handlers_finished_at_index(2));
}

#[test]
fn a_failed_update_is_no_longer_unfinished() {
    let id = UpdateId::new();
    let matcher = HistoryMatcher::new(vec![update_admitted(id), update_failed(id)]);

    assert_eq!(matcher.unfinished_update_handlers_at_index(2), Vec::new());
    assert_eq!(matcher.unfinished_update_handler_count_at_index(2), 0);
    assert!(matcher.all_handlers_finished_at_index(2));
}

#[test]
fn index_before_resolution_still_reports_the_handler_unfinished() {
    let id = UpdateId::new();
    let matcher = HistoryMatcher::new(vec![update_admitted(id), update_completed(id)]);

    // At index 1, only the admit has been scanned; the completion at
    // index 1 (exclusive end) has not, so the handler is still open.
    assert_eq!(matcher.unfinished_update_handlers_at_index(1), vec![id]);
    assert_eq!(matcher.unfinished_update_handler_count_at_index(1), 1);
    assert!(!matcher.all_handlers_finished_at_index(1));
}

#[test]
fn mixed_resolved_and_unresolved_updates_are_reported_independently() {
    let resolved = UpdateId::new();
    let unresolved = UpdateId::new();
    let matcher = HistoryMatcher::new(vec![
        update_admitted(resolved),
        update_admitted(unresolved),
        update_completed(resolved),
    ]);

    assert_eq!(
        matcher.unfinished_update_handlers_at_index(3),
        vec![unresolved]
    );
    assert_eq!(matcher.unfinished_update_handler_count_at_index(3), 1);
    assert!(!matcher.all_handlers_finished_at_index(3));
}

// ── The progress events of an open activity ─────────────────────────────────

/// A history of one activity that has started and has no terminal event.
/// `tail` follows its progress events.
fn open_activity_history(
    activity_id: ActivityExecId,
    tail: Vec<WorkflowEvent>,
) -> Vec<WorkflowEvent> {
    let mut events = vec![
        WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "slow_task".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        },
        WorkflowEvent::ActivityStarted {
            activity_id,
            worker_id: WorkerId::new("worker-a"),
        },
        WorkflowEvent::ActivityHeartbeat {
            activity_id,
            details: Value::Null,
        },
    ];
    events.extend(tail);
    events
}

/// The next command of a run is new, not drift, while an earlier activity
/// runs. An eager start writes the start event with the schedule, so the
/// next decision always finds one here.
#[test]
fn a_new_command_beside_a_started_activity_is_no_divergence() {
    let slow = ActivityExecId::new();
    let open = HistoryMatch::ActivityInProgress { activity_id: slow };
    let matcher = || {
        let mut matcher = HistoryMatcher::new(open_activity_history(slow, Vec::new()));
        assert_eq!(matcher.match_activity("slow_task"), open);
        matcher
    };

    assert_eq!(matcher().match_activity("next"), HistoryMatch::NoMatch);
    assert_eq!(
        matcher().match_activity_strict("next", &Value::Null),
        HistoryMatch::NoMatch
    );
    assert_eq!(matcher().match_timer("next"), HistoryMatch::NoMatch);
    assert_eq!(
        matcher().match_local_activity("next"),
        HistoryMatch::NoMatch
    );
    assert_eq!(
        matcher().match_child_workflow("next", &Value::Null),
        HistoryMatch::NoMatch
    );
    assert!(!matcher().is_replaying());
}

/// The same holds when the start event comes after a signal, and for a
/// command that history does record after the progress events.
#[test]
fn a_recorded_command_after_a_started_activity_still_matches() {
    let slow = ActivityExecId::new();
    let fast = ActivityExecId::new();
    let history = open_activity_history(
        slow,
        vec![
            WorkflowEvent::ActivityScheduled {
                activity_id: fast,
                name: "fast_task".into(),
                input: Value::Null,
                queue: "default".into(),
                result_cap: None,
            },
            WorkflowEvent::ActivityStarted {
                activity_id: fast,
                worker_id: WorkerId::new("worker-a"),
            },
        ],
    );
    let mut matcher = HistoryMatcher::new(history);
    assert_eq!(
        matcher.match_activity("slow_task"),
        HistoryMatch::ActivityInProgress { activity_id: slow }
    );
    assert_eq!(
        matcher.match_activity("fast_task"),
        HistoryMatch::ActivityInProgress { activity_id: fast }
    );
    assert_eq!(matcher.match_activity("next"), HistoryMatch::NoMatch);
}

/// Two activities run at once. The scan of the first one leaves the start
/// event of the second one for its own scan.
#[test]
fn two_started_activities_leave_no_progress_event_at_the_cursor() {
    let ids = [ActivityExecId::new(), ActivityExecId::new()];
    let mut events: Vec<_> = ids
        .iter()
        .map(|&activity_id| WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "slow_task".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        })
        .collect();
    events.extend(
        ids.iter()
            .map(|&activity_id| WorkflowEvent::ActivityStarted {
                activity_id,
                worker_id: WorkerId::new("worker-a"),
            }),
    );
    let mut matcher = HistoryMatcher::new(events);
    for activity_id in ids {
        assert_eq!(
            matcher.match_activity("slow_task"),
            HistoryMatch::ActivityInProgress { activity_id }
        );
    }
    assert_eq!(matcher.match_activity("next"), HistoryMatch::NoMatch);
}

/// A local activity that fails and then succeeds beside a recorded side
/// effect. The rewind to that side effect leaves no failure event for the
/// next new command.
#[test]
fn a_failed_local_attempt_beside_a_side_effect_is_no_divergence() {
    let activity_id = ActivityExecId::new();
    let failed = |attempt| WorkflowEvent::LocalActivityFailed {
        activity_id,
        error: "flaky".into(),
        attempt,
        retry_delay_ms: None,
    };
    let terminals = [
        Some(WorkflowEvent::LocalActivityCompleted {
            activity_id,
            output: Value::Null,
        }),
        Some(WorkflowEvent::LocalActivityExhausted {
            activity_id,
            error: "flaky".into(),
            attempt: 2,
        }),
        // The worker stopped between two attempts.
        None,
    ];
    for terminal in terminals {
        let mut events = vec![
            WorkflowEvent::LocalActivityScheduled {
                activity_id,
                name: "local".into(),
                input: Value::Null,
                resolved: false,
                retry_policy: None,
                start_to_close_nanos: None,
            },
            WorkflowEvent::MarkerRecorded {
                name: "beside".into(),
                details: Value::Null,
            },
            failed(1),
        ];
        events.extend(terminal.clone());
        let mut matcher = HistoryMatcher::new(events);
        let local = matcher.match_local_activity("local");
        match terminal {
            Some(WorkflowEvent::LocalActivityCompleted { .. }) => {
                assert!(matches!(local, HistoryMatch::Matched { .. }), "{local:?}");
            }
            Some(_) => assert!(matches!(local, HistoryMatch::Failed { .. }), "{local:?}"),
            None => assert!(
                matches!(
                    local,
                    HistoryMatch::LocalActivityInProgress {
                        failed_attempts: 1,
                        ..
                    }
                ),
                "{local:?}"
            ),
        }
        assert_eq!(matcher.position(), 1, "the cursor rewinds to the marker");
        matcher.advance();
        assert_eq!(matcher.match_activity("next"), HistoryMatch::NoMatch);
        assert!(!matcher.has_non_lifecycle_unconsumed());
    }
}

/// An operator extends the deadline of an external activity that runs beside
/// a recorded marker. The extension is not drift, open or settled.
#[test]
fn an_extended_external_deadline_is_no_divergence() {
    let activity_id = ActivityExecId::new();
    let token = crate::types::ExternalActivityToken::new();
    let awaiting = WorkflowEvent::ActivityAwaitingExternal {
        activity_id,
        token,
        name: "review".into(),
        input: Value::Null,
        queue: "default".into(),
        schedule_to_close_secs: 60,
    };
    let extended = WorkflowEvent::ActivityExternalDeadlineExtended { activity_id, token };

    let mut open = HistoryMatcher::new(vec![awaiting.clone(), extended.clone()]);
    let parked = open.match_external_activity("review");
    assert!(
        matches!(parked, HistoryMatch::AwaitingExternalCompletion { .. }),
        "{parked:?}"
    );
    assert!(!open.has_non_lifecycle_unconsumed());
    assert_eq!(open.match_activity("next"), HistoryMatch::NoMatch);

    let mut settled = HistoryMatcher::new(vec![
        awaiting,
        WorkflowEvent::MarkerRecorded {
            name: "beside".into(),
            details: Value::Null,
        },
        extended,
        WorkflowEvent::ActivityCompletedExternally {
            activity_id,
            token,
            output: Value::Null,
        },
    ]);
    let done = settled.match_external_activity("review");
    assert!(matches!(done, HistoryMatch::Matched { .. }), "{done:?}");
    settled.advance();
    assert_eq!(settled.match_activity("next"), HistoryMatch::NoMatch);
}
