//! Scaling tests of the matcher scans that issues #2338 and #2346 name.

use super::*;
use crate::types::{
    ActivityExecId, ExecutionId, ExternalAwaitId, ExternalCancelId, ExternalSignalId,
    ExternalTarget, TimerId,
};

/// The scan steps that `run` takes. A step is a consumed-set probe, a
/// stash probe, a child scan step, a settle step or an index build step.
fn steps_of(run: impl FnOnce()) -> u64 {
    let before = crate::activity_scan_index::steps::total();
    run();
    crate::activity_scan_index::steps::total() - before
}

/// A recorded history of `n` operations, and the calls that replay it.
#[derive(Debug, Clone, Copy)]
enum Shape {
    /// A delivered external signal, then an activity fan-out. The
    /// workflow matches the signal after the fan-out.
    SignalThenActivities,
    /// An external await with no terminal, then an activity fan-out.
    OpenAwaitThenActivities,
    /// A delivered external cancel, then an activity fan-out.
    CancelThenActivities,
    /// All timer starts, then the fires in order.
    Timers,
    /// All timer starts, then the fires in reverse order.
    TimersReversed,
    /// All child starts, then the completions in order.
    Children,
    /// All child starts, then the completions in reverse order.
    ChildrenReversed,
    /// Its completion comes just after each local activity schedule.
    LocalActivities,
    /// All requests of an external call, then the terminals. With `true`,
    /// an activity comes between them, so the drain stops at it. The
    /// workflow matches the calls in request order (issue #2346).
    ExternalFanOut(Call, bool),
    /// A loop of an activity and an external call. With a first call,
    /// that call comes before the loop, ends last, and the workflow
    /// matches it last. A loop terminal matches no stash entry until the
    /// drain stashes its request (issue #2346).
    ExternalLoop(Option<Call>, Call),
    /// Two signal requests, an activity, then a fan-out of signals. The
    /// match of the second request removes an entry from the middle of
    /// the stash. So each later search misses the position guess and
    /// takes the binary search (issue #2346).
    ExternalFanOutAfterMiddleRemove,
    /// An external await, then signal pairs, then the await terminal. The
    /// drain stashes every event at the first call, so the scan has no
    /// work. Each terminal searched the old stash in a linear way.
    ExternalPairs,
    /// N signals, each with its own name. The workflow waits for them in
    /// order, or in reverse order with `true` (issue #2349).
    Signals(bool),
    /// N activity schedules, then N signals, each with its own name. The
    /// workflow waits for the signals in order, or in reverse order with
    /// `true`. No call claims the activities (issue #2349).
    SignalsAfterFanOut(bool),
    /// N signals, each with its own name. A push handler claims each
    /// name, in order or in reverse order with `true` (issue #2349).
    SignalHandlers(bool),
    /// N signals, each with its own name. A non-blocking receive takes
    /// each name in reverse order (issue #2349).
    TryReceiveReversed,
    /// An activity, a deadline race and N signals of other names. The
    /// activity scan stashes the signals. The race scan then crosses
    /// them as consumed events (issue #2349).
    RaceOverStash,
    /// N deadline races, one after the other. Each settle looks for a late
    /// event to the end of the history.
    Races(Race),
}

/// The winner of each race of [`Shape::Races`].
#[derive(Debug, Clone, Copy)]
enum Race {
    /// The signal of the race.
    Signal,
    /// The child of the race.
    Child,
    /// The deadline, with no late signal.
    Deadline,
    /// The deadline. All signals come after the last fire, so each race
    /// claims its own late signal.
    DeadlineThenSignals,
}

/// An external call of the loop and fan-out shapes.
#[derive(Debug, Clone, Copy)]
enum Call {
    Signal,
    Cancel,
    Await,
}

const SHAPES: [Shape; 32] = [
    Shape::SignalThenActivities,
    Shape::OpenAwaitThenActivities,
    Shape::CancelThenActivities,
    Shape::Timers,
    Shape::TimersReversed,
    Shape::Children,
    Shape::ChildrenReversed,
    Shape::LocalActivities,
    Shape::ExternalFanOut(Call::Signal, false),
    Shape::ExternalFanOut(Call::Signal, true),
    Shape::ExternalFanOut(Call::Cancel, false),
    Shape::ExternalFanOut(Call::Cancel, true),
    Shape::ExternalFanOut(Call::Await, false),
    Shape::ExternalFanOut(Call::Await, true),
    Shape::ExternalLoop(None, Call::Signal),
    Shape::ExternalLoop(Some(Call::Await), Call::Signal),
    Shape::ExternalLoop(Some(Call::Signal), Call::Await),
    Shape::ExternalLoop(Some(Call::Await), Call::Cancel),
    Shape::ExternalPairs,
    Shape::ExternalFanOutAfterMiddleRemove,
    Shape::Signals(false),
    Shape::Signals(true),
    Shape::SignalsAfterFanOut(false),
    Shape::SignalsAfterFanOut(true),
    Shape::SignalHandlers(false),
    Shape::SignalHandlers(true),
    Shape::TryReceiveReversed,
    Shape::RaceOverStash,
    Shape::Races(Race::Signal),
    Shape::Races(Race::Child),
    Shape::Races(Race::Deadline),
    Shape::Races(Race::DeadlineThenSignals),
];

fn activity_fan_out(n: usize) -> Vec<WorkflowEvent> {
    let ids: Vec<ActivityExecId> = (0..n).map(|_| ActivityExecId::new()).collect();
    let mut events: Vec<WorkflowEvent> = ids
        .iter()
        .map(|id| WorkflowEvent::ActivityScheduled {
            activity_id: *id,
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        })
        .collect();
    events.extend(
        ids.iter()
            .enumerate()
            .map(|(i, id)| WorkflowEvent::ActivityCompleted {
                activity_id: *id,
                output: serde_json::json!(i),
            }),
    );
    events
}

fn replay_activity_fan_out(m: &mut HistoryMatcher, n: usize) {
    for i in 0..n {
        assert_eq!(
            m.match_activity("charge"),
            HistoryMatch::Matched {
                output: serde_json::json!(i)
            }
        );
    }
}

/// The request and the terminal of one external call to `callee`.
fn external_pair(call: Call, callee: ExecutionId, output: usize) -> [WorkflowEvent; 2] {
    let target = ExternalTarget::ExecutionId(callee);
    match call {
        Call::Signal => {
            let signal_id = ExternalSignalId::new();
            [
                WorkflowEvent::ExternalSignalRequested {
                    signal_id,
                    target,
                    signal_name: "go".into(),
                    payload: Value::Null,
                    idempotency_key: None,
                },
                WorkflowEvent::ExternalSignalDelivered { signal_id },
            ]
        }
        Call::Cancel => {
            let cancel_id = ExternalCancelId::new();
            [
                WorkflowEvent::ExternalCancelRequested { cancel_id, target },
                WorkflowEvent::ExternalCancelDelivered { cancel_id },
            ]
        }
        Call::Await => {
            let await_id = ExternalAwaitId::new();
            [
                WorkflowEvent::ExternalAwaitRequested {
                    await_id,
                    target: callee,
                },
                WorkflowEvent::ExternalAwaitResolved {
                    await_id,
                    output: serde_json::json!(output),
                },
            ]
        }
    }
}

/// Matches the external call to `callee` and checks its result.
fn match_external(m: &mut HistoryMatcher, call: Call, callee: ExecutionId, output: usize) {
    let target = ExternalTarget::ExecutionId(callee);
    let (got, want) = match call {
        Call::Signal => (m.match_external_signal(&target, "go"), Value::Null),
        Call::Cancel => (m.match_external_cancel(&target), Value::Null),
        Call::Await => (m.match_external_await(callee), serde_json::json!(output)),
    };
    assert_eq!(got, HistoryMatch::Matched { output: want }, "{call:?}");
}

/// Replays an optional `first` call, then `n` loop steps of a `body`
/// call, and returns the scan steps. With `commands`, an activity comes
/// before each body call.
fn replay_external_loop(first: Option<Call>, body: Call, n: usize, commands: bool) -> u64 {
    let opener = ExecutionId::new();
    let callees: Vec<ExecutionId> = (0..n).map(|_| ExecutionId::new()).collect();
    let pair = first.map(|call| external_pair(call, opener, n));
    let mut events: Vec<WorkflowEvent> = pair.iter().map(|[request, _]| request.clone()).collect();
    for (i, callee) in callees.iter().enumerate() {
        if commands {
            let activity_id = ActivityExecId::new();
            events.push(WorkflowEvent::ActivityScheduled {
                activity_id,
                name: "charge".into(),
                input: Value::Null,
                queue: "default".into(),
                result_cap: None,
            });
            events.push(WorkflowEvent::ActivityCompleted {
                activity_id,
                output: serde_json::json!(i),
            });
        }
        events.extend(external_pair(body, *callee, i));
    }
    events.extend(pair.map(|[_, terminal]| terminal));
    let mut m = HistoryMatcher::new(events);
    steps_of(|| {
        for (i, callee) in callees.iter().enumerate() {
            if commands {
                assert_eq!(
                    m.match_activity("charge"),
                    HistoryMatch::Matched {
                        output: serde_json::json!(i)
                    }
                );
            }
            match_external(&mut m, body, *callee, i);
        }
        if let Some(call) = first {
            match_external(&mut m, call, opener, n);
        }
        assert!(!m.is_replaying());
    })
}

/// Replays `n` requests of an external call, then their terminals, and
/// returns the scan steps. With `past_command`, an activity schedule
/// comes before the terminals and its completion after them.
fn replay_external_fan_out(call: Call, n: usize, past_command: bool) -> u64 {
    let callees: Vec<ExecutionId> = (0..n).map(|_| ExecutionId::new()).collect();
    let pairs: Vec<[WorkflowEvent; 2]> = callees
        .iter()
        .enumerate()
        .map(|(i, callee)| external_pair(call, *callee, i))
        .collect();
    let activity_id = ActivityExecId::new();
    let mut events: Vec<WorkflowEvent> = pairs.iter().map(|[r, _]| r.clone()).collect();
    if past_command {
        events.push(WorkflowEvent::ActivityScheduled {
            activity_id,
            name: "charge".into(),
            input: Value::Null,
            queue: "default".into(),
            result_cap: None,
        });
    }
    events.extend(pairs.into_iter().map(|[_, terminal]| terminal));
    if past_command {
        events.push(WorkflowEvent::ActivityCompleted {
            activity_id,
            output: Value::Null,
        });
    }
    let mut m = HistoryMatcher::new(events);
    steps_of(|| {
        for (i, callee) in callees.iter().enumerate() {
            match_external(&mut m, call, *callee, i);
            if i == 0 && n > 1 {
                // The drift check reads the stash once for each event.
                // The request of the second call is still in the stash.
                let drift = m.first_unconsumed_command_event().map(|(at, _)| at);
                assert_eq!(drift, Some(1), "{call:?}");
            }
        }
        if past_command {
            assert_eq!(
                m.match_activity("charge"),
                HistoryMatch::Matched {
                    output: Value::Null
                }
            );
        }
        assert!(!m.is_replaying());
    })
}

/// Replays the `ExternalFanOutAfterMiddleRemove` shape with `n` fan-out
/// signals, and returns the scan steps.
fn replay_fan_out_after_middle_remove(n: usize) -> u64 {
    let first = ExecutionId::new();
    let middle = ExecutionId::new();
    let callees: Vec<ExecutionId> = (0..n).map(|_| ExecutionId::new()).collect();
    let [first_request, first_terminal] = external_pair(Call::Signal, first, 0);
    let [middle_request, middle_terminal] = external_pair(Call::Signal, middle, 0);
    let pairs: Vec<[WorkflowEvent; 2]> = callees
        .iter()
        .enumerate()
        .map(|(i, callee)| external_pair(Call::Signal, *callee, i))
        .collect();
    let activity_id = ActivityExecId::new();
    let mut events = vec![
        first_request,
        middle_request,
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
    ];
    events.extend(pairs.iter().map(|[request, _]| request.clone()));
    events.extend(pairs.into_iter().map(|[_, terminal]| terminal));
    events.push(middle_terminal);
    events.push(first_terminal);
    let mut m = HistoryMatcher::new(events);
    steps_of(|| {
        match_external(&mut m, Call::Signal, middle, 0);
        assert_eq!(
            m.match_activity("charge"),
            HistoryMatch::Matched {
                output: Value::Null
            }
        );
        for (i, callee) in callees.iter().enumerate() {
            match_external(&mut m, Call::Signal, *callee, i);
        }
        match_external(&mut m, Call::Signal, first, 0);
        assert!(!m.is_replaying());
    })
}

/// The order in which the fires or completions of a fan-out arrive.
fn order(n: usize, reversed: bool) -> Vec<usize> {
    if reversed {
        (0..n).rev().collect()
    } else {
        (0..n).collect()
    }
}

/// Replays `shape` with `n` operations and checks every result.
#[allow(clippy::too_many_lines)]
fn replay(shape: Shape, n: usize) -> u64 {
    let target = ExternalTarget::ExecutionId(ExecutionId::new());
    match shape {
        Shape::SignalThenActivities => {
            let signal_id = ExternalSignalId::new();
            let mut events = vec![
                WorkflowEvent::ExternalSignalRequested {
                    signal_id,
                    target: target.clone(),
                    signal_name: "go".into(),
                    payload: Value::Null,
                    idempotency_key: None,
                },
                WorkflowEvent::ExternalSignalDelivered { signal_id },
            ];
            events.extend(activity_fan_out(n));
            let mut m = HistoryMatcher::new(events);
            steps_of(|| {
                replay_activity_fan_out(&mut m, n);
                assert_eq!(
                    m.match_external_signal(&target, "go"),
                    HistoryMatch::Matched {
                        output: Value::Null
                    }
                );
                assert!(!m.is_replaying());
            })
        }
        Shape::OpenAwaitThenActivities => {
            let await_id = ExternalAwaitId::new();
            let awaited = ExecutionId::new();
            let mut events = vec![WorkflowEvent::ExternalAwaitRequested {
                await_id,
                target: awaited,
            }];
            events.extend(activity_fan_out(n));
            let mut m = HistoryMatcher::new(events);
            steps_of(|| {
                replay_activity_fan_out(&mut m, n);
                assert!(matches!(
                    m.match_external_await(awaited),
                    HistoryMatch::ExternalAwaitInProgress { .. }
                ));
            })
        }
        Shape::CancelThenActivities => {
            let cancel_id = ExternalCancelId::new();
            let mut events = vec![
                WorkflowEvent::ExternalCancelRequested {
                    cancel_id,
                    target: target.clone(),
                },
                WorkflowEvent::ExternalCancelDelivered { cancel_id },
            ];
            events.extend(activity_fan_out(n));
            let mut m = HistoryMatcher::new(events);
            steps_of(|| {
                replay_activity_fan_out(&mut m, n);
                assert_eq!(
                    m.match_external_cancel(&target),
                    HistoryMatch::Matched {
                        output: Value::Null
                    }
                );
            })
        }
        Shape::Timers | Shape::TimersReversed => {
            let mut events: Vec<WorkflowEvent> = (0..n)
                .map(|i| WorkflowEvent::TimerStarted {
                    timer_id: TimerId::new(format!("t{i}")),
                    duration_secs: 1,
                })
                .collect();
            events.extend(
                order(n, matches!(shape, Shape::TimersReversed))
                    .into_iter()
                    .map(|i| WorkflowEvent::TimerFired {
                        timer_id: TimerId::new(format!("t{i}")),
                    }),
            );
            let mut m = HistoryMatcher::new(events);
            steps_of(|| {
                for i in 0..n {
                    assert_eq!(
                        m.match_timer(&format!("t{i}")),
                        HistoryMatch::Matched {
                            output: Value::Null
                        }
                    );
                }
                assert!(!m.is_replaying());
            })
        }
        Shape::Children | Shape::ChildrenReversed => {
            let ids: Vec<ExecutionId> = (0..n).map(|_| ExecutionId::new()).collect();
            let mut events: Vec<WorkflowEvent> = ids
                .iter()
                .map(|id| WorkflowEvent::ChildWorkflowStarted {
                    child_id: *id,
                    workflow_name: "child".into(),
                    input: Value::Null,
                })
                .collect();
            events.extend(
                order(n, matches!(shape, Shape::ChildrenReversed))
                    .into_iter()
                    .map(|i| WorkflowEvent::ChildWorkflowCompleted {
                        child_id: ids[i],
                        output: serde_json::json!(i),
                    }),
            );
            let mut m = HistoryMatcher::new(events);
            steps_of(|| {
                for i in 0..n {
                    assert_eq!(
                        m.match_child_workflow("child", &Value::Null),
                        HistoryMatch::Matched {
                            output: serde_json::json!(i)
                        }
                    );
                }
                assert!(!m.is_replaying());
            })
        }
        Shape::LocalActivities => {
            let mut events = Vec::with_capacity(2 * n);
            for i in 0..n {
                let activity_id = ActivityExecId::new();
                events.push(WorkflowEvent::LocalActivityScheduled {
                    activity_id,
                    name: "local".into(),
                    input: Value::Null,
                    resolved: false,
                    retry_policy: None,
                    start_to_close_nanos: None,
                });
                events.push(WorkflowEvent::LocalActivityCompleted {
                    activity_id,
                    output: serde_json::json!(i),
                });
            }
            let mut m = HistoryMatcher::new(events);
            steps_of(|| {
                for i in 0..n {
                    assert_eq!(
                        m.match_local_activity("local"),
                        HistoryMatch::Matched {
                            output: serde_json::json!(i)
                        }
                    );
                }
                assert!(!m.is_replaying());
            })
        }
        Shape::ExternalFanOut(call, past_command) => replay_external_fan_out(call, n, past_command),
        Shape::ExternalLoop(first, body) => replay_external_loop(first, body, n, true),
        Shape::ExternalPairs => replay_external_loop(Some(Call::Await), Call::Signal, n, false),
        Shape::ExternalFanOutAfterMiddleRemove => replay_fan_out_after_middle_remove(n),
        Shape::Signals(_)
        | Shape::SignalsAfterFanOut(_)
        | Shape::SignalHandlers(_)
        | Shape::TryReceiveReversed
        | Shape::RaceOverStash => replay_signals(shape, n),
        Shape::Races(race) => replay_races(race, n),
    }
}

/// Replays `n` deadline races in a row and returns the scan steps.
fn replay_races(race: Race, n: usize) -> u64 {
    let signal = || WorkflowEvent::SignalReceived {
        signal_name: "go".into(),
        payload: Value::Null,
    };
    let timer = |i: usize| format!("__signal_timeout:{i}:go");
    let mut events = Vec::new();
    for i in 0..n {
        let timer_id = TimerId::new(timer(i));
        let child_id = ExecutionId::new();
        if matches!(race, Race::Child) {
            events.push(WorkflowEvent::ChildWorkflowStarted {
                child_id,
                workflow_name: "child".into(),
                input: Value::Null,
            });
        }
        events.push(WorkflowEvent::TimerStarted {
            timer_id: timer_id.clone(),
            duration_secs: 1,
        });
        events.push(match race {
            Race::Signal => signal(),
            Race::Child => WorkflowEvent::ChildWorkflowCompleted {
                child_id,
                output: Value::Null,
            },
            Race::Deadline | Race::DeadlineThenSignals => WorkflowEvent::TimerFired { timer_id },
        });
    }
    if matches!(race, Race::DeadlineThenSignals) {
        events.extend((0..n).map(|_| signal()));
    }
    let mut m = HistoryMatcher::new(events);
    steps_of(|| {
        for i in 0..n {
            let timer = timer(i);
            if matches!(race, Race::Child) {
                assert!(matches!(
                    m.match_child_or_timer("child", &Value::Null, &timer, Some(1)),
                    ChildOrTimerMatch::ChildCompleted { .. }
                ));
                continue;
            }
            let want = match race {
                Race::Signal => SignalOrTimerMatch::SignalWon {
                    payload: Value::Null,
                },
                _ => SignalOrTimerMatch::TimerWon,
            };
            assert_eq!(m.match_signal_or_timer("go", &timer, Some(1)), want);
            assert!(m.history_contains_timer_started(&timer));
        }
        assert!(!m.has_non_lifecycle_unconsumed());
    })
}

/// The name of signal `i` of the signal shapes.
fn signal_name(i: usize) -> String {
    format!("sig-{i}")
}

/// `n` signals. Signal `i` has its own name and the payload `i`.
fn named_signals(n: usize) -> Vec<WorkflowEvent> {
    (0..n)
        .map(|i| WorkflowEvent::SignalReceived {
            signal_name: signal_name(i),
            payload: serde_json::json!(i),
        })
        .collect()
}

/// Replays a signal shape of issue #2349 with `n` signals, checks every
/// result and returns the scan steps.
#[allow(clippy::too_many_lines)]
fn replay_signals(shape: Shape, n: usize) -> u64 {
    match shape {
        Shape::Signals(reversed) | Shape::SignalsAfterFanOut(reversed) => {
            let fan_out = matches!(shape, Shape::SignalsAfterFanOut(_));
            let mut events: Vec<WorkflowEvent> = if fan_out {
                (0..n)
                    .map(|_| WorkflowEvent::ActivityScheduled {
                        activity_id: ActivityExecId::new(),
                        name: "charge".into(),
                        input: Value::Null,
                        queue: "default".into(),
                        result_cap: None,
                    })
                    .collect()
            } else {
                Vec::new()
            };
            events.extend(named_signals(n));
            let mut m = HistoryMatcher::new(events);
            steps_of(|| {
                for i in order(n, reversed) {
                    assert_eq!(
                        m.match_signal(&signal_name(i)),
                        HistoryMatch::Matched {
                            output: serde_json::json!(i)
                        }
                    );
                }
                if fan_out {
                    assert_eq!(m.cursor, 0, "the first schedule stays the cursor");
                } else {
                    assert!(!m.has_buffered_history());
                }
            })
        }
        Shape::SignalHandlers(reversed) => {
            let mut m = HistoryMatcher::new(named_signals(n));
            steps_of(|| {
                for i in order(n, reversed) {
                    assert_eq!(
                        m.claim_pending_signal(&signal_name(i)),
                        vec![(i, serde_json::json!(i))]
                    );
                }
                assert!(!m.has_buffered_history());
            })
        }
        Shape::TryReceiveReversed => {
            let mut m = HistoryMatcher::new(named_signals(n));
            steps_of(|| {
                for i in order(n, true) {
                    assert_eq!(
                        m.try_claim_pending_signal(&signal_name(i)),
                        Some(serde_json::json!(i))
                    );
                }
                assert!(!m.has_buffered_history());
            })
        }
        Shape::RaceOverStash => {
            let activity_id = ActivityExecId::new();
            let timer = "__signal_timeout:0:r";
            let mut events = vec![
                WorkflowEvent::ActivityScheduled {
                    activity_id,
                    name: "charge".into(),
                    input: Value::Null,
                    queue: "default".into(),
                    result_cap: None,
                },
                WorkflowEvent::TimerStarted {
                    timer_id: TimerId::new(timer),
                    duration_secs: 1,
                },
            ];
            events.extend(named_signals(n));
            events.push(WorkflowEvent::ActivityCompleted {
                activity_id,
                output: Value::Null,
            });
            events.push(WorkflowEvent::TimerFired {
                timer_id: TimerId::new(timer),
            });
            let mut m = HistoryMatcher::new(events);
            steps_of(|| {
                assert_eq!(
                    m.match_activity("charge"),
                    HistoryMatch::Matched {
                        output: Value::Null
                    }
                );
                assert_eq!(
                    m.match_signal_or_timer("r", timer, None),
                    SignalOrTimerMatch::TimerWon
                );
                for i in 0..n {
                    assert_eq!(
                        m.match_signal(&signal_name(i)),
                        HistoryMatch::Matched {
                            output: serde_json::json!(i)
                        }
                    );
                }
                assert!(!m.has_buffered_history());
            })
        }
        other => unreachable!("{other:?} is not a signal shape"),
    }
}

/// A replay of N operations costs O(N log N) steps or less, not O(N²).
/// A doubling of N then costs less than 2.5 times the steps. A
/// quadratic scan costs about 4 times.
#[test]
fn replay_steps_grow_near_linearly_for_every_shape() {
    let mut quadratic = Vec::new();
    for shape in SHAPES {
        let small = replay(shape, 256);
        let large = replay(shape, 512);
        if large * 2 >= small * 5 {
            quadratic.push(format!(
                "{shape:?}: {small} steps at N=256, {large} at N=512"
            ));
        }
    }
    assert!(quadratic.is_empty(), "{quadratic:#?}");
}

/// Runs `run` with the production walk rule, then with every scan
/// forced onto the index.
fn each_mode(mut run: impl FnMut(&str)) {
    for (mode, budget) in [("walk", None), ("index", Some(0))] {
        super::activity_scan_tests::with_budget(budget, || run(mode));
    }
}

/// `n` events that every scan steps over.
fn padding(n: usize) -> Vec<WorkflowEvent> {
    (0..n)
        .map(|_| WorkflowEvent::UpdateAdmitted {
            update_id: UpdateId::new(),
            name: "u".into(),
            input: Value::Null,
            timestamp: jiff::Timestamp::UNIX_EPOCH,
        })
        .collect()
}

fn timer_started(id: &str) -> WorkflowEvent {
    WorkflowEvent::TimerStarted {
        timer_id: TimerId::new(id),
        duration_secs: 1,
    }
}

fn timer_fired(id: &str) -> WorkflowEvent {
    WorkflowEvent::TimerFired {
        timer_id: TimerId::new(id),
    }
}

/// The external scan consumes every unconsumed terminal of a stashed
/// signal, a second one too. The last one sets the terminal.
#[test]
fn a_second_terminal_of_one_signal_is_consumed() {
    each_mode(|mode| {
        let target = ExternalTarget::ExecutionId(ExecutionId::new());
        let signal_id = ExternalSignalId::new();
        let mut events = vec![WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target: target.clone(),
            signal_name: "go".into(),
            payload: Value::Null,
            idempotency_key: None,
        }];
        events.extend(padding(8));
        events.push(timer_started("t"));
        events.push(WorkflowEvent::ExternalSignalDelivered { signal_id });
        events.extend(padding(8));
        events.push(WorkflowEvent::ExternalSignalFailed {
            signal_id,
            reason_code: "late".into(),
        });
        events.push(timer_fired("t"));
        let delivered = 10;
        let failed = 19;
        let mut m = HistoryMatcher::new(events);
        assert!(m.prepare_match(), "{mode}");
        assert!(m.consumed_signal_events.contains(&delivered), "{mode}");
        assert!(m.consumed_signal_events.contains(&failed), "{mode}");
        assert_eq!(
            m.match_timer("t"),
            HistoryMatch::Matched {
                output: Value::Null
            },
            "{mode}"
        );
        assert_eq!(
            m.match_external_signal(&target, "go"),
            HistoryMatch::ExternalSignalFailed {
                signal_id,
                reason_code: "late".into(),
            },
            "{mode}"
        );
        assert!(!m.has_non_lifecycle_unconsumed(), "{mode}");
    });
}

/// The external scan resolves an await terminal for an open entry only.
/// A second terminal of the same await stays unconsumed.
#[test]
fn a_second_terminal_of_one_await_stays_unconsumed() {
    each_mode(|mode| {
        let await_id = ExternalAwaitId::new();
        let awaited = ExecutionId::new();
        let mut events = vec![WorkflowEvent::ExternalAwaitRequested {
            await_id,
            target: awaited,
        }];
        events.push(timer_started("t"));
        events.extend(padding(8));
        for output in [1, 2] {
            events.push(WorkflowEvent::ExternalAwaitResolved {
                await_id,
                output: serde_json::json!(output),
            });
        }
        let mut m = HistoryMatcher::new(events);
        assert!(m.prepare_match(), "{mode}");
        assert!(m.consumed_signal_events.contains(&10), "{mode}");
        assert!(!m.is_consumed(11), "{mode}");
        assert_eq!(
            m.match_external_await(awaited),
            HistoryMatch::Matched {
                output: serde_json::json!(1)
            },
            "{mode}"
        );
    });
}

/// Inside a cut view, the external scan does not see a hidden
/// terminal. After the restore, it resolves it.
#[test]
fn the_external_scan_sees_a_terminal_only_after_the_restore() {
    each_mode(|mode| {
        let target = ExternalTarget::ExecutionId(ExecutionId::new());
        let cancel_id = ExternalCancelId::new();
        let mut events = vec![
            WorkflowEvent::ExternalCancelRequested {
                cancel_id,
                target: target.clone(),
            },
            timer_started("t"),
        ];
        events.extend(padding(8));
        events.push(WorkflowEvent::ExternalCancelDelivered { cancel_id });
        let horizon = events.len() - 1;
        let mut m = HistoryMatcher::new(events);
        let cut = m.cut_view(horizon).expect("the cut hides an event");
        assert!(m.prepare_match(), "{mode}");
        assert!(m.external.cancels[0].terminal.is_none(), "{mode}");
        m.restore_view(cut);
        assert!(m.prepare_match(), "{mode}");
        assert!(m.consumed_signal_events.contains(&horizon), "{mode}");
        assert_eq!(
            m.match_external_cancel(&target),
            HistoryMatch::Matched {
                output: Value::Null
            },
            "{mode}"
        );
    });
}

/// The external scan resolves the terminals of one key in history
/// order, also when a restore splits them over two ranges (issue #2346).
/// The last terminal sets the result.
#[test]
fn the_external_scan_keeps_the_order_of_one_key_across_a_restore() {
    each_mode(|mode| {
        let target = ExternalTarget::ExecutionId(ExecutionId::new());
        let signal_id = ExternalSignalId::new();
        let a = ActivityExecId::new();
        let events = vec![
            WorkflowEvent::ExternalAwaitRequested {
                await_id: ExternalAwaitId::new(),
                target: ExecutionId::new(),
            },
            WorkflowEvent::ActivityScheduled {
                activity_id: a,
                name: "charge".into(),
                input: Value::Null,
                queue: "default".into(),
                result_cap: None,
            },
            WorkflowEvent::ExternalSignalRequested {
                signal_id,
                target: target.clone(),
                signal_name: "go".into(),
                payload: Value::Null,
                idempotency_key: None,
            },
            WorkflowEvent::ActivityCompleted {
                activity_id: a,
                output: Value::Null,
            },
            timer_started("t"),
            WorkflowEvent::ExternalSignalDelivered { signal_id },
            WorkflowEvent::ExternalSignalFailed {
                signal_id,
                reason_code: "late".into(),
            },
        ];
        let mut m = HistoryMatcher::new(events);
        let cut = m.cut_view(6).expect("the cut hides an event");
        assert!(matches!(
            m.match_activity("charge"),
            HistoryMatch::Matched { .. }
        ));
        m.restore_view(cut);
        assert!(m.prepare_match(), "{mode}");
        assert!(m.consumed_signal_events.contains(&5), "{mode}");
        assert!(m.consumed_signal_events.contains(&6), "{mode}");
        assert_eq!(
            m.match_external_signal(&target, "go"),
            HistoryMatch::ExternalSignalFailed {
                signal_id,
                reason_code: "late".into(),
            },
            "{mode}"
        );
    });
}

/// After the cursor goes back, the external scan resolves a terminal
/// below the range that the last scan covered (issue #2346).
#[test]
fn the_external_scan_resolves_a_terminal_below_the_covered_range() {
    each_mode(|mode| {
        let target = ExternalTarget::ExecutionId(ExecutionId::new());
        let signal_id = ExternalSignalId::new();
        let mut events = padding(2);
        events.push(timer_started("t"));
        events.push(WorkflowEvent::ExternalSignalDelivered { signal_id });
        events.extend(padding(1));
        events.push(WorkflowEvent::ExternalSignalRequested {
            signal_id,
            target: target.clone(),
            signal_name: "go".into(),
            payload: Value::Null,
            idempotency_key: None,
        });
        events.push(timer_started("u"));
        events.extend(padding(8));
        let mut m = HistoryMatcher::new(events);
        m.cursor = 5;
        assert!(m.prepare_match(), "{mode}");
        assert!(!m.is_consumed(3), "{mode}: the scan starts at the cursor");
        m.cursor = 2;
        assert!(m.prepare_match(), "{mode}");
        assert!(m.consumed_signal_events.contains(&3), "{mode}");
        assert_eq!(
            m.match_external_signal(&target, "go"),
            HistoryMatch::Matched {
                output: Value::Null
            },
            "{mode}"
        );
    });
}

/// Two awaits with one id take its terminals in history order. The
/// first terminal goes to the first open entry. A third terminal finds
/// no open entry and stays unconsumed.
#[test]
fn two_awaits_of_one_id_take_its_terminals_in_order() {
    each_mode(|mode| {
        let await_id = ExternalAwaitId::new();
        let first = ExecutionId::new();
        let second = ExecutionId::new();
        let mut events = vec![
            WorkflowEvent::ExternalAwaitRequested {
                await_id,
                target: first,
            },
            WorkflowEvent::ExternalAwaitRequested {
                await_id,
                target: second,
            },
            timer_started("t"),
        ];
        events.extend(padding(8));
        for output in [1, 2, 3] {
            events.push(WorkflowEvent::ExternalAwaitResolved {
                await_id,
                output: serde_json::json!(output),
            });
        }
        let mut m = HistoryMatcher::new(events);
        assert!(m.prepare_match(), "{mode}");
        assert!(m.consumed_signal_events.contains(&11), "{mode}");
        assert!(m.consumed_signal_events.contains(&12), "{mode}");
        assert!(!m.is_consumed(13), "{mode}");
        for (callee, output) in [(first, 1), (second, 2)] {
            assert_eq!(
                m.match_external_await(callee),
                HistoryMatch::Matched {
                    output: serde_json::json!(output)
                },
                "{mode}"
            );
        }
    });
}

/// A timer scan steps over a foreign fire and leaves it for its own
/// timer. It skips a consumed fire of its own timer.
#[test]
fn a_timer_scan_leaves_a_foreign_fire_and_skips_a_consumed_one() {
    each_mode(|mode| {
        let mut events = vec![timer_started("a"), timer_started("b")];
        events.extend(padding(8));
        events.push(timer_fired("b"));
        events.push(timer_fired("a"));
        events.push(timer_fired("a"));
        let mut m = HistoryMatcher::new(events);
        m.consumed_out_of_order_events.insert(11);
        assert_eq!(
            m.match_timer("a"),
            HistoryMatch::Matched {
                output: Value::Null
            },
            "{mode}"
        );
        assert!(m.is_consumed(12), "{mode}");
        assert!(!m.is_consumed(10), "{mode}");
        assert_eq!(m.cursor, 1, "{mode}: the cursor goes back to timer b");
        assert_eq!(
            m.match_timer("b"),
            HistoryMatch::Matched {
                output: Value::Null
            },
            "{mode}"
        );
        assert!(!m.is_replaying(), "{mode}");
    });
}

/// A timer scan stops at an unexpected event and does not rewind to the
/// interleaved timer start at 9. A fire after that event does not count.
#[test]
fn a_timer_scan_stops_at_an_unexpected_event() {
    each_mode(|mode| {
        let mut events = vec![timer_started("a")];
        events.extend(padding(8));
        events.push(timer_started("b"));
        events.push(WorkflowEvent::WorkflowCompleted {
            output: Value::Null,
        });
        events.push(timer_fired("a"));
        let mut m = HistoryMatcher::new(events);
        assert_eq!(m.match_timer("a"), HistoryMatch::NoMatch, "{mode}");
        assert_eq!(m.cursor, 1, "{mode}");
        assert!(!m.is_consumed(11), "{mode}");
    });
}

/// The child scan matches a terminal of its child even when another
/// call consumed it, as the old scan did.
#[test]
fn a_child_scan_matches_a_consumed_terminal() {
    each_mode(|mode| {
        let a = ExecutionId::new();
        let b = ExecutionId::new();
        let start = |id| WorkflowEvent::ChildWorkflowStarted {
            child_id: id,
            workflow_name: "child".into(),
            input: Value::Null,
        };
        let mut events = vec![start(a), start(b)];
        events.extend(padding(8));
        events.push(WorkflowEvent::ChildWorkflowFailed {
            child_id: a,
            error: "boom".into(),
            error_type: Some("Crash".into()),
            details: None,
            non_retryable: Some(true),
        });
        events.push(WorkflowEvent::ChildWorkflowCompleted {
            child_id: a,
            output: serde_json::json!("late"),
        });
        let mut m = HistoryMatcher::new(events);
        m.consumed_out_of_order_events.insert(10);
        assert_eq!(
            m.match_child_workflow("child", &Value::Null),
            HistoryMatch::Failed {
                error: "boom".into(),
                attempt: 1,
                error_type: "Crash".into(),
                details: None,
                non_retryable: true,
            },
            "{mode}"
        );
        assert_eq!(m.cursor, 1, "{mode}");
        assert_eq!(
            m.match_child_workflow("child", &Value::Null),
            HistoryMatch::ChildInProgress { child_id: b },
            "{mode}"
        );
    });
}

/// The index holds a terminal that a later cut hides. The child scan
/// inside the cut does not see it.
#[test]
fn a_child_scan_ignores_an_indexed_terminal_that_a_cut_hides() {
    each_mode(|mode| {
        let a = ExecutionId::new();
        let b = ExecutionId::new();
        let start = |id| WorkflowEvent::ChildWorkflowStarted {
            child_id: id,
            workflow_name: "child".into(),
            input: Value::Null,
        };
        let mut events = vec![start(a), start(b)];
        events.extend(padding(8));
        events.push(WorkflowEvent::ChildWorkflowCompleted {
            child_id: b,
            output: Value::Null,
        });
        let mut m = HistoryMatcher::new(events);
        assert_eq!(
            m.match_child_workflow("child", &Value::Null),
            HistoryMatch::ChildInProgress { child_id: a },
            "{mode}"
        );
        let _cut = m.cut_view(10).expect("the cut hides an event");
        assert_eq!(
            m.match_child_workflow("child", &Value::Null),
            HistoryMatch::ChildInProgress { child_id: b },
            "{mode}"
        );
    });
}

/// The external index holds a terminal that a later cut hides. The
/// external scan inside the cut does not resolve it. After the restore,
/// it does.
#[test]
fn the_external_scan_ignores_an_indexed_terminal_that_a_cut_hides() {
    each_mode(|mode| {
        let a = ExecutionId::new();
        let cancel_id = ExternalCancelId::new();
        let mut events = vec![
            WorkflowEvent::ExternalAwaitRequested {
                await_id: ExternalAwaitId::new(),
                target: ExecutionId::new(),
            },
            WorkflowEvent::ChildWorkflowStarted {
                child_id: a,
                workflow_name: "child".into(),
                input: Value::Null,
            },
            WorkflowEvent::ExternalCancelRequested {
                cancel_id,
                target: ExternalTarget::ExecutionId(ExecutionId::new()),
            },
            timer_started("t"),
        ];
        events.extend(padding(8));
        events.push(WorkflowEvent::ExternalCancelDelivered { cancel_id });
        let mut m = HistoryMatcher::new(events);
        // The stashed await makes the first scan build the index. The
        // cancel request is not in the stash yet, so its terminal at 12
        // stays unconsumed.
        assert_eq!(
            m.match_child_workflow("child", &Value::Null),
            HistoryMatch::ChildInProgress { child_id: a },
            "{mode}"
        );
        assert_eq!(m.external.index.first(0, |_| false), Some(12));
        let cut = m.cut_view(12).expect("the cut hides an event");
        // The drain stashes the cancel request, so its key is new.
        assert!(m.prepare_match(), "{mode}");
        assert_eq!(m.external.cancels.len(), 1, "{mode}");
        assert!(m.external.cancels[0].terminal.is_none(), "{mode}");
        m.restore_view(cut);
        assert!(m.prepare_match(), "{mode}");
        assert!(m.consumed_signal_events.contains(&12), "{mode}");
    });
}

/// A per-key pass resolves each of the six terminal kinds. The drain
/// stashes six requests, and an unfired timer then stops it. So only
/// the passes of the six new keys can reach the terminals.
#[test]
fn a_key_pass_resolves_every_terminal_kind() {
    let target =
        |i: u128| ExternalTarget::ExecutionId(ExecutionId::from_uuid(uuid::Uuid::from_u128(i)));
    let signals = [ExternalSignalId::new(), ExternalSignalId::new()];
    let cancels = [ExternalCancelId::new(), ExternalCancelId::new()];
    let awaits = [ExternalAwaitId::new(), ExternalAwaitId::new()];
    let awaited = [ExecutionId::new(), ExecutionId::new()];
    let mut events = Vec::new();
    for (i, signal_id) in signals.iter().enumerate() {
        events.push(WorkflowEvent::ExternalSignalRequested {
            signal_id: *signal_id,
            target: target(i as u128),
            signal_name: "go".into(),
            payload: Value::Null,
            idempotency_key: None,
        });
    }
    for (i, cancel_id) in cancels.iter().enumerate() {
        events.push(WorkflowEvent::ExternalCancelRequested {
            cancel_id: *cancel_id,
            target: target(10 + i as u128),
        });
    }
    for (await_id, target) in awaits.iter().zip(awaited) {
        events.push(WorkflowEvent::ExternalAwaitRequested {
            await_id: *await_id,
            target,
        });
    }
    events.push(timer_started("t"));
    events.push(WorkflowEvent::ExternalSignalDelivered {
        signal_id: signals[0],
    });
    events.push(WorkflowEvent::ExternalSignalFailed {
        signal_id: signals[1],
        reason_code: "sig".into(),
    });
    events.push(WorkflowEvent::ExternalCancelDelivered {
        cancel_id: cancels[0],
    });
    events.push(WorkflowEvent::ExternalCancelFailed {
        cancel_id: cancels[1],
        reason_code: "cancel".into(),
    });
    events.push(WorkflowEvent::ExternalAwaitResolved {
        await_id: awaits[0],
        output: serde_json::json!("done"),
    });
    events.push(WorkflowEvent::ExternalAwaitFailed {
        await_id: awaits[1],
        reason_code: "await".into(),
        message: None,
        error_type: None,
        details: None,
        non_retryable: None,
    });
    let mut m = HistoryMatcher::new(events);
    assert!(m.prepare_match());
    assert_eq!(m.cursor, 6);
    for terminal in 7..13 {
        assert!(m.consumed_signal_events.contains(&terminal), "{terminal}");
    }
    assert_eq!(
        m.match_external_signal(&target(0), "go"),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(
        m.match_external_signal(&target(1), "go"),
        HistoryMatch::ExternalSignalFailed {
            signal_id: signals[1],
            reason_code: "sig".into(),
        }
    );
    assert_eq!(
        m.match_external_cancel(&target(10)),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert_eq!(
        m.match_external_cancel(&target(11)),
        HistoryMatch::ExternalCancelFailed {
            cancel_id: cancels[1],
            reason_code: "cancel".into(),
        }
    );
    assert_eq!(
        m.match_external_await(awaited[0]),
        HistoryMatch::Matched {
            output: serde_json::json!("done")
        }
    );
    assert!(matches!(
        m.match_external_await(awaited[1]),
        HistoryMatch::ExternalAwaitFailed { reason_code, .. } if reason_code == "await"
    ));
}

/// The stash gives its entries out in push order. A match of one target
/// does not move the entries of another target.
#[test]
fn the_stash_keeps_push_order_across_a_remove() {
    let first = ExternalTarget::ExecutionId(ExecutionId::new());
    let second = ExternalTarget::ExecutionId(ExecutionId::new());
    let ids = [
        ExternalSignalId::new(),
        ExternalSignalId::new(),
        ExternalSignalId::new(),
    ];
    let request = |signal_id, target: &ExternalTarget| WorkflowEvent::ExternalSignalRequested {
        signal_id,
        target: target.clone(),
        signal_name: "go".into(),
        payload: Value::Null,
        idempotency_key: None,
    };
    let mut m = HistoryMatcher::new(vec![
        request(ids[0], &first),
        request(ids[1], &second),
        WorkflowEvent::ExternalSignalDelivered { signal_id: ids[1] },
        request(ids[2], &second),
    ]);
    assert!(matches!(
        m.match_external_signal(&first, "go"),
        HistoryMatch::ExternalSignalInProgress { signal_id, .. } if signal_id == ids[0]
    ));
    assert_eq!(
        m.match_external_signal(&second, "go"),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert!(matches!(
        m.match_external_signal(&second, "go"),
        HistoryMatch::ExternalSignalInProgress { signal_id, .. } if signal_id == ids[2]
    ));
}

/// After a rewind, the pass below the covered range runs before the pass
/// of a new key. A key with a terminal in each range then resolves in
/// history order, and the later terminal sets the result.
#[test]
fn a_rewind_keeps_the_order_of_one_key() {
    let target = ExternalTarget::ExecutionId(ExecutionId::new());
    let signal_id = ExternalSignalId::new();
    let a = ActivityExecId::new();
    let mut events = padding(2);
    events.push(timer_started("u"));
    events.push(WorkflowEvent::ExternalSignalDelivered { signal_id });
    events.extend(padding(1));
    events.push(WorkflowEvent::ExternalAwaitRequested {
        await_id: ExternalAwaitId::new(),
        target: ExecutionId::new(),
    });
    events.push(WorkflowEvent::ActivityScheduled {
        activity_id: a,
        name: "charge".into(),
        input: Value::Null,
        queue: "default".into(),
        result_cap: None,
    });
    events.push(WorkflowEvent::ExternalSignalRequested {
        signal_id,
        target: target.clone(),
        signal_name: "go".into(),
        payload: Value::Null,
        idempotency_key: None,
    });
    events.push(WorkflowEvent::ActivityCompleted {
        activity_id: a,
        output: Value::Null,
    });
    events.push(timer_started("v"));
    events.push(WorkflowEvent::ExternalSignalFailed {
        signal_id,
        reason_code: "late".into(),
    });
    let mut m = HistoryMatcher::new(events);
    m.cursor = 5;
    assert!(m.prepare_match());
    assert!(matches!(
        m.match_activity("charge"),
        HistoryMatch::Matched { .. }
    ));
    assert!(!m.is_consumed(3));
    assert!(!m.is_consumed(10));
    m.cursor = 2;
    assert!(m.prepare_match());
    assert!(m.consumed_signal_events.contains(&3));
    assert!(m.consumed_signal_events.contains(&10));
    assert_eq!(
        m.match_external_signal(&target, "go"),
        HistoryMatch::ExternalSignalFailed {
            signal_id,
            reason_code: "late".into(),
        }
    );
}

/// A pass leaves a third terminal of one await id unmatched. A later
/// stash of a third await with that id takes it.
#[test]
fn a_later_await_with_one_id_takes_an_unmatched_terminal() {
    let await_id = ExternalAwaitId::new();
    let targets = [ExecutionId::new(), ExecutionId::new(), ExecutionId::new()];
    let request = |target| WorkflowEvent::ExternalAwaitRequested { await_id, target };
    // The unfired timer `w` stops the drain before the terminals.
    let mut events = vec![
        request(targets[0]),
        request(targets[1]),
        timer_started("t"),
        request(targets[2]),
        timer_fired("t"),
        timer_started("w"),
    ];
    events.extend(padding(8));
    for output in [1, 2, 3] {
        events.push(WorkflowEvent::ExternalAwaitResolved {
            await_id,
            output: serde_json::json!(output),
        });
    }
    let mut m = HistoryMatcher::new(events);
    assert!(m.prepare_match());
    assert!(!m.is_consumed(16), "no open entry takes the third terminal");
    assert_eq!(
        m.match_timer("t"),
        HistoryMatch::Matched {
            output: Value::Null
        }
    );
    assert!(m.prepare_match());
    assert!(m.consumed_signal_events.contains(&16));
    for (target, output) in targets.into_iter().zip([1, 2, 3]) {
        assert_eq!(
            m.match_external_await(target),
            HistoryMatch::Matched {
                output: serde_json::json!(output)
            }
        );
    }
}

/// Inside a cut view, the child scan does not see a hidden terminal.
#[test]
fn a_child_scan_does_not_see_a_hidden_terminal() {
    each_mode(|mode| {
        let a = ExecutionId::new();
        let mut events = vec![WorkflowEvent::ChildWorkflowStarted {
            child_id: a,
            workflow_name: "child".into(),
            input: Value::Null,
        }];
        events.extend(padding(8));
        events.push(WorkflowEvent::ChildWorkflowCompleted {
            child_id: a,
            output: serde_json::json!("done"),
        });
        let horizon = events.len() - 1;
        let mut m = HistoryMatcher::new(events);
        let cut = m.cut_view(horizon).expect("the cut hides an event");
        assert_eq!(
            m.match_child_workflow("child", &Value::Null),
            HistoryMatch::ChildInProgress { child_id: a },
            "{mode}"
        );
        m.restore_view(cut);
        m.cursor = 0;
        assert_eq!(
            m.match_child_workflow("child", &Value::Null),
            HistoryMatch::Matched {
                output: serde_json::json!("done")
            },
            "{mode}"
        );
    });
}

fn scheduled(activity_id: ActivityExecId) -> WorkflowEvent {
    WorkflowEvent::ActivityScheduled {
        activity_id,
        name: "charge".into(),
        input: Value::Null,
        queue: "default".into(),
        result_cap: None,
    }
}

fn signal(name: &str, payload: u64) -> WorkflowEvent {
    WorkflowEvent::SignalReceived {
        signal_name: name.into(),
        payload: serde_json::json!(payload),
    }
}

fn matched(payload: u64) -> HistoryMatch {
    HistoryMatch::Matched {
        output: serde_json::json!(payload),
    }
}

/// The event indices of the stashed signals, in stash order.
fn stashed(m: &HistoryMatcher) -> Vec<usize> {
    m.pending_signals.iter().map(|entry| entry.index).collect()
}

/// The scan crosses a deadline timer of its own signal, and does not
/// rewind to it. It rewinds to a deadline timer of another signal
/// (issue #2349).
#[test]
fn a_wait_rewinds_to_a_foreign_deadline_timer_only() {
    each_mode(|mode| {
        for (owner, want) in [("go", 21), ("other", 0)] {
            let mut events = vec![timer_started(&format!("__signal_timeout:0:{owner}"))];
            events.extend(padding(20));
            events.push(scheduled(ActivityExecId::new()));
            events.push(signal("go", 7));
            let mut m = HistoryMatcher::new(events);
            assert_eq!(m.match_signal("go"), matched(7), "{mode} {owner}");
            assert_eq!(m.cursor, want, "{mode} {owner}");
        }
    });
}

/// An unexpected event after a crossed command parks the wait. With no
/// crossed command, it is a divergence (issue #2349).
#[test]
fn an_unexpected_event_parks_or_diverges() {
    each_mode(|mode| {
        let unexpected = || WorkflowEvent::WorkflowCompleted {
            output: Value::Null,
        };
        let mut events = vec![scheduled(ActivityExecId::new())];
        events.extend(padding(20));
        events.extend([unexpected(), signal("go", 1)]);
        let mut m = HistoryMatcher::new(events);
        assert_eq!(m.match_signal("go"), HistoryMatch::NoMatch, "{mode}");
        assert_eq!(m.cursor, 0, "{mode}");

        let mut events = padding(20);
        events.extend([unexpected(), signal("go", 1)]);
        let mut m = HistoryMatcher::new(events);
        assert_eq!(
            m.match_signal("go"),
            HistoryMatch::Diverged {
                expected: "SignalReceived(go)".into(),
                actual: "WorkflowCompleted".into(),
                event_index: Some(0),
            },
            "{mode}"
        );
    });
}

/// The scan stashes the signals of other names and the payloads that a
/// predicate rejects, in history order (issue #2349).
#[test]
fn a_wait_stashes_the_signals_before_its_match_in_order() {
    each_mode(|mode| {
        let mut events = vec![scheduled(ActivityExecId::new())];
        events.extend(padding(20));
        events.extend([
            signal("go", 1),
            signal("x", 2),
            signal("go", 3),
            WorkflowEvent::ExternalCancelRequested {
                cancel_id: ExternalCancelId::new(),
                target: ExternalTarget::ExecutionId(ExecutionId::new()),
            },
            signal("go", 4),
            signal("go", 6),
        ]);
        let mut m = HistoryMatcher::new(events);
        let even = |payload: &Value| payload.as_u64().is_some_and(|n| n % 2 == 0);
        assert_eq!(m.match_signal_where("go", &even), matched(4), "{mode}");
        assert_eq!(m.cursor, 0, "{mode}");
        assert_eq!(stashed(&m), vec![21, 22, 23], "{mode}");
        assert_eq!(m.external.cancels.len(), 1, "{mode}");
        let mut rejected: Vec<usize> = m.predicate_rejected_signal_events.iter().copied().collect();
        rejected.sort_unstable();
        assert_eq!(rejected, vec![21, 23], "{mode}");
        for (name, payload) in [("go", 1), ("go", 3), ("x", 2), ("go", 6)] {
            assert_eq!(m.match_signal(name), matched(payload), "{mode} {name}");
        }
    });
}

/// A wait inside a cut view does not see a hidden signal. After the
/// restore, the next wait finds it (issue #2349).
#[test]
fn a_wait_sees_a_hidden_signal_only_after_the_restore() {
    each_mode(|mode| {
        let mut events = vec![scheduled(ActivityExecId::new())];
        events.extend(padding(20));
        events.extend([signal("x", 1), signal("go", 2)]);
        let horizon = events.len() - 1;
        let mut m = HistoryMatcher::new(events);
        let cut = m.cut_view(horizon).expect("the cut hides an event");
        assert_eq!(m.match_signal("go"), HistoryMatch::NoMatch, "{mode}");
        assert_eq!(stashed(&m), vec![21], "{mode}");
        m.restore_view(cut);
        assert_eq!(m.match_signal("go"), matched(2), "{mode}");
        assert_eq!(m.match_signal("x"), matched(1), "{mode}");
    });
}

/// A race branch stops at its own settle marker, also when every other
/// scan uses the index (issue #2349).
#[test]
fn a_race_branch_stops_at_its_settle_marker() {
    each_mode(|mode| {
        let mut events = vec![scheduled(ActivityExecId::new())];
        events.extend(padding(20));
        events.extend([
            WorkflowEvent::MarkerRecorded {
                name: "race_winner:0".into(),
                details: Value::Null,
            },
            signal("go", 1),
        ]);
        let mut m = HistoryMatcher::new(events);
        assert_eq!(
            m.match_race_signal("go", "race_winner:0"),
            HistoryMatch::NoMatch,
            "{mode}"
        );
        assert!(m.has_unconsumed_signal("go"), "{mode}");
        assert_eq!(m.match_signal("go"), matched(1), "{mode}");
    });
}

/// A cut hides a stashed signal, and the restore puts it back after the
/// kept entries (issue #2349).
#[test]
fn a_cut_hides_a_stashed_signal_until_the_restore() {
    for small in [None, Some(0)] {
        crate::signal_stash::tests::with_small_stash(small, || {
            each_mode(|mode| {
                let mut events = vec![scheduled(ActivityExecId::new())];
                events.extend(padding(20));
                events.extend([signal("go", 1), signal("x", 2), signal("go", 3)]);
                let mut m = HistoryMatcher::new(events);
                assert_eq!(m.match_signal("y"), HistoryMatch::NoMatch, "{mode}");
                assert_eq!(stashed(&m), vec![21, 22, 23], "{mode}");
                let cut = m.cut_view(23).expect("the cut hides an event");
                assert_eq!(stashed(&m), vec![21, 22], "{mode}");
                assert_eq!(m.match_signal("go"), matched(1), "{mode}");
                assert_eq!(m.match_signal("go"), HistoryMatch::NoMatch, "{mode}");
                m.restore_view(cut);
                assert_eq!(stashed(&m), vec![22, 23], "{mode}");
                assert_eq!(m.match_signal("go"), matched(3), "{mode}");
                assert_eq!(m.match_signal("x"), matched(2), "{mode}");
                m.pending_signals.check();
            });
        });
    }
}

/// A candidate cursor holds a push number. A remove between two lookups
/// then skips no candidate (issue #2349).
#[test]
fn a_candidate_lookup_skips_no_signal_after_a_remove() {
    let mut events = vec![scheduled(ActivityExecId::new())];
    events.extend([signal("s", 1), signal("s", 2)]);
    let mut m = HistoryMatcher::new(events);
    assert_eq!(m.match_signal("y"), HistoryMatch::NoMatch);
    let (cursor, index, _) = m
        .next_signal_candidate("s", SignalCandidateCursor::default())
        .expect("a first candidate");
    assert_eq!(index, 1);
    assert_eq!(m.try_claim_pending_signal("s"), Some(serde_json::json!(1)));
    let next = m
        .next_signal_candidate("s", cursor)
        .map(|(_, index, _)| index);
    assert_eq!(next, Some(2));
}
