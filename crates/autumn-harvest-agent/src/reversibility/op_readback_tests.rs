//! The readback of a live undo in a durable agent op, on SQLite.
//!
//! A live undo can give `NotLanded` for a token with no remote fence. The
//! registry of the op then queues a readback. The op takes the queue before
//! its tree folds into the state. It runs the readback after its reply and
//! its delivery, before the snapshot of its state.

use std::sync::Arc;

use autumn_harvest::ExecutionId;
use autumn_harvest::entity::ENTITY_OP_SIGNAL;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::jiff::{SignedDuration, Timestamp};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use serde_json::json;

use super::registry::READBACK_SECS;
use super::registry_tests::{
    COMPENSATE, Ledger, Rig, Script, answer, calls, harness, harness_in, scheduled,
};
use super::{CompensateRequest, CompensationStatus, UndoRequest, undo_signal};
use crate::agent::{AgentId, AgentOp, AgentProfile};
use crate::approval::Approval;
use crate::harness::AgentHarness;
use crate::message::{ContentPart, StopReason, TokenUsage};
use crate::model::ChatResponse;
use crate::workflow::READBACK_TIMER;
use crate::{RevMode, agent_info, sqlite};

/// The kind of the agent of each case.
const KIND: &str = "ledger";

/// The name of the delivery activity in a history.
const DELIVER: &str = "agent_deliver";

/// The name of the model turn activity in a history.
const MODEL_TURN: &str = "agent_model_turn";

/// The agent of each case.
fn agent() -> AgentId {
    AgentId::new(KIND, "acct-1").expect("a valid agent id")
}

/// The replies that write the ledger rows `ids`, one call a turn, then
/// pause, then answer.
fn replies(ids: &[&str]) -> Vec<ChatResponse> {
    let mut replies: Vec<ChatResponse> = ids
        .iter()
        .map(|id| calls(&[(id, "ledger", json!({}))]))
        .collect();
    replies.push(calls(&[("p1", "pause", json!({}))]));
    replies.push(answer());
    replies
}

/// A script of [`replies`].
fn model(ids: &[&str]) -> Arc<Script> {
    Script::new(replies(ids))
}

/// A script of [`replies`] for `w1`, then the answer of a second op.
fn two_ops() -> Arc<Script> {
    let mut replies = replies(&["w1"]);
    replies.push(ChatResponse {
        content: vec![ContentPart::Text("second".to_owned())],
        stop_reason: StopReason::EndTurn,
        usage: TokenUsage::new(1, 0),
    });
    Script::new(replies)
}

/// A ledger whose forwards of `late` land late.
fn ledger(late: Vec<&'static str>) -> Arc<Ledger> {
    Arc::new(Ledger {
        late,
        ..Ledger::default()
    })
}

/// `harness` with the profile of [`KIND`], which opts in to `mode` and
/// delivers each answer. The profile takes a checkpoint after `max_ops`
/// ops.
fn durable_with(harness: AgentHarness, mode: RevMode, max_ops: u64) -> AgentHarness {
    let mut profile = AgentProfile::new(KIND).max_ops_per_run(max_ops).deliver();
    profile.reversibility = Some(mode);
    harness.agent(profile)
}

/// [`durable_with`] under `Enforce`, with a checkpoint after each op. So
/// each case also crosses a continue-as-new.
fn durable(model: &Arc<Script>, ledger: &Arc<Ledger>, rig: &Rig) -> AgentHarness {
    durable_with(harness(model, ledger, &rig.db), RevMode::Enforce, 1)
}

/// A worker that replays a history of [`durable`].
fn replayer(ledger: &Arc<Ledger>, rig: &Rig) -> AgentHarness {
    durable(&Script::new(Vec::new()), ledger, rig)
}

/// The running execution of the agent.
fn current(rt: &SqliteRuntime) -> ExecutionId {
    sqlite::current_run(rt, &agent())
        .expect("the index reads")
        .expect("the agent runs")
}

/// Drive the agent as of `at` until it blocks. Follow each checkpoint.
async fn drive_as_of(rt: &mut SqliteRuntime, at: Timestamp) -> RunState {
    let mut exec = current(rt);
    loop {
        match rt
            .run_until_blocked_as_of(exec, at)
            .await
            .expect("it drives")
        {
            RunState::ContinuedAsNew(next) => exec = next,
            state => return state,
        }
    }
}

/// Run one op. Send an undo of `w1` at the first approval wait, then
/// approve each wait. A timer wait moves the clock one readback horizon
/// on. Returns the run of the op and its history.
async fn op_with_undo(rt: &mut SqliteRuntime) -> (ExecutionId, Vec<WorkflowEvent>) {
    op_with_undo_then(rt, None).await
}

/// As [`op_with_undo`]. At the first timer wait, also send `next` as a
/// second op.
async fn op_with_undo_then(
    rt: &mut SqliteRuntime,
    mut next: Option<AgentOp>,
) -> (ExecutionId, Vec<WorkflowEvent>) {
    sqlite::send(rt, &agent(), &AgentOp::message("write the ledger"), None).expect("it sends");
    let mut at = Timestamp::now();
    let mut state = drive_as_of(rt, at).await;
    let exec = current(rt);
    let request = serde_json::to_value(UndoRequest::new().requested_by("ops")).expect("encodes");
    rt.send_signal(exec, &undo_signal(0, 0, "w1"), request)
        .expect("the undo is sent");
    loop {
        match state {
            RunState::WaitingSignal(signal) if signal.starts_with("tool_approval:") => {
                sqlite::decide(rt, exec, &signal, &Approval::Approve).expect("it decides");
            }
            RunState::WaitingTimer | RunState::InProgress => {
                if let Some(op) = next.take() {
                    sqlite::send(rt, &agent(), &op, None).expect("it sends");
                }
                at += SignedDuration::from_secs(READBACK_SECS.cast_signed() + 60);
            }
            RunState::WaitingSignal(signal) if signal == ENTITY_OP_SIGNAL => break,
            other => panic!("unexpected state {other:?}"),
        }
        state = drive_as_of(rt, at).await;
    }
    (exec, rt.load_history(exec).expect("the history loads"))
}

/// `Some(true)` for the start of a readback timer, `Some(false)` for its
/// fire, and `None` for any other event.
fn readback_timer(event: &WorkflowEvent) -> Option<bool> {
    let started = match event {
        WorkflowEvent::TimerStarted { timer_id, .. } => (timer_id, true),
        WorkflowEvent::TimerFired { timer_id } => (timer_id, false),
        _ => return None,
    };
    started
        .0
        .as_str()
        .starts_with(READBACK_TIMER)
        .then_some(started.1)
}

/// The number of readback timers that `events` start.
fn readback_timers(events: &[WorkflowEvent]) -> usize {
    events
        .iter()
        .filter(|event| readback_timer(event) == Some(true))
        .count()
}

/// The index of the first event of `events` that `pick` accepts.
fn first(events: &[WorkflowEvent], pick: impl Fn(&WorkflowEvent) -> bool) -> usize {
    events.iter().position(pick).expect("the history holds it")
}

/// The index of the last event of `events` that `pick` accepts.
fn last(events: &[WorkflowEvent], pick: impl Fn(&WorkflowEvent) -> bool) -> usize {
    events.iter().rposition(pick).expect("the history holds it")
}

/// Whether `event` schedules the activity `name`.
fn schedules(event: &WorkflowEvent, name: &str) -> bool {
    matches!(event, WorkflowEvent::ActivityScheduled { name: n, .. } if n == name)
}

/// Whether `event` continues the run as new.
const fn checkpoint(event: &WorkflowEvent) -> bool {
    matches!(event, WorkflowEvent::WorkflowContinuedAsNew { .. })
}

/// The `readback_follows` flag of each compensate that `events` schedule.
fn readback_flags(events: &[WorkflowEvent]) -> Vec<bool> {
    events
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityScheduled { name, input, .. } if name == COMPENSATE => {
                let request: CompensateRequest =
                    serde_json::from_value(input.clone()).expect("a compensate request");
                Some(request.readback_follows)
            }
            _ => None,
        })
        .collect()
}

/// Replay `events` strictly on a worker that holds `harness`. A durable
/// agent runs under its workflow id, so the replay sets it.
async fn assert_replays(harness: AgentHarness, exec: ExecutionId, events: Vec<WorkflowEvent>) {
    let id = agent();
    let report = WorkflowReplayer::new()
        .register(vec![agent_info()])
        .with_workflow_id(id.as_str())
        .with_state(harness)
        .with_execution_id(exec)
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// A live undo in a durable op gives `NotLanded` for an unfenced token.
/// The op delivers its answer, then waits one readback timer and
/// compensates the late landing. The checkpoint follows the readback, and
/// the history replays strictly.
#[tokio::test(flavor = "multi_thread")]
async fn a_durable_op_reads_back_an_unfenced_not_landed_before_it_ends() {
    let rig = Rig::new();
    let ledger = ledger(vec!["w1"]);
    let mut rt = rig.runtime(durable(&model(&["w1"]), &ledger, &rig));
    let (exec, events) = op_with_undo(&mut rt).await;
    assert_eq!(
        ledger.log(),
        ["do:w1", "undo:w1", "undo:w1"],
        "one compensate and one readback"
    );
    assert_eq!(scheduled(&events, COMPENSATE), 2);
    assert_eq!(readback_timers(&events), 1, "one readback timer");
    assert_eq!(
        readback_flags(&events),
        [true, false],
        "the undo keeps the copies, the readback deletes them"
    );
    let started = first(&events, |event| readback_timer(event) == Some(true));
    let delivered = first(&events, |event| schedules(event, DELIVER));
    assert!(delivered < started, "the delivery does not wait");
    let readback = last(&events, |event| schedules(event, COMPENSATE));
    assert!(
        readback < first(&events, checkpoint),
        "the checkpoint follows"
    );
    assert_ne!(current(&rt), exec, "the op ended in a checkpoint");
    assert_eq!(
        sqlite::state(&rt, &agent())
            .await
            .expect("the state reads")
            .expect("the agent runs")
            .last_answer
            .as_deref(),
        Some("done")
    );
    assert_replays(replayer(&ledger, &rig), exec, events).await;
}

/// A fenced token that gives `NotLanded` needs no readback. The durable
/// op starts no readback timer.
#[tokio::test(flavor = "multi_thread")]
async fn a_durable_op_reads_nothing_back_for_a_fenced_not_landed() {
    let rig = Rig::new();
    let ledger = Arc::new(Ledger {
        late: vec!["w1"],
        fenced: vec!["w1"],
        ..Ledger::default()
    });
    let mut rt = rig.runtime(durable(&model(&["w1"]), &ledger, &rig));
    let (_, events) = op_with_undo(&mut rt).await;
    assert_eq!(ledger.log(), ["do:w1", "undo:w1"], "no readback");
    assert_eq!(readback_flags(&events), [true]);
    assert_eq!(readback_timers(&events), 0, "no readback timer");
}

/// A smoke test of `Shadow`. A durable op under `Shadow` reads no undo, so
/// it queues no readback and starts no timer.
#[tokio::test(flavor = "multi_thread")]
async fn under_shadow_a_durable_op_reads_nothing_back() {
    let rig = Rig::new();
    let model = model(&["w1"]);
    let ledger = ledger(vec!["w1"]);
    let worker = harness_in(&model, &ledger, &rig.db, RevMode::Enforce);
    let mut rt = rig.runtime(durable_with(worker, RevMode::Shadow, 1));
    let (_, events) = op_with_undo(&mut rt).await;
    // A `Shadow` call takes the plain path, so the ledger logs no forward.
    assert!(ledger.log().is_empty(), "{:?}", ledger.log());
    assert_eq!(scheduled(&events, COMPENSATE), 0);
    assert_eq!(readback_timers(&events), 0, "no readback timer");
}

/// An op that arrives while a readback waits stays in the inbox. It runs
/// after the readback, in the run after the checkpoint. The history
/// replays strictly.
#[tokio::test(flavor = "multi_thread")]
async fn an_op_sent_during_a_readback_runs_after_it() {
    let rig = Rig::new();
    let model = two_ops();
    let ledger = ledger(vec!["w1"]);
    let mut rt = rig.runtime(durable(&model, &ledger, &rig));
    let next = AgentOp::message("read the ledger");
    let (exec, events) = op_with_undo_then(&mut rt, Some(next)).await;
    assert_eq!(ledger.log(), ["do:w1", "undo:w1", "undo:w1"]);
    let started = first(&events, |event| readback_timer(event) == Some(true));
    let fired = first(&events, |event| readback_timer(event) == Some(false));
    let arrived = last(
        &events,
        |event| matches!(event, WorkflowEvent::SignalReceived { signal_name, .. } if signal_name == ENTITY_OP_SIGNAL),
    );
    assert!(started < arrived, "the op arrives during the wait");
    assert!(arrived < fired, "the op arrives during the wait");
    assert_ne!(
        current(&rt),
        exec,
        "the second op runs after the checkpoint"
    );
    assert_eq!(
        sqlite::state(&rt, &agent())
            .await
            .expect("the state reads")
            .expect("the agent runs")
            .last_answer
            .as_deref(),
        Some("second")
    );
    assert_eq!(model.requests().len(), 4, "three turns, then one turn");
    assert_replays(replayer(&ledger, &rig), exec, events).await;
}

/// Two ops in one run, with no checkpoint between them. The readback of
/// the first op ends before the second op starts. The agent is then
/// deleted, so the run completes and replays strictly.
#[tokio::test(flavor = "multi_thread")]
async fn two_ops_in_one_run_read_back_in_order() {
    let rig = Rig::new();
    let model = two_ops();
    let ledger = ledger(vec!["w1"]);
    let worker =
        |model: &Arc<Script>| durable_with(harness(model, &ledger, &rig.db), RevMode::Enforce, 10);
    let mut rt = rig.runtime(worker(&model));
    let next = AgentOp::message("read the ledger");
    let (exec, _) = op_with_undo_then(&mut rt, Some(next)).await;
    assert_eq!(current(&rt), exec, "no checkpoint");
    assert_eq!(
        sqlite::state(&rt, &agent())
            .await
            .expect("the state reads")
            .expect("the agent runs")
            .last_answer
            .as_deref(),
        Some("second")
    );
    sqlite::delete(&mut rt, &agent(), None).expect("it deletes");
    let ended = drive_as_of(&mut rt, Timestamp::now()).await;
    assert!(matches!(ended, RunState::Completed(_)), "{ended:?}");
    let events = rt.load_history(exec).expect("the history loads");
    assert_eq!(readback_timers(&events), 1, "one readback timer");
    let readback = last(&events, |event| schedules(event, COMPENSATE));
    let second = last(&events, |event| schedules(event, MODEL_TURN));
    assert!(readback < second, "the readback ends before the second op");
    assert_replays(worker(&Script::new(Vec::new())), exec, events).await;
}

/// The model fails after the undo, so the op fails. The agent lives on,
/// so the op still runs its readback.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_op_still_reads_back() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("p1", "pause", json!({}))]),
    ]);
    let ledger = ledger(vec!["w1"]);
    let mut rt = rig.runtime(durable(&model, &ledger, &rig));
    let (exec, events) = op_with_undo(&mut rt).await;
    assert_eq!(ledger.log(), ["do:w1", "undo:w1", "undo:w1"]);
    assert_eq!(readback_timers(&events), 1, "one readback timer");
    let state = sqlite::state(&rt, &agent())
        .await
        .expect("the state reads")
        .expect("the agent runs");
    assert_eq!(state.failures, 1, "the op failed: {:?}", state.last_error);
    assert_replays(replayer(&ledger, &rig), exec, events).await;
}

/// A readback that does not settle the call escalates to a person. The op
/// still ends, and the history replays strictly.
#[tokio::test(flavor = "multi_thread")]
async fn a_readback_that_does_not_settle_still_ends_the_op() {
    let rig = Rig::new();
    let ledger = Arc::new(Ledger {
        late: vec!["w1"],
        ends: vec![("w1", CompensationStatus::InDoubt)],
        ..Ledger::default()
    });
    let mut rt = rig.runtime(durable(&model(&["w1"]), &ledger, &rig));
    let (exec, events) = op_with_undo(&mut rt).await;
    assert_eq!(ledger.log(), ["do:w1", "undo:w1", "undo:w1"]);
    assert_eq!(readback_timers(&events), 1, "one readback timer");
    let state = sqlite::state(&rt, &agent())
        .await
        .expect("the state reads")
        .expect("the agent runs");
    assert_eq!(state.last_answer.as_deref(), Some("done"));
    assert_eq!(state.failures, 0, "{:?}", state.last_error);
    assert_replays(replayer(&ledger, &rig), exec, events).await;
}

/// An undo of `w1` covers the suffix `w2`, `w1`. Both give `NotLanded`, so
/// both queue a readback. One timer serves both, and the readbacks run in
/// queue order.
#[tokio::test(flavor = "multi_thread")]
async fn one_timer_serves_each_readback_of_an_op() {
    let rig = Rig::new();
    let ledger = ledger(vec!["w1", "w2"]);
    let mut rt = rig.runtime(durable(&model(&["w1", "w2"]), &ledger, &rig));
    let (exec, events) = op_with_undo(&mut rt).await;
    assert_eq!(
        ledger.log(),
        ["do:w1", "do:w2", "undo:w2", "undo:w1", "undo:w2", "undo:w1"]
    );
    assert_eq!(readback_timers(&events), 1, "one readback timer");
    assert_eq!(readback_flags(&events), [true, true, false, false]);
    assert_replays(replayer(&ledger, &rig), exec, events).await;
}
