//! The readback of a live undo in a durable agent op, on SQLite.
//!
//! A live undo can give `NotLanded` for a token with no remote fence. The
//! registry of the op then queues a readback. The op runs it before its
//! tree folds into the state, as the end of an `agent_loop` run does.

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
use super::{CompensateRequest, UndoRequest, undo_signal};
use crate::agent::{AgentId, AgentOp, AgentProfile};
use crate::approval::Approval;
use crate::harness::AgentHarness;
use crate::message::{ContentPart, StopReason, TokenUsage};
use crate::model::ChatResponse;
use crate::{RevMode, agent_info, sqlite};

/// The kind of the agent of each case.
const KIND: &str = "ledger";

/// The agent of each case.
fn agent() -> AgentId {
    AgentId::new(KIND, "acct-1").expect("a valid agent id")
}

/// The script of each case: one ledger write, one paused call, then an
/// answer.
fn model() -> Arc<Script> {
    Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("p1", "pause", json!({}))]),
        answer(),
    ])
}

/// `harness` with the profile of [`KIND`], which opts in to `mode`. The
/// profile takes a checkpoint after each op, so each case also crosses a
/// continue-as-new.
fn durable(harness: AgentHarness, mode: RevMode) -> AgentHarness {
    let mut profile = AgentProfile::new(KIND).max_ops_per_run(1);
    profile.reversibility = Some(mode);
    harness.agent(profile)
}

/// Drive the agent as of `at` until it blocks. Follow each checkpoint.
async fn drive_as_of(rt: &mut SqliteRuntime, at: Timestamp) -> RunState {
    let mut exec = sqlite::current_run(rt, &agent())
        .expect("the index reads")
        .expect("the agent runs");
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

/// [`op_with_undo`]. At the first timer wait, send `next` as a second op.
async fn op_with_undo_then(
    rt: &mut SqliteRuntime,
    mut next: Option<AgentOp>,
) -> (ExecutionId, Vec<WorkflowEvent>) {
    sqlite::send(rt, &agent(), &AgentOp::message("write the ledger"), None).expect("it sends");
    let mut at = Timestamp::now();
    let mut state = drive_as_of(rt, at).await;
    let exec = sqlite::current_run(rt, &agent())
        .expect("the index reads")
        .expect("the agent runs");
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

/// The number of readback timers that `events` start.
fn readback_timers(events: &[WorkflowEvent]) -> usize {
    events
        .iter()
        .filter(|event| {
            matches!(
                event,
                WorkflowEvent::TimerStarted { duration_secs, .. } if *duration_secs == READBACK_SECS
            )
        })
        .count()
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

/// Replay `events` strictly on a worker that holds `harness`.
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
/// The op waits one readback timer and compensates the late landing
/// before its tree folds. The state commits after the readback, and the
/// history replays strictly.
#[tokio::test(flavor = "multi_thread")]
async fn a_durable_op_reads_back_an_unfenced_not_landed_before_it_ends() {
    let rig = Rig::new();
    let model = model();
    let ledger = Arc::new(Ledger {
        late: vec!["w1"],
        ..Ledger::default()
    });
    let mut rt = rig.runtime(durable(harness(&model, &ledger, &rig.db), RevMode::Enforce));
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
    let state = sqlite::state(&rt, &agent())
        .await
        .expect("the state reads")
        .expect("the agent runs");
    assert_eq!(state.last_answer.as_deref(), Some("done"));
    let replay = Script::new(Vec::new());
    let worker = durable(harness(&replay, &ledger, &rig.db), RevMode::Enforce);
    assert_replays(worker, exec, events).await;
}

/// A fenced token that gives `NotLanded` needs no readback. The durable
/// op starts no readback timer.
#[tokio::test(flavor = "multi_thread")]
async fn a_durable_op_reads_nothing_back_for_a_fenced_not_landed() {
    let rig = Rig::new();
    let model = model();
    let ledger = Arc::new(Ledger {
        late: vec!["w1"],
        fenced: vec!["w1"],
        ..Ledger::default()
    });
    let mut rt = rig.runtime(durable(harness(&model, &ledger, &rig.db), RevMode::Enforce));
    let (_, events) = op_with_undo(&mut rt).await;
    assert_eq!(ledger.log(), ["do:w1", "undo:w1"], "no readback");
    assert_eq!(readback_flags(&events), [true]);
    assert_eq!(readback_timers(&events), 0, "no readback timer");
}

/// Under `Shadow` a durable op reads no undo, so it queues no readback.
#[tokio::test(flavor = "multi_thread")]
async fn under_shadow_a_durable_op_reads_nothing_back() {
    let rig = Rig::new();
    let model = model();
    let ledger = Arc::new(Ledger {
        late: vec!["w1"],
        ..Ledger::default()
    });
    let worker = harness_in(&model, &ledger, &rig.db, RevMode::Enforce);
    let mut rt = rig.runtime(durable(worker, RevMode::Shadow));
    let (_, events) = op_with_undo(&mut rt).await;
    // A `Shadow` call takes the plain path, so the ledger logs no forward.
    assert!(ledger.log().is_empty(), "{:?}", ledger.log());
    assert_eq!(scheduled(&events, COMPENSATE), 0);
    assert_eq!(readback_timers(&events), 0, "no readback timer");
}

/// An op that arrives while a readback waits stays in the inbox. It runs
/// after the readback, in the run after the checkpoint, and reads the
/// committed state.
#[tokio::test(flavor = "multi_thread")]
async fn an_op_sent_during_a_readback_runs_after_it() {
    let rig = Rig::new();
    let second = ChatResponse {
        content: vec![ContentPart::Text("second".to_owned())],
        stop_reason: StopReason::EndTurn,
        usage: TokenUsage::new(1, 0),
    };
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("p1", "pause", json!({}))]),
        answer(),
        second,
    ]);
    let ledger = Arc::new(Ledger {
        late: vec!["w1"],
        ..Ledger::default()
    });
    let mut rt = rig.runtime(durable(harness(&model, &ledger, &rig.db), RevMode::Enforce));
    let next = AgentOp::message("read the ledger");
    let (exec, events) = op_with_undo_then(&mut rt, Some(next)).await;
    assert_eq!(ledger.log(), ["do:w1", "undo:w1", "undo:w1"]);
    assert_eq!(readback_timers(&events), 1, "one readback timer");
    let now = sqlite::current_run(&rt, &agent())
        .expect("the index reads")
        .expect("the agent runs");
    assert_ne!(now, exec, "the second op runs after the checkpoint");
    let state = sqlite::state(&rt, &agent())
        .await
        .expect("the state reads")
        .expect("the agent runs");
    assert_eq!(state.last_answer.as_deref(), Some("second"));
    let requests = model.requests();
    assert_eq!(
        requests.len(),
        4,
        "three turns, then one turn of the second op"
    );
}
