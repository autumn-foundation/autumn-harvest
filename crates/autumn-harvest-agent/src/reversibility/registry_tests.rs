//! The registry of a live run and its compensation passes, on SQLite
//! (issue #3041).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. A crate test runs these cases, for two reasons:
//!
//! - A C step needs a `HarnessVerified` basis while the class clamp holds.
//!   Only a crate test can build a `Confined` value for a test tool.
//! - The inverse reads the forward call through a source reader. Issue
//!   #3046 adds the public reader. Until then only a crate test can
//!   install one. [`HistorySource`] reads the SQLite file of the run.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use autumn_harvest::ExecutionId;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::jiff::{SignedDuration, Timestamp};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{RunState, SqliteReader, SqliteRuntime};
use serde_json::{Value, json};

use super::{
    CompensateRequest, CompensationStatus, Executed, FindForward, Inverse, Reversibility,
    SOURCE_UNREADABLE, TargetRef, UNDO_NOTE_HEAD, UNIT_COMMITTED, UndoRequest, UndoToken,
    undo_signal,
};
use crate::approval::Approval;
use crate::error::AgentError;
use crate::harness::AgentHarness;
use crate::memory::{InMemoryMemoryStore, MemoryScope};
use crate::message::{ChatMessage, ChatRole, ContentPart, StopReason, TokenUsage};
use crate::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse};
use crate::policy::{Rule, ToolRules};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::types::{AgentTask, Probe, ToolCallRequest, ToolOutcome};
use crate::workflow::agent_loop_info;
use crate::{Draw, DrawId, RevMode, sqlite};

/// The name of the compensate activity in a history.
const COMPENSATE: &str = "agent_tool_compensate";

/// A model that answers from a fixed script and keeps each request.
#[derive(Debug, Default)]
struct Script {
    replies: Mutex<VecDeque<ChatResponse>>,
    requests: Mutex<Vec<ChatRequest>>,
}

impl Script {
    fn new(replies: Vec<ChatResponse>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn requests(&self) -> Vec<ChatRequest> {
        self.requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl AgentModel for Script {
    fn chat<'a>(
        &'a self,
        request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        self.requests
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        let reply = self
            .replies
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
            .ok_or_else(|| AgentError::new(crate::ErrorKind::Provider, "the script ran out"));
        Box::pin(std::future::ready(reply))
    }
}

/// A turn that asks for the calls of `list`.
fn calls(list: &[(&str, &str, Value)]) -> ChatResponse {
    ChatResponse {
        content: list
            .iter()
            .map(|(id, name, arguments)| ContentPart::ToolCall {
                id: (*id).to_owned(),
                name: (*name).to_owned(),
                arguments: arguments.clone(),
            })
            .collect(),
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage::new(1, 0),
    }
}

/// A final answer.
fn answer() -> ChatResponse {
    ChatResponse {
        content: vec![ContentPart::Text("done".to_owned())],
        stop_reason: StopReason::EndTurn,
        usage: TokenUsage::new(1, 0),
    }
}

/// A confined `Write` tool that returns a token for each call. Under the
/// class clamp its call is a C step, because its basis is
/// `HarnessVerified`.
///
/// The log keeps each forward and each inverse in order. `ends` gives the
/// status of the inverse of a call id. Every other inverse restores.
#[derive(Debug, Default)]
struct Ledger {
    log: Mutex<Vec<String>>,
    ends: Vec<(&'static str, CompensationStatus)>,
    /// The call ids whose token gets no `valid_until`.
    unbounded: Vec<&'static str>,
    /// The call ids whose forward lands late: the first inverse finds
    /// nothing and gives `NotLanded`, and a later one restores (issue
    /// #3042).
    late: Vec<&'static str>,
    /// The call ids whose token holds a remote fence (issue #3042).
    fenced: Vec<&'static str>,
}

impl Ledger {
    fn log(&self) -> Vec<String> {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn push(&self, line: String) {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(line);
    }
}

impl Tool for Ledger {
    fn name(&self) -> &'static str {
        "ledger"
    }

    fn description(&self) -> &'static str {
        "Write one ledger row."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    fn reversibility(&self) -> Reversibility {
        Reversibility::Clean
    }

    fn compensates(&self) -> bool {
        true
    }

    fn confinement(&self) -> Option<super::Confined> {
        Some(super::Confined::of::<Self>())
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        Box::pin(std::future::ready(Ok(json!({"written": true}))))
    }

    fn execute_effect<'a>(
        &'a self,
        _input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Executed, AgentError>> {
        self.push(format!("do:{}", ctx.call_id));
        let target = TargetRef::new(format!("row:{}", ctx.call_id)).expect("a short target");
        let mut token = UndoToken::new(ctx.effect_key(), target, Inverse::Restore);
        if !self.unbounded.contains(&ctx.call_id.as_str()) {
            token = token.with_valid_until(Timestamp::now() + SignedDuration::from_hours(1));
        }
        if self.fenced.contains(&ctx.call_id.as_str()) {
            token = token.with_fence(super::Fence::VersionCas);
        }
        let executed = Executed::new(json!({"written": true})).with_undo(token);
        Box::pin(std::future::ready(Ok(executed)))
    }

    fn compensate<'a>(
        &'a self,
        _token: &'a UndoToken,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
        let line = format!("undo:{}", ctx.call_id);
        let first = !self.log().contains(&line);
        self.push(line);
        let late = self.late.contains(&ctx.call_id.as_str());
        let status = if late && first {
            CompensationStatus::NotLanded
        } else {
            self.ends
                .iter()
                .find(|(id, _)| *id == ctx.call_id)
                .map_or(CompensationStatus::Restored, |(_, status)| status.clone())
        };
        Box::pin(std::future::ready(Ok(status)))
    }
}

/// A confined `Internal` tool that a person approves. It is a Local call,
/// so it keeps the unit open. The run waits on it, so a test can send an
/// undo while the run is live.
#[derive(Debug)]
struct Pause;

impl Tool for Pause {
    fn name(&self) -> &'static str {
        "pause"
    }

    fn description(&self) -> &'static str {
        "Wait for a person."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Internal
    }

    fn reversibility(&self) -> Reversibility {
        Reversibility::Clean
    }

    fn confinement(&self) -> Option<super::Confined> {
        Some(super::Confined::of::<Self>())
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        Box::pin(std::future::ready(Ok(json!("resumed"))))
    }
}

/// A source reader over the SQLite file of the run. It finds the forward
/// request of a call in its `agent_tool_effect` input, and the token in
/// the recorded outcome.
#[derive(Debug)]
struct HistorySource {
    path: PathBuf,
}

impl HistorySource {
    fn read(&self, request: &CompensateRequest) -> Option<(ToolCallRequest, UndoToken)> {
        let reader = SqliteReader::open(&self.path).ok()?;
        let exec: ExecutionId = request.call.exec.parse().ok()?;
        let events = reader.load_history(exec).ok()?;
        let (id, forward) = events.iter().find_map(|event| match event {
            WorkflowEvent::ActivityScheduled {
                activity_id,
                name,
                input,
                ..
            } if name == "agent_tool_effect" => {
                let forward: ToolCallRequest = serde_json::from_value(input.clone()).ok()?;
                (forward.step == request.call.step && forward.call.id == request.call.call_id)
                    .then_some((*activity_id, forward))
            }
            _ => None,
        })?;
        let token = events.iter().find_map(|event| match event {
            WorkflowEvent::ActivityCompleted {
                activity_id,
                output,
                ..
            } if *activity_id == id => {
                let outcome: ToolOutcome = serde_json::from_value(output.clone()).ok()?;
                outcome.undo.map(|token| *token)
            }
            _ => None,
        })?;
        Some((forward, token))
    }
}

impl FindForward for HistorySource {
    fn find<'a>(
        &'a self,
        request: &'a CompensateRequest,
    ) -> BoxFuture<'a, Result<(ToolCallRequest, UndoToken), CompensationStatus>> {
        let found = self
            .read(request)
            .ok_or_else(|| CompensationStatus::refused(SOURCE_UNREADABLE));
        Box::pin(std::future::ready(found))
    }
}

/// A harness with `ledger`, the pause tool and the memory tool, under a
/// ceiling of `Shadow`. The source reader reads `db`.
fn harness(model: &Arc<Script>, ledger: &Arc<Ledger>, db: &Path) -> AgentHarness {
    AgentHarness::new(Arc::clone(model) as Arc<dyn AgentModel>)
        .tool(Arc::clone(ledger) as Arc<dyn Tool>)
        .tool(Arc::new(Pause))
        .memory(Arc::new(InMemoryMemoryStore::new()))
        .policy(Arc::new(
            ToolRules::new()
                .effect(ToolEffect::Write, Rule::Allow)
                .tool("pause", Rule::Ask),
        ))
        .reversibility_ceiling(RevMode::Shadow)
        .expect("the ceiling is allowed")
        .with_undo_source(Arc::new(HistorySource {
            path: db.to_path_buf(),
        }))
}

fn task() -> AgentTask {
    let mut task = AgentTask::new("write the ledger");
    task.reversibility = Some(RevMode::Shadow);
    task.memory_scope = Some(MemoryScope::new("agent"));
    task
}

/// The text of the last message of `messages`, when it is a user text.
fn last_user_text(messages: &[ChatMessage]) -> Option<String> {
    let last = messages.last()?;
    if last.role != ChatRole::User {
        return None;
    }
    last.content.iter().find_map(|part| match part {
        ContentPart::Text(text) => Some(text.clone()),
        _ => None,
    })
}

/// The number of activities named `name` that `events` schedules.
fn scheduled(events: &[WorkflowEvent], name: &str) -> usize {
    events
        .iter()
        .filter(
            |event| matches!(event, WorkflowEvent::ActivityScheduled { name: n, .. } if n == name),
        )
        .count()
}

/// A run of `task` on a fresh SQLite file.
struct Rig {
    _dir: tempfile::TempDir,
    db: PathBuf,
}

impl Rig {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let db = dir.path().join("agent.db");
        Self { _dir: dir, db }
    }

    fn runtime(&self, harness: AgentHarness) -> SqliteRuntime {
        let mut rt = SqliteRuntime::open(&self.db).expect("the database opens");
        sqlite::register(&mut rt, Arc::new(harness));
        rt
    }
}

/// Run `task` until it waits on the approval of the pause. Then send an
/// undo of the first call `w1`, and approve the pause. Returns the history
/// of the run.
async fn run_with_undo(
    rt: &mut SqliteRuntime,
    task: &AgentTask,
    named: (u32, usize, &str),
) -> (ExecutionId, Vec<WorkflowEvent>) {
    let exec = sqlite::start(rt, task).expect("it starts");
    let RunState::WaitingSignal(signal) = rt.run_until_blocked(exec).await.expect("it drives")
    else {
        panic!("the run waits on the approval of the pause");
    };
    assert!(signal.starts_with("tool_approval:"), "{signal}");
    let request = serde_json::to_value(UndoRequest::new().requested_by("ops")).expect("encodes");
    rt.send_signal(exec, &undo_signal(named.0, named.1, named.2), request)
        .expect("the undo is sent");
    sqlite::decide(rt, exec, &signal, &Approval::Approve).expect("the approval is sent");
    let state = rt.run_until_blocked(exec).await.expect("it drives");
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    (exec, rt.load_history(exec).expect("the history loads"))
}

/// Replay `events` strictly on a worker that holds `harness`.
async fn assert_replays(harness: AgentHarness, exec: ExecutionId, events: Vec<WorkflowEvent>) {
    let report = WorkflowReplayer::new()
        .register(vec![agent_loop_info()])
        .with_state(harness)
        .with_execution_id(exec)
        .replay_from_events(events)
        .await;
    assert!(
        matches!(report.status, ReplayStatus::ReplaySucceeded),
        "{report}"
    );
}

/// Two C steps, then a paused Local call. An undo of the first step covers
/// the suffix: the newest step compensates first, then the named one. The
/// model reads the note before its next turn, and the run replays
/// strictly.
#[tokio::test(flavor = "multi_thread")]
async fn a_live_undo_compensates_the_suffix_newest_first_and_the_model_reads_the_note() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("w2", "ledger", json!({})), ("p1", "pause", json!({}))]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger::default());
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let (exec, events) = run_with_undo(&mut rt, &task(), (0, 0, "w1")).await;
    assert_eq!(ledger.log(), ["do:w1", "do:w2", "undo:w2", "undo:w1"]);
    assert_eq!(scheduled(&events, COMPENSATE), 2);
    let requests = model.requests();
    assert_eq!(requests.len(), 3);
    let note = last_user_text(&requests[2].messages).expect("a note before the third turn");
    assert!(note.starts_with(UNDO_NOTE_HEAD), "{note}");
    let newest = note.find("call w2").expect("the note names w2");
    let named = note.find("call w1").expect("the note names w1");
    assert!(newest < named, "newest first: {note}");
    assert!(
        note.contains("call w1 (round 0, position 0): restored"),
        "{note}"
    );
    assert!(!note.contains("ops"), "{note}");
    let replay = Script::new(Vec::new());
    assert_replays(harness(&replay, &ledger, &rig.db), exec, events).await;
}

/// A status that is not a success stops the pass. The older step never
/// compensates, and the note says that it keeps its effect.
#[tokio::test(flavor = "multi_thread")]
async fn a_failure_stops_the_suffix() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("w2", "ledger", json!({})), ("p1", "pause", json!({}))]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger {
        ends: vec![("w2", CompensationStatus::Conflict)],
        ..Ledger::default()
    });
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let (_exec, events) = run_with_undo(&mut rt, &task(), (0, 0, "w1")).await;
    assert_eq!(ledger.log(), ["do:w1", "do:w2", "undo:w2"]);
    assert_eq!(scheduled(&events, COMPENSATE), 1);
    let note = last_user_text(&model.requests()[2].messages).expect("a note");
    assert!(
        note.contains("call w2 (round 1, position 0): conflict"),
        "{note}"
    );
    assert!(!note.contains("call w1"), "{note}");
    assert!(note.contains("each older call keeps its effect"), "{note}");
}

/// A token with no bound gives `Expired` and runs nothing. The pass stops
/// there, so the older token stays.
#[tokio::test(flavor = "multi_thread")]
async fn an_unbounded_token_expires_and_the_older_token_stays() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("w2", "ledger", json!({})), ("p1", "pause", json!({}))]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger {
        unbounded: vec!["w2"],
        ..Ledger::default()
    });
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let (_exec, events) = run_with_undo(&mut rt, &task(), (0, 0, "w1")).await;
    assert_eq!(ledger.log(), ["do:w1", "do:w2"]);
    assert_eq!(scheduled(&events, COMPENSATE), 0);
    let note = last_user_text(&model.requests()[2].messages).expect("a note");
    assert!(
        note.contains("call w2 (round 1, position 0): expired"),
        "{note}"
    );
    assert!(note.contains("each older call keeps its effect"), "{note}");
}

/// Phase 1 record row 5, the phase 3 half. A memory write after a C step
/// commits the unit. A later suffix undo of the C step gets
/// `unit_committed`, and no inverse runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_memory_write_after_a_c_step_refuses_its_undo_with_unit_committed() {
    let rig = Rig::new();
    let memory = json!({"action": "add", "block": "memory", "text": "the ledger has a row"});
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[
            ("m1", crate::memory::MEMORY_TOOL, memory),
            ("p1", "pause", json!({})),
        ]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger::default());
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let (exec, events) = run_with_undo(&mut rt, &task(), (0, 0, "w1")).await;
    assert_eq!(ledger.log(), ["do:w1"]);
    assert_eq!(scheduled(&events, COMPENSATE), 0);
    let note = last_user_text(&model.requests()[2].messages).expect("a note");
    assert!(
        note.contains(&format!(
            "call w1 (round 0, position 0): refused ({UNIT_COMMITTED})"
        )),
        "{note}"
    );
    let replay = Script::new(Vec::new());
    assert_replays(harness(&replay, &ledger, &rig.db), exec, events).await;
}

/// A probe end compensates each open token, newest first.
#[tokio::test(flavor = "multi_thread")]
async fn a_probe_end_compensates_newest_first() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("w2", "ledger", json!({}))]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger::default());
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let mut task = task();
    task.probe = Some(Probe::new(ToolEffect::ALL));
    let exec = sqlite::start(&mut rt, &task).expect("it starts");
    let state = rt.run_until_blocked(exec).await.expect("it drives");
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(ledger.log(), ["do:w1", "do:w2", "undo:w2", "undo:w1"]);
    let events = rt.load_history(exec).expect("the history loads");
    let replay = Script::new(Vec::new());
    assert_replays(harness(&replay, &ledger, &rig.db), exec, events).await;
}

/// A fork end, the end of a draw, compensates each open token newest
/// first. A failure stops it there.
#[tokio::test(flavor = "multi_thread")]
async fn a_fork_end_compensates_newest_first_and_stops_at_a_failure() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("w2", "ledger", json!({}))]),
        calls(&[("w3", "ledger", json!({}))]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger {
        ends: vec![("w2", CompensationStatus::InDoubt)],
        ..Ledger::default()
    });
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let mut task = task();
    task.draw = Some(Draw::rooted(
        "6f1d2c3e-1b2a-4c5d-8e9f-0a1b2c3d4e5f".to_owned(),
        DrawId::new(1),
    ));
    let exec = sqlite::start(&mut rt, &task).expect("it starts");
    let state = rt.run_until_blocked(exec).await.expect("it drives");
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(
        ledger.log(),
        ["do:w1", "do:w2", "do:w3", "undo:w3", "undo:w2"]
    );
}

/// A cancel alone compensates nothing. The probe is cancelled while it
/// waits on an approval, after one C step.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_compensates_nothing() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("p1", "pause", json!({}))]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger::default());
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let mut task = task();
    task.probe = Some(Probe::new(ToolEffect::ALL));
    let exec = sqlite::start(&mut rt, &task).expect("it starts");
    let state = rt.run_until_blocked(exec).await.expect("it drives");
    assert!(matches!(state, RunState::WaitingSignal(_)), "{state:?}");
    rt.cancel(exec, "stop the probe")
        .expect("the cancel is sent");
    let state = rt.run_until_blocked(exec).await;
    assert!(
        !matches!(state, Ok(RunState::Completed(_))),
        "a cancelled run does not complete: {state:?}"
    );
    assert_eq!(ledger.log(), ["do:w1"]);
    let events = rt.load_history(exec).expect("the history loads");
    assert_eq!(scheduled(&events, COMPENSATE), 0);
}

/// The number of timers that `events` start.
fn timers(events: &[WorkflowEvent]) -> usize {
    events
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::TimerStarted { .. }))
        .count()
}

/// Run a probe of the calls `ids` with `ledger` to its end. A timer wait
/// moves the clock past the readback horizon. Returns the history.
async fn probe(rig: &Rig, ledger: &Arc<Ledger>, ids: &[&str]) -> (ExecutionId, Vec<WorkflowEvent>) {
    let mut replies: Vec<ChatResponse> = ids
        .iter()
        .map(|id| calls(&[(id, "ledger", json!({}))]))
        .collect();
    replies.push(answer());
    let model = Script::new(replies);
    let mut rt = rig.runtime(harness(&model, ledger, &rig.db));
    let mut task = task();
    task.probe = Some(Probe::new(ToolEffect::ALL));
    let exec = sqlite::start(&mut rt, &task).expect("it starts");
    let mut at = Timestamp::now();
    let state = loop {
        match rt
            .run_until_blocked_as_of(exec, at)
            .await
            .expect("it drives")
        {
            RunState::WaitingTimer | RunState::InProgress => {
                at += SignedDuration::from_hours(1);
            }
            done => break done,
        }
    };
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    (exec, rt.load_history(exec).expect("the history loads"))
}

/// Issue #3042. A `NotLanded` of a token with no remote fence schedules a
/// readback. The run waits one timer, then compensates again, and the
/// late landing restores. The history replays strictly.
#[tokio::test(flavor = "multi_thread")]
async fn an_unfenced_not_landed_schedules_a_readback_that_compensates_a_late_landing() {
    let rig = Rig::new();
    let ledger = Arc::new(Ledger {
        late: vec!["w1"],
        ..Ledger::default()
    });
    let (exec, events) = probe(&rig, &ledger, &["w1"]).await;
    assert_eq!(ledger.log(), ["do:w1", "undo:w1", "undo:w1"]);
    assert_eq!(
        scheduled(&events, COMPENSATE),
        2,
        "one pass and one readback"
    );
    assert_eq!(timers(&events), 1, "one readback timer");
    let replay = Script::new(Vec::new());
    assert_replays(harness(&replay, &ledger, &rig.db), exec, events).await;
}

/// Issue #3042. A fenced token that gives `NotLanded` needs no readback,
/// and neither does a `Restored`. Such a run starts no timer.
#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_not_landed_and_a_restore_schedule_no_readback() {
    let rig = Rig::new();
    let ledger = Arc::new(Ledger {
        late: vec!["w1"],
        fenced: vec!["w1"],
        ..Ledger::default()
    });
    let (_, events) = probe(&rig, &ledger, &["w1", "w2"]).await;
    assert_eq!(ledger.log(), ["do:w1", "do:w2", "undo:w2", "undo:w1"]);
    assert_eq!(scheduled(&events, COMPENSATE), 2);
    assert_eq!(timers(&events), 0, "no readback timer");
}
