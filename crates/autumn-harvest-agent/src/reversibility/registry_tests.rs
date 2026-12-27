//! The registry of a live run and its compensation passes, on SQLite
//! (issue #3041).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. A crate test runs these cases, for two reasons:
//!
//! - A C step needs a `HarnessVerified` basis while the class clamp holds.
//!   Only a crate test can build a `Confined` value for a test tool.
//! - The inverse reads the forward call through the production reader
//!   `sqlite::Sources` of issue #3046, over the SQLite file of the run.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use autumn_harvest::ExecutionId;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::jiff::{SignedDuration, Timestamp};
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use serde_json::{Value, json};

use super::{
    Classified, CompensationStatus, Executed, Fence, Inverse, Precondition, Reversibility,
    TargetRef, UNDO_NOTE_HEAD, UNIT_COMMITTED, UndoRequest, UndoToken, undo_signal,
};
use crate::approval::Approval;
use crate::error::AgentError;
use crate::harness::AgentHarness;
use crate::memory::{InMemoryMemoryStore, MemoryScope};
use crate::message::{ChatMessage, ChatRole, ContentPart, StopReason, TokenUsage};
use crate::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse};
use crate::policy::{Rule, ToolRules};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::types::{AgentTask, Probe};
use crate::workflow::agent_loop_info;
use crate::{Draw, DrawId, RevMode, sqlite};

/// The name of the compensate activity in a history.
pub(super) const COMPENSATE: &str = "agent_tool_compensate";

/// A model that answers from a fixed script and keeps each request.
#[derive(Debug, Default)]
pub(super) struct Script {
    replies: Mutex<VecDeque<ChatResponse>>,
    requests: Mutex<Vec<ChatRequest>>,
}

impl Script {
    pub(super) fn new(replies: Vec<ChatResponse>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
            requests: Mutex::new(Vec::new()),
        })
    }

    pub(super) fn requests(&self) -> Vec<ChatRequest> {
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
pub(super) fn calls(list: &[(&str, &str, Value)]) -> ChatResponse {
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
pub(super) fn answer() -> ChatResponse {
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
pub(super) struct Ledger {
    pub(super) log: Mutex<Vec<String>>,
    pub(super) ends: Vec<(&'static str, CompensationStatus)>,
    /// The call ids whose token has a `valid_until` in the past. The
    /// harness bounds each token since issue #3047, so a token with no
    /// bound no longer reaches the registry from a live run.
    pub(super) expired: Vec<&'static str>,
    /// The call ids whose forward lands late: the first inverse finds
    /// nothing and gives `NotLanded`, and a later one restores (issue
    /// #3042).
    pub(super) late: Vec<&'static str>,
    /// The call ids whose token holds a remote fence (issue #3042). With
    /// any id here, the tool declares `VersionCas` and captures each call
    /// with an `IfMatch`, so the claim of the token has its predicate.
    pub(super) fenced: Vec<&'static str>,
    /// The tool is `Internal`, not `Write`. Under `Enforce` a probe or a
    /// draw dispatches only a verified `Clean` call at or below `Internal`
    /// (V10). Phase 3 acts only under `Enforce` (issue #3052), so each
    /// speculative case sets it.
    pub(super) internal: bool,
    /// The call ids whose first inverse lands and never returns, as when
    /// its worker dies before the result is recorded (issue #2975).
    pub(super) stuck: Vec<&'static str>,
    /// The call ids whose token holds an idempotent inverse (issue #2975).
    pub(super) idempotent: Vec<&'static str>,
    /// Signals each inverse of `stuck` once it landed.
    pub(super) landed: tokio::sync::Notify,
}

impl Ledger {
    pub(super) fn log(&self) -> Vec<String> {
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
        if self.internal {
            ToolEffect::Internal
        } else {
            ToolEffect::Write
        }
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

    fn captures(&self) -> bool {
        !self.fenced.is_empty()
    }

    fn fence(&self) -> Fence {
        if self.fenced.is_empty() {
            Fence::None
        } else {
            Fence::VersionCas
        }
    }

    fn classify<'a>(
        &'a self,
        _input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Classified, AgentError>> {
        let target = TargetRef::new(format!("row:{}", ctx.call_id)).expect("a short target");
        let classified = Classified::new(Reversibility::Clean, target)
            .with_precondition(Precondition::IfMatch {
                version: "v0".to_owned(),
            })
            .with_fence(Fence::VersionCas);
        Box::pin(std::future::ready(Ok(classified)))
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
        let bound = if self.expired.contains(&ctx.call_id.as_str()) {
            SignedDuration::from_mins(-1)
        } else {
            SignedDuration::from_hours(1)
        };
        token = token.with_valid_until(Timestamp::now() + bound);
        if self.fenced.contains(&ctx.call_id.as_str()) {
            token = token.with_fence(Fence::VersionCas);
        }
        if self.idempotent.contains(&ctx.call_id.as_str()) {
            token = token.with_idempotent_inverse();
        }
        let mut executed = Executed::new(json!({"written": true})).with_undo(token);
        if let Some(sent) = ctx.precondition.clone() {
            executed = executed.with_precondition_echo(sent);
        }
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
        if first && self.stuck.contains(&ctx.call_id.as_str()) {
            self.landed.notify_one();
            return Box::pin(std::future::pending());
        }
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
pub(super) struct Pause;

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

/// A harness with `ledger`, the pause tool and the memory tool, under a
/// ceiling of `Enforce`. The source reader reads `db`.
///
/// Phase 3 acts only under `Enforce` (issue #3052). So each case that
/// compensates runs there.
pub(super) fn harness(model: &Arc<Script>, ledger: &Arc<Ledger>, db: &Path) -> AgentHarness {
    harness_in(model, ledger, db, RevMode::Enforce)
}

/// [`harness`] under a ceiling of `ceiling`.
pub(super) fn harness_in(
    model: &Arc<Script>,
    ledger: &Arc<Ledger>,
    db: &Path,
    ceiling: RevMode,
) -> AgentHarness {
    AgentHarness::new(Arc::clone(model) as Arc<dyn AgentModel>)
        .tool(Arc::clone(ledger) as Arc<dyn Tool>)
        .tool(Arc::new(Pause))
        .memory(Arc::new(InMemoryMemoryStore::new()))
        .policy(Arc::new(
            ToolRules::new()
                .effect(ToolEffect::Write, Rule::Allow)
                .tool("pause", Rule::Ask),
        ))
        .reversibility_ceiling(ceiling)
        .expect("the ceiling is allowed")
        .undo_source(Arc::new(sqlite::Sources::open(db)))
}

/// A task that opts in to `Enforce`.
pub(super) fn task() -> AgentTask {
    task_in(RevMode::Enforce)
}

/// [`task`] with an opt-in of `mode`.
pub(super) fn task_in(mode: RevMode) -> AgentTask {
    let mut task = AgentTask::new("write the ledger");
    task.reversibility = Some(mode);
    task.memory_scope = Some(MemoryScope::new("agent"));
    task
}

/// The text of the last message of `messages`, when it is a user text.
pub(super) fn last_user_text(messages: &[ChatMessage]) -> Option<String> {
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
pub(super) fn scheduled(events: &[WorkflowEvent], name: &str) -> usize {
    events
        .iter()
        .filter(
            |event| matches!(event, WorkflowEvent::ActivityScheduled { name: n, .. } if n == name),
        )
        .count()
}

/// A run of `task` on a fresh SQLite file.
pub(super) struct Rig {
    _dir: tempfile::TempDir,
    pub(super) db: PathBuf,
}

impl Rig {
    pub(super) fn new() -> Self {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let db = dir.path().join("agent.db");
        Self { _dir: dir, db }
    }

    pub(super) fn runtime(&self, harness: AgentHarness) -> SqliteRuntime {
        let mut rt = SqliteRuntime::open(&self.db).expect("the database opens");
        sqlite::register(&mut rt, Arc::new(harness));
        rt
    }
}

/// Run `task` until it waits on its first approval, such as the approval
/// of the pause. Then send an undo of the call `named`, and approve each
/// approval wait. Returns the history of the run.
///
/// Under `Enforce` a call before the pause can wait on an approval too.
/// The undo then arrives in the same round, so the next turn still reads
/// it.
async fn run_with_undo(
    rt: &mut SqliteRuntime,
    task: &AgentTask,
    named: (u32, usize, &str),
) -> (ExecutionId, Vec<WorkflowEvent>) {
    let exec = sqlite::start(rt, task).expect("it starts");
    let RunState::WaitingSignal(mut signal) = rt.run_until_blocked(exec).await.expect("it drives")
    else {
        panic!("the run waits on an approval");
    };
    let request = serde_json::to_value(UndoRequest::new().requested_by("ops")).expect("encodes");
    rt.send_signal(exec, &undo_signal(named.0, named.1, named.2), request)
        .expect("the undo is sent");
    loop {
        assert!(signal.starts_with("tool_approval:"), "{signal}");
        sqlite::decide(rt, exec, &signal, &Approval::Approve).expect("the approval is sent");
        match rt.run_until_blocked(exec).await.expect("it drives") {
            RunState::WaitingSignal(next) => signal = next,
            state => {
                assert!(matches!(state, RunState::Completed(_)), "{state:?}");
                break;
            }
        }
    }
    (exec, rt.load_history(exec).expect("the history loads"))
}

/// Replay `events` strictly on a worker that holds `harness`.
pub(super) async fn assert_replays(
    harness: AgentHarness,
    exec: ExecutionId,
    events: Vec<WorkflowEvent>,
) {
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

/// A token past its bound gives `Expired` and runs no inverse. The pass
/// stops there, so the older token stays. The compensate activity reads
/// the clock, so the pass schedules it once. The workflow refuses a token
/// with no bound without an activity, and the registry unit tests prove
/// that path.
#[tokio::test(flavor = "multi_thread")]
async fn an_expired_token_stops_the_pass_and_the_older_token_stays() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("w2", "ledger", json!({})), ("p1", "pause", json!({}))]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger {
        expired: vec!["w2"],
        ..Ledger::default()
    });
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let (_exec, events) = run_with_undo(&mut rt, &task(), (0, 0, "w1")).await;
    assert_eq!(ledger.log(), ["do:w1", "do:w2"]);
    assert_eq!(scheduled(&events, COMPENSATE), 1);
    let note = last_user_text(&model.requests()[2].messages).expect("a note");
    assert!(
        note.contains("call w2 (round 1, position 0): expired"),
        "{note}"
    );
    assert!(note.contains("each older call keeps its effect"), "{note}");
}

/// A memory store that keeps no undo of an edit, as an app store that does
/// not implement the phase 3 methods.
#[derive(Debug, Default)]
struct Untracked(InMemoryMemoryStore);

impl crate::memory::MemoryStore for Untracked {
    fn load<'a>(
        &'a self,
        scope: &'a MemoryScope,
    ) -> crate::model::BoxFuture<'a, Result<Vec<crate::memory::MemoryBlock>, AgentError>> {
        self.0.load(scope)
    }

    fn apply<'a>(
        &'a self,
        scope: &'a MemoryScope,
        op: crate::memory::MemoryOp,
        key: &'a crate::memory::EditKey,
    ) -> crate::model::BoxFuture<'a, Result<crate::memory::MemoryBlock, AgentError>> {
        self.0.apply(scope, op, key)
    }
}

/// The script of one ledger write, then a memory write beside the pause,
/// then an answer.
fn ledger_then_memory() -> Arc<Script> {
    let memory = json!({"action": "add", "block": "memory", "text": "the ledger has a row"});
    Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[
            ("m1", crate::memory::MEMORY_TOOL, memory),
            ("p1", "pause", json!({})),
        ]),
        answer(),
    ])
}

/// Phase 1 record row 5, the phase 3 half. A memory write after a C step
/// commits the unit when its store keeps no undo. The memory tool then
/// reads as `Irreversible` and R. A later suffix undo of the C step gets
/// `unit_committed`, and no inverse runs.
#[tokio::test(flavor = "multi_thread")]
async fn a_memory_write_after_a_c_step_refuses_its_undo_with_unit_committed() {
    let rig = Rig::new();
    let model = ledger_then_memory();
    let ledger = Arc::new(Ledger::default());
    let build = |model: &Arc<Script>| {
        harness(model, &ledger, &rig.db).memory(Arc::new(Untracked::default()))
    };
    let mut rt = rig.runtime(build(&model));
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
    assert_replays(build(&replay), exec, events).await;
}

/// Issue #3052. Phase 3 lifts the clamp of the memory tool on a store that
/// compensates. A memory write is then `Residue` and C, so it keeps the
/// unit open. A suffix undo of the earlier C step undoes the memory write
/// first, then the ledger write, newest first.
#[tokio::test(flavor = "multi_thread")]
async fn a_memory_write_on_a_compensating_store_keeps_the_unit_open() {
    let rig = Rig::new();
    let model = ledger_then_memory();
    let ledger = Arc::new(Ledger::default());
    let mut rt = rig.runtime(harness(&model, &ledger, &rig.db));
    let (exec, events) = run_with_undo(&mut rt, &task(), (0, 0, "w1")).await;
    assert_eq!(ledger.log(), ["do:w1", "undo:w1"]);
    assert_eq!(scheduled(&events, COMPENSATE), 2);
    let note = last_user_text(&model.requests()[2].messages).expect("a note");
    assert!(
        note.contains("call m1 (round 1, position 0): restored"),
        "{note}"
    );
    assert!(
        note.contains("call w1 (round 0, position 0): restored"),
        "{note}"
    );
    assert!(
        note.find("call m1").expect("m1") < note.find("call w1").expect("w1"),
        "newest first: {note}"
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
    let ledger = Arc::new(Ledger {
        internal: true,
        ..Ledger::default()
    });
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

/// Issue #3052. `Shadow` only records under the phase 3 patch. Its calls
/// take the plain path and hold no token, so a probe end compensates
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn under_shadow_a_probe_end_compensates_nothing() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "ledger", json!({}))]),
        calls(&[("w2", "ledger", json!({}))]),
        answer(),
    ]);
    let ledger = Arc::new(Ledger::default());
    let mut rt = rig.runtime(harness_in(&model, &ledger, &rig.db, RevMode::Shadow));
    let mut task = task_in(RevMode::Shadow);
    task.probe = Some(Probe::new(ToolEffect::ALL));
    let exec = sqlite::start(&mut rt, &task).expect("it starts");
    let state = rt.run_until_blocked(exec).await.expect("it drives");
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let undone: Vec<String> = ledger
        .log()
        .into_iter()
        .filter(|line| line.starts_with("undo:"))
        .collect();
    assert!(undone.is_empty(), "{undone:?}");
    let events = rt.load_history(exec).expect("the history loads");
    assert_eq!(scheduled(&events, COMPENSATE), 0);
    let replay = Script::new(Vec::new());
    let worker = harness_in(&replay, &ledger, &rig.db, RevMode::Shadow);
    assert_replays(worker, exec, events).await;
}

/// Issue #3052. Under `Shadow` a live `tool_undo` never acts. The run
/// mints no token and keeps no registry, so it reads no undo signal. No
/// inverse runs, and the model reads no note.
///
/// The signal stays unread in history, as for a run with no opt-in. So
/// this case checks the recorded commands, not a strict replay.
#[tokio::test(flavor = "multi_thread")]
async fn under_shadow_a_live_undo_never_acts() {
    let rig = Rig::new();
    let model = ledger_then_memory();
    let ledger = Arc::new(Ledger::default());
    let mut rt = rig.runtime(harness_in(&model, &ledger, &rig.db, RevMode::Shadow));
    let shadow = task_in(RevMode::Shadow);
    let (_exec, events) = run_with_undo(&mut rt, &shadow, (0, 0, "w1")).await;
    let undone: Vec<String> = ledger
        .log()
        .into_iter()
        .filter(|line| line.starts_with("undo:"))
        .collect();
    assert!(undone.is_empty(), "{undone:?}");
    assert_eq!(scheduled(&events, COMPENSATE), 0);
    let requests = model.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(last_user_text(&requests[2].messages), None);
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
        internal: true,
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
    let ledger = Arc::new(Ledger {
        internal: true,
        ..Ledger::default()
    });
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
        internal: true,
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
        internal: true,
        ..Ledger::default()
    });
    let (_, events) = probe(&rig, &ledger, &["w1", "w2"]).await;
    assert_eq!(ledger.log(), ["do:w1", "do:w2", "undo:w2", "undo:w1"]);
    assert_eq!(scheduled(&events, COMPENSATE), 2);
    assert_eq!(timers(&events), 0, "no readback timer");
}
