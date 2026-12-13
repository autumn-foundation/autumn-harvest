//! Undo of each `Clean` built-in through harness history (issue #3044).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. The durable agent runs under `HarvestPlugin` on SQLite. A live
//! `tool_undo` reaches it through the `HarvestSqlite` handle. That is an
//! embedder call, which O30 of the hub keeps open.
//!
//! Each case runs `state0 → do → undo → state0`:
//!
//! - a call of the built-in that no undo names keeps its effect, so the
//!   effect shows;
//! - a later call of it is undone while the op waits on a pause. The op then
//!   ends with the state from before that call;
//! - a second undo of the same call gets `AlreadyRestored`.
//!
//! The pause is an app tool that asks a person. No person answers, so the
//! wait times out. A call that timed out runs nothing, so the unit stays
//! open. Each undo arrives while a pause waits, so the drain before the next
//! turn reads it.
//!
//! The last case sends its undo through the `undo` answer route of the
//! management API (issue #3045). A forge on the generic signal route gets
//! `403`, and the route stamps the audit actor as `requested_by`.
//!
//! The wait times out rather than taking a reject on purpose. On replay, the
//! timer branch of an approval race that never fired scans to the end of
//! history. It stashes each later signal on its way, so an earlier drain
//! takes it. The fired timer bounds that scan. The report of issue #3044
//! names the engine defect.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_agent::approval::approval_signal;
use autumn_harvest_agent::context_reset::SAVE_PROGRESS_TOOL;
use autumn_harvest_agent::followup::FOLLOWUP_TOOL;
use autumn_harvest_agent::memory::MEMORY_TOOL;
use autumn_harvest_agent::mesh::DELEGATE_TOOL;
use autumn_harvest_agent::reversibility::{UNDO_NOTE_HEAD, UndoRequest, undo_signal};
use autumn_harvest_agent::{
    AGENT_WORKFLOW_NAME, AgentError, AgentHarness, AgentId, AgentMemory, AgentModel, AgentOp,
    AgentProfile, AgentState, ApprovalNotice, BoxFuture, ChatRequest, ChatResponse, ChatRole,
    ContentPart, ContextReset, Delivery, FnTool, Followups, Mandate, Peer, Report, RevMode, Rule,
    StopReason, TokenUsage, Tool, ToolRules, agent_info,
};
use autumn_harvest_plugin::HarvestPlugin;
use autumn_harvest_plugin::sqlite::{HarvestSqlite, HarvestSqliteError, SqliteError, agent};
use autumn_web::test::{TestApp, TestClient};
use serde_json::{Value, json};

/// How long a poll waits before the test fails.
const LIMIT: Duration = Duration::from_secs(30);

/// How long a pause waits for a person. An undo arrives well within it.
const PAUSE: Duration = Duration::from_secs(2);

/// A model that answers from a fixed script.
#[derive(Debug, Default)]
struct Script {
    replies: Mutex<VecDeque<ChatResponse>>,
}

impl Script {
    fn new(replies: Vec<ChatResponse>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
        })
    }
}

impl AgentModel for Script {
    fn chat<'a>(
        &'a self,
        _request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        let reply = self
            .replies
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
            .ok_or_else(|| {
                AgentError::new(
                    autumn_harvest_agent::ErrorKind::Provider,
                    "the script ran out",
                )
            });
        Box::pin(std::future::ready(reply))
    }
}

/// A delivery that keeps the signal of each approval notice. The test reads
/// it to know that the op waits on a pause.
#[derive(Debug, Default)]
struct Notices {
    signals: Mutex<Vec<String>>,
}

impl Notices {
    fn signals(&self) -> Vec<String> {
        self.signals
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Delivery for Notices {
    fn deliver<'a>(&'a self, _report: &'a Report) -> BoxFuture<'a, Result<(), AgentError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn notify_approval<'a>(
        &'a self,
        notice: &'a ApprovalNotice,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        self.signals
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(notice.call.signal.clone());
        Box::pin(std::future::ready(Ok(())))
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

/// One call alone in its turn.
fn call(id: &str, name: &str, arguments: Value) -> ChatResponse {
    calls(&[(id, name, arguments)])
}

/// A final answer.
fn answer(text: &str) -> ChatResponse {
    ChatResponse {
        content: vec![ContentPart::Text(text.to_owned())],
        stop_reason: StopReason::EndTurn,
        usage: TokenUsage::new(1, 0),
    }
}

/// The turn of the pause `id`.
fn pause_call(id: &str) -> ChatResponse {
    call(id, "pause", json!({}))
}

/// An app tool that asks a person. No person answers it here.
fn pause() -> Arc<dyn Tool> {
    Arc::new(FnTool::new(
        "pause",
        "Wait for a person.",
        json!({"type": "object"}),
        |_input| async { Ok(json!("resumed")) },
    ))
}

/// The durable agent kind of every case: state memory, progress notes,
/// follow-ups and an inline peer, under a ceiling of `Enforce`. Phase 3
/// acts only under `Enforce` (issue #3052).
fn harness(model: Arc<Script>, notices: Arc<Notices>) -> AgentHarness {
    let mut profile = AgentProfile::new("desk")
        .approval_timeout(PAUSE)
        .memory(AgentMemory::State)
        .context_reset(ContextReset::new(2, 80))
        .followups(Followups::new(Duration::from_secs(3_600)))
        .mandate(Mandate::new("desk").peers(["helper"]));
    profile.reversibility = Some(RevMode::Enforce);
    AgentHarness::new(model)
        .tool(pause())
        .peer(Peer::new("helper", "Helps."))
        .policy(Arc::new(ToolRules::new().tool("pause", Rule::Ask)))
        .delivery(notices)
        .agent(profile)
        .reversibility_ceiling(RevMode::Enforce)
        .expect("the ceiling is allowed")
}

/// An app on SQLite that hosts the agent kind.
struct Rig {
    _dir: tempfile::TempDir,
    client: TestClient,
    handle: HarvestSqlite,
    notices: Arc<Notices>,
}

impl Rig {
    fn new(script: Vec<ChatResponse>) -> Self {
        let dir = tempfile::tempdir().expect("a temporary directory");
        let notices = Arc::new(Notices::default());
        let harness = harness(Script::new(script), Arc::clone(&notices));
        let client = TestApp::new()
            .config(super::config(dir.path()))
            .profile("dev")
            .plugin(HarvestPlugin::new().agent(harness).api("/harvest"))
            .build();
        let handle = client
            .state()
            .extension::<HarvestSqlite>()
            .expect("the startup hook installs the handle")
            .as_ref()
            .clone();
        Self {
            _dir: dir,
            client,
            handle,
            notices,
        }
    }

    /// Send the user message `text` to the agent `id`.
    async fn say(&self, id: &AgentId, text: &str) {
        agent::send(&self.handle, id, &AgentOp::message(text), None)
            .await
            .expect("the op is sent");
    }

    /// The state of the agent `id`, once its run serves the state query.
    async fn state(&self, id: &AgentId) -> Option<AgentState> {
        match agent::state(&self.handle, id).await {
            Ok(state) => state,
            Err(HarvestSqliteError::Sqlite(SqliteError::QueryNotFound { .. })) => None,
            Err(error) => panic!("the state reads: {error}"),
        }
    }

    /// Wait until the agent `id` ran `segments` ops, and read its state.
    async fn settled(&self, id: &AgentId, segments: u64) -> AgentState {
        let deadline = Instant::now() + LIMIT;
        loop {
            if let Some(state) = self.state(id).await
                && state.segments >= segments
            {
                return state;
            }
            assert!(Instant::now() < deadline, "the agent {id} did not settle");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Wait until the op waits on the pause behind `signal`.
    async fn paused(&self, signal: &str) {
        let deadline = Instant::now() + LIMIT;
        while !self.notices.signals().iter().any(|s| s == signal) {
            assert!(Instant::now() < deadline, "the op never waited on {signal}");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Send a `tool_undo` of the call at `round`, `position` and `call_id`.
    async fn undo(&self, id: &AgentId, (round, position, call_id): (u32, usize, &str)) {
        let request = serde_json::to_value(UndoRequest::new().requested_by("ops")).unwrap();
        self.handle
            .signal_by_workflow_id(
                AGENT_WORKFLOW_NAME,
                id.as_str(),
                &undo_signal(round, position, call_id),
                request,
                None,
            )
            .await
            .expect("the undo is sent");
    }

    /// Post `body` to the management API path `path`. Returns the status and
    /// the JSON body.
    async fn post(&self, path: &str, body: &Value) -> (u16, Value) {
        let response = self
            .client
            .post(&format!("/harvest{path}"))
            .json(body)
            .send()
            .await;
        let status = response.status.as_u16();
        let body = serde_json::from_slice(&response.body).unwrap_or(Value::Null);
        (status, body)
    }

    /// The payloads of each `name` signal that a run of the agent `id`
    /// received, oldest run first.
    async fn received(&self, id: &AgentId, name: &str) -> Vec<Value> {
        let filter = autumn_harvest_plugin::sqlite::ExecutionFilter::new()
            .workflow_name(AGENT_WORKFLOW_NAME)
            .workflow_id(id.as_str());
        let page = self.handle.list(filter).await.expect("list");
        let mut payloads = Vec::new();
        for exec in page
            .executions
            .iter()
            .filter_map(autumn_harvest_plugin::sqlite::ExecutionSummary::execution_id)
        {
            let events = self.handle.history(exec).await.expect("history");
            payloads.extend(events.into_iter().filter_map(|event| match event {
                autumn_harvest::event::WorkflowEvent::SignalReceived {
                    signal_name,
                    payload,
                } if signal_name == name => Some(payload),
                _ => None,
            }));
        }
        payloads
    }

    /// Undo the call `named` twice. Each undo arrives while the op waits on
    /// one of the pauses of `pauses`, which follow each other. Each pause
    /// then times out.
    async fn undo_twice(&self, id: &AgentId, named: (u32, usize, &str), pauses: [(u32, &str); 2]) {
        for (round, pause) in pauses {
            self.paused(&approval_signal(round, 0, pause)).await;
            self.undo(id, named).await;
        }
    }

    /// End the agent `id`, then replay each of its runs strictly. The
    /// restore of an undo is no event, so the drained signal and the
    /// recorded results must rebuild it.
    async fn assert_replays(&self, id: &AgentId) {
        agent::delete(&self.handle, id, None)
            .await
            .expect("the delete is sent");
        let deadline = Instant::now() + LIMIT;
        while agent::current_run(&self.handle, id)
            .await
            .expect("the run reads")
            .is_some()
        {
            assert!(Instant::now() < deadline, "the run of {id} did not end");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let filter = autumn_harvest_plugin::sqlite::ExecutionFilter::new()
            .workflow_name(AGENT_WORKFLOW_NAME)
            .workflow_id(id.as_str());
        let page = self.handle.list(filter).await.expect("list");
        let runs: Vec<_> = page
            .executions
            .iter()
            .filter_map(autumn_harvest_plugin::sqlite::ExecutionSummary::execution_id)
            .collect();
        assert!(!runs.is_empty(), "the agent has a run");
        for exec in runs {
            let events = self.handle.history(exec).await.expect("history");
            let report = WorkflowReplayer::new()
                .register(vec![agent_info()])
                .with_state(harness(Script::new(Vec::new()), Arc::default()))
                .with_workflow_id(id.as_str())
                .with_execution_id(exec)
                .replay_from_events(events)
                .await;
            assert!(
                matches!(report.status, ReplayStatus::ReplaySucceeded),
                "{report}"
            );
        }
    }
}

/// The text of each undo note in the transcript of `state`, oldest first.
fn undo_notes(state: &AgentState) -> Vec<String> {
    state
        .transcript
        .iter()
        .filter(|message| message.role == ChatRole::User)
        .flat_map(|message| &message.content)
        .filter_map(|part| match part {
            ContentPart::Text(text) if text.starts_with(UNDO_NOTE_HEAD) => Some(text.clone()),
            _ => None,
        })
        .collect()
}

/// The entries of the `memory` block of `state`.
fn entries(state: &AgentState) -> Vec<String> {
    state
        .memory
        .iter()
        .find(|block| block.label == "memory")
        .map(|block| block.entries.clone())
        .unwrap_or_default()
}

/// The text of the progress notes of `state`.
fn notes_text(state: &AgentState) -> Option<String> {
    state.notes.as_ref().map(|notes| notes.text.clone())
}

/// Assert that the two notes of `state` name the call `ref_text` as
/// restored, then as already restored.
fn assert_restored_then_already(state: &AgentState, ref_text: &str) {
    let notes = undo_notes(state);
    assert_eq!(notes.len(), 2, "{notes:?}");
    assert!(
        notes[0].contains(&format!("{ref_text}: restored")),
        "{}",
        notes[0]
    );
    assert!(
        notes[1].contains(&format!("{ref_text}: already restored")),
        "{}",
        notes[1]
    );
    assert!(
        notes.iter().all(|note| !note.contains("ops")),
        "a note holds no requester: {notes:?}"
    );
}

/// The arguments of a state memory `add` of `text`.
fn remember(text: &str) -> Value {
    json!({"action": "add", "block": "memory", "text": text})
}

/// Issue #3044, the failing test first. A state memory edit: the first op
/// keeps its entry, and the undo of a later edit restores the blocks.
#[tokio::test(flavor = "multi_thread")]
async fn a_state_memory_edit_is_undone_through_harness_history() {
    let rig = Rig::new(vec![
        call("m1", MEMORY_TOOL, remember("likes tea")),
        answer("noted"),
        call("m2", MEMORY_TOOL, remember("likes coffee")),
        pause_call("p1"),
        pause_call("p2"),
        answer("undone"),
    ]);
    let id = AgentId::new("desk", "memory").unwrap();
    rig.say(&id, "tea").await;
    let state0 = rig.settled(&id, 1).await;
    assert_eq!(entries(&state0), ["likes tea"], "the edit shows");

    rig.say(&id, "coffee").await;
    rig.undo_twice(&id, (1, 0, "m2"), [(2, "p1"), (3, "p2")])
        .await;
    let state = rig.settled(&id, 2).await;
    assert_eq!(entries(&state), entries(&state0), "state0 again");
    assert_restored_then_already(&state, "call m2 (round 1, position 0)");
    rig.assert_replays(&id).await;
}

/// Issue #3044. A `save_progress` call: the undo puts the notes of the
/// earlier op back.
#[tokio::test(flavor = "multi_thread")]
async fn a_save_progress_call_is_undone_through_harness_history() {
    let rig = Rig::new(vec![
        call("n1", SAVE_PROGRESS_TOOL, json!({"notes": "plan A"})),
        answer("saved"),
        call("n2", SAVE_PROGRESS_TOOL, json!({"notes": "plan B"})),
        pause_call("p1"),
        pause_call("p2"),
        answer("undone"),
    ]);
    let id = AgentId::new("desk", "notes").unwrap();
    rig.say(&id, "plan").await;
    let state0 = rig.settled(&id, 1).await;
    assert_eq!(
        notes_text(&state0).as_deref(),
        Some("plan A"),
        "the notes show"
    );

    rig.say(&id, "replan").await;
    rig.undo_twice(&id, (1, 0, "n2"), [(2, "p1"), (3, "p2")])
        .await;
    let state = rig.settled(&id, 2).await;
    assert_eq!(notes_text(&state), notes_text(&state0), "state0 again");
    assert_restored_then_already(&state, "call n2 (round 1, position 0)");
    rig.assert_replays(&id).await;
}

/// Issue #3044. A `schedule_followup` call: a kept call books the
/// follow-up, and an undone call books none.
#[tokio::test(flavor = "multi_thread")]
async fn a_followup_is_undone_through_harness_history() {
    let book = json!({"prompt": "check back", "delay_minutes": 30});
    let rig = Rig::new(vec![
        call("f1", FOLLOWUP_TOOL, book.clone()),
        answer("booked"),
        call("f2", FOLLOWUP_TOOL, book),
        pause_call("p1"),
        pause_call("p2"),
        answer("undone"),
    ]);
    let kept = AgentId::new("desk", "kept").unwrap();
    rig.say(&kept, "book").await;
    let booked = rig.settled(&kept, 1).await;
    assert!(booked.followup_due_ms.is_some(), "the booking shows");

    let id = AgentId::new("desk", "followup").unwrap();
    rig.say(&id, "book").await;
    rig.undo_twice(&id, (0, 0, "f2"), [(1, "p1"), (2, "p2")])
        .await;
    let state = rig.settled(&id, 1).await;
    assert_eq!(state.followup_due_ms, None, "state0 again: no booking");
    assert_restored_then_already(&state, "call f2 (round 0, position 0)");
    rig.assert_replays(&id).await;
}

/// Issue #3044. An inline `delegate`: its entry comes before the entries
/// of its child, so its undo covers the child calls, newest first. The
/// notes of the child ended with the child, so that call is already
/// restored. The state of the parent stays as it was.
#[tokio::test(flavor = "multi_thread")]
async fn an_inline_delegate_is_undone_through_harness_history() {
    let rig = Rig::new(vec![
        call(
            "d1",
            DELEGATE_TOOL,
            json!({"agent": "helper", "task": "take notes"}),
        ),
        call("c1", SAVE_PROGRESS_TOOL, json!({"notes": "child notes"})),
        answer("noted"),
        pause_call("p1"),
        pause_call("p2"),
        answer("undone"),
    ]);
    let id = AgentId::new("desk", "delegate").unwrap();
    rig.say(&id, "delegate").await;
    rig.undo_twice(&id, (0, 0, "d1"), [(2, "p1"), (3, "p2")])
        .await;
    let state = rig.settled(&id, 1).await;
    assert_eq!(
        notes_text(&state),
        None,
        "the child notes never reach the parent"
    );
    assert_eq!(entries(&state), Vec::<String>::new());
    let notes = undo_notes(&state);
    assert_eq!(notes.len(), 2, "{notes:?}");
    let child = notes[0]
        .find("call c1 (round 1, position 0): already restored")
        .unwrap_or_else(|| panic!("the child call first: {}", notes[0]));
    let parent = notes[0]
        .find("call d1 (round 0, position 0): restored")
        .unwrap_or_else(|| panic!("the delegate restored: {}", notes[0]));
    assert!(child < parent, "newest first: {}", notes[0]);
    assert!(
        notes[1].contains("call d1 (round 0, position 0): already restored"),
        "{}",
        notes[1]
    );
    rig.assert_replays(&id).await;
}

/// Issue #3045. A live undo through the `undo` answer route restores a
/// state memory edit of a durable agent.
///
/// A forge on the generic by-id signal route gets `403` while the first
/// pause waits, and reaches no registry. The route undo arrives while the
/// second pause waits. The op then ends with the state from before the
/// edit, and one note names the call as restored. The recorded request
/// names the audit actor, over the value that the client sent.
#[tokio::test(flavor = "multi_thread")]
async fn a_state_memory_edit_is_undone_through_the_undo_route() {
    let rig = Rig::new(vec![
        call("m1", MEMORY_TOOL, remember("likes tea")),
        answer("noted"),
        call("m2", MEMORY_TOOL, remember("likes coffee")),
        pause_call("p1"),
        pause_call("p2"),
        answer("undone"),
    ]);
    let id = AgentId::new("desk", "route").unwrap();
    rig.say(&id, "tea").await;
    let state0 = rig.settled(&id, 1).await;
    assert_eq!(entries(&state0), ["likes tea"], "the edit shows");

    rig.say(&id, "coffee").await;
    let undo = undo_signal(1, 0, "m2");
    let by_id = format!("/workflows/by-id/{AGENT_WORKFLOW_NAME}/desk%2Froute");
    let forged = json!({"requested_by": "forged"});
    rig.paused(&approval_signal(2, 0, "p1")).await;
    let (status, body) = rig.post(&format!("{by_id}/signal/{undo}"), &forged).await;
    assert_eq!(status, 403, "{body}");
    assert_eq!(body["error_code"], "reserved_signal_namespace", "{body}");
    assert_eq!(body["answer_kind"], "undo", "{body}");

    rig.paused(&approval_signal(3, 0, "p2")).await;
    let path = format!("{by_id}/agent-answers/undo/{undo}");
    let (status, body) = rig.post(&path, &forged).await;
    assert_eq!(status, 202, "{body}");
    let state = rig.settled(&id, 2).await;
    assert_eq!(entries(&state), entries(&state0), "state0 again");
    let notes = undo_notes(&state);
    assert_eq!(notes.len(), 1, "the forge reached no registry: {notes:?}");
    assert!(
        notes[0].contains("call m2 (round 1, position 0): restored"),
        "{}",
        notes[0]
    );
    assert!(
        !notes[0].contains("anonymous"),
        "no requester: {}",
        notes[0]
    );
    assert_eq!(
        rig.received(&id, &undo).await,
        vec![json!({"requested_by": "anonymous"})],
        "the route stamps the audit actor"
    );
    rig.assert_replays(&id).await;
}
