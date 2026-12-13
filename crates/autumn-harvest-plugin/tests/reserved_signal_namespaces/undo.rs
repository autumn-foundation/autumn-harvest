//! The `undo` answer routes (issue #3045).
//!
//! A person undoes a call of a live agent run with a `tool_undo:` signal.
//! The prefix is reserved, so no generic signal ingress delivers it. The
//! `undo` answer routes deliver it under the answer grant. They decode an
//! `UndoRequest` and stamp the audit actor as `requested_by`. The rows come
//! from section 9 of `docs/design/DESIGN-2972-3-compensation.md`.

use super::answers::{
    LIMIT, StoredSignal, answer_by_id_uri, answer_uri, approve_wait, assert_bad_answer, next_wait,
    received, run_agent_worker,
};
use super::*;

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use autumn_harvest::audit::OP_WORKFLOW_AGENT_ANSWER;
use autumn_harvest::jiff::{SignedDuration, Timestamp};
use autumn_harvest_agent::postgres::{self as agents, PostgresAgents, RunState};
use autumn_harvest_agent::reversibility::{
    CompensationStatus, Executed, Inverse, Reversibility, TargetRef, UNDO_NOTE_HEAD, UndoToken,
    undo_signal,
};
use autumn_harvest_agent::{
    AgentError, AgentHarness, AgentModel, AgentTask, BoxFuture, ChatRequest, ChatResponse,
    ChatRole, ContentPart, ErrorKind, RevMode, Rule, StopReason, TokenUsage, Tool, ToolContext,
    ToolEffect, ToolRules,
};
use autumn_harvest_plugin::api::{ANSWER_KIND_MISMATCH, UNDECODABLE_ANSWER};

/// An undo request with a forged actor.
fn undo_request() -> Value {
    json!({"requested_by": "forged"})
}

/// The `undo` route needs the answer grant and takes the `tool_undo:`
/// names only. An `undo_request:` name gets `400` here and on the
/// `authorization` route. The route refuses a body that is not an
/// `UndoRequest`. It stamps the audit actor as `requested_by`, over the
/// value that the client sent. Each request writes one audit row.
#[tokio::test]
async fn the_undo_route_stamps_the_actor_and_needs_the_grant() {
    let fixture = Fixture::new().await;
    let exec_id = fixture.seed_run(SWS_WORKFLOW, "undo-1", "RUNNING").await;
    let exec = exec_id.to_string();
    let name = "tool_undo:0:0:c1";
    let mutate = &fixture.callers[0];
    for uri in [
        answer_uri(&exec, "undo", name),
        answer_by_id_uri(SWS_WORKFLOW, "undo-1", "undo", name),
    ] {
        let (status, body) = fixture.send(Call::new(&uri, undo_request(), mutate)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
    }
    assert!(
        fixture
            .rows(mutate.actor(), OP_WORKFLOW_AGENT_ANSWER)
            .await
            .is_empty(),
        "the scope layer refuses before the handler runs"
    );

    let admin = &fixture.callers[1];
    let wrong = [
        ("undo", "undo_request:tree"),
        ("undo", "undo_request:x"),
        ("undo", "undo_authorization:0:0:c1:0"),
        ("undo", "tool_reconcile:0:0:c1"),
        ("undo", "tool_approval:0:0:c1"),
        ("undo", "order_event"),
        ("authorization", "undo_request:tree"),
    ];
    for (kind, wrong) in wrong {
        let uri = answer_uri(&exec, kind, wrong);
        let (status, body) = fixture.send(Call::new(&uri, undo_request(), admin)).await;
        assert_bad_answer(status, &body, ANSWER_KIND_MISMATCH, kind);
    }
    for payload in [json!("undo"), json!([1]), json!({"requested_by": 7})] {
        let uri = answer_uri(&exec, "undo", name);
        let (status, body) = fixture.send(Call::new(&uri, payload.clone(), admin)).await;
        assert_bad_answer(status, &body, UNDECODABLE_ANSWER, "undo");
        assert!(
            body["error"]
                .as_str()
                .is_some_and(|m| m.contains("UndoRequest")),
            "{payload}: {body}"
        );
    }
    assert!(fixture.signals(exec_id).await.is_empty(), "no signal lands");
    assert_eq!(
        fixture.failed_rows(admin.actor()).await.len(),
        10,
        "one failed row per refusal"
    );

    let mut expected = Vec::new();
    for caller in &fixture.callers[1..] {
        for uri in [
            answer_uri(&exec, "undo", name),
            answer_by_id_uri(SWS_WORKFLOW, "undo-1", "undo", name),
        ] {
            let before = fixture.rows(caller.actor(), OP_WORKFLOW_AGENT_ANSWER).await;
            let sent = json!({"requested_by": "forged", "extra": 1});
            let (status, body) = fixture.send(Call::new(&uri, sent, caller)).await;
            assert_eq!(status, StatusCode::ACCEPTED, "{uri}: {body}");
            assert_eq!(body["signal_delivered"], json!(true), "{body}");
            expected.push(StoredSignal {
                name: name.to_string(),
                payload: json!({"requested_by": caller.actor()}),
                key: None,
            });
            let rows = fixture.rows(caller.actor(), OP_WORKFLOW_AGENT_ANSWER).await;
            assert_eq!(rows.len(), before.len() + 1, "one row per request");
            let row = rows.first().expect("one row per answer");
            assert_eq!(row.status, STATUS_SUCCEEDED, "{row:?}");
            assert!(
                row.route_or_command
                    .ends_with(&format!("/agent-answers/undo/{name}")),
                "{row:?}"
            );
        }
    }
    assert_eq!(fixture.signals(exec_id).await, expected);
}

/// A model that answers from a fixed script. It keeps the last user text
/// of each request, so a test reads the undo note.
#[derive(Debug)]
struct NoteModel {
    replies: Mutex<VecDeque<ChatResponse>>,
    last_texts: Mutex<Vec<Option<String>>>,
}

impl NoteModel {
    fn new(replies: Vec<ChatResponse>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
            last_texts: Mutex::new(Vec::new()),
        })
    }

    /// The last user text of each request, oldest first.
    fn last_texts(&self) -> Vec<Option<String>> {
        self.last_texts.lock().expect("the text lock").clone()
    }
}

/// The text of the last message of `request`, when it is a user text.
fn last_user_text(request: &ChatRequest) -> Option<String> {
    let last = request.messages.last()?;
    if last.role != ChatRole::User {
        return None;
    }
    last.content.iter().find_map(|part| match part {
        ContentPart::Text(text) => Some(text.clone()),
        _ => None,
    })
}

impl AgentModel for NoteModel {
    fn chat<'a>(
        &'a self,
        request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        self.last_texts
            .lock()
            .expect("the text lock")
            .push(last_user_text(request));
        let reply = self
            .replies
            .lock()
            .expect("the script lock")
            .pop_front()
            .ok_or_else(|| AgentError::new(ErrorKind::Provider, "the script ran out"));
        Box::pin(async move { reply })
    }
}

/// An app `Write` tool that declares `Residue`, returns an undo token for
/// each call and counts each inverse.
#[derive(Debug)]
struct Undoable {
    name: &'static str,
    inverses: AtomicUsize,
}

impl Undoable {
    /// The tool named `name`, with no inverse run.
    const fn named(name: &'static str) -> Self {
        Self {
            name,
            inverses: AtomicUsize::new(0),
        }
    }
}

impl Tool for Undoable {
    fn name(&self) -> &'static str {
        self.name
    }

    fn description(&self) -> &'static str {
        "Write the record."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    fn reversibility(&self) -> Reversibility {
        Reversibility::Residue
    }

    fn compensates(&self) -> bool {
        true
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
        let target = TargetRef::new("record:1").expect("a short target");
        let until = Timestamp::now() + SignedDuration::from_hours(1);
        let token =
            UndoToken::new(ctx.effect_key(), target, Inverse::Restore).with_valid_until(until);
        let executed = Executed::new(json!({"written": true})).with_undo(token);
        Box::pin(std::future::ready(Ok(executed)))
    }

    fn compensate<'a>(
        &'a self,
        _token: &'a UndoToken,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
        self.inverses.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(CompensationStatus::Restored)))
    }
}

/// A turn that calls the tool `name` once, as the call `id`.
fn tool_call(id: &str, name: &str) -> ChatResponse {
    ChatResponse {
        content: vec![ContentPart::ToolCall {
            id: id.to_string(),
            name: name.to_string(),
            arguments: json!({}),
        }],
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage::new(1, 0),
    }
}

/// The turns of one run: a write, a paused call, then an answer.
fn one_run() -> [ChatResponse; 3] {
    [
        tool_call("w1", "write"),
        tool_call("p1", "pause"),
        ChatResponse {
            content: vec![ContentPart::Text("done".to_string())],
            stop_reason: StopReason::EndTurn,
            usage: TokenUsage::new(1, 0),
        },
    ]
}

/// An agent under an `Enforce` ceiling with the write and a pause that a
/// person approves. The run waits on the pause, so an undo can arrive
/// while it is live. Phase 3 acts only under `Enforce` (issue #3052).
///
/// The pause compensates too. So the pause is a C step, and the unit stays
/// open until the undo drains before the next turn (issue #3052). The
/// worker reads the forward calls of `pg` as its undo source.
fn undo_harness(model: Arc<NoteModel>, tool: &Arc<Undoable>, pg: &PostgresAgents) -> AgentHarness {
    let pause = Arc::new(Undoable::named("pause"));
    AgentHarness::new(model)
        .undo_source(Arc::new(agents::Sources::new(pg.clone())))
        .tool(Arc::clone(tool) as Arc<dyn Tool>)
        .tool(pause as Arc<dyn Tool>)
        .policy(Arc::new(
            ToolRules::new()
                .effect(ToolEffect::Write, Rule::Allow)
                .tool("pause", Rule::Ask),
        ))
        .reversibility_ceiling(RevMode::Enforce)
        .expect("the ceiling is allowed")
}

/// Start one run of the write and the pause, and wait on the pause.
///
/// A person attends the task. So the table of `Enforce` allows each
/// `Residue` call, and only the pause waits.
async fn start_paused(pg: &PostgresAgents) -> (ExecutionId, String) {
    let mut task = AgentTask::new("Write the record.");
    task.reversibility = Some(RevMode::Enforce);
    task.attended = true;
    let exec_id = agents::start(pg, &task).await.expect("the run starts");
    let wait = next_wait(pg, exec_id, None).await;
    (exec_id, wait)
}

/// Approve the pause and wait until the run completes.
async fn finish(fixture: &Fixture, pg: &PostgresAgents, exec_id: ExecutionId, wait: &str) {
    approve_wait(fixture, &exec_id.to_string(), wait).await;
    let state = agents::wait_run(pg, exec_id, LIMIT)
        .await
        .expect("the run state");
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
}

/// Phase 3 record section 9, the rows of `reserved_signal_namespaces.rs`.
///
/// A live `tool_undo` on the generic signal route and on the by-id signal
/// route each gets `403`, for each caller. A `mutate` token gets `403` on
/// the `undo` route. No undo reaches the run, so its model reads no note.
/// The same undo through the `undo` route reaches the registry. Its
/// recorded payload names the actor in `requested_by`, and the model reads
/// the note before its next turn.
///
/// The write and the pause declare `Residue` and compensate. Issue #3052
/// lifts the class clamp for them, so each is a C step of an open unit.
/// The route undo is a suffix undo of the write. It runs the inverse of
/// the pause first, then the inverse of the write once, and the note
/// names the write as restored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forged_undo_never_reaches_the_registry_and_the_route_undo_does() {
    let fixture = Fixture::new().await;
    let queue = "undo-route-agent";
    let pg = PostgresAgents::single(fixture.pool.clone()).with_queue(queue);
    let tool = Arc::new(Undoable::named("write"));
    let model = NoteModel::new(one_run().into_iter().chain(one_run()).collect());
    let _worker = run_agent_worker(
        &fixture.pool,
        queue,
        undo_harness(Arc::clone(&model), &tool, &pg),
    );
    let undo = undo_signal(0, 0, "w1");

    // Each forge is refused, for each caller, and delivers nothing.
    let (forged_exec, wait) = start_paused(&pg).await;
    let exec = forged_exec.to_string();
    let workflow_id = fixture.workflow_id(forged_exec).await;
    for caller in &fixture.callers {
        for uri in [
            format!("/workflows/{exec}/signal/{undo}"),
            format!("/workflows/by-id/agent_loop/{workflow_id}/signal/{undo}"),
        ] {
            let (status, body) = fixture.send(Call::new(&uri, undo_request(), caller)).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
            assert_eq!(body["error_code"], RESERVED_SIGNAL_NAMESPACE, "{body}");
        }
    }
    let uri = answer_uri(&exec, "undo", &undo);
    let (status, body) = fixture
        .send(Call::new(&uri, undo_request(), &fixture.callers[0]))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    finish(&fixture, &pg, forged_exec, &wait).await;
    assert!(
        received(&fixture, forged_exec, &undo).await.is_empty(),
        "no forged undo is recorded"
    );
    let texts = model.last_texts();
    assert_eq!(texts.len(), 3, "three turns ran: {texts:?}");
    assert!(
        texts
            .iter()
            .flatten()
            .all(|text| !text.starts_with(UNDO_NOTE_HEAD)),
        "the registry is unchanged, so no note: {texts:?}"
    );

    // The route undo reaches the registry before the next turn.
    let (exec_id, wait) = start_paused(&pg).await;
    let exec = exec_id.to_string();
    let admin = &fixture.callers[1];
    let uri = answer_uri(&exec, "undo", &undo);
    let (status, body) = fixture.send(Call::new(&uri, undo_request(), admin)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    finish(&fixture, &pg, exec_id, &wait).await;
    assert_eq!(
        received(&fixture, exec_id, &undo).await,
        vec![json!({"requested_by": admin.actor()})],
        "the recorded undo names the actor"
    );
    let texts = model.last_texts();
    assert_eq!(texts.len(), 6, "three more turns ran: {texts:?}");
    let note = texts[5].clone().expect("a note before the last turn");
    assert!(note.starts_with(UNDO_NOTE_HEAD), "{note}");
    assert!(note.contains("call w1 (round 0, position 0)"), "{note}");
    assert!(
        note.contains("call w1 (round 0, position 0): restored"),
        "{note}"
    );
    assert!(!note.contains(admin.actor()), "no requester: {note}");
    assert_eq!(
        tool.inverses.load(Ordering::SeqCst),
        1,
        "a C step runs one: {note}"
    );
}
