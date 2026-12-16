//! Shared fixtures: a scripted model, counted tools, and a SQLite runtime.

#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unnecessary_wraps
)]

pub mod ledger;

use std::collections::VecDeque;
use std::future::Future;
#[cfg(feature = "sqlite")]
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest::payload_store::{PayloadStore, PayloadStoreError, PayloadStoreFuture};
use autumn_harvest_agent::AgentReport;
use autumn_harvest_agent::RunInfo;
use autumn_harvest_agent::{
    AgentError, AgentModel, ChatRequest, ChatResponse, ContentPart, ErrorKind, FnTool, StopReason,
    TokenUsage, Tool, ToolCall, ToolDecision, ToolEffect, ToolPolicy,
};
#[cfg(feature = "sqlite")]
use autumn_harvest_agent::{AgentHarness, sqlite};
use autumn_harvest_agent::{InMemoryCacheIndex, ResponseCache};
#[cfg(feature = "sqlite")]
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use futures::future::BoxFuture;
use serde_json::{Value, json};

/// One scripted model reply.
pub type Reply = Result<ChatResponse, AgentError>;

/// A model that answers from a fixed script and counts its calls.
#[derive(Debug, Default)]
pub struct ScriptedModel {
    replies: Mutex<VecDeque<Reply>>,
    calls: AtomicUsize,
    requests: Mutex<Vec<ChatRequest>>,
    id: Option<String>,
}

impl ScriptedModel {
    pub fn new(replies: Vec<Reply>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
            ..Self::default()
        })
    }

    /// A scripted model that names itself `id`, so the cache may serve it.
    pub fn named(id: &str, replies: Vec<Reply>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
            id: Some(id.to_owned()),
            ..Self::default()
        })
    }

    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub fn requests(&self) -> Vec<ChatRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl AgentModel for ScriptedModel {
    fn chat<'a>(
        &'a self,
        request: &'a ChatRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ChatResponse, AgentError>> + Send + 'a>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request.clone());
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Err(AgentError::new(ErrorKind::Provider, "script ran out")));
        Box::pin(async move { reply })
    }

    fn model_id(&self) -> Option<&str> {
        self.id.as_deref()
    }
}

/// A model that answers each request with a function of the request. The
/// function may return an error, so one child of a fan-out can fail.
pub struct TryFnModel {
    answer: Box<dyn Fn(&ChatRequest) -> Reply + Send + Sync>,
    requests: Mutex<Vec<ChatRequest>>,
}

impl std::fmt::Debug for TryFnModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TryFnModel")
    }
}

impl TryFnModel {
    pub fn new(answer: impl Fn(&ChatRequest) -> Reply + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            answer: Box::new(answer),
            requests: Mutex::new(Vec::new()),
        })
    }

    pub fn requests(&self) -> Vec<ChatRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl AgentModel for TryFnModel {
    fn chat<'a>(
        &'a self,
        request: &'a ChatRequest,
    ) -> Pin<Box<dyn Future<Output = Result<ChatResponse, AgentError>> + Send + 'a>> {
        self.requests.lock().unwrap().push(request.clone());
        let reply = (self.answer)(request);
        Box::pin(async move { reply })
    }
}

/// A payload store in memory that counts its reads. A broken store fails
/// each put and get. A store with broken reads fails each get only.
#[derive(Default)]
pub struct MemStore {
    blobs: Mutex<std::collections::HashMap<String, Vec<u8>>>,
    next: AtomicUsize,
    gets: AtomicUsize,
    broken: bool,
    broken_reads: bool,
}

impl MemStore {
    /// A store whose every call fails.
    pub fn broken() -> Arc<Self> {
        Arc::new(Self {
            broken: true,
            ..Self::default()
        })
    }

    /// A store whose every get fails.
    pub fn broken_reads() -> Arc<Self> {
        Arc::new(Self {
            broken_reads: true,
            ..Self::default()
        })
    }

    pub fn gets(&self) -> usize {
        self.gets.load(Ordering::SeqCst)
    }

    pub fn len(&self) -> usize {
        self.blobs.lock().unwrap().len()
    }

    fn fault<T>(&self) -> Option<Result<T, PayloadStoreError>> {
        self.broken
            .then(|| Err(PayloadStoreError("the store is down".into())))
    }
}

impl PayloadStore for MemStore {
    fn put(&self, bytes: &[u8]) -> PayloadStoreFuture<'_, String> {
        let result = self.fault().unwrap_or_else(|| {
            let key = format!("blob-{}", self.next.fetch_add(1, Ordering::SeqCst));
            self.blobs
                .lock()
                .unwrap()
                .insert(key.clone(), bytes.to_vec());
            Ok(key)
        });
        Box::pin(std::future::ready(result))
    }

    fn get(&self, key: &str) -> PayloadStoreFuture<'_, Vec<u8>> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        let fault = self.fault().or_else(|| {
            self.broken_reads
                .then(|| Err(PayloadStoreError("reads fail".into())))
        });
        let result = fault.unwrap_or_else(|| {
            let found = self.blobs.lock().unwrap().get(key).cloned();
            found.ok_or_else(|| PayloadStoreError(format!("no blob {key}")))
        });
        Box::pin(std::future::ready(result))
    }

    fn delete(&self, key: &str) -> PayloadStoreFuture<'_, ()> {
        self.blobs.lock().unwrap().remove(key);
        Box::pin(std::future::ready(Ok(())))
    }
}

/// A per-tenant response cache over `store`, with no codec.
pub fn response_cache(store: &Arc<MemStore>) -> ResponseCache {
    ResponseCache::new(
        Arc::clone(store) as Arc<dyn PayloadStore>,
        Arc::new(InMemoryCacheIndex::default()),
        PayloadCodecs::default(),
    )
}

/// A final text answer.
pub fn answer(text: &str, tokens: u32) -> Reply {
    Ok(ChatResponse {
        content: vec![ContentPart::Text(text.to_owned())],
        stop_reason: StopReason::EndTurn,
        usage: TokenUsage::new(tokens, 0),
    })
}

/// A turn that asks for tool calls.
pub fn calls(list: &[(&str, &str, Value)], tokens: u32) -> Reply {
    Ok(ChatResponse {
        content: list
            .iter()
            .map(|(id, name, arguments)| ContentPart::ToolCall {
                id: (*id).to_owned(),
                name: (*name).to_owned(),
                arguments: arguments.clone(),
            })
            .collect(),
        stop_reason: StopReason::ToolUse,
        usage: TokenUsage::new(tokens, 0),
    })
}

/// A tool that records the arguments of every run.
#[derive(Debug, Default)]
pub struct Recorder {
    runs: Mutex<Vec<Value>>,
}

impl Recorder {
    pub fn runs(&self) -> Vec<Value> {
        self.runs.lock().unwrap().clone()
    }

    /// Record one run with `input`.
    pub fn push(&self, input: Value) {
        self.runs.lock().unwrap().push(input);
    }
}

/// A tool named `name` that records its runs and echoes its input.
pub fn recorded_tool(name: &str, effect: ToolEffect, recorder: &Arc<Recorder>) -> Arc<dyn Tool> {
    let recorder = Arc::clone(recorder);
    FnTool::new(
        name,
        "A test tool.",
        json!({"type": "object"}),
        move |input: Value| {
            let recorder = Arc::clone(&recorder);
            async move {
                recorder.runs.lock().unwrap().push(input.clone());
                Ok(json!({"echo": input}))
            }
        },
    )
    .effect(effect)
    .shared()
}

/// A policy that answers one fixed decision and counts how often it is asked.
#[derive(Debug)]
pub struct CountingPolicy {
    decision: ToolDecision,
    asked: AtomicUsize,
}

impl CountingPolicy {
    pub fn new(decision: ToolDecision) -> Arc<Self> {
        Arc::new(Self {
            decision,
            asked: AtomicUsize::new(0),
        })
    }

    pub fn asked(&self) -> usize {
        self.asked.load(Ordering::SeqCst)
    }
}

impl ToolPolicy for CountingPolicy {
    fn decide<'a>(
        &'a self,
        _call: &'a ToolCall,
        _tool: Option<&'a dyn Tool>,
        _info: &'a RunInfo,
    ) -> BoxFuture<'a, ToolDecision> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let decision = self.decision.clone();
        Box::pin(async move { decision })
    }
}

#[cfg(feature = "sqlite")]
/// Open `db` and register the agent loop against `harness`.
pub fn runtime(db: &Path, harness: AgentHarness) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(db).expect("the database opens");
    sqlite::register(&mut rt, Arc::new(harness));
    rt
}

#[cfg(feature = "sqlite")]
/// Drive `exec` until it blocks on anything but a tool approval. Each
/// approval wait, such as the table Ask of `Enforce`, is approved.
pub async fn run_approving(rt: &mut SqliteRuntime, exec: autumn_harvest::ExecutionId) -> RunState {
    loop {
        match rt.run_until_blocked(exec).await.expect("the run drives") {
            RunState::WaitingSignal(signal) if signal.starts_with("tool_approval:") => {
                let approve = &autumn_harvest_agent::Approval::Approve;
                sqlite::decide(rt, exec, &signal, approve).expect("the approval is sent");
            }
            state => return state,
        }
    }
}

#[cfg(feature = "sqlite")]
/// Decode the report of a completed run.
pub fn report(state: RunState) -> AgentReport {
    match state {
        RunState::Completed(value) => serde_json::from_value(value).expect("the report decodes"),
        other => panic!("expected a completed run, got {other:?}"),
    }
}

/// The text of every tool result the transcript carries, in order.
pub fn tool_results(report: &AgentReport) -> Vec<String> {
    report
        .messages
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|part| match part {
            ContentPart::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .collect()
}

/// When the `write` tool of [`Copier`] sets the expiry of its remote copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyExpiry {
    /// At the undo deadline of the call.
    AtDeadline,
    /// One hour after the undo deadline: a late copy.
    Late,
}

/// An app `Write` tool that keeps a remote copy of each prior state
/// (issue #3047).
///
/// `classify` makes the copy `copy:{run}` with its expiry. `execute_effect`
/// returns a token whose before-image names the same copy.
/// `discard_before_image` keeps each locator that the harness asks it to
/// delete.
#[derive(Debug)]
pub struct Copier {
    pub expiry: CopyExpiry,
    pub discards: bool,
    pub executed: AtomicUsize,
    pub inverses: AtomicUsize,
    pub deleted: Mutex<Vec<String>>,
}

impl Copier {
    pub fn new(expiry: CopyExpiry) -> Arc<Self> {
        Arc::new(Self {
            expiry,
            discards: true,
            executed: AtomicUsize::new(0),
            inverses: AtomicUsize::new(0),
            deleted: Mutex::new(Vec::new()),
        })
    }

    /// The locator of the copy of the run `run`.
    pub fn locator(run: &str) -> String {
        format!("copy:{run}")
    }

    /// The locators that the harness deleted, in order.
    pub fn deleted(&self) -> Vec<String> {
        self.deleted.lock().unwrap().clone()
    }

    fn copy(
        &self,
        ctx: &autumn_harvest_agent::ToolContext,
    ) -> (String, autumn_harvest::jiff::Timestamp) {
        let deadline = ctx
            .undo_deadline
            .expect("the harness sets the undo deadline of a capturing tool");
        let expiry = match self.expiry {
            CopyExpiry::AtDeadline => deadline,
            CopyExpiry::Late => deadline + autumn_harvest::jiff::SignedDuration::from_hours(1),
        };
        (Self::locator(ctx.run_id.as_str()), expiry)
    }
}

impl autumn_harvest_agent::Tool for Copier {
    fn name(&self) -> &'static str {
        "write"
    }

    fn description(&self) -> &'static str {
        "Write the record."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn effect(&self) -> autumn_harvest_agent::ToolEffect {
        autumn_harvest_agent::ToolEffect::Write
    }

    fn captures(&self) -> bool {
        true
    }

    fn compensates(&self) -> bool {
        true
    }

    fn discards_before_image(&self) -> bool {
        self.discards
    }

    fn classify<'a>(
        &'a self,
        _input: Value,
        ctx: &'a autumn_harvest_agent::ToolContext,
    ) -> autumn_harvest_agent::model::BoxFuture<
        'a,
        Result<autumn_harvest_agent::reversibility::Classified, autumn_harvest_agent::AgentError>,
    > {
        use autumn_harvest_agent::reversibility::{
            BeforeImage, Classified, Reversibility, TargetRef,
        };
        let (locator, expiry) = self.copy(ctx);
        let target = TargetRef::new("record:1").expect("a short target");
        let classified = Classified::new(Reversibility::Residue, target)
            .with_before(BeforeImage::remote(locator, expiry));
        Box::pin(std::future::ready(Ok(classified)))
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        _ctx: &'a autumn_harvest_agent::ToolContext,
    ) -> autumn_harvest_agent::model::BoxFuture<'a, Result<Value, autumn_harvest_agent::AgentError>>
    {
        self.executed.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(json!({"written": true}))))
    }

    fn execute_effect<'a>(
        &'a self,
        _input: Value,
        ctx: &'a autumn_harvest_agent::ToolContext,
    ) -> autumn_harvest_agent::model::BoxFuture<
        'a,
        Result<autumn_harvest_agent::reversibility::Executed, autumn_harvest_agent::AgentError>,
    > {
        use autumn_harvest_agent::reversibility::{
            BeforeImageRef, Executed, Inverse, TargetRef, UndoToken,
        };
        self.executed.fetch_add(1, Ordering::SeqCst);
        let (locator, expiry) = self.copy(ctx);
        let target = TargetRef::new("record:1").expect("a short target");
        let token = UndoToken::new(ctx.effect_key(), target, Inverse::Restore)
            .with_before_image_ref(BeforeImageRef::remote(locator, expiry));
        let executed = Executed::new(json!({"written": true})).with_undo(token);
        Box::pin(std::future::ready(Ok(executed)))
    }

    fn compensate<'a>(
        &'a self,
        _token: &'a autumn_harvest_agent::reversibility::UndoToken,
        _ctx: &'a autumn_harvest_agent::ToolContext,
    ) -> autumn_harvest_agent::model::BoxFuture<
        'a,
        Result<
            autumn_harvest_agent::reversibility::CompensationStatus,
            autumn_harvest_agent::AgentError,
        >,
    > {
        self.inverses.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(
            autumn_harvest_agent::reversibility::CompensationStatus::Restored,
        )))
    }

    fn discard_before_image<'a>(
        &'a self,
        copy: &'a autumn_harvest_agent::reversibility::RemoteCopy,
        _ctx: &'a autumn_harvest_agent::ToolContext,
    ) -> autumn_harvest_agent::model::BoxFuture<'a, Result<(), autumn_harvest_agent::AgentError>>
    {
        self.deleted.lock().unwrap().push(copy.locator.clone());
        Box::pin(std::future::ready(Ok(())))
    }
}
