//! Persistent workspaces of durable agents (issue #2274).
//!
//! The SQLite tests keep the blobs next to the database, so a fresh runtime
//! sees what an earlier one saved. A drive at a later clock lets a retry
//! backoff end.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::aead_codec::{AeadCodec, DataKey};
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest_agent::flow::labels;
use autumn_harvest_agent::harness::NOT_SAVED_NOTE;
use autumn_harvest_agent::mesh::DELEGATE_TOOL;
use autumn_harvest_agent::reversibility::OutcomeKind;
use autumn_harvest_agent::{
    AgentError, AgentHarness, AgentHeartbeat, AgentId, AgentOp, AgentProfile, AgentState,
    BoxFuture, ChatRequest, ChatRole, ContentPart, Control, DirWorkspaceBlobs, ErrorKind,
    FlowRules, FnTool, InMemoryWorkspaceBlobs, Mandate, Peer, Rule, Tool, ToolCall,
    ToolCallRequest, ToolEffect, WorkspaceBlobs, WorkspaceMount, WorkspaceStore, sqlite,
};
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use common::{ScriptedModel, TryFnModel, answer, calls, runtime};
use jiff::{SignedDuration, Timestamp};
use serde_json::json;

fn fresh_db() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let path = dir.path().join("agent.db");
    (dir, path)
}

fn state(rt: &SqliteRuntime, agent: &AgentId) -> impl Future<Output = AgentState> + Send + 'static {
    let query = Box::pin(sqlite::state(rt, agent));
    async move { query.await.unwrap().expect("the agent runs") }
}

/// Drive the agent at the drive clock `at`, through each checkpoint.
async fn drive_at(rt: &mut SqliteRuntime, agent: &AgentId, at: Timestamp) -> RunState {
    let mut exec = sqlite::current_run(rt, agent).unwrap().unwrap();
    loop {
        match rt.run_until_blocked_as_of(exec, at).await.unwrap() {
            RunState::ContinuedAsNew(next) => exec = next,
            other => return other,
        }
    }
}

/// Send `text` and drive the agent until it is idle. A later clock lets
/// each retry backoff end.
async fn say(rt: &mut SqliteRuntime, agent: &AgentId, text: &str) -> AgentState {
    sqlite::send(rt, agent, &AgentOp::message(text), None).unwrap();
    let mut at = Timestamp::now();
    for _ in 0..5 {
        drive_at(rt, agent, at).await;
        at += SignedDuration::from_mins(5);
    }
    state(rt, agent).await
}

/// `write_file`: write `text` at `path`. The text may hold `<n>`, which
/// becomes the number of this execution of the tool.
fn write_tool(runs: Arc<AtomicUsize>) -> Arc<dyn Tool> {
    FnTool::with_context(
        "write_file",
        "Write a file in the workspace.",
        json!({"type": "object"}),
        move |input, ctx| {
            let n = runs.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                let path = input["path"].as_str().unwrap_or_default().to_owned();
                let text = input["text"]
                    .as_str()
                    .unwrap_or_default()
                    .replace("<n>", &n.to_string());
                let workspace = ctx.workspace.expect("the tool uses the workspace");
                workspace.with(|files| files.write(&path, text))?;
                Ok(json!({"written": path}))
            }
        },
    )
    .effect(ToolEffect::Internal)
    .uses_workspace()
    .shared()
}

/// `read_file`: the text at `path`, or `null`.
fn read_tool() -> Arc<dyn Tool> {
    FnTool::with_context(
        "read_file",
        "Read a file in the workspace.",
        json!({"type": "object"}),
        |input, ctx| async move {
            let path = input["path"].as_str().unwrap_or_default().to_owned();
            let workspace = ctx.workspace.expect("the tool uses the workspace");
            Ok(json!(
                workspace.with(|files| files.read_text(&path).map(str::to_owned))
            ))
        },
    )
    .effect(ToolEffect::ReadOnly)
    .uses_workspace()
    .shared()
}

fn harness(
    model: Arc<ScriptedModel>,
    store: WorkspaceStore,
    runs: &Arc<AtomicUsize>,
) -> AgentHarness {
    AgentHarness::new(model)
        .tool(write_tool(runs.clone()))
        .tool(read_tool())
        .workspace(store)
        .agent(AgentProfile::new("coder").workspace())
}

fn write(id: &str, path: &str, text: &str) -> common::Reply {
    calls(
        &[(id, "write_file", json!({"path": path, "text": text}))],
        1,
    )
}

fn read(id: &str, path: &str) -> common::Reply {
    calls(&[(id, "read_file", json!({"path": path}))], 1)
}

/// The text of every tool result in the transcript, in order.
fn tool_results(state: &AgentState) -> Vec<String> {
    state
        .transcript
        .iter()
        .filter(|m| m.role == ChatRole::Tool)
        .flat_map(|m| &m.content)
        .filter_map(|part| match part {
            ContentPart::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_from_turn_one_is_visible_in_turn_five_after_a_restart() {
    let (dir, db) = fresh_db();
    let blobs = dir.path().join("workspaces");
    let store = || {
        WorkspaceStore::new(
            Arc::new(DirWorkspaceBlobs::new(&blobs)),
            PayloadCodecs::default(),
        )
    };
    let agent = AgentId::new("coder", "ada").unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    {
        let model = ScriptedModel::new(vec![
            write("w1", "notes.txt", "remember the flag"),
            answer("saved", 1),
        ]);
        let mut rt = runtime(&db, harness(model, store(), &runs));
        let first = say(&mut rt, &agent, "turn 1").await;
        assert!(first.workspace.is_some(), "turn 1 saved a snapshot");
    }

    // A fresh runtime, as after a worker restart.
    let model = ScriptedModel::new(vec![
        answer("ok 2", 1),
        answer("ok 3", 1),
        answer("ok 4", 1),
        read("r5", "notes.txt"),
        answer("found it", 1),
    ]);
    let mut rt = runtime(&db, harness(model, store(), &runs));
    for turn in 2..=4 {
        say(&mut rt, &agent, &format!("turn {turn}")).await;
    }
    let fifth = say(&mut rt, &agent, "turn 5").await;
    let results = tool_results(&fifth);
    assert!(
        results
            .last()
            .is_some_and(|r| r.contains("remember the flag")),
        "{results:?}"
    );
    assert_eq!(fifth.last_answer.as_deref(), Some("found it"));
}

/// Blobs whose first put lands but reports a failure, as a lost ack.
#[derive(Debug, Default)]
struct LostAck {
    inner: InMemoryWorkspaceBlobs,
    failed: AtomicBool,
}

impl WorkspaceBlobs for LostAck {
    fn put<'a>(
        &'a self,
        scope: &'a str,
        digest: &'a str,
        bytes: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        Box::pin(async move {
            self.inner.put(scope, digest, bytes).await?;
            if self.failed.swap(true, Ordering::SeqCst) {
                Ok(())
            } else {
                Err(AgentError::new(ErrorKind::Unavailable, "the ack was lost"))
            }
        })
    }

    fn get<'a>(
        &'a self,
        scope: &'a str,
        digest: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>, AgentError>> {
        self.inner.get(scope, digest)
    }

    fn list<'a>(&'a self, scope: &'a str) -> BoxFuture<'a, Result<Vec<String>, AgentError>> {
        self.inner.list(scope)
    }

    fn delete<'a>(
        &'a self,
        scope: &'a str,
        digest: &'a str,
    ) -> BoxFuture<'a, Result<bool, AgentError>> {
        self.inner.delete(scope, digest)
    }
}

/// A save failure after a write that is not confined (issue #3019, P2).
/// The write runs once, and the model reads its output with the not-saved
/// note. The head does not move, so the next call reads the workspace as
/// before the write.
#[tokio::test(flavor = "multi_thread")]
async fn a_save_failure_runs_a_write_once_and_keeps_the_head() {
    let (_dir, db) = fresh_db();
    let blobs = Arc::new(LostAck::default());
    let store = WorkspaceStore::new(blobs, PayloadCodecs::default());
    let agent = AgentId::new("coder", "bo").unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let model = ScriptedModel::new(vec![
        write("w1", "out.txt", "attempt <n>"),
        answer("written", 1),
        read("r2", "out.txt"),
        answer("read", 1),
    ]);
    let mut rt = runtime(&db, harness(model, store, &runs));
    let first = say(&mut rt, &agent, "write it").await;
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the write never runs again");
    assert_eq!(first.workspace, None, "the head does not move");
    let results = tool_results(&first);
    let written = results.last().expect("a tool result");
    assert!(written.contains("were not saved"), "{written}");
    assert!(written.contains(r#"{"written":"out.txt"}"#), "{written}");

    let second = say(&mut rt, &agent, "read it").await;
    let results = tool_results(&second);
    assert_eq!(
        results.last().map(String::as_str),
        Some("null"),
        "the workspace is as before the write: {results:?}"
    );
}

/// Blobs whose puts and gets fail with a retryable error a set number of
/// times. A failed put stores nothing.
#[derive(Debug, Default)]
struct Flaky {
    inner: InMemoryWorkspaceBlobs,
    puts: AtomicUsize,
    gets: AtomicUsize,
}

impl Flaky {
    /// Whether the next call of `counter` fails, and count the failure.
    fn fails(counter: &AtomicUsize) -> bool {
        let mut left = counter.load(Ordering::SeqCst);
        while left > 0 {
            match counter.compare_exchange(left, left - 1, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => return true,
                Err(now) => left = now,
            }
        }
        false
    }

    fn lost() -> AgentError {
        AgentError::new(ErrorKind::Unavailable, "the store is down")
    }
}

impl WorkspaceBlobs for Flaky {
    fn put<'a>(
        &'a self,
        scope: &'a str,
        digest: &'a str,
        bytes: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        if Self::fails(&self.puts) {
            return Box::pin(std::future::ready(Err(Self::lost())));
        }
        self.inner.put(scope, digest, bytes)
    }

    fn get<'a>(
        &'a self,
        scope: &'a str,
        digest: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>, AgentError>> {
        if Self::fails(&self.gets) {
            return Box::pin(std::future::ready(Err(Self::lost())));
        }
        self.inner.get(scope, digest)
    }

    fn list<'a>(&'a self, scope: &'a str) -> BoxFuture<'a, Result<Vec<String>, AgentError>> {
        self.inner.list(scope)
    }

    fn delete<'a>(
        &'a self,
        scope: &'a str,
        digest: &'a str,
    ) -> BoxFuture<'a, Result<bool, AgentError>> {
        self.inner.delete(scope, digest)
    }
}

/// The activity half of P2 (issue #3019). A save that keeps failing after
/// a tool that is not confined is an outcome, not an activity failure. It
/// is `Effect` with no opt-in, because P2 is a fault path.
#[tokio::test(flavor = "multi_thread")]
async fn a_save_failure_after_a_write_is_an_effect_with_the_note() {
    let blobs = Arc::new(Flaky::default());
    blobs.puts.store(usize::MAX, Ordering::SeqCst);
    let runs = Arc::new(AtomicUsize::new(0));
    let harness = AgentHarness::new(ScriptedModel::new(Vec::new()))
        .tool(write_tool(runs.clone()))
        .workspace(WorkspaceStore::new(blobs, PayloadCodecs::default()));

    let outcome = harness
        .tool_call(workspace_request("write_file", "notes.txt", false))
        .await
        .expect("a failed save after a write is an outcome");

    assert_eq!(runs.load(Ordering::SeqCst), 1, "the tool ran once");
    assert!(!outcome.is_error, "the tool succeeded: {}", outcome.content);
    assert!(
        outcome.content.starts_with(NOT_SAVED_NOTE),
        "{}",
        outcome.content
    );
    assert!(
        outcome.content.ends_with(r#"{"written":"notes.txt"}"#),
        "{}",
        outcome.content
    );
    assert_eq!(outcome.workspace, None, "no head moves");
    assert_eq!(outcome.kind, Some(OutcomeKind::Effect));
    assert_eq!(outcome.unknown, None);
    assert_eq!(
        outcome.class, None,
        "a call with no opt-in records no class"
    );
}

/// An open failure keeps its retryable error, because the tool never ran
/// (issue #3019). The call runs again, and the tool body runs once.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_failure_runs_the_call_again_and_the_tool_once() {
    let (_dir, db) = fresh_db();
    let blobs = Arc::new(Flaky::default());
    let store = WorkspaceStore::new(blobs.clone(), PayloadCodecs::default());
    let agent = AgentId::new("coder", "ed").unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let model = ScriptedModel::new(vec![
        write("w1", "out.txt", "first"),
        answer("written", 1),
        write("w2", "out.txt", "second"),
        answer("written again", 1),
    ]);
    let mut rt = runtime(&db, harness(model, store, &runs));
    let first = say(&mut rt, &agent, "write it").await;
    let head = first.workspace.expect("the first write saved a head");
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    blobs.gets.store(1, Ordering::SeqCst);
    let second = say(&mut rt, &agent, "write it again").await;
    assert_eq!(blobs.gets.load(Ordering::SeqCst), 0, "the open failed once");
    assert_eq!(runs.load(Ordering::SeqCst), 2, "the body ran once more");
    assert_ne!(second.workspace, Some(head), "the head moves");
    let results = tool_results(&second);
    assert_eq!(
        results.last().map(String::as_str),
        Some(r#"{"written":"out.txt"}"#),
        "{results:?}"
    );
}

/// A confined sandbox keeps the re-run on a save failure (issue #3019). Its
/// only effect is the workspace change, so a new run from the same head
/// is safe. A stale attempt never becomes the head (issue #2274).
#[cfg(feature = "sandbox")]
mod confined {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use autumn_harvest::payload_codec::PayloadCodecs;
    use autumn_harvest::sandbox::runtime::BoxFuture as SandboxFuture;
    use autumn_harvest::sandbox::{
        IsolationLevel, OutputFile, RunStatus, SandboxBackend, SandboxError, SandboxJob,
        SandboxOutcome, SandboxPolicy, SandboxRuntime,
    };
    use autumn_harvest_agent::sandbox::SandboxTool;
    use autumn_harvest_agent::{AgentHarness, AgentId, AgentProfile, Tool, WorkspaceStore};
    use serde_json::json;
    use tokio_util::sync::CancellationToken;

    use super::{
        Flaky, ScriptedModel, answer, calls, fresh_db, read_tool, runtime, say, tool_results,
        workspace_request,
    };

    /// A microVM with no network. Each run writes `out.txt` with its number.
    #[derive(Debug, Default)]
    struct Counts {
        runs: Arc<AtomicUsize>,
    }

    impl SandboxBackend for Counts {
        fn isolation(&self) -> IsolationLevel {
            IsolationLevel::MicroVm
        }

        fn supports_network(&self) -> bool {
            false
        }

        fn execute(
            &self,
            _job: SandboxJob,
            _cancel: CancellationToken,
        ) -> SandboxFuture<'_, Result<SandboxOutcome, SandboxError>> {
            let n = self.runs.fetch_add(1, Ordering::SeqCst) + 1;
            Box::pin(async move {
                Ok(SandboxOutcome {
                    status: RunStatus::Exited { code: 0 },
                    stdout: String::new(),
                    stderr: String::new(),
                    stdout_bytes: 0,
                    stderr_bytes: 0,
                    stdout_truncated: false,
                    stderr_truncated: false,
                    outputs: vec![OutputFile {
                        path: "out.txt".to_owned(),
                        content: format!("run {n}").into_bytes(),
                    }],
                    skipped_outputs: Vec::new(),
                    duration_ms: 1,
                    isolation: IsolationLevel::MicroVm,
                    image: None,
                })
            })
        }
    }

    /// A confined sandbox tool, and the count of its runs.
    pub fn sandbox() -> (Arc<dyn Tool>, Arc<AtomicUsize>) {
        let backend = Counts::default();
        let runs = Arc::clone(&backend.runs);
        let runtime = SandboxRuntime::new(Arc::new(backend), SandboxPolicy::default()).unwrap();
        let tool = SandboxTool::new(Arc::new(runtime));
        assert!(tool.confinement().is_some(), "the fixture is confined");
        (Arc::new(tool), runs)
    }

    pub fn run_code(id: &str) -> super::common::Reply {
        calls(
            &[(
                id,
                "run_code",
                json!({"runtime": "sh", "code": "true", "outputs": ["out.txt"]}),
            )],
            1,
        )
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_confined_sandbox_runs_again_after_a_save_failure() {
        let (_dir, db) = fresh_db();
        let blobs = Arc::new(Flaky::default());
        // Two failed saves: the third run saves its head.
        blobs.puts.store(2, Ordering::SeqCst);
        let store = WorkspaceStore::new(blobs, PayloadCodecs::default());
        let agent = AgentId::new("coder", "fy").unwrap();
        let (tool, runs) = sandbox();
        let model = ScriptedModel::new(vec![
            run_code("s1"),
            answer("ran", 1),
            super::read("r2", "out.txt"),
            answer("read", 1),
        ]);
        let harness = AgentHarness::new(model)
            .tool(tool)
            .tool(read_tool())
            .workspace(store)
            .agent(AgentProfile::new("coder").workspace());
        let mut rt = runtime(&db, harness);
        let first = say(&mut rt, &agent, "run it").await;
        assert_eq!(runs.load(Ordering::SeqCst), 3, "up to three runs");
        assert!(first.workspace.is_some(), "the third run saved a head");

        let second = say(&mut rt, &agent, "read it").await;
        let results = tool_results(&second);
        assert!(
            results.last().is_some_and(|r| r.contains("run 3")),
            "the head is the recorded run: {results:?}"
        );
    }

    /// The activity half: a confined call keeps its retryable error.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_confined_save_failure_keeps_its_retryable_error() {
        let blobs = Arc::new(Flaky::default());
        blobs.puts.store(usize::MAX, Ordering::SeqCst);
        let (tool, runs) = sandbox();
        let harness = AgentHarness::new(ScriptedModel::new(Vec::new()))
            .tool(tool)
            .workspace(WorkspaceStore::new(blobs, PayloadCodecs::default()));
        let mut request = workspace_request("run_code", "out.txt", false);
        request.call.arguments = json!({"runtime": "sh", "code": "true", "outputs": ["out.txt"]});

        let err = harness
            .tool_call(request)
            .await
            .expect_err("a confined save failure retries the activity");
        assert!(err.contains("WorkspaceStoreFailed"), "{err}");
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reset_removes_every_snapshot_and_the_store_holds_only_ciphertext() {
    let (_dir, db) = fresh_db();
    let codecs = PayloadCodecs::default();
    AeadCodec::new("k1", &DataKey::generate())
        .unwrap()
        .register_with(&codecs)
        .unwrap();
    codecs.set_active_key("k1").unwrap();
    let blobs = Arc::new(InMemoryWorkspaceBlobs::default());
    let store = WorkspaceStore::new(blobs.clone(), codecs);
    let agent = AgentId::new("coder", "cy").unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let model = ScriptedModel::new(vec![
        write("w1", "a.txt", "secret-alpha"),
        answer("one", 1),
        write("w2", "b.txt", "secret-beta"),
        answer("two", 1),
    ]);
    let mut rt = runtime(&db, harness(model, store, &runs));
    say(&mut rt, &agent, "one").await;
    let two = say(&mut rt, &agent, "two").await;
    assert_eq!(two.workspace.as_ref().map(|head| head.files), Some(2));
    for raw in blobs.raw() {
        let text = String::from_utf8_lossy(&raw);
        assert!(!text.contains("secret"), "a snapshot is in clear: {text}");
    }
    // A snapshot that no recorded result names, as from a lost attempt.
    let scope = WorkspaceMount::agent_scope(agent.as_str());
    blobs
        .put(&scope, &"f".repeat(64), b"orphan".to_vec())
        .await
        .unwrap();

    sqlite::send(
        &mut rt,
        &agent,
        &AgentOp::Control(Control::ResetWorkspace),
        None,
    )
    .unwrap();
    sqlite::drive(&mut rt, &agent).await.unwrap();
    let reset = state(&rt, &agent).await;
    assert_eq!(reset.workspace, None);
    assert_eq!(held_keys(&blobs, &scope).await, Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reset_on_the_dir_store_leaves_no_bytes_of_a_dropped_save() {
    let (dir, db) = fresh_db();
    let root = dir.path().join("workspaces");
    let store = WorkspaceStore::new(
        Arc::new(DirWorkspaceBlobs::new(&root)),
        PayloadCodecs::default(),
    );
    let agent = AgentId::new("coder", "drop").unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let model = ScriptedModel::new(vec![write("w1", "a.txt", "secret-alpha"), answer("one", 1)]);
    let mut rt = runtime(&db, harness(model, store, &runs));
    let head = say(&mut rt, &agent, "one").await.workspace.expect("a head");
    // A save that timed out leaves the scratch name of its key.
    let folder = std::fs::read_dir(&root)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let name = format!("{}.tmp-{}", head.key(), "a".repeat(32));
    std::fs::write(folder.join(name), b"secret-orphan").unwrap();

    sqlite::send(
        &mut rt,
        &agent,
        &AgentOp::Control(Control::ResetWorkspace),
        None,
    )
    .unwrap();
    sqlite::drive(&mut rt, &agent).await.unwrap();
    assert_eq!(held_files(&root), Vec::<PathBuf>::new());
}

/// Every file under `root` that holds bytes. A reset leaves only an empty
/// marker.
fn held_files(root: &std::path::Path) -> Vec<PathBuf> {
    let mut held = Vec::new();
    for folder in std::fs::read_dir(root).unwrap() {
        for file in std::fs::read_dir(folder.unwrap().path()).unwrap() {
            let path = file.unwrap().path();
            if std::fs::metadata(&path).unwrap().len() > 0 {
                held.push(path);
            }
        }
    }
    held
}

/// The keys of `scope` that hold bytes. A reset leaves only an empty
/// marker, which keeps its bound.
async fn held_keys(blobs: &InMemoryWorkspaceBlobs, scope: &str) -> Vec<String> {
    let mut held = Vec::new();
    for key in blobs.list(scope).await.unwrap() {
        let bytes = blobs.get(scope, &key).await.unwrap().unwrap_or_default();
        if !bytes.is_empty() {
            held.push(key);
        }
    }
    held
}

/// A store whose blobs live in memory, with no codec.
fn memory_store() -> WorkspaceStore {
    WorkspaceStore::new(
        Arc::new(InMemoryWorkspaceBlobs::default()),
        PayloadCodecs::default(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_tick_runs_a_workspace_tool_but_keeps_the_head() {
    let (_dir, db) = fresh_db();
    let agent = AgentId::new("coder", "di").unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let model = ScriptedModel::new(vec![
        write("w1", "notes.txt", "the first draft"),
        answer("saved", 1),
        // A tick is read-only. Its write runs, the tool call returns an error,
        // and the head stays (issue #2692).
        write("w2", "notes.txt", "a draft from a tick"),
        answer("HEARTBEAT_OK", 1),
        read("r3", "notes.txt"),
        answer("read", 1),
    ]);
    let profile = AgentProfile::new("coder")
        .workspace()
        .heartbeat(AgentHeartbeat::every(Duration::from_secs(60)));
    let harness = AgentHarness::new(model)
        .tool(write_tool(runs.clone()))
        .tool(read_tool())
        .workspace(memory_store())
        .agent(profile);
    let mut rt = runtime(&db, harness);
    let start = Timestamp::now();
    sqlite::send(&mut rt, &agent, &AgentOp::message("write it"), None).unwrap();
    drive_at(&mut rt, &agent, start).await;
    let head = state(&rt, &agent)
        .await
        .workspace
        .expect("the op saved a snapshot");

    drive_at(&mut rt, &agent, start + SignedDuration::from_secs(90)).await;
    let ticked = state(&rt, &agent).await;
    assert_eq!(ticked.ticks, 1);
    assert_eq!(runs.load(Ordering::SeqCst), 2, "the tick ran the tool");
    assert_eq!(ticked.workspace, Some(head), "the tick keeps the head");

    sqlite::send(&mut rt, &agent, &AgentOp::message("read it"), None).unwrap();
    drive_at(&mut rt, &agent, start + SignedDuration::from_secs(100)).await;
    let results = tool_results(&state(&rt, &agent).await);
    assert!(
        results
            .last()
            .is_some_and(|r| r.contains("the first draft")),
        "{results:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn clear_transcript_keeps_the_labels_of_the_workspace_files() {
    let (_dir, db) = fresh_db();
    let agent = AgentId::new("coder", "ed").unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let inbox = FnTool::new(
        "inbox",
        "Read mail.",
        json!({"type": "object"}),
        |_| async { Ok(json!("mail from a stranger")) },
    )
    .effect(ToolEffect::ReadOnly)
    .label(labels::UNTRUSTED_INPUT)
    .shared();
    let model = ScriptedModel::new(vec![
        calls(&[("i1", "inbox", json!({}))], 1),
        write("w1", "mail.txt", "a copy of the mail"),
        answer("filed", 1),
    ]);
    // A flow rule turns the labels on. It never fires here.
    let rules = FlowRules::new().forbid(
        [labels::UNTRUSTED_INPUT, "effect:external"],
        Rule::Deny("no send after untrusted input".into()),
    );
    let harness = AgentHarness::new(model)
        .tool(inbox)
        .tool(write_tool(runs))
        .workspace(memory_store())
        .flow_rules(rules)
        .agent(AgentProfile::new("coder").workspace());
    let mut rt = runtime(&db, harness);
    let filed = say(&mut rt, &agent, "file the mail").await;
    assert!(
        filed.workspace_labels.contains(labels::UNTRUSTED_INPUT),
        "{:?}",
        filed.workspace_labels
    );

    let clear = AgentOp::Control(Control::ClearTranscript);
    sqlite::send(&mut rt, &agent, &clear, None).unwrap();
    sqlite::drive(&mut rt, &agent).await.unwrap();
    let cleared = state(&rt, &agent).await;
    assert_eq!(
        cleared.transcript,
        Vec::<autumn_harvest_agent::ChatMessage>::new()
    );
    assert!(
        cleared.flow_labels.contains(labels::UNTRUSTED_INPUT),
        "the files keep the taint of the run that wrote them: {:?}",
        cleared.flow_labels
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_late_retention_of_an_old_op_keeps_the_newest_head() {
    let (_dir, db) = fresh_db();
    let blobs = Arc::new(InMemoryWorkspaceBlobs::default());
    let store = WorkspaceStore::new(blobs.clone(), PayloadCodecs::default());
    let agent = AgentId::new("coder", "late").unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let model = ScriptedModel::new(vec![
        write("w1", "a.txt", "one"),
        answer("written", 1),
        write("w2", "a.txt", "two"),
        answer("written again", 1),
    ]);
    let mut rt = runtime(&db, harness(model, store.clone(), &runs));
    let first = say(&mut rt, &agent, "write one").await;
    let first = first.workspace.expect("a head");
    let second = say(&mut rt, &agent, "write two").await;
    let second = second.workspace.expect("a head");
    assert!(second.generation > first.generation);

    // An attempt of the retention of the first op runs after the second op.
    let scope = WorkspaceMount::agent_scope(agent.as_str());
    store.retain(&scope, &first).await.unwrap();
    let mount = WorkspaceMount {
        scope: scope.clone(),
        head: Some(second.clone()),
        generation: 0,
    };
    let loaded = store.load(&mount).await.unwrap();
    assert_eq!(loaded.read_text("a.txt"), Some("two"));
    assert_eq!(blobs.list(&scope).await.unwrap(), [second.key()]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reset_in_a_new_life_deletes_the_keys_of_an_old_life_on_a_fast_clock() {
    let (_dir, db) = fresh_db();
    let blobs = Arc::new(InMemoryWorkspaceBlobs::default());
    let store = WorkspaceStore::new(blobs.clone(), PayloadCodecs::default());
    let agent = AgentId::new("coder", "skew").unwrap();
    let runs = Arc::new(AtomicUsize::new(0));
    let model = ScriptedModel::new(vec![write("w1", "a.txt", "old"), answer("written", 1)]);
    let mut rt = runtime(&db, harness(model, store, &runs));
    let now = Timestamp::now();
    // The first life runs on a clock that is an hour fast.
    let fast = now + SignedDuration::from_hours(1);
    sqlite::send(&mut rt, &agent, &AgentOp::message("write it"), None).unwrap();
    drive_at(&mut rt, &agent, fast).await;
    let scope = WorkspaceMount::agent_scope(agent.as_str());
    assert_eq!(
        blobs.list(&scope).await.unwrap().len(),
        1,
        "the first life saved"
    );
    sqlite::delete(&mut rt, &agent, None).unwrap();
    drive_at(&mut rt, &agent, fast).await;

    // A second life starts on a correct clock and resets, as an erase does.
    sqlite::send(
        &mut rt,
        &agent,
        &AgentOp::Control(Control::ResetWorkspace),
        None,
    )
    .unwrap();
    drive_at(&mut rt, &agent, now).await;
    assert_eq!(
        held_keys(&blobs, &scope).await,
        Vec::<String>::new(),
        "the reset deleted the key of the first life"
    );
}

/// The text of each user message of `request`.
fn user_texts(request: &ChatRequest) -> Vec<String> {
    request
        .messages
        .iter()
        .filter(|m| m.role == ChatRole::User)
        .flat_map(|m| &m.content)
        .filter_map(|part| match part {
            ContentPart::Text(text) => Some(text.clone()),
            _ => None,
        })
        .collect()
}

/// The count of tool results in `request`.
fn result_count(request: &ChatRequest) -> usize {
    request
        .messages
        .iter()
        .flat_map(|m| &m.content)
        .filter(|part| matches!(part, ContentPart::ToolResult { .. }))
        .count()
}

/// Run the agent `coder`, which has a workspace. It calls `probe`, then
/// delegates `asks` tasks to `helper` in one turn. Each helper calls
/// `probe`. Returns whether each `probe` call saw a workspace, in order.
async fn probe_mounts(asks: &[&str], parallel: u32) -> Vec<bool> {
    let (_dir, db) = fresh_db();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let probe = {
        let seen = seen.clone();
        FnTool::with_context(
            "probe",
            "Tell whether a workspace is mounted.",
            json!({"type": "object"}),
            move |_input, ctx| {
                seen.lock().unwrap().push(ctx.workspace.is_some());
                async move { Ok(json!({})) }
            },
        )
        .effect(ToolEffect::ReadOnly)
        .uses_workspace()
        .shared()
    };
    let tasks: Vec<String> = asks.iter().map(|ask| (*ask).to_owned()).collect();
    // Each agent answers by the state of its own request, so the order of
    // concurrent children does not matter.
    let model = TryFnModel::new(move |request| {
        let child = user_texts(request).iter().any(|text| tasks.contains(text));
        match (child, result_count(request)) {
            (_, 0) => calls(&[("p1", "probe", json!({}))], 1),
            (true, _) => answer("child done", 1),
            (false, 1) => {
                let delegations: Vec<(String, &str, serde_json::Value)> = tasks
                    .iter()
                    .enumerate()
                    .map(|(n, task)| {
                        let call = json!({"agent": "helper", "task": task});
                        (format!("d{n}"), DELEGATE_TOOL, call)
                    })
                    .collect();
                let list: Vec<(&str, &str, serde_json::Value)> = delegations
                    .iter()
                    .map(|(id, name, call)| (id.as_str(), *name, call.clone()))
                    .collect();
                calls(&list, 1)
            }
            (false, _) => answer("done", 1),
        }
    });
    let store = WorkspaceStore::new(
        Arc::new(InMemoryWorkspaceBlobs::default()),
        PayloadCodecs::default(),
    );
    let harness = AgentHarness::new(model)
        .tool(probe)
        .workspace(store)
        .peer(Peer::new("helper", "Helps.").tools(["probe"]))
        .agent(
            AgentProfile::new("coder")
                .workspace()
                .parallel_children(parallel)
                .mandate(Mandate::new("coder").peers(["helper"])),
        );
    let mut rt = runtime(&db, harness);
    let agent = AgentId::new("coder", "ada").unwrap();

    let ended = say(&mut rt, &agent, "go").await;

    assert_eq!(ended.last_answer.as_deref(), Some("done"));
    seen.lock().unwrap().clone()
}

// Issue #2485: an inline child has no workspace. A workspace tool in the
// child sees none. The parent sees its own.
#[tokio::test(flavor = "multi_thread")]
async fn an_inline_child_gets_no_workspace() {
    assert_eq!(probe_mounts(&["probe it"], 0).await, [true, false]);
}

// Issue #2485: a fan-out child run has no workspace, so siblings never race
// on one head. `child_task` sets it, because the child run mounts the
// workspace of its task.
#[tokio::test(flavor = "multi_thread")]
async fn a_fan_out_child_gets_no_workspace() {
    let seen = probe_mounts(&["probe a", "probe b"], 2).await;
    assert_eq!(seen, [true, false, false]);
}

/// A tool-call request for `name` on the mount of a fresh scope.
fn workspace_request(name: &str, path: &str, read_only: bool) -> ToolCallRequest {
    ToolCallRequest {
        run_id: "run-1".to_owned(),
        session_id: None,
        step: 0,
        call: ToolCall {
            id: "c1".to_owned(),
            name: name.to_owned(),
            arguments: json!({"path": path, "text": "a note"}),
        },
        memory_scope: None,
        read_only,
        allowed_tools: None,
        labels: None,
        flow_labels: std::collections::BTreeSet::new(),
        workspace: Some(WorkspaceMount {
            scope: "agent:coder/ro".to_owned(),
            head: None,
            generation: 1,
        }),
        skill: None,
        allowed_effects: None,
        probe_effects: None,
        principal: None,
        authorization_waits: 0,
        rev: None,
        approval: None,
        precondition: None,
        undo_intent: None,
        entry_digest: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_call_that_changes_the_workspace_is_an_error() {
    let runs = Arc::new(AtomicUsize::new(0));
    let harness = AgentHarness::new(ScriptedModel::new(Vec::new()))
        .tool(write_tool(runs.clone()))
        .workspace(memory_store());

    let outcome = harness
        .tool_call(workspace_request("write_file", "notes.txt", true))
        .await
        .unwrap();

    assert_eq!(runs.load(Ordering::SeqCst), 1, "the tool ran");
    assert!(outcome.is_error, "got {}", outcome.content);
    assert!(
        outcome.content.contains("cannot change the workspace"),
        "got {}",
        outcome.content
    );
    assert_eq!(outcome.workspace, None, "no head moves");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_attended_call_that_changes_the_workspace_still_saves() {
    let runs = Arc::new(AtomicUsize::new(0));
    let harness = AgentHarness::new(ScriptedModel::new(Vec::new()))
        .tool(write_tool(runs))
        .workspace(memory_store());

    let outcome = harness
        .tool_call(workspace_request("write_file", "notes.txt", false))
        .await
        .unwrap();

    assert!(!outcome.is_error, "got {}", outcome.content);
    assert!(outcome.workspace.is_some(), "the head moves");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_call_that_only_reads_the_workspace_succeeds() {
    let harness = AgentHarness::new(ScriptedModel::new(Vec::new()))
        .tool(read_tool())
        .workspace(memory_store());

    let outcome = harness
        .tool_call(workspace_request("read_file", "notes.txt", true))
        .await
        .unwrap();

    assert!(!outcome.is_error, "got {}", outcome.content);
    assert_eq!(outcome.workspace, None);
}

/// A workspace over its cap after the tool ran stays a `Tool` error, and
/// the model reads it (issue #3012). The tool may have acted, so it is
/// never a refusal.
#[tokio::test(flavor = "multi_thread")]
async fn a_workspace_cap_still_reaches_the_model() {
    let runs = Arc::new(AtomicUsize::new(0));
    let harness = AgentHarness::new(ScriptedModel::new(Vec::new()))
        .tool(write_tool(runs.clone()))
        .workspace(memory_store().max_bytes(1));

    let outcome = harness
        .tool_call(workspace_request("write_file", "notes.txt", false))
        .await
        .expect("a cap is an outcome, not an activity failure");

    assert_eq!(runs.load(Ordering::SeqCst), 1, "the tool ran");
    assert!(outcome.is_error, "got {}", outcome.content);
    assert!(
        outcome.content.contains("the caps are 1 bytes"),
        "got {}",
        outcome.content
    );
    assert_eq!(outcome.workspace, None, "no head moves");
}

/// Workspace undo in a live op (issue #3043).
///
/// Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
/// rules. A suffix undo of workspace calls is one guarded head move. A
/// token ends when the `retain` of its op runs. A confined sandbox is a
/// Local step, so its undo stays in an open unit while the class clamp
/// holds.
#[cfg(feature = "sandbox")]
mod undo {
    use std::sync::Arc;
    use std::time::Duration;

    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::payload_codec::PayloadCodecs;
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::reversibility::{UNDO_NOTE_HEAD, UndoRequest, undo_signal};
    use autumn_harvest_agent::{
        AgentHarness, AgentId, AgentOp, AgentProfile, AgentState, Approval, ChatRole, ContentPart,
        FnTool, InMemoryWorkspaceBlobs, RevMode, Rule, Tool, ToolRules, WorkspaceBlobs,
        WorkspaceMount, WorkspaceRef, WorkspaceStore, agent_info, sqlite,
    };
    use autumn_harvest_sqlite::{RunState, SqliteRuntime};
    use serde_json::json;

    use super::common::{ScriptedModel, answer, calls, runtime};
    use super::confined::{run_code, sandbox};
    use super::{fresh_db, read, read_tool, say, tool_results};

    /// The name of the compensate activity in a history.
    const COMPENSATE: &str = "agent_tool_compensate";

    /// A `ReadOnly` tool that a person approves. The op waits on it, so a
    /// test can send an undo while the op is live. A rejected call runs
    /// nothing, so the unit stays open.
    fn pause() -> Arc<dyn Tool> {
        Arc::new(FnTool::new(
            "pause",
            "Wait for a person.",
            json!({"type": "object"}),
            |_input| async { Ok(json!("resumed")) },
        ))
    }

    /// A durable agent with the confined sandbox, the read tool and the
    /// pause tool, under a ceiling of `Enforce`. Phase 3 acts only under
    /// `Enforce` (issue #3052).
    fn harness(model: Arc<ScriptedModel>, store: WorkspaceStore) -> AgentHarness {
        harness_with(model, store, AgentProfile::new("coder"))
    }

    /// [`harness`] with the agent profile `profile`.
    fn harness_with(
        model: Arc<ScriptedModel>,
        store: WorkspaceStore,
        profile: AgentProfile,
    ) -> AgentHarness {
        let (tool, _runs) = sandbox();
        let mut profile = profile.workspace();
        profile.reversibility = Some(RevMode::Enforce);
        AgentHarness::new(model)
            .tool(tool)
            .tool(read_tool())
            .tool(pause())
            .policy(Arc::new(ToolRules::new().tool("pause", Rule::Ask)))
            .workspace(store)
            .agent(profile)
            .reversibility_ceiling(RevMode::Enforce)
            .expect("the ceiling is allowed")
    }

    /// Send `text`, and wait until the op waits on the pause. Returns the
    /// approval signal.
    ///
    /// The table of `Enforce` can ask for a sandbox call first. Each such
    /// wait is approved, so the op reaches the pause. Each pause call id
    /// starts with `p`.
    async fn until_paused(rt: &mut SqliteRuntime, agent: &AgentId, text: Option<&str>) -> String {
        if let Some(text) = text {
            sqlite::send(rt, agent, &AgentOp::message(text), None).unwrap();
        }
        loop {
            let signal = match sqlite::drive(rt, agent).await.unwrap() {
                Some(RunState::WaitingSignal(signal)) if signal.starts_with("tool_approval:") => {
                    signal
                }
                other => panic!("the op waits on the pause, got {other:?}"),
            };
            let call = signal.rsplit(':').next().unwrap_or_default();
            if call.starts_with('p') {
                return signal;
            }
            let exec = sqlite::current_run(rt, agent).unwrap().unwrap();
            sqlite::decide(rt, exec, &signal, &Approval::Approve).unwrap();
        }
    }

    /// Send a `tool_undo` of each call of `named`.
    fn send_undo(rt: &mut SqliteRuntime, agent: &AgentId, named: &[(u32, usize, &str)]) {
        let exec = sqlite::current_run(rt, agent).unwrap().unwrap();
        let request = serde_json::to_value(UndoRequest::new().requested_by("ops")).unwrap();
        for (round, position, call_id) in named {
            rt.send_signal(
                exec,
                &undo_signal(*round, *position, call_id),
                request.clone(),
            )
            .unwrap();
        }
    }

    /// Reject the pause behind `signal`.
    fn reject(rt: &mut SqliteRuntime, agent: &AgentId, signal: &str) {
        let exec = sqlite::current_run(rt, agent).unwrap().unwrap();
        let no = Approval::Reject {
            reason: "not now".to_owned(),
        };
        sqlite::decide(rt, exec, signal, &no).unwrap();
    }

    /// Drive the agent until it is idle, and read its state. The table of
    /// `Enforce` can ask for a later call, so each approval wait is
    /// approved.
    async fn idle(rt: &mut SqliteRuntime, agent: &AgentId) -> AgentState {
        while let Some(RunState::WaitingSignal(signal)) = sqlite::drive(rt, agent).await.unwrap() {
            if !signal.starts_with("tool_approval:") {
                break;
            }
            let exec = sqlite::current_run(rt, agent).unwrap().unwrap();
            sqlite::decide(rt, exec, &signal, &Approval::Approve).unwrap();
        }
        sqlite::state(rt, agent).await.unwrap().unwrap()
    }

    /// The text of each undo note in the transcript of `state`.
    fn notes(state: &AgentState) -> Vec<String> {
        state
            .transcript
            .iter()
            .filter(|m| m.role == ChatRole::User)
            .flat_map(|m| &m.content)
            .filter_map(|part| match part {
                ContentPart::Text(text) if text.starts_with(UNDO_NOTE_HEAD) => Some(text.clone()),
                _ => None,
            })
            .collect()
    }

    /// The number of activities named `name` in the history of the agent.
    fn scheduled(rt: &SqliteRuntime, agent: &AgentId, name: &str) -> usize {
        let exec = sqlite::current_run(rt, agent).unwrap().unwrap();
        rt.load_history(exec)
            .unwrap()
            .iter()
            .filter(|event| {
                matches!(event, WorkflowEvent::ActivityScheduled { name: n, .. } if n == name)
            })
            .count()
    }

    /// End the agent, then replay its history strictly. The head move of
    /// an undo is no event, so the drained signal and the recorded results
    /// must rebuild it.
    async fn assert_replays(rt: &mut SqliteRuntime, agent: &AgentId, store: WorkspaceStore) {
        let exec = sqlite::current_run(rt, agent).unwrap().unwrap();
        sqlite::delete(rt, agent, None).unwrap();
        sqlite::drive(rt, agent).await.unwrap();
        let report = WorkflowReplayer::new()
            .register(vec![agent_info()])
            .with_workflow_id(agent.as_str())
            .with_state(harness(ScriptedModel::new(Vec::new()), store))
            .with_execution_id(exec)
            .replay_from_events(rt.load_history(exec).unwrap())
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }

    fn pause_call(id: &str) -> super::common::Reply {
        calls(&[(id, "pause", json!({}))], 1)
    }

    /// The four calls of one round: three sandbox runs, then the pause.
    fn three_and_pause() -> super::common::Reply {
        let code = json!({"runtime": "sh", "code": "true", "outputs": ["out.txt"]});
        calls(
            &[
                ("s1", "run_code", code.clone()),
                ("s2", "run_code", code.clone()),
                ("s3", "run_code", code),
                ("p1", "pause", json!({})),
            ],
            1,
        )
    }

    fn rig(name: &str) -> (AgentId, Arc<InMemoryWorkspaceBlobs>, WorkspaceStore) {
        let agent = AgentId::new("coder", name).unwrap();
        let blobs = Arc::new(InMemoryWorkspaceBlobs::default());
        let store = WorkspaceStore::new(blobs.clone(), PayloadCodecs::default());
        (agent, blobs, store)
    }

    fn head(state: &AgentState) -> WorkspaceRef {
        state.workspace.clone().expect("a head")
    }

    /// Issue #3043, the failing test first. Three sandbox calls run in one
    /// op. An undo of the oldest covers the suffix. The head moves once,
    /// back to the head at the op start, which has an older generation.
    /// No compensate activity runs, and the next call reads the old file.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_suffix_undo_of_three_calls_is_one_head_move() {
        let (_dir, db) = fresh_db();
        let (agent, _blobs, store) = rig("suffix");
        let model = ScriptedModel::new(vec![
            run_code("s0"),
            answer("based", 1),
            three_and_pause(),
            read("r1", "out.txt"),
            answer("undone", 1),
        ]);
        let mut rt = runtime(&db, harness(model, store.clone()));
        let base = head(&say(&mut rt, &agent, "base").await);

        let signal = until_paused(&mut rt, &agent, Some("three")).await;
        send_undo(&mut rt, &agent, &[(1, 0, "s1")]);
        reject(&mut rt, &agent, &signal);
        let state = idle(&mut rt, &agent).await;

        assert_eq!(head(&state), base, "the head is back at the op start");
        let results = tool_results(&state);
        assert!(
            results.last().is_some_and(|r| r.contains("run 1")),
            "the next call reads the op-start head: {results:?}"
        );
        let notes = notes(&state);
        assert_eq!(notes.len(), 1, "{notes:?}");
        let note = &notes[0];
        let newest = note.find("call s3 (round 1, position 2): restored");
        let middle = note.find("call s2 (round 1, position 1): restored");
        let named = note.find("call s1 (round 1, position 0): restored");
        assert!(
            newest.is_some() && newest < middle && middle < named,
            "newest first: {note}"
        );
        assert_eq!(
            scheduled(&rt, &agent, COMPENSATE),
            0,
            "one move, no inverse"
        );
        assert_replays(&mut rt, &agent, store).await;
    }

    /// Issue #3043. An undo of a call that is not the tail never restores
    /// that call alone. Its newer calls go with it in the same move, and
    /// the older call keeps its effect.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_non_tail_undo_never_restores_one_call_alone() {
        let (_dir, db) = fresh_db();
        let (agent, _blobs, store) = rig("tail");
        let model = ScriptedModel::new(vec![
            run_code("s0"),
            answer("based", 1),
            three_and_pause(),
            read("r1", "out.txt"),
            answer("undone", 1),
        ]);
        let mut rt = runtime(&db, harness(model, store));
        let base = head(&say(&mut rt, &agent, "base").await);

        let signal = until_paused(&mut rt, &agent, Some("three")).await;
        send_undo(&mut rt, &agent, &[(1, 1, "s2")]);
        reject(&mut rt, &agent, &signal);
        let state = idle(&mut rt, &agent).await;

        let kept = head(&state);
        assert_ne!(kept, base, "the oldest call keeps its effect");
        assert!(kept.generation > base.generation);
        let results = tool_results(&state);
        assert!(
            results.last().is_some_and(|r| r.contains("run 2")),
            "the head is the post of s1: {results:?}"
        );
        let note = notes(&state).pop().expect("a note");
        assert!(
            note.contains("call s3 (round 1, position 2): restored"),
            "{note}"
        );
        assert!(
            note.contains("call s2 (round 1, position 1): restored"),
            "{note}"
        );
        assert!(!note.contains("call s1"), "{note}");
    }

    /// Issue #3043. The `retain` at the end of an op ends the window of its
    /// workspace tokens. An undo in a later op gets `Expired`, and the head
    /// stays.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_undo_after_the_retain_of_its_op_expires() {
        let (_dir, db) = fresh_db();
        let (agent, _blobs, store) = rig("expired");
        let replay_store = store.clone();
        let model = ScriptedModel::new(vec![
            run_code("s0"),
            answer("based", 1),
            run_code("s1"),
            answer("ran", 1),
            pause_call("p1"),
            read("r1", "out.txt"),
            answer("kept", 1),
        ]);
        let mut rt = runtime(&db, harness(model, store));
        say(&mut rt, &agent, "base").await;
        let ran = head(&say(&mut rt, &agent, "run").await);

        let signal = until_paused(&mut rt, &agent, Some("pause")).await;
        send_undo(&mut rt, &agent, &[(1, 0, "s1")]);
        reject(&mut rt, &agent, &signal);
        let state = idle(&mut rt, &agent).await;

        assert_eq!(head(&state), ran, "the head stays");
        let note = notes(&state).pop().expect("a note");
        assert!(
            note.contains("call s1 (round 1, position 0): expired"),
            "{note}"
        );
        let results = tool_results(&state);
        assert!(
            results.last().is_some_and(|r| r.contains("run 2")),
            "{results:?}"
        );
        assert_eq!(
            state.expired_undos,
            [undo_signal(0, 0, "s0"), undo_signal(1, 0, "s1")],
            "the retain of each op ended its token"
        );
        assert_replays(&mut rt, &agent, replay_store).await;
    }

    /// Issue #3043. A restore moves the head back to the op-start head,
    /// which has an older generation. A stale `retain` of op N-1 and of op
    /// N-2 then runs. Neither deletes the restored head, and the next call
    /// loads it. The model of this case is
    /// `formal/tla/AgentWorkspaceRetention.tla`.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stale_retain_after_a_restore_deletes_nothing_live() {
        let (_dir, db) = fresh_db();
        let (agent, blobs, store) = rig("stale");
        let model = ScriptedModel::new(vec![
            run_code("s0"),
            answer("based", 1),
            run_code("s1"),
            answer("ran", 1),
            three_and_pause(),
            pause_call("p2"),
            read("r1", "out.txt"),
            answer("undone", 1),
            read("r2", "out.txt"),
            answer("still there", 1),
        ]);
        let mut rt = runtime(&db, harness(model, store.clone()));
        let older = head(&say(&mut rt, &agent, "base").await);
        let start = head(&say(&mut rt, &agent, "run").await);

        let first = until_paused(&mut rt, &agent, Some("three")).await;
        send_undo(&mut rt, &agent, &[(2, 0, "s1")]);
        reject(&mut rt, &agent, &first);
        // The undo ran before this turn, so the head is at the op start.
        let second = until_paused(&mut rt, &agent, None).await;
        let scope = WorkspaceMount::agent_scope(agent.as_str());
        store.retain(&scope, &start).await.unwrap();
        store.retain(&scope, &older).await.unwrap();
        assert!(
            blobs.list(&scope).await.unwrap().contains(&start.key()),
            "the restored head survives each stale retain"
        );
        reject(&mut rt, &agent, &second);
        let state = idle(&mut rt, &agent).await;

        assert_eq!(head(&state), start);
        let results = tool_results(&state);
        assert!(
            results.last().is_some_and(|r| r.contains("run 2")),
            "the next call loads the restored head: {results:?}"
        );
        let next = say(&mut rt, &agent, "read").await;
        assert_eq!(head(&next), start);
        assert!(
            tool_results(&next)
                .last()
                .is_some_and(|r| r.contains("run 2")),
            "a later op loads it too"
        );
    }

    /// Issue #3044. A second undo of a restored sandbox call gets
    /// `AlreadyRestored`, and the head stays at the op start.
    ///
    /// No person answers the pauses, so each times out. A fired timer
    /// bounds the replay scan of its approval race. A reject would leave
    /// the timer unfired, and on replay its scan stashes the second undo
    /// early. The report of issue #3044 names that engine defect.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_second_undo_of_a_sandbox_call_is_already_restored() {
        let (_dir, db) = fresh_db();
        let (agent, _blobs, store) = rig("twice");
        let profile = || AgentProfile::new("coder").approval_timeout(Duration::from_secs(1));
        let model = ScriptedModel::new(vec![
            run_code("s0"),
            answer("based", 1),
            run_code("s1"),
            pause_call("p1"),
            pause_call("p2"),
            read("r1", "out.txt"),
            answer("undone", 1),
        ]);
        let mut rt = runtime(&db, harness_with(model, store.clone(), profile()));
        let base = head(&say(&mut rt, &agent, "base").await);

        until_paused(&mut rt, &agent, Some("run")).await;
        for _ in 0..2 {
            send_undo(&mut rt, &agent, &[(1, 0, "s1")]);
            tokio::time::sleep(Duration::from_millis(1_100)).await;
            sqlite::drive(&mut rt, &agent).await.unwrap();
        }
        let state = idle(&mut rt, &agent).await;

        assert_eq!(head(&state), base, "the head is back at the op start");
        let notes = notes(&state);
        assert_eq!(notes.len(), 2, "{notes:?}");
        assert!(
            notes[0].contains("call s1 (round 1, position 0): restored"),
            "{}",
            notes[0]
        );
        assert!(
            notes[1].contains("call s1 (round 1, position 0): already restored"),
            "{}",
            notes[1]
        );
        assert_eq!(scheduled(&rt, &agent, COMPENSATE), 0, "no inverse runs");

        let exec = sqlite::current_run(&rt, &agent).unwrap().unwrap();
        sqlite::delete(&mut rt, &agent, None).unwrap();
        sqlite::drive(&mut rt, &agent).await.unwrap();
        let report = WorkflowReplayer::new()
            .register(vec![agent_info()])
            .with_workflow_id(agent.as_str())
            .with_state(harness_with(
                ScriptedModel::new(Vec::new()),
                store,
                profile(),
            ))
            .with_execution_id(exec)
            .replay_from_events(rt.load_history(exec).unwrap())
            .await;
        assert!(
            matches!(report.status, ReplayStatus::ReplaySucceeded),
            "{report}"
        );
    }
}
