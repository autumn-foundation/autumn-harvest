//! Each compiled-in tool refuses an argument error with
//! [`ErrorKind::Refused`] (issue #3012).
//!
//! A refused call is a call that did not act. Phase 2 of epic #2972 reads
//! `Refused` from a compiled-in tool as `NoEffect`, so the refusal never
//! gates its tool. Section 5.2 of `docs/design/DESIGN-2972-2-unknown-outcome.md`
//! holds the rule.

use std::sync::Arc;

use serde_json::{Value, json};

use crate::error::{AgentError, ErrorKind};
use crate::followup;
use crate::harness::WorkflowTool;
use crate::memory::{InMemoryMemoryStore, MemoryScope, MemoryTool};
use crate::message::{RunId, SessionId};
use crate::model::BoxFuture;
use crate::skill::SkillTool;
use crate::swarm::{
    BOARD_TOOL, CLAIM_TOOL, Files, InMemorySwarmStore, NewItem, POST_TOOL, RELEASE_TOOL,
    RENEW_TOOL, SUBMIT_TOOL, Score, Swarm, SwarmId, SwarmJudge, SwarmTools,
};
use crate::tool::{Tool, ToolContext};
use crate::workspace::{InMemoryWorkspaceBlobs, Workspace, WorkspaceHandle, WorkspaceStore};

/// One row of the table: a tool, an input and a context.
struct Row {
    what: &'static str,
    tool: Arc<dyn Tool>,
    input: Value,
    ctx: ToolContext,
}

/// The context of a call with no session and no workspace.
fn bare() -> ToolContext {
    ToolContext::new(RunId::new("run-1"), "c1")
}

/// The context of a swarm member, with a workspace when `workspace` is set.
fn member(workspace: bool) -> ToolContext {
    ToolContext {
        session_id: Some(SessionId::new("coder/c1")),
        workspace: workspace.then(|| WorkspaceHandle::new(Workspace::default())),
        ..bare()
    }
}

/// A judge that gives every file set the same score.
#[derive(Debug)]
struct FlatJudge;

impl SwarmJudge for FlatJudge {
    fn score<'a>(
        &'a self,
        _swarm: &'a SwarmId,
        _files: &'a Files,
    ) -> BoxFuture<'a, Result<Score, AgentError>> {
        Box::pin(std::future::ready(Ok(Score::new(0))))
    }
}

/// The tools of a swarm that holds the item `one`. A `seeded` swarm has a
/// main head.
async fn swarm_tools(seeded: bool) -> Vec<Arc<dyn Tool>> {
    let workspaces = Arc::new(WorkspaceStore::new(
        Arc::new(InMemoryWorkspaceBlobs::default()),
        autumn_harvest::payload_codec::PayloadCodecs::default(),
    ));
    let swarm = Swarm::new(
        SwarmId::new("pybot").expect("a valid swarm name"),
        Arc::new(InMemorySwarmStore::new()),
        workspaces,
        Arc::new(FlatJudge),
    );
    if seeded {
        swarm.seed(&Files::new()).await.expect("the seed");
    }
    swarm
        .add_item(
            &NewItem::new("one", "answers", "fix one", "make it good"),
            "ops",
        )
        .await
        .expect("the item");
    SwarmTools::new(Arc::new(swarm)).tools()
}

fn named(tools: &[Arc<dyn Tool>], name: &str) -> Arc<dyn Tool> {
    tools
        .iter()
        .find(|tool| tool.name() == name)
        .cloned()
        .expect("the swarm tool")
}

fn memory_tool() -> Arc<dyn Tool> {
    Arc::new(MemoryTool::new(
        Arc::new(InMemoryMemoryStore::new()),
        MemoryScope::new("agent:refused/a"),
    ))
}

fn memory_rows() -> Vec<Row> {
    let row = |what, input| Row {
        what,
        tool: memory_tool(),
        input,
        ctx: bare(),
    };
    vec![
        row("memory: not an edit", json!({"action": "shout"})),
        row(
            "memory: an empty entry",
            json!({"action": "add", "block": "memory", "text": "  "}),
        ),
        row(
            "memory: an unknown block",
            json!({"action": "add", "block": "nope", "text": "tea"}),
        ),
        row(
            "memory: no entry matches",
            json!({"action": "remove", "block": "memory", "old": "tea"}),
        ),
        row(
            "memory: no old text",
            json!({"action": "replace", "block": "memory", "old": " ", "text": "tea"}),
        ),
        row(
            "memory: the block is full",
            json!({"action": "add", "block": "memory", "text": "x".repeat(100_000)}),
        ),
    ]
}

fn stand_in_rows() -> Vec<Row> {
    vec![
        Row {
            what: "load_skill: the stand-in never runs",
            tool: Arc::new(SkillTool),
            input: json!({"name": "triage"}),
            ctx: bare(),
        },
        Row {
            what: "a workflow-run stand-in never runs",
            tool: Arc::new(WorkflowTool(followup::definition())),
            input: json!({}),
            ctx: bare(),
        },
    ]
}

async fn swarm_rows() -> Vec<Row> {
    let tools = swarm_tools(true).await;
    let unseeded = swarm_tools(false).await;
    let row = |what, tools: &[Arc<dyn Tool>], name, input, ctx| Row {
        what,
        tool: named(tools, name),
        input,
        ctx,
    };
    vec![
        row(
            "swarm_board: no session",
            &tools,
            BOARD_TOOL,
            json!({}),
            bare(),
        ),
        row(
            "swarm_post: no text",
            &tools,
            POST_TOOL,
            json!({"channel": "general"}),
            member(false),
        ),
        row(
            "swarm_claim: no workspace",
            &tools,
            CLAIM_TOOL,
            json!({"item": "one"}),
            member(false),
        ),
        row(
            "swarm_claim: no such item",
            &tools,
            CLAIM_TOOL,
            json!({"item": "two"}),
            member(true),
        ),
        row(
            "swarm_claim: no main",
            &unseeded,
            CLAIM_TOOL,
            json!({"item": "one"}),
            member(true),
        ),
        row(
            "swarm_renew: no epoch",
            &tools,
            RENEW_TOOL,
            json!({"item": "one"}),
            member(false),
        ),
        row(
            "swarm_release: no such item",
            &tools,
            RELEASE_TOOL,
            json!({"item": "two", "epoch": 1}),
            member(false),
        ),
        row(
            "swarm_submit: no item",
            &tools,
            SUBMIT_TOOL,
            json!({"epoch": 1}),
            member(true),
        ),
    ]
}

#[cfg(feature = "sandbox")]
fn sandbox_rows() -> Vec<Row> {
    use autumn_harvest::sandbox::runtime::BoxFuture as SandboxFuture;
    use autumn_harvest::sandbox::{
        IsolationLevel, SandboxBackend, SandboxError, SandboxJob, SandboxOutcome, SandboxPolicy,
        SandboxRuntime,
    };
    use tokio_util::sync::CancellationToken;

    /// A backend that the refused calls never reach.
    struct Unreached;

    impl SandboxBackend for Unreached {
        fn isolation(&self) -> IsolationLevel {
            IsolationLevel::MicroVm
        }

        fn execute(
            &self,
            _job: SandboxJob,
            _cancel: CancellationToken,
        ) -> SandboxFuture<'_, Result<SandboxOutcome, SandboxError>> {
            Box::pin(std::future::ready(Err(SandboxError::Unavailable(
                "a refused call never reaches the backend".into(),
            ))))
        }
    }

    let runtime = SandboxRuntime::new(Arc::new(Unreached), SandboxPolicy::default())
        .expect("the sandbox runtime");
    vec![Row {
        what: "run_code: an unknown field",
        tool: Arc::new(crate::sandbox::SandboxTool::new(Arc::new(runtime))),
        input: json!({"runtime": "sh", "unknown": 1}),
        ctx: bare(),
    }]
}

#[cfg(not(feature = "sandbox"))]
const fn sandbox_rows() -> Vec<Row> {
    Vec::new()
}

#[tokio::test]
async fn each_compiled_in_tool_refuses_invalid_arguments() {
    let mut rows = memory_rows();
    rows.extend(stand_in_rows());
    rows.extend(swarm_rows().await);
    rows.extend(sandbox_rows());
    for row in rows {
        let err = row
            .tool
            .execute(row.input, &row.ctx)
            .await
            .expect_err(row.what);
        assert_eq!(err.kind(), ErrorKind::Refused, "{}: {err}", row.what);
        assert!(!err.message().is_empty(), "{}", row.what);
    }
}

#[tokio::test]
async fn a_refused_memory_edit_changes_nothing() {
    let store = Arc::new(InMemoryMemoryStore::new());
    let scope = MemoryScope::new("agent:refused/b");
    let tool = MemoryTool::new(store.clone(), scope.clone());
    let add = json!({"action": "add", "block": "memory", "text": "tea"});
    tool.execute(add, &bare()).await.expect("the add");
    let before = crate::memory::MemoryStore::load(store.as_ref(), &scope)
        .await
        .expect("the blocks");
    let ctx = ToolContext::new(RunId::new("run-1"), "c2");
    let remove = json!({"action": "remove", "block": "memory", "old": "milk"});
    let err = tool.execute(remove, &ctx).await.expect_err("no match");
    assert_eq!(err.kind(), ErrorKind::Refused);
    let after = crate::memory::MemoryStore::load(store.as_ref(), &scope)
        .await
        .expect("the blocks");
    assert_eq!(after, before);
}
