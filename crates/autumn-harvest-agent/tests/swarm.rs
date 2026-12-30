//! Swarm mode end to end (issue #2814).
//!
//! The first tests call the swarm tools with a hand-made `ToolContext`. The
//! last test drives two durable agents on one `SQLite` runtime. They share a
//! board, claim items, write files, and submit to the merge gate.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
// This target uses the judge and the file helper of the suite only.
#[allow(dead_code)]
mod swarm_store_suite;

use std::path::PathBuf;
use std::sync::Arc;

use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_harvest_agent::swarm::{
    BOARD_TOOL, CLAIM_TOOL, ClaimOutcome, ClaimRefusal, CommitOutcome, InMemorySwarmStore,
    ItemQuery, ItemRow, MainRow, MergeCommit, MergeRow, NewItem, NewPost, POST_TOOL, PostRow,
    RELEASE_TOOL, RENEW_TOOL, STALE_BASE, SUBMIT_TOOL, SqliteSwarmStore, Swarm, SwarmError,
    SwarmId, SwarmPolicy, SwarmStore, SwarmTools,
};
use autumn_harvest_agent::{
    AgentHarness, AgentId, AgentOp, AgentProfile, AgentState, BoxFuture, ChatRole, ContentPart,
    FnTool, InMemoryWorkspaceBlobs, RunId, SessionId, Tool, ToolContext, ToolEffect, Workspace,
    WorkspaceHandle, WorkspaceStore, sqlite,
};
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use common::{ScriptedModel, answer, calls, runtime};
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};
use swarm_store_suite::{CountJudge, files};

/// A swarm on `store` with `policy`, seeded with two plain files.
async fn swarm(policy: SwarmPolicy) -> Arc<Swarm> {
    let workspaces = Arc::new(WorkspaceStore::new(
        Arc::new(InMemoryWorkspaceBlobs::default()),
        PayloadCodecs::default(),
    ));
    let swarm = Swarm::new(
        SwarmId::new("pybot").unwrap(),
        Arc::new(InMemorySwarmStore::new()),
        workspaces,
        Arc::new(CountJudge::default()),
    )
    .with_policy(policy);
    swarm
        .seed(&files(&[("a.txt", "plain"), ("b.txt", "plain")]))
        .await
        .unwrap();
    for id in ["one", "two"] {
        swarm
            .add_item(
                &NewItem::new(id, "answers", format!("fix {id}"), "make it good"),
                "ops",
            )
            .await
            .unwrap();
    }
    Arc::new(swarm)
}

fn tool(tools: &SwarmTools, name: &str) -> Arc<dyn Tool> {
    tools
        .tools()
        .into_iter()
        .find(|tool| tool.name() == name)
        .unwrap()
}

fn ctx(member: Option<&str>, call: &str, workspace: Option<&WorkspaceHandle>) -> ToolContext {
    ToolContext {
        session_id: member.map(SessionId::new),
        workspace: workspace.cloned(),
        ..ToolContext::new(RunId::new("run-1"), call)
    }
}

#[tokio::test]
async fn the_tools_have_names_effects_and_schemas() {
    let tools = SwarmTools::new(swarm(SwarmPolicy::default()).await);
    let names: Vec<String> = tools.tools().iter().map(|t| t.name().to_owned()).collect();
    assert_eq!(
        names,
        [
            BOARD_TOOL,
            POST_TOOL,
            CLAIM_TOOL,
            RENEW_TOOL,
            RELEASE_TOOL,
            SUBMIT_TOOL
        ]
    );
    for tool in tools.tools() {
        let expected = if tool.name() == BOARD_TOOL {
            ToolEffect::ReadOnly
        } else {
            ToolEffect::Write
        };
        assert_eq!(tool.effect(), expected, "{}", tool.name());
        assert_eq!(
            tool.uses_workspace(),
            [CLAIM_TOOL, SUBMIT_TOOL].contains(&tool.name()),
            "{}",
            tool.name()
        );
        assert_eq!(tool.input_schema()["type"], "object");
        assert_ne!(tool.description(), "");
    }
}

#[tokio::test]
async fn a_call_needs_a_session_and_a_workspace() {
    let tools = SwarmTools::new(swarm(SwarmPolicy::default()).await);
    let board = tool(&tools, BOARD_TOOL);
    let err = board
        .execute(json!({}), &ctx(None, "c1", None))
        .await
        .unwrap_err();
    assert!(err.message().contains("need a session"), "{err}");
    let claim = tool(&tools, CLAIM_TOOL);
    let err = claim
        .execute(json!({"item": "one"}), &ctx(Some("coder/c1"), "c2", None))
        .await
        .unwrap_err();
    assert!(err.message().contains("need a workspace"), "{err}");
    let err = claim
        .execute(json!({}), &ctx(Some("coder/c1"), "c3", None))
        .await
        .unwrap_err();
    assert!(err.message().contains("\"item\""), "{err}");
}

#[tokio::test]
async fn the_tools_run_a_claim_to_a_merge_and_hide_the_scores() {
    let shared = swarm(SwarmPolicy::default()).await;
    let tools = SwarmTools::new(shared.clone());
    let handle = WorkspaceHandle::new(Workspace::default());
    let me = Some("coder/c1");
    let claimed = tool(&tools, CLAIM_TOOL)
        .execute(json!({"item": "one"}), &ctx(me, "k1", Some(&handle)))
        .await
        .unwrap();
    assert_eq!(claimed["verdict"], "claimed");
    assert_eq!(claimed["item"]["epoch"], 1);
    assert_eq!(claimed["item"]["body"], "make it good");
    assert_eq!(
        handle
            .with(|ws| ws.read_text("a.txt").map(str::to_owned))
            .as_deref(),
        Some("plain")
    );
    let board = tool(&tools, BOARD_TOOL)
        .execute(json!({"mine": true, "item": "one"}), &ctx(me, "k2", None))
        .await
        .unwrap();
    assert_eq!(board["items"].as_array().unwrap().len(), 1);
    assert_eq!(board["items"][0]["yours"], true);
    assert_eq!(board["item"]["body"], "make it good");
    assert_eq!(board["main"]["version"], 1);
    let renewed = tool(&tools, RENEW_TOOL)
        .execute(json!({"item": "one", "epoch": 1}), &ctx(me, "k3", None))
        .await
        .unwrap();
    assert_eq!(renewed["verdict"], "renewed");
    let stale = tool(&tools, RENEW_TOOL)
        .execute(json!({"item": "one", "epoch": 0}), &ctx(me, "k4", None))
        .await
        .unwrap();
    assert_eq!(stale["verdict"], "stale_epoch");
    handle.with(|ws| ws.write("a.txt", "good")).unwrap();
    let submit = tool(&tools, SUBMIT_TOOL);
    let call = ctx(me, "k5", Some(&handle));
    let merged = submit
        .execute(json!({"item": "one", "epoch": 1}), &call)
        .await
        .unwrap();
    assert_eq!(merged["verdict"], "merged");
    assert_eq!(merged["main_version"], 2);
    assert!(
        merged.get("score").is_none(),
        "the scores stay hidden: {merged}"
    );
    let again = submit
        .execute(json!({"item": "one", "epoch": 1}), &call)
        .await
        .unwrap();
    assert_eq!(again, merged, "a call that runs again returns its verdict");
    assert_eq!(shared.main().await.unwrap().unwrap().version, 2);
    assert_eq!(shared.merges(0, 10).await.unwrap().len(), 1);
    let released = tool(&tools, RELEASE_TOOL)
        .execute(json!({"item": "one", "epoch": 1}), &ctx(me, "k6", None))
        .await
        .unwrap();
    assert_eq!(released["verdict"], "not_claimed");
    let posted = tool(&tools, POST_TOOL)
        .execute(
            json!({"channel": "general", "text": "one is in"}),
            &ctx(me, "k7", None),
        )
        .await
        .unwrap();
    assert_eq!(posted["seq"], 1);
}

#[tokio::test]
async fn an_operator_can_reveal_the_scores() {
    let shared = swarm(SwarmPolicy {
        reveal_scores: true,
        ..SwarmPolicy::default()
    })
    .await;
    let tools = SwarmTools::new(shared);
    let handle = WorkspaceHandle::new(Workspace::default());
    let me = Some("coder/c1");
    tool(&tools, CLAIM_TOOL)
        .execute(json!({"item": "one"}), &ctx(me, "k1", Some(&handle)))
        .await
        .unwrap();
    let rejected = tool(&tools, SUBMIT_TOOL)
        .execute(
            json!({"item": "one", "epoch": 1}),
            &ctx(me, "k2", Some(&handle)),
        )
        .await
        .unwrap();
    assert_eq!(rejected["verdict"], "rejected");
    assert_eq!(
        (rejected["score"].clone(), rejected["main_score"].clone()),
        (json!(0), json!(0))
    );
}

/// Issue #2917: a member that follows the conflict hint merges. The hint
/// says to claim again. The claim checks out the current main, so the
/// change, made again on it, merges.
#[tokio::test]
async fn the_conflict_hint_leads_to_a_merge() {
    let shared = swarm(SwarmPolicy::default()).await;
    let tools = SwarmTools::new(shared.clone());
    let (ada, bob) = (Some("coder/ada"), Some("coder/bob"));
    let (wa, wb) = (
        WorkspaceHandle::new(Workspace::default()),
        WorkspaceHandle::new(Workspace::default()),
    );
    let claim = tool(&tools, CLAIM_TOOL);
    let submit = tool(&tools, SUBMIT_TOOL);
    assert!(
        claim
            .description()
            .contains("keeps your epoch, checks out the current main again"),
        "{}",
        claim.description()
    );
    let first = claim
        .execute(json!({"item": "one"}), &ctx(ada, "h1", Some(&wa)))
        .await
        .unwrap();
    let epoch = first["item"]["epoch"].as_u64().unwrap();
    claim
        .execute(json!({"item": "two"}), &ctx(bob, "h2", Some(&wb)))
        .await
        .unwrap();
    wb.with(|ws| ws.write("a.txt", "good bob")).unwrap();
    let merged = submit
        .execute(
            json!({"item": "two", "epoch": 1}),
            &ctx(bob, "h3", Some(&wb)),
        )
        .await
        .unwrap();
    assert_eq!(merged["verdict"], "merged");
    wa.with(|ws| ws.write("a.txt", "good ada")).unwrap();
    let conflict = submit
        .execute(
            json!({"item": "one", "epoch": epoch}),
            &ctx(ada, "h4", Some(&wa)),
        )
        .await
        .unwrap();
    assert_eq!(conflict["verdict"], "conflict");
    assert_eq!(conflict["detail"], "a.txt");
    let hint = conflict["hint"].as_str().unwrap();
    assert!(
        hint.contains("claim the item again") && hint.contains("current main"),
        "the hint names the recovery: {hint}"
    );
    let kept = claim
        .execute(json!({"item": "one"}), &ctx(ada, "h5", Some(&wa)))
        .await
        .unwrap();
    assert_eq!(kept["verdict"], "kept");
    assert_eq!(kept["item"]["epoch"], epoch, "the claim keeps its epoch");
    assert_eq!(
        kept["item"]["base_version"], 2,
        "the base is the current main"
    );
    assert_eq!(
        wa.with(|ws| ws.read_text("a.txt").map(str::to_owned))
            .as_deref(),
        Some("good bob"),
        "the workspace holds the current main"
    );
    let blank = WorkspaceHandle::new(Workspace::default());
    let stale = submit
        .execute(
            json!({"item": "one", "epoch": epoch}),
            &ctx(ada, "h5b", Some(&blank)),
        )
        .await
        .unwrap();
    assert_eq!(
        (stale["verdict"].as_str(), stale["detail"].as_str()),
        (Some("fenced"), Some(STALE_BASE))
    );
    assert!(
        stale["hint"]
            .as_str()
            .unwrap()
            .contains("claim the item again"),
        "{stale}"
    );
    wa.with(|ws| {
        ws.write("a.txt", "good bob, good ada").unwrap();
        ws.write("b.txt", "good").unwrap();
    });
    let done = submit
        .execute(
            json!({"item": "one", "epoch": epoch}),
            &ctx(ada, "h6", Some(&wa)),
        )
        .await
        .unwrap();
    assert_eq!(done["verdict"], "merged", "{done}");
    assert_eq!(done["main_version"], 3);
    assert_eq!(shared.main().await.unwrap().unwrap().version, 3);
}

/// Issue #2918: a board read refuses a malformed cursor or filter. A
/// silent default sent every post again to a member that passed its cursor
/// as a string.
#[tokio::test]
async fn the_board_refuses_a_malformed_field() {
    let tools = SwarmTools::new(swarm(SwarmPolicy::default()).await);
    let board = tool(&tools, BOARD_TOOL);
    let me = Some("coder/c1");
    for (field, value) in [
        ("after_post", json!(-1)),
        ("after_post", json!("2")),
        ("after_post", json!(1.5)),
        ("limit", json!("10")),
        ("limit", json!(-1)),
        ("mine", json!("true")),
        ("status", json!("weird")),
        ("status", json!(1)),
        ("lane", json!(1)),
        ("after_item", json!(["one"])),
        ("item", json!(1)),
        ("channel", json!(false)),
    ] {
        let err = board
            .execute(json!({ field: value.clone() }), &ctx(me, "m1", None))
            .await
            .expect_err(&format!("{field}: {value} is refused"));
        assert!(
            err.message().contains(&format!("{field:?}")),
            "{field}: {value} gives {err}"
        );
    }
    let err = board
        .execute(json!({"status": "weird"}), &ctx(me, "m2", None))
        .await
        .unwrap_err();
    for status in ["open", "claimed", "merged", "dropped"] {
        assert!(
            err.message().contains(status),
            "the error names {status}: {err}"
        );
    }
}

/// Issue #2918: the strict board read keeps each valid input. A null field
/// counts as a missing one, and a `limit` of 0 counts as 1. A cursor past
/// the last post comes back as it went in.
#[tokio::test]
async fn the_board_keeps_each_valid_field() {
    let shared = swarm(SwarmPolicy::default()).await;
    let tools = SwarmTools::new(shared.clone());
    for n in 1..=3 {
        shared
            .post(
                "coder/c1",
                "general",
                &format!("post {n}"),
                &format!("p{n}"),
            )
            .await
            .unwrap();
    }
    let board = tool(&tools, BOARD_TOOL);
    let read = async |input: Value| {
        let out = board
            .execute(input, &ctx(Some("coder/c1"), "v1", None))
            .await
            .unwrap();
        (
            out["items"].as_array().unwrap().len(),
            out["posts"].as_array().unwrap().len(),
            out["next_post"].as_u64().unwrap(),
        )
    };
    let nulls = json!({
        "lane": null, "status": null, "mine": null, "after_item": null,
        "item": null, "channel": null, "after_post": null, "limit": null,
    });
    assert_eq!(read(json!({})).await, (2, 3, 3));
    assert_eq!(read(nulls).await, (2, 3, 3));
    assert_eq!(read(json!({"after_post": 2})).await, (2, 1, 3));
    assert_eq!(read(json!({"after_post": 9})).await, (2, 0, 9));
    assert_eq!(read(json!({"limit": 0})).await, (1, 1, 1));
    assert_eq!(read(json!({"limit": u64::MAX})).await, (2, 3, 3));
    for (status, items) in [("open", 2), ("claimed", 0), ("merged", 0), ("dropped", 0)] {
        assert_eq!(read(json!({"status": status})).await, (items, 3, 3));
    }
}

/// Issue #2918: `stale_epoch` covers every epoch that is not the current
/// one, a future one included. Its hint sends the holder to the board, and
/// the board gives the epoch that passes the fence.
#[tokio::test]
async fn a_wrong_epoch_hint_leads_to_the_current_epoch() {
    let tools = SwarmTools::new(swarm(SwarmPolicy::default()).await);
    let handle = WorkspaceHandle::new(Workspace::default());
    let me = Some("coder/c1");
    tool(&tools, CLAIM_TOOL)
        .execute(json!({"item": "one"}), &ctx(me, "e1", Some(&handle)))
        .await
        .unwrap();
    for (n, epoch) in [0, 2, u64::MAX].into_iter().enumerate() {
        for name in [RENEW_TOOL, RELEASE_TOOL, SUBMIT_TOOL] {
            let refused = tool(&tools, name)
                .execute(
                    json!({"item": "one", "epoch": epoch}),
                    &ctx(me, &format!("e2-{n}-{name}"), Some(&handle)),
                )
                .await
                .unwrap();
            let refusal = if name == SUBMIT_TOOL {
                assert_eq!(refused["verdict"], "fenced");
                &refused["detail"]
            } else {
                &refused["verdict"]
            };
            assert_eq!(refusal, "stale_epoch", "{name} at {epoch}");
            let hint = refused["hint"].as_str().unwrap_or_default();
            assert!(hint.contains(BOARD_TOOL), "{name} at {epoch}: {refused}");
        }
    }
    let board = tool(&tools, BOARD_TOOL)
        .execute(json!({"mine": true}), &ctx(me, "e3", None))
        .await
        .unwrap();
    let renewed = tool(&tools, RENEW_TOOL)
        .execute(
            json!({"item": "one", "epoch": board["items"][0]["epoch"]}),
            &ctx(me, "e4", None),
        )
        .await
        .unwrap();
    assert_eq!(renewed["verdict"], "renewed");
    let other = tool(&tools, RENEW_TOOL)
        .execute(
            json!({"item": "one", "epoch": 1}),
            &ctx(Some("coder/c2"), "e5", None),
        )
        .await
        .unwrap();
    assert_eq!(other, json!({"verdict": "not_holder"}));
}

fn fresh_db() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let path = dir.path().join("agent.db");
    (dir, path)
}

/// `write_file`: write `text` at `path` in the workspace.
fn write_tool() -> Arc<dyn Tool> {
    FnTool::with_context(
        "write_file",
        "Write a file in the workspace.",
        json!({"type": "object"}),
        |input, ctx| async move {
            let path = input["path"].as_str().unwrap_or_default().to_owned();
            let text = input["text"].as_str().unwrap_or_default().to_owned();
            let workspace = ctx.workspace.expect("the tool uses the workspace");
            workspace.with(|files| files.write(&path, text))?;
            Ok(json!({"written": path}))
        },
    )
    .effect(ToolEffect::Internal)
    .uses_workspace()
    .shared()
}

async fn drive(rt: &mut SqliteRuntime, agent: &AgentId) {
    let mut at = Timestamp::now();
    for _ in 0..4 {
        let mut exec = sqlite::current_run(rt, agent).unwrap().unwrap();
        while let RunState::ContinuedAsNew(next) =
            rt.run_until_blocked_as_of(exec, at).await.unwrap()
        {
            exec = next;
        }
        at += SignedDuration::from_mins(5);
    }
}

async fn say(rt: &mut SqliteRuntime, agent: &AgentId, text: &str) -> AgentState {
    sqlite::send(rt, agent, &AgentOp::message(text), None).unwrap();
    drive(rt, agent).await;
    sqlite::state(rt, agent)
        .await
        .unwrap()
        .expect("the agent runs")
}

/// The JSON of each tool result in the transcript, in order.
fn results(state: &AgentState) -> Vec<Value> {
    state
        .transcript
        .iter()
        .filter(|m| m.role == ChatRole::Tool)
        .flat_map(|m| &m.content)
        .filter_map(|part| match part {
            ContentPart::ToolResult { content, .. } => serde_json::from_str(content).ok(),
            _ => None,
        })
        .collect()
}

fn one(id: &str, name: &str, input: Value) -> common::Reply {
    calls(&[(id, name, input)], 1)
}

/// A swarm on a `SQLite` file in `dir`, seeded with two plain files and two
/// items, and the workspace blobs that its agents share.
async fn sqlite_swarm(dir: &tempfile::TempDir) -> (Arc<Swarm>, Arc<InMemoryWorkspaceBlobs>) {
    let blobs = Arc::new(InMemoryWorkspaceBlobs::default());
    let workspaces = Arc::new(WorkspaceStore::new(blobs.clone(), PayloadCodecs::default()));
    let store = Arc::new(SqliteSwarmStore::open(dir.path().join("swarm.db")).unwrap());
    let policy = SwarmPolicy {
        root: "repo".to_owned(),
        ..SwarmPolicy::default()
    };
    let shared = Arc::new(
        Swarm::new(
            SwarmId::new("pybot").unwrap(),
            store,
            workspaces,
            Arc::new(CountJudge::default()),
        )
        .with_policy(policy),
    );
    shared
        .seed(&files(&[("a.txt", "plain"), ("b.txt", "plain")]))
        .await
        .unwrap();
    for id in ["one", "two"] {
        shared
            .add_item(
                &NewItem::new(id, "answers", format!("fix {id}"), "make it good"),
                "ops",
            )
            .await
            .unwrap();
    }
    (shared, blobs)
}

#[tokio::test(flavor = "multi_thread")]
async fn two_durable_agents_share_a_board_and_the_gate() {
    let (dir, db) = fresh_db();
    let (shared, blobs) = sqlite_swarm(&dir).await;
    let model = ScriptedModel::new(vec![
        one("b1", BOARD_TOOL, json!({})),
        one("c1", CLAIM_TOOL, json!({"item": "one"})),
        one(
            "w1",
            "write_file",
            json!({"path": "repo/a.txt", "text": "good"}),
        ),
        one("s1", SUBMIT_TOOL, json!({"item": "one", "epoch": 1})),
        answer("merged one", 1),
        one("c2", CLAIM_TOOL, json!({"item": "one"})),
        one("c3", CLAIM_TOOL, json!({"item": "two"})),
        one(
            "w2",
            "write_file",
            json!({"path": "repo/b.txt", "text": "meh"}),
        ),
        one("s2", SUBMIT_TOOL, json!({"item": "two", "epoch": 1})),
        one(
            "p1",
            POST_TOOL,
            json!({"channel": "answers", "text": "two needs work"}),
        ),
        answer("two was rejected", 1),
    ]);
    let harness = AgentHarness::new(model)
        .tools(SwarmTools::new(shared.clone()).tools())
        .tool(write_tool())
        .workspace(WorkspaceStore::new(blobs, PayloadCodecs::default()))
        .agent(AgentProfile::new("coder").workspace());
    let mut rt = runtime(&db, harness);
    let ada = AgentId::new("coder", "ada").unwrap();
    let bob = AgentId::new("coder", "bob").unwrap();

    let first = say(&mut rt, &ada, "work on the board").await;
    let seen = results(&first);
    assert_eq!(seen[0]["you"], "coder/ada");
    assert_eq!(seen[0]["items"].as_array().unwrap().len(), 2);
    assert_eq!(seen[1]["verdict"], "claimed");
    assert_eq!(seen[3]["verdict"], "merged", "{seen:?}");
    assert!(seen[3].get("score").is_none());
    let (main, main_files) = shared.main_files().await.unwrap();
    assert_eq!(
        (main.version, main.author.as_deref()),
        (2, Some("coder/ada"))
    );
    assert_eq!(main_files, files(&[("a.txt", "good"), ("b.txt", "plain")]));

    let second = say(&mut rt, &bob, "work on the board").await;
    let seen = results(&second);
    assert_eq!(seen[0]["verdict"], "closed");
    assert_eq!(seen[1]["verdict"], "claimed");
    assert_eq!(
        seen[1]["item"]["base_version"], 2,
        "bob checks out the new main"
    );
    assert_eq!(seen[3]["verdict"], "rejected", "{seen:?}");
    assert!(seen[3]["hint"].as_str().unwrap().contains("still hold"));
    assert_eq!(seen[4]["seq"], 1);

    assert_eq!(shared.main().await.unwrap().unwrap().version, 2);
    let two = shared.item("two").await.unwrap().unwrap();
    assert_eq!(
        (two.status.as_str(), two.holder.as_deref()),
        ("claimed", Some("coder/bob"))
    );
    let log = shared.merges(0, 10).await.unwrap();
    let verdicts: Vec<(&str, &str)> = log
        .iter()
        .map(|row| (row.holder.as_str(), row.verdict.as_str()))
        .collect();
    assert_eq!(
        verdicts,
        [("coder/ada", "merged"), ("coder/bob", "rejected")]
    );
    let posts = shared.posts(Some("answers"), 0, 10).await.unwrap();
    assert_eq!(posts[0].author, "coder/bob");
}

/// A store that lands a second take by the same member after the count of
/// a claim, as a concurrent claim would. With `rebase` set, the first commit
/// of item `one` lands a keep first, as a concurrent re-claim would.
#[derive(Debug, Default)]
struct RacingStore {
    inner: InMemorySwarmStore,
    raced: std::sync::atomic::AtomicBool,
    rebase: std::sync::atomic::AtomicBool,
}

impl SwarmStore for RacingStore {
    fn seed_main<'a>(
        &'a self,
        s: &'a str,
        m: &'a MainRow,
    ) -> BoxFuture<'a, Result<bool, SwarmError>> {
        self.inner.seed_main(s, m)
    }

    fn main<'a>(&'a self, s: &'a str) -> BoxFuture<'a, Result<Option<MainRow>, SwarmError>> {
        self.inner.main(s)
    }

    fn insert_item<'a>(
        &'a self,
        s: &'a str,
        r: &'a ItemRow,
    ) -> BoxFuture<'a, Result<bool, SwarmError>> {
        self.inner.insert_item(s, r)
    }

    fn item<'a>(
        &'a self,
        s: &'a str,
        i: &'a str,
    ) -> BoxFuture<'a, Result<Option<ItemRow>, SwarmError>> {
        self.inner.item(s, i)
    }

    fn items<'a>(
        &'a self,
        s: &'a str,
        q: ItemQuery<'a>,
    ) -> BoxFuture<'a, Result<Vec<ItemRow>, SwarmError>> {
        self.inner.items(s, q)
    }

    fn count_held<'a>(
        &'a self,
        s: &'a str,
        holder: &'a str,
    ) -> BoxFuture<'a, Result<u64, SwarmError>> {
        Box::pin(async move {
            let held = self.inner.count_held(s, holder).await?;
            if !self.raced.swap(true, std::sync::atomic::Ordering::SeqCst) {
                let row = self.inner.item(s, "two").await?.unwrap();
                let taken = ItemRow {
                    status: "claimed".to_owned(),
                    holder: Some(holder.to_owned()),
                    epoch: 1,
                    lease_until_ms: i64::MAX,
                    ..row.clone()
                };
                assert!(self.inner.swap_item(s, row.rev, &taken).await?);
            }
            Ok(held)
        })
    }

    fn swap_item<'a>(
        &'a self,
        s: &'a str,
        rev: u64,
        n: &'a ItemRow,
    ) -> BoxFuture<'a, Result<bool, SwarmError>> {
        self.inner.swap_item(s, rev, n)
    }

    fn append_post<'a>(
        &'a self,
        s: &'a str,
        p: NewPost<'a>,
    ) -> BoxFuture<'a, Result<PostRow, SwarmError>> {
        self.inner.append_post(s, p)
    }

    fn posts<'a>(
        &'a self,
        s: &'a str,
        channel: Option<&'a str>,
        after: u64,
        limit: u32,
    ) -> BoxFuture<'a, Result<Vec<PostRow>, SwarmError>> {
        self.inner.posts(s, channel, after, limit)
    }

    fn record_verdict<'a>(
        &'a self,
        s: &'a str,
        r: &'a MergeRow,
    ) -> BoxFuture<'a, Result<MergeRow, SwarmError>> {
        self.inner.record_verdict(s, r)
    }

    fn merge_by_key<'a>(
        &'a self,
        s: &'a str,
        k: &'a str,
    ) -> BoxFuture<'a, Result<Option<MergeRow>, SwarmError>> {
        self.inner.merge_by_key(s, k)
    }

    fn merges<'a>(
        &'a self,
        s: &'a str,
        after: u64,
        limit: u32,
    ) -> BoxFuture<'a, Result<Vec<MergeRow>, SwarmError>> {
        self.inner.merges(s, after, limit)
    }

    fn commit_merge<'a>(
        &'a self,
        s: &'a str,
        c: &'a MergeCommit,
    ) -> BoxFuture<'a, Result<CommitOutcome, SwarmError>> {
        Box::pin(async move {
            if c.next_item.item == "one"
                && self.rebase.swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                let row = self.inner.item(s, "one").await?.unwrap();
                let main = self.inner.main(s).await?.unwrap();
                let kept = ItemRow {
                    base_version: main.version,
                    base_snapshot: main.snapshot,
                    ..row.clone()
                };
                assert!(self.inner.swap_item(s, row.rev, &kept).await?);
            }
            self.inner.commit_merge(s, c).await
        })
    }
}

/// Regression: two takes by one member that race past the count keep no
/// more than the cap. The take that sees the cap broken gives its item back.
#[tokio::test]
async fn a_raced_take_over_the_cap_gives_its_item_back() {
    let store = Arc::new(RacingStore::default());
    let workspaces = Arc::new(WorkspaceStore::new(
        Arc::new(InMemoryWorkspaceBlobs::default()),
        PayloadCodecs::default(),
    ));
    let shared = Swarm::new(
        SwarmId::new("race").unwrap(),
        store.clone(),
        workspaces,
        Arc::new(CountJudge::default()),
    );
    shared.seed(&files(&[("a.txt", "plain")])).await.unwrap();
    for id in ["one", "two"] {
        shared
            .add_item(&NewItem::new(id, "answers", "t", "b"), "ops")
            .await
            .unwrap();
    }
    let mut ws = Workspace::default();
    let outcome = shared.claim("coder/c1", "one", &mut ws).await.unwrap();
    let ClaimOutcome::Refused { refusal, item } = outcome else {
        panic!("the raced take must give its item back, got {outcome:?}");
    };
    assert_eq!(refusal, ClaimRefusal::AtCap);
    assert_eq!((item.status.as_str(), item.epoch), ("open", 1));
    assert_eq!(
        ws,
        Workspace::default(),
        "a refused take checks out nothing"
    );
    assert_eq!(store.inner.count_held("race", "coder/c1").await.unwrap(), 1);
}

/// Issue #2917: a keep that lands between two attempts of one submit moves
/// the base. The next attempt is fenced with `stale_base`, so it never
/// merges old files against the new base and drops a change of main.
#[tokio::test]
async fn a_keep_during_a_submit_never_drops_a_change_of_main() {
    let store = Arc::new(RacingStore::default());
    store.raced.store(true, std::sync::atomic::Ordering::SeqCst);
    let workspaces = Arc::new(WorkspaceStore::new(
        Arc::new(InMemoryWorkspaceBlobs::default()),
        PayloadCodecs::default(),
    ));
    let shared = Swarm::new(
        SwarmId::new("rebase").unwrap(),
        store.clone(),
        workspaces,
        Arc::new(CountJudge::default()),
    );
    shared
        .seed(&files(&[("a.txt", "plain"), ("b.txt", "plain")]))
        .await
        .unwrap();
    for id in ["one", "two"] {
        shared
            .add_item(&NewItem::new(id, "answers", "t", "b"), "ops")
            .await
            .unwrap();
    }
    let (mut ws1, mut ws2) = (Workspace::default(), Workspace::default());
    shared.claim("coder/c1", "one", &mut ws1).await.unwrap();
    shared.claim("coder/c2", "two", &mut ws2).await.unwrap();
    ws2.write("b.txt", "good two").unwrap();
    let first = shared
        .submit("coder/c2", "two", 1, "k2", &mut ws2)
        .await
        .unwrap();
    assert_eq!(first.merged_version, Some(2));
    store
        .rebase
        .store(true, std::sync::atomic::Ordering::SeqCst);
    ws1.write("a.txt", "good one").unwrap();
    let row = shared
        .submit("coder/c1", "one", 1, "k1", &mut ws1)
        .await
        .unwrap();
    assert_eq!(
        (row.verdict.as_str(), row.detail.as_str()),
        ("fenced", STALE_BASE),
        "{row:?}"
    );
    let (main, main_files) = shared.main_files().await.unwrap();
    assert_eq!(main.version, 2);
    assert_eq!(
        main_files,
        files(&[("a.txt", "plain"), ("b.txt", "good two")])
    );
}
