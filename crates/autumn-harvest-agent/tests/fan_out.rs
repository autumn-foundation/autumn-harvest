//! Concurrent inline children (issue #2270).
//!
//! A model turn with several `delegate` calls runs them at the same time when
//! the task allows it. Each child runs as a child `agent_loop` run, so each
//! child has its own history and replay cannot mix up their results. The
//! siblings split the token budget and the delegation count of the parent.
//!
//! The wall-time test needs workers that run activities at the same time, so
//! it lives in the Postgres suite of `examples/agent-mesh`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use autumn_harvest::dst::SeedPlan;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer, WorkflowTestEnv};
use autumn_harvest::{always, sometimes};
use autumn_harvest_agent::flow::labels;
use autumn_harvest_agent::mesh::DELEGATE_TOOL;
use autumn_harvest_agent::workflow::agent_loop_info;
use autumn_harvest_agent::{
    AgentError, AgentHarness, AgentModel, AgentReport, AgentStop, AgentTask, BoxFuture,
    ChatRequest, ChatResponse, ChatRole, ContentPart, ErrorKind, FlowRules, FnTool, Mandate,
    ModelTurn, ModelTurnRequest, Peer, Rule, SerialReason, StopReason, TokenUsage, ToolDecision,
    ToolEffect, sqlite,
};
use autumn_harvest_sqlite::SqliteRuntime;
use common::{TryFnModel, report, runtime};
use serde_json::{Value, json};

fn fresh_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let path = dir.path().join("agent.db");
    (dir, path)
}

type Script = dyn Fn(&ChatRequest) -> ChatResponse + Send + Sync;

/// A model that answers each request with a function of the request.
struct FnModel {
    answer: Box<Script>,
    requests: Mutex<Vec<ChatRequest>>,
}

impl std::fmt::Debug for FnModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FnModel")
    }
}

impl FnModel {
    fn new(answer: impl Fn(&ChatRequest) -> ChatResponse + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            answer: Box::new(answer),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn requests(&self) -> Vec<ChatRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl AgentModel for FnModel {
    fn chat<'a>(
        &'a self,
        request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        self.requests.lock().unwrap().push(request.clone());
        let response = (self.answer)(request);
        Box::pin(async move { Ok(response) })
    }
}

fn text(reply: &str, tokens: u32) -> ChatResponse {
    ChatResponse {
        content: vec![ContentPart::Text(reply.to_owned())],
        stop_reason: StopReason::EndTurn,
        usage: TokenUsage::new(tokens, 0),
    }
}

fn tool_calls(list: &[(&str, &str, Value)], tokens: u32) -> ChatResponse {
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
        usage: TokenUsage::new(tokens, 0),
    }
}

/// The text of the first user message of a request.
fn first_user(request: &ChatRequest) -> String {
    request
        .messages
        .iter()
        .find(|message| message.role == ChatRole::User)
        .and_then(|message| match message.content.first() {
            Some(ContentPart::Text(text)) => Some(text.clone()),
            _ => None,
        })
        .unwrap_or_default()
}

/// The tool results of a request, in order.
fn results(request: &ChatRequest) -> Vec<String> {
    request
        .messages
        .iter()
        .flat_map(|message| message.content.iter())
        .filter_map(|part| match part {
            ContentPart::ToolResult { content, .. } => Some(content.clone()),
            _ => None,
        })
        .collect()
}

const ROOT_INPUT: &str = "plan the trip";

/// Three delegations in one turn.
fn three_delegations(tokens: u32) -> ChatResponse {
    tool_calls(
        &[
            (
                "d1",
                DELEGATE_TOOL,
                json!({"agent": "flights", "task": "find flights"}),
            ),
            (
                "d2",
                DELEGATE_TOOL,
                json!({"agent": "hotels", "task": "find hotels"}),
            ),
            (
                "d3",
                DELEGATE_TOOL,
                json!({"agent": "visas", "task": "check visas"}),
            ),
        ],
        tokens,
    )
}

/// The root delegates to three peers, and each peer answers with its task.
fn trip_model() -> Arc<FnModel> {
    FnModel::new(|request| {
        let input = first_user(request);
        if input == ROOT_INPUT {
            return if results(request).is_empty() {
                three_delegations(3)
            } else {
                text("trip planned", 3)
            };
        }
        text(&format!("done: {input}"), 2)
    })
}

fn trip_harness(model: Arc<dyn AgentModel>) -> AgentHarness {
    AgentHarness::new(model)
        .peer(Peer::new("flights", "Finds flights."))
        .peer(Peer::new("hotels", "Finds hotels."))
        .peer(Peer::new("visas", "Checks visas."))
}

fn trip_task(parallel: u32) -> AgentTask {
    AgentTask::new(ROOT_INPUT)
        .mandate(Mandate::new("planner").peers(["flights", "hotels", "visas"]))
        .parallel_children(parallel)
}

/// Run `task` to its end. Returns the execution and its report.
async fn run(
    rt: &mut SqliteRuntime,
    task: &AgentTask,
) -> (autumn_harvest_sqlite::ExecutionId, AgentReport) {
    let exec = sqlite::start(rt, task).unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    (exec, report(state))
}

fn children_started(rt: &SqliteRuntime, exec: autumn_harvest_sqlite::ExecutionId) -> Vec<Value> {
    rt.load_history(exec)
        .unwrap()
        .into_iter()
        .filter_map(|event| match event {
            WorkflowEvent::ChildWorkflowStarted { input, .. } => Some(input),
            _ => None,
        })
        .collect()
}

/// The answer of each delegate result of the root, by agent.
fn answers(model: &FnModel) -> Vec<(String, String)> {
    let last = model
        .requests()
        .into_iter()
        .rfind(|request| first_user(request) == ROOT_INPUT)
        .unwrap();
    results(&last)
        .iter()
        .map(|result| {
            let value: Value = serde_json::from_str(result).unwrap();
            (
                value["agent"].as_str().unwrap_or_default().to_owned(),
                value["answer"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fan_out_runs_each_child_as_a_child_run_and_merges_the_results() {
    let (_dir, db) = fresh_db();
    let model = trip_model();
    let mut rt = runtime(&db, trip_harness(model.clone()));
    let (exec, report) = run(&mut rt, &trip_task(3)).await;

    assert_eq!(report.stop, AgentStop::Completed);
    assert_eq!(report.text, "trip planned");
    assert_eq!(children_started(&rt, exec).len(), 3, "one child run each");
    assert_eq!(
        answers(&model),
        [
            ("flights".to_owned(), "done: find flights".to_owned()),
            ("hotels".to_owned(), "done: find hotels".to_owned()),
            ("visas".to_owned(), "done: check visas".to_owned()),
        ]
    );
    let chains: Vec<Vec<String>> = report.delegations.iter().map(|r| r.chain.clone()).collect();
    assert_eq!(
        chains,
        [
            vec!["planner".to_owned(), "flights".to_owned()],
            vec!["planner".to_owned(), "hotels".to_owned()],
            vec!["planner".to_owned(), "visas".to_owned()],
        ]
    );
    assert!(
        report
            .delegations
            .iter()
            .all(|r| r.run_id.is_some() && r.stop == Some(AgentStop::Completed))
    );
    // The parent counts each child: 3 + 3 for the root, 2 for each child.
    assert_eq!(report.usage.total(), 12);
    // The parent history replays as it ran.
    let replay = WorkflowReplayer::new()
        .register(vec![agent_loop_info()])
        .with_execution_id(exec)
        .replay_from_events(rt.load_history(exec).unwrap())
        .await;
    assert!(
        matches!(replay.status, ReplayStatus::ReplaySucceeded),
        "{replay}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_bound_the_children_run_one_after_another_inline() {
    let (_dir, db) = fresh_db();
    let model = trip_model();
    let mut rt = runtime(&db, trip_harness(model.clone()));
    let (exec, report) = run(&mut rt, &trip_task(0)).await;

    assert_eq!(report.text, "trip planned");
    assert!(children_started(&rt, exec).is_empty(), "no child runs");
    assert_eq!(answers(&model).len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_never_passes_the_bound() {
    let (_dir, db) = fresh_db();
    let model = trip_model();
    let mut rt = runtime(&db, trip_harness(model.clone()));
    let (exec, report) = run(&mut rt, &trip_task(2)).await;

    assert_eq!(report.text, "trip planned");
    // Two children run together. The third one is alone, so it runs inline.
    assert_eq!(children_started(&rt, exec).len(), 2);
    assert_eq!(answers(&model).len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn siblings_split_the_token_budget_and_never_exceed_it() {
    // The root spends 6 of its 36 tokens, so each of 3 children gets 10.
    // Each child turn costs 5 tokens and asks for one more tool round, for
    // ever. A run stops after the call that passes its cap, as a run with no
    // children does. Without the split, each child would get all 30.
    let (_dir, db) = fresh_db();
    let model = FnModel::new(|request| {
        let input = first_user(request);
        if input == ROOT_INPUT {
            return if results(request).is_empty() {
                three_delegations(6)
            } else {
                text("never: the budget is spent", 1)
            };
        }
        let round = results(request).len();
        tool_calls(&[(&format!("n{round}"), "note", json!({}))], 5)
    });
    let note = FnTool::new("note", "Notes.", json!({"type": "object"}), |_| async {
        Ok(json!("noted"))
    })
    .effect(ToolEffect::ReadOnly)
    .shared();
    let harness = trip_harness(model.clone()).tool(note);
    let mut rt = runtime(&db, harness);
    let task = trip_task(3).max_total_tokens(36);
    let (exec, report) = run(&mut rt, &task).await;

    let caps: Vec<Value> = children_started(&rt, exec)
        .iter()
        .map(|input| input["max_total_tokens"].clone())
        .collect();
    assert_eq!(
        caps,
        [json!(10), json!(10), json!(10)],
        "the caps sum to the rest"
    );
    for record in &report.delegations {
        assert_eq!(record.stop, Some(AgentStop::TokensExhausted));
        // One call of 5 tokens may pass the cap of 10, as in any run.
        assert_eq!(record.usage.total(), 15, "{record:?}");
    }
    // The root makes no call after the batch: it is over its cap.
    assert_eq!(report.stop, AgentStop::TokensExhausted);
    assert_eq!(report.usage.total(), 6 + 3 * 15);
    let root_turns = model
        .requests()
        .iter()
        .filter(|request| first_user(request) == ROOT_INPUT)
        .count();
    assert_eq!(root_turns, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn siblings_split_the_delegation_count() {
    let (_dir, db) = fresh_db();
    let model = trip_model();
    let mut rt = runtime(&db, trip_harness(model.clone()));
    // Five delegations: three for the siblings, two left to split.
    let task = AgentTask::new(ROOT_INPUT)
        .mandate(
            Mandate::new("planner")
                .peers(["flights", "hotels", "visas"])
                .max_delegations(5),
        )
        .parallel_children(3);
    let (exec, _report) = run(&mut rt, &task).await;

    let shares: Vec<Value> = children_started(&rt, exec)
        .iter()
        .map(|input| input["mandate"]["max_delegations"].clone())
        .collect();
    assert_eq!(shares, [json!(1), json!(1), json!(0)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_labels_of_every_sibling_reach_the_parent() {
    let (_dir, db) = fresh_db();
    let model = FnModel::new(|request| {
        let input = first_user(request);
        if input == ROOT_INPUT {
            return if results(request).is_empty() {
                three_delegations(1)
            } else {
                text("merged", 1)
            };
        }
        if results(request).is_empty() {
            let tool = input.replace(' ', "_");
            tool_calls(&[("t1", &tool, json!({}))], 1)
        } else {
            text("read", 1)
        }
    });
    let tool = |name: &'static str, label: &'static str| {
        FnTool::new(name, "Reads.", json!({"type": "object"}), |_| async {
            Ok(json!("data"))
        })
        .effect(ToolEffect::ReadOnly)
        .label(label)
        .shared()
    };
    // A rule that never fires turns the labels on.
    let rules = FlowRules::new().forbid(
        ["airline", "hotel", "government", labels::UNTRUSTED_INPUT],
        Rule::Deny("never".into()),
    );
    let harness = trip_harness(model.clone())
        .tool(tool("find_flights", "airline"))
        .tool(tool("find_hotels", "hotel"))
        .tool(tool("check_visas", "government"))
        .flow_rules(rules);
    let mut rt = runtime(&db, harness);
    let (_exec, report) = run(&mut rt, &trip_task(3)).await;

    let expected: BTreeSet<String> = ["airline", "hotel", "government"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    assert!(
        report.flow_labels.is_superset(&expected),
        "{:?}",
        report.flow_labels
    );
}

// ---------------------------------------------------------------------------
// The simulator: the children end in a seed-chosen order.
// ---------------------------------------------------------------------------

/// The root turn of the simulated parent.
fn sim_turn(content: Vec<ContentPart>, stop: StopReason) -> ModelTurn {
    let decisions = content
        .iter()
        .filter(|part| matches!(part, ContentPart::ToolCall { .. }))
        .map(|_| ToolDecision::Allow)
        .collect();
    ModelTurn {
        cost_usd_micros: None,
        content,
        stop,
        usage: TokenUsage::new(1, 1),
        decisions,
        cache_hit: false,
        labels: Vec::new(),
        releases: Vec::new(),
        oversized: false,
        interruptible: Vec::new(),
        classes: Vec::new(),
        waived: Vec::new(),
        captures: Vec::new(),
        compensates: Vec::new(),
        entry_digests: std::collections::BTreeMap::new(),
    }
}

/// A child report whose text and label name the child task.
fn child_report(input: &Value) -> Value {
    let task: AgentTask = serde_json::from_value(input.clone()).unwrap();
    let mut labels = BTreeSet::new();
    labels.insert(task.input.replace(' ', "_"));
    json!(AgentReport {
        cost_usd_micros: 0,
        stop: AgentStop::Completed,
        text: format!("done: {}", task.input),
        steps_used: 1,
        tool_calls: 0,
        usage: TokenUsage::new(1, 1),
        messages: Vec::new(),
        followups: 0,
        followup_dropped: false,
        delegations: Vec::new(),
        flow_labels: labels,
        run_id: Some(format!("child-{}", task.input.replace(' ', "-"))),
        workspace: None,
        error: None,
        resets: 0,
        answer_rejections: Vec::new(),
        parked_until_ms: None,
        reversibility: None,
        open_undos: Vec::new(),
    })
}

fn sim_env() -> WorkflowTestEnv {
    WorkflowTestEnv::new()
        .mock_activity("agent_discover_peers", |input| {
            let names: Vec<String> = serde_json::from_value(input).unwrap();
            let peers: Vec<Peer> = names
                .iter()
                .map(|name| Peer::new(name, "A peer."))
                .collect();
            Ok(serde_json::to_value(peers).unwrap())
        })
        .mock_activity("agent_model_turn", |input| {
            let request: ModelTurnRequest = serde_json::from_value(input).unwrap();
            let answered = request.messages.iter().any(|m| m.role == ChatRole::Tool);
            let turn = if answered {
                sim_turn(
                    vec![ContentPart::Text("merged".into())],
                    StopReason::EndTurn,
                )
            } else {
                sim_turn(three_delegations(1).content, StopReason::ToolUse)
            };
            Ok(serde_json::to_value(turn).unwrap())
        })
        .mock_child_workflow("agent_loop", |input| Ok(child_report(&input)))
}

/// Whether each delegate result of the run names its own agent.
fn results_match(run: &autumn_harvest::testing::sim::SimOutcome) -> bool {
    let Ok(output) = run.result() else {
        return false;
    };
    let report: AgentReport = serde_json::from_value(output.clone()).unwrap();
    let Some(tool) = report.messages.iter().find(|m| m.role == ChatRole::Tool) else {
        return false;
    };
    let expected = [
        ("flights", "done: find flights"),
        ("hotels", "done: find hotels"),
        ("visas", "done: check visas"),
    ];
    tool.content.len() == 3
        && tool
            .content
            .iter()
            .zip(expected)
            .all(|(part, (agent, answer))| match part {
                ContentPart::ToolResult { content, .. } => {
                    let value: Value = serde_json::from_str(content).unwrap_or_default();
                    value["agent"] == agent && value["answer"] == answer
                }
                _ => false,
            })
        && ["find_flights", "find_hotels", "check_visas"]
            .iter()
            .all(|label| report.flow_labels.contains(*label))
}

/// Whether the children ended in another order than they started.
fn out_of_order(run: &autumn_harvest::testing::sim::SimOutcome) -> bool {
    let mut started = Vec::new();
    let mut ended = Vec::new();
    for event in run.events() {
        match event {
            WorkflowEvent::ChildWorkflowStarted { child_id, .. } => started.push(*child_id),
            WorkflowEvent::ChildWorkflowCompleted { child_id, .. } => ended.push(*child_id),
            _ => {}
        }
    }
    started.len() == 3 && started != ended
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fan_out_replays_the_same_in_any_completion_order() {
    let env = sim_env();
    let task = trip_task(3);
    let report = env
        .simulation()
        .seeds(SeedPlan {
            first: 0,
            count: 64,
        })
        .require_reached("the children end out of order")
        .sweep(agent_loop_info().handler, json!(task), |run| {
            always!(
                results_match(run),
                "each result and label reaches the parent"
            );
            sometimes!(out_of_order(run), "the children end out of order");
        })
        .await
        .unwrap_or_else(|failure| panic!("{failure}"));
    assert!(report.seeds > 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_agent_fans_out_too() {
    use autumn_harvest_agent::{AgentId, AgentOp, AgentProfile};

    let (_dir, db) = fresh_db();
    let model = trip_model();
    let harness = trip_harness(model.clone()).agent(
        AgentProfile::new("planner")
            .mandate(Mandate::new("planner").peers(["flights", "hotels", "visas"]))
            .parallel_children(3),
    );
    let mut rt = runtime(&db, harness);
    let planner = AgentId::new("planner", "p1").unwrap();
    sqlite::send(&mut rt, &planner, &AgentOp::message(ROOT_INPUT), None).unwrap();
    sqlite::drive(&mut rt, &planner).await.unwrap();

    let state = sqlite::state(&rt, &planner).await.unwrap().unwrap();
    assert_eq!(state.last_answer.as_deref(), Some("trip planned"));
    let exec = sqlite::current_run(&rt, &planner).unwrap().unwrap();
    assert_eq!(children_started(&rt, exec).len(), 3);
    assert_eq!(answers(&model).len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_child_starts_with_the_labels_of_its_parent() {
    // The parent read untrusted input. A child must not then write, so the
    // labels travel into each child run.
    let (_dir, db) = fresh_db();
    let model = FnModel::new(|request| {
        let input = first_user(request);
        if input == ROOT_INPUT {
            return if results(request).is_empty() {
                three_delegations(1)
            } else {
                text("done", 1)
            };
        }
        if results(request).is_empty() {
            tool_calls(&[("w1", "book", json!({}))], 1)
        } else {
            text(&results(request)[0], 1)
        }
    });
    let book = FnTool::new("book", "Books.", json!({"type": "object"}), |_| async {
        Ok(json!("booked"))
    })
    .effect(ToolEffect::Write)
    .shared();
    let rules = FlowRules::new().forbid(
        [labels::UNTRUSTED_INPUT, "effect:write"],
        Rule::Deny("no write after untrusted input".into()),
    );
    let harness = trip_harness(model.clone()).tool(book).flow_rules(rules);
    let mut rt = runtime(&db, harness);
    let task = trip_task(3).flow_labels([labels::UNTRUSTED_INPUT]);
    let (_exec, _report) = run(&mut rt, &task).await;

    let answers = answers(&model);
    assert_eq!(answers.len(), 3);
    for (agent, answer) in answers {
        assert!(answer.contains("denied"), "{agent} wrote: {answer}");
    }
}

/// The root delegates to three peers. The `flights` child fails for good.
/// Each other child reads one labelled tool, then answers.
fn one_failed_sibling_model() -> Arc<TryFnModel> {
    TryFnModel::new(|request| {
        let input = first_user(request);
        if input == ROOT_INPUT {
            return Ok(if results(request).is_empty() {
                three_delegations(1)
            } else {
                text("trip planned", 1)
            });
        }
        if input == "find flights" {
            return Err(AgentError::new(
                ErrorKind::Provider,
                "the flights provider refused",
            ));
        }
        Ok(if results(request).is_empty() {
            let tool = input.replace(' ', "_");
            tool_calls(&[("t1", &tool, json!({}))], 1)
        } else {
            text("read", 1)
        })
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_fan_out_child_keeps_the_usage_and_labels_of_its_later_siblings() {
    use autumn_harvest_agent::{AgentId, AgentOp, AgentProfile};

    let (_dir, db) = fresh_db();
    let tool = |name: &'static str, label: &'static str| {
        FnTool::new(name, "Reads.", json!({"type": "object"}), |_| async {
            Ok(json!("data"))
        })
        .effect(ToolEffect::ReadOnly)
        .label(label)
        .shared()
    };
    // A rule that never fires turns the labels on.
    let rules = FlowRules::new().forbid(
        ["hotel", "government", labels::UNTRUSTED_INPUT],
        Rule::Deny("never".into()),
    );
    let harness = trip_harness(one_failed_sibling_model())
        .tool(tool("find_hotels", "hotel"))
        .tool(tool("check_visas", "government"))
        .flow_rules(rules)
        .agent(
            AgentProfile::new("planner")
                .mandate(Mandate::new("planner").peers(["flights", "hotels", "visas"]))
                .parallel_children(3),
        );
    let mut rt = runtime(&db, harness);
    let planner = AgentId::new("planner", "p1").unwrap();
    sqlite::send(&mut rt, &planner, &AgentOp::message(ROOT_INPUT), None).unwrap();
    sqlite::drive(&mut rt, &planner).await.unwrap();

    let exec = sqlite::current_run(&rt, &planner).unwrap().unwrap();
    assert_eq!(children_started(&rt, exec).len(), 3, "every sibling ran");
    let state = sqlite::state(&rt, &planner).await.unwrap().unwrap();
    assert_eq!(state.failures, 1, "the failed child fails the op");
    // The root turn spent 1 token. The hotels and visas children spent 2 each.
    assert_eq!(
        state.tokens_used,
        1 + 2 + 2,
        "the paid sibling turns stay counted"
    );
    for label in ["hotel", "government"] {
        assert!(
            state.flow_labels.contains(label),
            "a later sibling read {label}, so its taint stays: {:?}",
            state.flow_labels
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_inline_child_keeps_its_paid_turns() {
    use autumn_harvest_agent::{AgentId, AgentOp, AgentProfile};

    let (_dir, db) = fresh_db();
    // Without a bound, each child runs inline. The flights child pays for one
    // turn and then fails for good, so no later child runs.
    let model = TryFnModel::new(|request| {
        if first_user(request) == ROOT_INPUT {
            return Ok(three_delegations(3));
        }
        if results(request).is_empty() {
            Ok(tool_calls(&[("n1", "note", json!({}))], 2))
        } else {
            Err(AgentError::new(ErrorKind::Provider, "the provider refused"))
        }
    });
    let note = FnTool::new("note", "Notes.", json!({"type": "object"}), |_| async {
        Ok(json!("noted"))
    })
    .effect(ToolEffect::ReadOnly)
    .shared();
    let harness = trip_harness(model).tool(note).agent(
        AgentProfile::new("planner")
            .mandate(Mandate::new("planner").peers(["flights", "hotels", "visas"])),
    );
    let mut rt = runtime(&db, harness);
    let planner = AgentId::new("planner", "p1").unwrap();
    sqlite::send(&mut rt, &planner, &AgentOp::message(ROOT_INPUT), None).unwrap();
    sqlite::drive(&mut rt, &planner).await.unwrap();

    let exec = sqlite::current_run(&rt, &planner).unwrap().unwrap();
    assert!(
        children_started(&rt, exec).is_empty(),
        "the child ran inline"
    );
    let state = sqlite::state(&rt, &planner).await.unwrap().unwrap();
    assert_eq!(state.failures, 1);
    // The root turn spent 3 tokens. The first turn of the flights child spent 2.
    assert_eq!(
        state.tokens_used,
        3 + 2,
        "the paid child turn stays counted"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_failure_in_input_order_names_the_error() {
    use autumn_harvest_agent::{AgentId, AgentOp, AgentProfile};

    let (_dir, db) = fresh_db();
    // The flights and visas children fail. The hotels child sits between
    // them and answers, so its report must join the parent.
    let model = TryFnModel::new(|request| {
        let input = first_user(request);
        if input == ROOT_INPUT {
            return Ok(three_delegations(1));
        }
        match input.as_str() {
            "find flights" => Err(AgentError::new(ErrorKind::Provider, "flights refused")),
            "check visas" => Err(AgentError::new(ErrorKind::Provider, "visas refused")),
            _ => Ok(text("hotels found", 2)),
        }
    });
    let harness = trip_harness(model).agent(
        AgentProfile::new("planner")
            .mandate(Mandate::new("planner").peers(["flights", "hotels", "visas"]))
            .parallel_children(3),
    );
    let mut rt = runtime(&db, harness);
    let planner = AgentId::new("planner", "p1").unwrap();
    sqlite::send(&mut rt, &planner, &AgentOp::message(ROOT_INPUT), None).unwrap();
    sqlite::drive(&mut rt, &planner).await.unwrap();

    let state = sqlite::state(&rt, &planner).await.unwrap().unwrap();
    assert_eq!(state.failures, 1);
    let error = state.last_error.unwrap_or_default();
    assert!(error.contains("flights refused"), "{error}");
    assert!(!error.contains("visas refused"), "{error}");
    assert_eq!(state.tokens_used, 1 + 2, "the middle sibling stays counted");
}

/// A tool that the failing children call once, so they pay for a turn.
fn note_tool() -> Arc<dyn autumn_harvest_agent::Tool> {
    FnTool::new("note", "Notes.", json!({"type": "object"}), |_| async {
        Ok(json!("noted"))
    })
    .effect(ToolEffect::ReadOnly)
    .label("ledger")
    .shared()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_fan_out_slot_keeps_its_own_usage() {
    use autumn_harvest_agent::{AgentId, AgentOp, AgentProfile};

    let (_dir, db) = fresh_db();
    // The flights child sits in slot 0. It pays for one turn, then it fails.
    let model = TryFnModel::new(|request| {
        let input = first_user(request);
        if input == ROOT_INPUT {
            return Ok(three_delegations(1));
        }
        if input == "find flights" {
            return if results(request).is_empty() {
                Ok(tool_calls(&[("n1", "note", json!({}))], 2))
            } else {
                Err(AgentError::new(ErrorKind::Provider, "flights refused"))
            };
        }
        Ok(text("answered", 2))
    });
    // A rule that never fires turns the labels on.
    let rules = FlowRules::new().forbid(
        ["ledger", labels::UNTRUSTED_INPUT],
        Rule::Deny("never".into()),
    );
    let harness = trip_harness(model)
        .tool(note_tool())
        .flow_rules(rules)
        .agent(
            AgentProfile::new("planner")
                .mandate(Mandate::new("planner").peers(["flights", "hotels", "visas"]))
                .parallel_children(3),
        );
    let mut rt = runtime(&db, harness);
    let planner = AgentId::new("planner", "p1").unwrap();
    sqlite::send(&mut rt, &planner, &AgentOp::message(ROOT_INPUT), None).unwrap();
    sqlite::drive(&mut rt, &planner).await.unwrap();

    let state = sqlite::state(&rt, &planner).await.unwrap().unwrap();
    assert_eq!(state.failures, 1);
    let error = state.last_error.unwrap_or_default();
    assert!(error.contains("flights refused"), "{error}");
    // Root 1, flights 2 (the paid turn), hotels 2, visas 2.
    assert_eq!(state.tokens_used, 1 + 2 + 2 + 2, "the failed slot is paid");
    assert!(
        state.flow_labels.contains("ledger"),
        "the failed child read a labelled tool: {:?}",
        state.flow_labels
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_nested_failure_keeps_the_usage_of_the_whole_subtree() {
    use autumn_harvest_agent::{AgentId, AgentOp, AgentProfile};

    let (_dir, db) = fresh_db();
    // The flights child delegates to rail. Rail pays for one turn, then it
    // fails, so the flights child fails too.
    let model = TryFnModel::new(|request| {
        let input = first_user(request);
        if input == ROOT_INPUT {
            return Ok(three_delegations(1));
        }
        if input == "find flights" {
            return Ok(tool_calls(
                &[(
                    "r1",
                    DELEGATE_TOOL,
                    json!({"agent": "rail", "task": "check rail"}),
                )],
                2,
            ));
        }
        if input == "check rail" {
            return if results(request).is_empty() {
                Ok(tool_calls(&[("n1", "note", json!({}))], 2))
            } else {
                Err(AgentError::new(ErrorKind::Provider, "rail refused"))
            };
        }
        Ok(text("answered", 2))
    });
    let harness = AgentHarness::new(model)
        .peer(Peer::new("flights", "Finds flights.").peers(["rail"]))
        .peer(Peer::new("hotels", "Finds hotels."))
        .peer(Peer::new("visas", "Checks visas."))
        .peer(Peer::new("rail", "Checks rail."))
        .tool(note_tool())
        .agent(
            AgentProfile::new("planner")
                .mandate(Mandate::new("planner").peers(["flights", "hotels", "visas", "rail"]))
                .parallel_children(3),
        );
    let mut rt = runtime(&db, harness);
    let planner = AgentId::new("planner", "p1").unwrap();
    sqlite::send(&mut rt, &planner, &AgentOp::message(ROOT_INPUT), None).unwrap();
    sqlite::drive(&mut rt, &planner).await.unwrap();

    let state = sqlite::state(&rt, &planner).await.unwrap().unwrap();
    assert_eq!(state.failures, 1);
    let error = state.last_error.unwrap_or_default();
    assert!(error.contains("rail refused"), "{error}");
    // Root 1, flights 2, rail 2 (the paid turn), hotels 2, visas 2.
    assert_eq!(state.tokens_used, 1 + 2 + 2 + 2 + 2, "the subtree is paid");
}

/// A child answer of 9 000 characters. It ends with the child input, so a
/// cut shows.
fn long_answer(input: &str) -> String {
    format!("{}{input}", "x".repeat(9_000))
}

/// The root fans out to three peers. Each peer answers with a long text.
fn long_trip_model() -> Arc<FnModel> {
    FnModel::new(|request| {
        let input = first_user(request);
        if input == ROOT_INPUT {
            return if results(request).is_empty() {
                three_delegations(3)
            } else {
                text("trip planned", 3)
            };
        }
        text(&long_answer(&input), 2)
    })
}

/// The delegation results that the root read last.
fn delegation_results(model: &FnModel) -> Vec<Value> {
    let last = model
        .requests()
        .into_iter()
        .rfind(|request| first_user(request) == ROOT_INPUT)
        .unwrap();
    results(&last)
        .iter()
        .map(|result| serde_json::from_str(result).unwrap())
        .collect()
}

// Issue #2481: `tool_output_limit` governs a fan-out answer.
#[tokio::test(flavor = "multi_thread")]
async fn the_harness_limit_governs_a_fan_out_answer() {
    let (_dir, db) = fresh_db();
    let model = long_trip_model();
    let harness = trip_harness(model.clone()).tool_output_limit(20_000);
    let mut rt = runtime(&db, harness);
    let (exec, report) = run(&mut rt, &trip_task(3)).await;

    assert_eq!(children_started(&rt, exec).len(), 3, "the children fan out");
    let found = delegation_results(&model);
    assert_eq!(found.len(), 3);
    for (result, input) in found
        .iter()
        .zip(["find flights", "find hotels", "check visas"])
    {
        let answer = result["answer"].as_str().unwrap_or_default();
        assert!(
            answer == long_answer(input),
            "{input}: {} characters, whole: {}",
            answer.chars().count(),
            answer.ends_with(input)
        );
        assert_eq!(result["truncated"], false);
    }
    assert_eq!(report.delegations.len(), 3);
    assert!(report.delegations.iter().all(|r| !r.answer_truncated));
}

// Issue #2481: a cut fan-out answer is marked for the model and the report.
#[tokio::test(flavor = "multi_thread")]
async fn a_cut_fan_out_answer_is_marked() {
    let (_dir, db) = fresh_db();
    let model = long_trip_model();
    let harness = trip_harness(model.clone()).tool_output_limit(100);
    let mut rt = runtime(&db, harness);
    let (exec, report) = run(&mut rt, &trip_task(3)).await;

    assert_eq!(children_started(&rt, exec).len(), 3, "the children fan out");
    for result in delegation_results(&model) {
        assert_eq!(result["answer"], format!("{}…[truncated]", "x".repeat(100)));
        assert_eq!(result["truncated"], true);
    }
    assert_eq!(report.delegations.len(), 3);
    assert!(report.delegations.iter().all(|r| r.answer_truncated));
}

// ---------------------------------------------------------------------------
// A delegation that runs alone names why (issue #2483).
// ---------------------------------------------------------------------------

/// The reason on each record of the run, in order.
fn serials(report: &AgentReport) -> Vec<Option<SerialReason>> {
    report
        .delegations
        .iter()
        .map(|record| record.serial)
        .collect()
}

/// A model whose root turn makes `calls`, and whose children answer.
fn root_calls(calls: Vec<(&'static str, &'static str, Value)>) -> Arc<FnModel> {
    FnModel::new(move |request| {
        let input = first_user(request);
        if input == ROOT_INPUT {
            return if results(request).is_empty() {
                tool_calls(&calls, 1)
            } else {
                text("trip planned", 1)
            };
        }
        text(&format!("done: {input}"), 1)
    })
}

fn delegate(id: &'static str, agent: &str, task: &str) -> (&'static str, &'static str, Value) {
    (id, DELEGATE_TOOL, json!({"agent": agent, "task": task}))
}

fn note() -> Arc<dyn autumn_harvest_agent::Tool> {
    FnTool::new("note", "Notes.", json!({"type": "object"}), |_| async {
        Ok(json!("noted"))
    })
    .effect(ToolEffect::ReadOnly)
    .shared()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_call_past_the_bound_names_why_it_ran_alone() {
    let (_dir, db) = fresh_db();
    let mut rt = runtime(&db, trip_harness(trip_model()));
    let (exec, report) = run(&mut rt, &trip_task(2)).await;

    // The batch ends first, then the visas child runs inline.
    assert_eq!(
        serials(&report),
        [None, None, Some(SerialReason::BoundReached)]
    );
    assert_eq!(report.delegations[2].chain, ["planner", "visas"]);
    assert_eq!(children_started(&rt, exec).len(), 2, "one batch of two");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lone_call_after_a_batch_and_another_call_is_not_consecutive() {
    let (_dir, db) = fresh_db();
    let model = root_calls(vec![
        delegate("d1", "flights", "find flights"),
        delegate("d2", "hotels", "find hotels"),
        ("n1", "note", json!({})),
        delegate("d3", "visas", "check visas"),
    ]);
    let mut rt = runtime(&db, trip_harness(model).tool(note()));
    let (exec, report) = run(&mut rt, &trip_task(3)).await;

    assert_eq!(children_started(&rt, exec).len(), 2);
    assert_eq!(
        serials(&report),
        [None, None, Some(SerialReason::NotConsecutive)]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bound_of_one_names_no_reason() {
    let (_dir, db) = fresh_db();
    let mut rt = runtime(&db, trip_harness(trip_model()));
    let (exec, report) = run(&mut rt, &trip_task(1)).await;

    assert!(children_started(&rt, exec).is_empty(), "each ran inline");
    assert_eq!(serials(&report), [None, None, None]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_lone_delegation_keeps_no_reason() {
    // The mandate allows one delegation. The second call is refused, so it
    // did not run, and its record names the refusal only.
    let (_dir, db) = fresh_db();
    let model = root_calls(vec![
        delegate("d1", "flights", "find flights"),
        ("n1", "note", json!({})),
        delegate("d2", "hotels", "find hotels"),
    ]);
    let mut rt = runtime(&db, trip_harness(model).tool(note()));
    let task = AgentTask::new(ROOT_INPUT)
        .mandate(
            Mandate::new("planner")
                .peers(["flights", "hotels", "visas"])
                .max_delegations(1),
        )
        .parallel_children(3);
    let (_exec, report) = run(&mut rt, &task).await;

    assert_eq!(
        report.delegations[1].refusal,
        Some(autumn_harvest_agent::Refusal::FanOutExhausted)
    );
    assert_eq!(serials(&report), [Some(SerialReason::NotConsecutive), None]);
}

/// A policy that gates each delegation to one peer and allows each other
/// call.
#[derive(Debug)]
struct GateOne(&'static str);

impl autumn_harvest_agent::ToolPolicy for GateOne {
    fn decide<'a>(
        &'a self,
        call: &'a autumn_harvest_agent::ToolCall,
        _tool: Option<&'a dyn autumn_harvest_agent::Tool>,
        _info: &'a autumn_harvest_agent::RunInfo,
    ) -> BoxFuture<'a, ToolDecision> {
        let gated = call.name == DELEGATE_TOOL && call.arguments["agent"] == self.0;
        Box::pin(async move {
            if gated {
                ToolDecision::RequireApproval {
                    reason: "check".into(),
                }
            } else {
                ToolDecision::Allow
            }
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rejected_gated_call_leaves_the_earlier_record_alone() {
    use autumn_harvest_agent::Approval;
    use autumn_harvest_sqlite::RunState;

    let (_dir, db) = fresh_db();
    let model = root_calls(vec![
        delegate("d1", "flights", "find flights"),
        delegate("d2", "hotels", "find hotels"),
    ]);
    let harness = trip_harness(model).policy(Arc::new(GateOne("hotels")));
    let mut rt = runtime(&db, harness);
    let exec = sqlite::start(&mut rt, &trip_task(3)).unwrap();
    let RunState::WaitingSignal(signal) = rt.run_until_blocked(exec).await.unwrap() else {
        panic!("the hotels call waits for a person");
    };
    let reject = Approval::Reject {
        reason: "no".into(),
    };
    sqlite::decide(&mut rt, exec, &signal, &reject).unwrap();
    let report = report(rt.run_until_blocked(exec).await.unwrap());

    assert_eq!(report.delegations.len(), 1, "a rejected call has no record");
    assert_eq!(report.delegations[0].chain, ["planner", "flights"]);
    assert_eq!(serials(&report), [Some(SerialReason::SingleCall)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lone_delegation_names_a_single_call() {
    let (_dir, db) = fresh_db();
    let model = root_calls(vec![delegate("d1", "flights", "find flights")]);
    let mut rt = runtime(&db, trip_harness(model));
    let (exec, report) = run(&mut rt, &trip_task(3)).await;

    assert_eq!(report.text, "trip planned");
    assert_eq!(serials(&report), [Some(SerialReason::SingleCall)]);
    // The reason is a pure function of the recorded turn, so replay holds.
    let replay = WorkflowReplayer::new()
        .register(vec![agent_loop_info()])
        .with_execution_id(exec)
        .replay_from_events(rt.load_history(exec).unwrap())
        .await;
    assert!(
        matches!(replay.status, ReplayStatus::ReplaySucceeded),
        "{replay}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn delegations_split_by_another_call_name_not_consecutive() {
    let (_dir, db) = fresh_db();
    let model = root_calls(vec![
        delegate("d1", "flights", "find flights"),
        ("n1", "note", json!({})),
        delegate("d2", "hotels", "find hotels"),
    ]);
    let mut rt = runtime(&db, trip_harness(model).tool(note()));
    let (exec, report) = run(&mut rt, &trip_task(3)).await;

    assert!(children_started(&rt, exec).is_empty(), "both ran inline");
    assert_eq!(
        serials(&report),
        [
            Some(SerialReason::NotConsecutive),
            Some(SerialReason::NotConsecutive),
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gated_delegation_names_gated() {
    use autumn_harvest_agent::{Approval, ToolRules};
    use autumn_harvest_sqlite::RunState;

    let (_dir, db) = fresh_db();
    let harness = trip_harness(trip_model())
        .policy(Arc::new(ToolRules::new().tool(DELEGATE_TOOL, Rule::Ask)));
    let mut rt = runtime(&db, harness);
    let exec = sqlite::start(&mut rt, &trip_task(3)).unwrap();
    let mut state = rt.run_until_blocked(exec).await.unwrap();
    while let RunState::WaitingSignal(signal) = state {
        sqlite::decide(&mut rt, exec, &signal, &Approval::Approve).unwrap();
        state = rt.run_until_blocked(exec).await.unwrap();
    }
    let report = report(state);

    assert_eq!(report.text, "trip planned");
    assert!(children_started(&rt, exec).is_empty(), "each ran inline");
    assert_eq!(serials(&report), [Some(SerialReason::Gated); 3]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_edited_gated_call_names_gated() {
    // The model names a peer that the roster does not hold. A person edits
    // the call to an inline peer, so it runs and names the gate.
    use autumn_harvest_agent::Approval;
    use autumn_harvest_sqlite::RunState;

    let (_dir, db) = fresh_db();
    let model = root_calls(vec![delegate("d1", "airline", "find flights")]);
    let harness = trip_harness(model).policy(Arc::new(GateOne("airline")));
    let mut rt = runtime(&db, harness);
    let exec = sqlite::start(&mut rt, &trip_task(3)).unwrap();
    let RunState::WaitingSignal(signal) = rt.run_until_blocked(exec).await.unwrap() else {
        panic!("the call waits for a person");
    };
    let edit = Approval::Edit {
        arguments: json!({"agent": "flights", "task": "find flights"}),
    };
    sqlite::decide(&mut rt, exec, &signal, &edit).unwrap();
    let report = report(rt.run_until_blocked(exec).await.unwrap());

    assert_eq!(report.delegations.len(), 1);
    assert_eq!(report.delegations[0].chain, ["planner", "flights"]);
    assert_eq!(serials(&report), [Some(SerialReason::Gated)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_nested_lone_delegation_names_its_reason() {
    // The flights child of a batch delegates to rail alone. Its record
    // reaches the root through the report of the child run.
    let (_dir, db) = fresh_db();
    let model = FnModel::new(|request| {
        let input = first_user(request);
        let answered = !results(request).is_empty();
        match input.as_str() {
            ROOT_INPUT if answered => text("trip planned", 1),
            ROOT_INPUT => three_delegations(1),
            "find flights" if !answered => tool_calls(
                &[(
                    "r1",
                    DELEGATE_TOOL,
                    json!({"agent": "rail", "task": "check rail"}),
                )],
                1,
            ),
            _ => text("answered", 1),
        }
    });
    let harness = AgentHarness::new(model)
        .peer(Peer::new("flights", "Finds flights.").peers(["rail"]))
        .peer(Peer::new("hotels", "Finds hotels."))
        .peer(Peer::new("visas", "Checks visas."))
        .peer(Peer::new("rail", "Checks rail."));
    let mut rt = runtime(&db, harness);
    let task = AgentTask::new(ROOT_INPUT)
        .mandate(Mandate::new("planner").peers(["flights", "hotels", "visas", "rail"]))
        .parallel_children(3);
    let (_exec, report) = run(&mut rt, &task).await;

    let rail = report
        .delegations
        .iter()
        .find(|record| record.chain.last().map(String::as_str) == Some("rail"))
        .expect("the rail record reaches the root");
    assert_eq!(rail.serial, Some(SerialReason::SingleCall));
    let batched = report
        .delegations
        .iter()
        .filter(|record| record.chain.len() == 2)
        .all(|record| record.serial.is_none());
    assert!(batched, "{:?}", report.delegations);
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_bound_no_record_names_a_reason() {
    let (_dir, db) = fresh_db();
    let mut rt = runtime(&db, trip_harness(trip_model()));
    let (_exec, report) = run(&mut rt, &trip_task(0)).await;

    assert_eq!(serials(&report), [None, None, None]);
    // A record with no reason writes no field, so an old report decodes
    // and a new one reads the same as before.
    let encoded = serde_json::to_value(&report.delegations).unwrap();
    assert!(
        encoded
            .as_array()
            .unwrap()
            .iter()
            .all(|record| record.get("serial").is_none()),
        "{encoded}"
    );
}

#[test]
fn a_reason_has_a_stable_code_and_wire_form() {
    for (reason, code) in [
        (SerialReason::SingleCall, "single_call"),
        (SerialReason::NotConsecutive, "not_consecutive"),
        (SerialReason::Gated, "gated"),
        (SerialReason::DurablePeer, "durable_peer"),
        (SerialReason::BoundReached, "bound_reached"),
    ] {
        assert_eq!(reason.code(), code);
        assert_eq!(serde_json::to_value(reason).unwrap(), json!(code));
    }
}

// Issue #2485: a fan-out child and an inline child have different run-id
// forms. A fan-out child run has its execution id as its run id. A later
// inline child gets `{root run id}:d{n}`, and `n` counts the fan-out
// children too. `durable_peers.rs` covers the run id of a durable peer.
#[tokio::test(flavor = "multi_thread")]
async fn fan_out_and_inline_children_have_their_own_run_id_forms() {
    let (_dir, db) = fresh_db();
    let model = FnModel::new(|request| {
        if first_user(request) != ROOT_INPUT {
            return text(&format!("done: {}", first_user(request)), 2);
        }
        match results(request).len() {
            0 => tool_calls(
                &[
                    (
                        "d1",
                        DELEGATE_TOOL,
                        json!({"agent": "flights", "task": "find flights"}),
                    ),
                    (
                        "d2",
                        DELEGATE_TOOL,
                        json!({"agent": "hotels", "task": "find hotels"}),
                    ),
                ],
                3,
            ),
            2 => tool_calls(
                &[(
                    "d3",
                    DELEGATE_TOOL,
                    json!({"agent": "visas", "task": "check visas"}),
                )],
                3,
            ),
            _ => text("trip planned", 3),
        }
    });
    let mut rt = runtime(&db, trip_harness(model));
    let (exec, report) = run(&mut rt, &trip_task(2)).await;

    assert_eq!(report.stop, AgentStop::Completed);
    let started: Vec<String> = rt
        .load_history(exec)
        .unwrap()
        .into_iter()
        .filter_map(|event| match event {
            WorkflowEvent::ChildWorkflowStarted { child_id, .. } => Some(child_id.to_string()),
            _ => None,
        })
        .collect();
    assert_eq!(started.len(), 2, "one child run for each fan-out call");
    let root = report.run_id.clone().expect("a root run id");
    let ids: Vec<String> = report
        .delegations
        .iter()
        .map(|record| record.run_id.clone().expect("each delegation ran"))
        .collect();
    assert_eq!(
        ids,
        [started[0].clone(), started[1].clone(), format!("{root}:d3")]
    );
}

/// The fan-out under the reversibility modes (issue #3006).
mod reversibility {
    use super::FnModel;
    use super::{
        AgentHarness, AgentStop, AgentTask, DELEGATE_TOOL, FnTool, ROOT_INPUT, ReplayStatus,
        ToolEffect, WorkflowEvent, WorkflowReplayer, agent_loop_info, children_started, first_user,
        fresh_db, json, report, results, run, runtime, serials, sqlite, text, tool_calls,
        trip_harness, trip_task,
    };
    use autumn_harvest_agent::approval::approval_call_id;
    use autumn_harvest_agent::reversibility::{RevMode, Reversibility, Waiver, WaiverSource};
    use autumn_harvest_agent::{Approval, Tool};
    use autumn_harvest_sqlite::{ExecutionId, RunState, SqliteRuntime};
    use serde_json::Value;
    use std::sync::Arc;

    /// The root delegates to two peers in one turn. Each peer answers at
    /// once.
    fn two_delegations() -> Arc<FnModel> {
        FnModel::new(|request| {
            let input = first_user(request);
            if input != ROOT_INPUT {
                return text(&format!("done: {input}"), 2);
            }
            if results(request).is_empty() {
                tool_calls(
                    &[
                        (
                            "d1",
                            DELEGATE_TOOL,
                            json!({"agent": "flights", "task": "find flights"}),
                        ),
                        (
                            "d2",
                            DELEGATE_TOOL,
                            json!({"agent": "hotels", "task": "find hotels"}),
                        ),
                    ],
                    3,
                )
            } else {
                text("trip planned", 3)
            }
        })
    }

    /// The trip harness with a `Shadow` ceiling.
    fn shadow_harness(model: Arc<FnModel>) -> AgentHarness {
        trip_harness(model)
            .reversibility_ceiling(RevMode::Shadow)
            .expect("phase 1 allows a Shadow ceiling")
    }

    /// The trip task with a bound of 2 and the opt-in `mode`.
    fn task(mode: Option<RevMode>) -> AgentTask {
        let mut task = trip_task(2);
        task.reversibility = mode;
        task
    }

    /// The `Shadow` analog of record row 12. The two delegations still run
    /// as two child runs at the same time. The parent counts each sibling
    /// as one opaque P step. The first sibling commits the unit, so the
    /// second is a would-be pivot Ask that opens unit 2. Each child counts
    /// its own unit, so the tree counts four. Each of the three runs counts
    /// its start (issue #3009). The delegation calls count at the class of
    /// the workflow tool. The run replays strictly.
    #[tokio::test(flavor = "multi_thread")]
    async fn under_shadow_two_siblings_count_two_opaque_p_steps() {
        let (_dir, db) = fresh_db();
        let mut rt = runtime(&db, shadow_harness(two_delegations()));
        let (exec, report) = run(&mut rt, &task(Some(RevMode::Shadow))).await;

        assert_eq!(report.stop, AgentStop::Completed);
        assert_eq!(children_started(&rt, exec).len(), 2, "one child run each");
        let counted = serde_json::to_value(report.reversibility.as_deref()).unwrap();
        assert_eq!(
            counted,
            json!({
                "calls": {"harness_verified": {"internal_clean": 2}},
                "opaque_steps": 2,
                "pivot_asks": 1,
                "shadow_starts": 3,
                "units": 4,
            }),
        );
        let replay = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(shadow_harness(two_delegations()))
            .with_execution_id(exec)
            .replay_from_events(rt.load_history(exec).unwrap())
            .await;
        assert!(
            matches!(replay.status, ReplayStatus::ReplaySucceeded),
            "{replay}"
        );
    }

    /// The root delegates to two peers in one turn. Each peer sends one
    /// email, then answers.
    fn two_emailing_delegations() -> Arc<FnModel> {
        FnModel::new(|request| {
            let input = first_user(request);
            if input == ROOT_INPUT {
                return if results(request).is_empty() {
                    tool_calls(
                        &[
                            (
                                "d1",
                                DELEGATE_TOOL,
                                json!({"agent": "flights", "task": "find flights"}),
                            ),
                            (
                                "d2",
                                DELEGATE_TOOL,
                                json!({"agent": "hotels", "task": "find hotels"}),
                            ),
                        ],
                        3,
                    )
                } else {
                    text("trip planned", 3)
                };
            }
            if results(request).is_empty() {
                let id = if input == "find flights" { "ef" } else { "eh" };
                tool_calls(&[(id, "email", json!({}))], 1)
            } else {
                text(&format!("done: {input}"), 2)
            }
        })
    }

    /// An app email tool. It declares `Irreversible` at `External`, so its
    /// role is P.
    fn email() -> Arc<dyn Tool> {
        FnTool::new(
            "email",
            "Send an email.",
            json!({"type": "object"}),
            |_| async { Ok(json!("sent")) },
        )
        .effect(ToolEffect::External)
        .reversibility(Reversibility::Irreversible)
        .shared()
    }

    /// A waiver of the email cell for a run. The table then allows each
    /// email, so the pivot rule is the only term that asks.
    fn waiver() -> Waiver {
        serde_json::from_value(json!({
            "kind": "native",
            "tool": "email",
            "scope": "external",
            "class": "irreversible",
            "sources": [WaiverSource::Run],
            "expires_at": null,
        }))
        .unwrap()
    }

    /// The trip harness with the email tool, its waiver and an `Enforce`
    /// ceiling.
    fn enforce_harness(model: Arc<FnModel>) -> AgentHarness {
        trip_harness(model)
            .tool(email())
            .waiver(waiver())
            .unwrap()
            .reversibility_ceiling(RevMode::Enforce)
            .expect("phase 2 allows an Enforce ceiling")
    }

    /// Record row 12, `Enforce` half (issue #3030). The fan-out bound under
    /// `Enforce` is 1, so the two delegations run inline, one after the
    /// other, and start no child run. A bound of one names no
    /// `SerialReason`. The email of the first child commits the unit. The
    /// email of the second child is the second pivot, so it parks with the
    /// boundary text. Its approval opens unit 2. The run replays strictly.
    #[tokio::test(flavor = "multi_thread")]
    async fn under_enforce_two_delegations_run_serially_and_the_second_pivot_asks() {
        let (_dir, db) = fresh_db();
        let mut rt = runtime(&db, enforce_harness(two_emailing_delegations()));
        let mut task = task(Some(RevMode::Enforce));
        task.waivers = vec![waiver()].into();
        let exec = sqlite::start(&mut rt, &task).unwrap();
        let mut waits = Vec::new();
        let state = loop {
            match rt.run_until_blocked(exec).await.unwrap() {
                RunState::WaitingSignal(signal) => {
                    let id = approval_call_id(&signal).unwrap().to_owned();
                    waits.push((id, notice_reason(&rt, exec, &signal)));
                    sqlite::decide(&mut rt, exec, &signal, &Approval::Approve).unwrap();
                }
                state => break state,
            }
        };
        let report = report(state);

        assert_eq!(report.stop, AgentStop::Completed);
        assert!(children_started(&rt, exec).is_empty(), "each ran inline");
        assert_eq!(serials(&report), [None, None], "no serial reason");
        assert_eq!(
            waits,
            [(
                "eh".to_owned(),
                "point of no return: approving ends unit 1, and its 1 earlier step can no \
                 longer be undone"
                    .to_owned(),
            )],
        );
        let counted = serde_json::to_value(report.reversibility.as_deref()).unwrap();
        assert_eq!(counted["pivot_asks"], json!(1), "{counted}");
        assert_eq!(counted["units"], json!(2), "{counted}");
        assert_eq!(counted["opaque_steps"], Value::Null, "{counted}");
        let replay = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(enforce_harness(two_emailing_delegations()))
            .with_execution_id(exec)
            .replay_from_events(rt.load_history(exec).unwrap())
            .await;
        assert!(
            matches!(replay.status, ReplayStatus::ReplaySucceeded),
            "{replay}"
        );
    }

    /// The reason of the approval notice of the wait `signal`.
    fn notice_reason(rt: &SqliteRuntime, exec: ExecutionId, signal: &str) -> String {
        rt.load_history(exec)
            .unwrap()
            .iter()
            .filter_map(|event| match event {
                WorkflowEvent::ActivityScheduled { name, input, .. }
                    if name == "agent_approval_notice" =>
                {
                    Some(input)
                }
                _ => None,
            })
            .find(|input| input["signal"] == signal)
            .and_then(|input| input["reason"].as_str().map(str::to_owned))
            .unwrap_or_else(|| panic!("no notice for {signal}"))
    }

    /// A run with no opt-in fans out as before and counts nothing. Its
    /// children carry no mode.
    #[tokio::test(flavor = "multi_thread")]
    async fn with_no_opt_in_the_fan_out_counts_nothing() {
        let (_dir, db) = fresh_db();
        let mut rt = runtime(&db, shadow_harness(two_delegations()));
        let (exec, report) = run(&mut rt, &task(None)).await;

        assert_eq!(report.stop, AgentStop::Completed);
        assert!(report.reversibility.is_none());
        let children = children_started(&rt, exec);
        assert_eq!(children.len(), 2, "one child run each");
        for child in children {
            assert_eq!(child.get("reversibility"), None::<&Value>, "{child}");
        }
    }
}
