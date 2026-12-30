//! The `sweep` workflow tool on SQLite (issue #2716).
//!
//! A parent run calls `sweep` once. The workflow runs one `agent_sweep`
//! child over the items. `docs/design/DESIGN-2716.md` maps each test to its
//! rule.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::num::NonZeroU32;
use std::sync::Arc;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_agent::sampling::{MAX_SWEEP_REASON_BYTES, SweepItemStatus, SweepStop};
use autumn_harvest_agent::workflow::agent_loop_info;
use autumn_harvest_agent::{
    AgentError, AgentHarness, AgentProfile, AgentReport, AgentStop, AgentTask, Answered, BoxFuture,
    ChatRequest, ContentPart, LoopGuard, SWEEP_TOOL, ScoreContext, ScoreInput, Scorer, SweepTool,
    SweepToolResult, Verdict, sqlite,
};
use common::{TryFnModel, answer, calls, report, runtime, tool_results};
use serde_json::{Value, json};

/// The kind of each item run.
const KIND: &str = "research";

/// The tokens of each model call of an item.
const ITEM_TOKENS: u32 = 7;

/// The label that each sweep result adds to the run.
const OUTSIDE: &str = "outside_text";

fn fresh_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let path = dir.path().join("agent.db");
    (dir, path)
}

/// The item text of `request`: the first text part that names a source.
fn item_text(request: &ChatRequest) -> String {
    request
        .messages
        .iter()
        .flat_map(|message| message.content.iter())
        .find_map(|part| match part {
            ContentPart::Text(text) if text.contains("Source: ") => Some(text.clone()),
            _ => None,
        })
        .unwrap_or_default()
}

fn offers_sweep(request: &ChatRequest) -> bool {
    request.tools.iter().any(|tool| tool.name == SWEEP_TOOL)
}

fn has_tool_result(request: &ChatRequest) -> bool {
    request
        .messages
        .iter()
        .flat_map(|message| message.content.iter())
        .any(|part| matches!(part, ContentPart::ToolResult { .. }))
}

/// A model for both sides. The parent calls `sweep` with `arguments` once,
/// then answers `done`. An item answers with the text after `Source: `.
fn model(arguments: Value) -> Arc<TryFnModel> {
    TryFnModel::new(move |request: &ChatRequest| {
        if offers_sweep(request) {
            if has_tool_result(request) {
                return answer("done", 3);
            }
            return calls(&[("c1", SWEEP_TOOL, arguments.clone())], 3);
        }
        let text = item_text(request);
        let source = text
            .rsplit("Source: ")
            .next()
            .unwrap_or_default()
            .to_owned();
        answer(&format!("read {source}"), ITEM_TOKENS)
    })
}

fn three_items() -> Value {
    json!({
        "instruction": "Summarize the source in one line.",
        "items": [
            {"label": "alpha", "source": "https://a.example"},
            {"label": "beta", "source": "https://b.example"},
            {"label": "gamma", "source": "https://c.example"}
        ]
    })
}

fn setting(ceiling: u32) -> SweepTool {
    let scorer = autumn_harvest_agent::sampling::ScorerRef::deterministic(Answered::ID).unwrap();
    SweepTool::new(KIND, NonZeroU32::new(ceiling).unwrap(), scorer)
        .max_items(3)
        .flow_label(OUTSIDE)
}

fn harness(model: Arc<TryFnModel>) -> AgentHarness {
    AgentHarness::new(model)
        .agent(
            AgentProfile::new(KIND)
                .system("You read one source.")
                .max_steps(4),
        )
        .scorer(Arc::new(Answered::new()))
}

fn task(sweep: Option<SweepTool>) -> AgentTask {
    let task = AgentTask::new("research three sources")
        .system("You plan.")
        .max_steps(5)
        .loop_guard(LoopGuard::disabled());
    match sweep {
        Some(sweep) => task.sweep(sweep),
        None => task,
    }
}

async fn run(model: &Arc<TryFnModel>, task: &AgentTask) -> (AgentReport, Vec<Value>) {
    let (_dir, db) = fresh_db();
    let mut rt = runtime(&db, harness(Arc::clone(model)));
    let exec = sqlite::start(&mut rt, task).unwrap();
    let report = report(rt.run_until_blocked(exec).await.unwrap());
    let results = tool_results(&report)
        .iter()
        .map(|text| serde_json::from_str(text).unwrap())
        .collect();
    (report, results)
}

fn item_requests(model: &TryFnModel) -> usize {
    model
        .requests()
        .iter()
        .filter(|request| !offers_sweep(request))
        .count()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sweep_call_returns_one_row_per_label_and_its_spend() {
    let model = model(three_items());
    let (report, results) = run(&model, &task(Some(setting(1_000)))).await;

    assert_eq!(report.stop, AgentStop::Completed);
    assert_eq!(results.len(), 1, "one sweep result");
    let result: SweepToolResult = serde_json::from_value(results[0].clone()).unwrap();
    let labels: Vec<&str> = result.items.iter().map(|row| row.label.as_str()).collect();
    assert_eq!(
        labels,
        ["alpha", "beta", "gamma"],
        "the rows keep the order"
    );
    for row in &result.items {
        assert!(row.ok, "{row:?}");
        assert_eq!(row.status, SweepItemStatus::Completed);
        assert_eq!(row.tokens, ITEM_TOKENS);
    }
    assert_eq!(
        result.text,
        "alpha: read https://a.example\n\nbeta: read https://b.example\n\ngamma: read https://c.example"
    );
    assert_eq!(result.stopped, SweepStop::Completed);
    assert_eq!(result.spent.ceiling, 1_000, "the result names the ceiling");
    assert_eq!(result.spent.total_tokens, 3 * ITEM_TOKENS);
    assert_eq!(item_requests(&model), 3, "one model call per item");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_parent_counts_the_spend_of_the_sweep_tree() {
    let model = model(three_items());
    let (report, _) = run(&model, &task(Some(setting(1_000)))).await;
    // Two parent turns of 3 tokens each, and three items.
    assert_eq!(report.usage.total(), 2 * 3 + 3 * ITEM_TOKENS);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sweep_result_marks_the_run_with_the_labels_of_the_setting() {
    let model = model(three_items());
    let (report, _) = run(&model, &task(Some(setting(1_000)))).await;
    assert!(
        report.flow_labels.contains(OUTSIDE),
        "{:?}",
        report.flow_labels
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_ceiling_stops_the_items_that_it_does_not_reach() {
    // One item at a time. The first item gets the whole ceiling and spends
    // 7. The second gets the 3 left and passes them. No token is left for
    // the third.
    let model = model(three_items());
    let (_, results) = run(&model, &task(Some(setting(10).concurrency(1)))).await;
    let result: SweepToolResult = serde_json::from_value(results[0].clone()).unwrap();
    let statuses: Vec<SweepItemStatus> = result.items.iter().map(|row| row.status).collect();
    assert_eq!(statuses[2], SweepItemStatus::NotRun, "{statuses:?}");
    assert!(!result.items[2].ok);
    assert_eq!(result.stopped, SweepStop::BudgetExceeded);
    assert!(item_requests(&model) < 3, "the third item makes no call");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_over_the_item_bound_is_refused_before_any_model_call() {
    let four = json!({
        "instruction": "Summarize.",
        "items": [
            {"label": "a", "source": "1"},
            {"label": "b", "source": "2"},
            {"label": "c", "source": "3"},
            {"label": "d", "source": "4"}
        ]
    });
    let model = model(four);
    let (report, results) = run(&model, &task(Some(setting(1_000)))).await;
    assert_eq!(report.stop, AgentStop::Completed);
    let error = results[0]["error"].as_str().unwrap();
    assert!(error.contains("at most 3 items"), "{error}");
    assert_eq!(item_requests(&model), 0);
    assert!(!report.flow_labels.contains(OUTSIDE), "no child ran");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_cannot_widen_the_ceiling() {
    let mut widened = three_items();
    widened["max_total_tokens"] = json!(9_999_999);
    let model = model(widened);
    let (_, results) = run(&model, &task(Some(setting(1_000)))).await;
    assert!(results[0]["error"].is_string(), "{}", results[0]);
    assert_eq!(item_requests(&model), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_run_without_the_setting_does_not_offer_the_tool() {
    let model = TryFnModel::new(|_request: &ChatRequest| answer("plain", 1));
    let (report, _) = run(&model, &task(None)).await;
    assert_eq!(report.text, "plain");
    assert!(
        model
            .requests()
            .iter()
            .all(|request| !offers_sweep(request))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_item_run_never_offers_the_tool() {
    let model = model(three_items());
    let profile = AgentProfile::new(KIND)
        .system("You read one source.")
        .sweep(setting(1_000));
    let harness = AgentHarness::new(Arc::clone(&model) as _)
        .agent(profile)
        .scorer(Arc::new(Answered::new()));
    let (_dir, db) = fresh_db();
    let mut rt = runtime(&db, harness);
    let exec = sqlite::start(&mut rt, &task(Some(setting(1_000)))).unwrap();
    let report = report(rt.run_until_blocked(exec).await.unwrap());
    assert_eq!(report.stop, AgentStop::Completed);
    // Only the two parent turns offer the tool. A draw drops the setting.
    let offered = model.requests().iter().filter(|r| offers_sweep(r)).count();
    assert_eq!(offered, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_policy_refusal_gives_an_error_result_and_the_run_goes_on() {
    // The default policy admits each scorer that calls no model. A judge
    // scorer is not admitted, so the sweep refuses before any model call.
    let judge = autumn_harvest_agent::sampling::ScorerRef::judge("judge", "m").unwrap();
    let refused = SweepTool::new(KIND, NonZeroU32::new(1_000).unwrap(), judge);
    let model = model(three_items());
    let (report, results) = run(&model, &task(Some(refused))).await;
    assert_eq!(report.stop, AgentStop::Completed);
    let error = results[0]["error"].as_str().unwrap();
    assert!(error.starts_with("the sweep failed"), "{error}");
    assert_eq!(item_requests(&model), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_parent_history_replays_clean() {
    let model = model(three_items());
    let (_dir, db) = fresh_db();
    let mut rt = runtime(&db, harness(Arc::clone(&model)));
    let exec = sqlite::start(&mut rt, &task(Some(setting(1_000)))).unwrap();
    let ended = report(rt.run_until_blocked(exec).await.unwrap());
    assert_eq!(ended.stop, AgentStop::Completed);
    let history = rt.load_history(exec).unwrap();
    let replay = WorkflowReplayer::new()
        .register(vec![agent_loop_info()])
        .with_execution_id(exec)
        .replay_from_events(history)
        .await;
    assert!(
        matches!(replay.status, ReplayStatus::ReplaySucceeded),
        "{replay}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sweep_takes_at_most_what_the_parent_has_left() {
    // The parent cap is 13. Its first turn spends 3, so the sweep gets 10
    // and not the ceiling of 1000.
    let model = model(three_items());
    let parent = task(Some(setting(1_000).concurrency(1))).max_total_tokens(13);
    let (_, results) = run(&model, &parent).await;
    let result: SweepToolResult = serde_json::from_value(results[0].clone()).unwrap();
    assert_eq!(
        result.spent.ceiling, 10,
        "the ceiling is what the parent has left"
    );
    assert_eq!(result.items[2].status, SweepItemStatus::NotRun);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parent_with_no_token_left_starts_no_sweep() {
    // The first turn spends the whole parent cap of 3.
    let model = model(three_items());
    let parent = task(Some(setting(1_000))).max_total_tokens(3);
    let (_dir, db) = fresh_db();
    let mut rt = runtime(&db, harness(Arc::clone(&model)));
    let exec = sqlite::start(&mut rt, &parent).unwrap();
    let _ = rt.run_until_blocked(exec).await.unwrap();
    assert_eq!(item_requests(&model), 0, "no item ran");
}

/// The inputs of each child that `exec` started under `workflow`.
fn child_inputs(
    rt: &autumn_harvest_sqlite::SqliteRuntime,
    exec: autumn_harvest_sqlite::ExecutionId,
    workflow: &str,
) -> Vec<(autumn_harvest_sqlite::ExecutionId, Value)> {
    rt.load_history(exec)
        .unwrap()
        .into_iter()
        .filter_map(|event| match event {
            WorkflowEvent::ChildWorkflowStarted {
                child_id,
                workflow_name,
                input,
            } if workflow_name == workflow => Some((child_id, input)),
            _ => None,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn each_item_starts_with_the_labels_of_the_parent() {
    let model = model(three_items());
    let mut parent = task(Some(setting(1_000)));
    parent.flow_labels.insert("private_data".to_owned());
    let (_dir, db) = fresh_db();
    let mut rt = runtime(&db, harness(Arc::clone(&model)));
    let exec = sqlite::start(&mut rt, &parent).unwrap();
    let ended = report(rt.run_until_blocked(exec).await.unwrap());
    assert_eq!(ended.stop, AgentStop::Completed);

    let sweeps = child_inputs(&rt, exec, "agent_sweep");
    assert_eq!(sweeps.len(), 1);
    let (sweep_id, input) = &sweeps[0];
    assert_eq!(input["flow_labels"], json!(["private_data"]));
    let items = child_inputs(&rt, *sweep_id, "agent_sample");
    assert_eq!(items.len(), 3);
    for (_, item) in &items {
        assert_eq!(item["flow_labels"], json!(["private_data"]), "{item}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_parent_gives_read_only_draws() {
    let model = model(three_items());
    let mut parent = task(Some(setting(1_000)));
    parent.read_only = true;
    let (_dir, db) = fresh_db();
    let mut rt = runtime(&db, harness(Arc::clone(&model)));
    let exec = sqlite::start(&mut rt, &parent).unwrap();
    let ended = report(rt.run_until_blocked(exec).await.unwrap());
    assert_eq!(ended.stop, AgentStop::Completed);

    let sweeps = child_inputs(&rt, exec, "agent_sweep");
    let (sweep_id, input) = &sweeps[0];
    assert_eq!(input["read_only"], json!(true));
    for (_, item) in child_inputs(&rt, *sweep_id, "agent_sample") {
        assert_eq!(item["read_only"], json!(true), "{item}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_labels_that_an_item_exercised_join_the_parent() {
    use autumn_harvest_agent::{FlowRules, FnTool, Rule, ToolEffect};

    // Each item reads a labelled tool before it answers. The setting adds
    // no label, so the label can come only from the items.
    let arguments = three_items();
    let model = TryFnModel::new(move |request: &ChatRequest| {
        if offers_sweep(request) {
            if has_tool_result(request) {
                return answer("done", 3);
            }
            return calls(&[("c1", SWEEP_TOOL, arguments.clone())], 3);
        }
        if has_tool_result(request) {
            return answer("read it", ITEM_TOKENS);
        }
        calls(&[("s1", "secret", json!({}))], ITEM_TOKENS)
    });
    let secret = FnTool::new(
        "secret",
        "Read a secret.",
        json!({"type": "object"}),
        |_| async { Ok(json!("s")) },
    )
    .effect(ToolEffect::ReadOnly)
    .label("private_data")
    .shared();
    // Labels are recorded only under flow rules.
    let rules = FlowRules::new().forbid(
        ["private_data", "effect:external"],
        Rule::Deny("no send after a secret".into()),
    );
    let harness = harness(Arc::clone(&model)).tool(secret).flow_rules(rules);
    let scorer = autumn_harvest_agent::sampling::ScorerRef::deterministic(Answered::ID).unwrap();
    let plain = SweepTool::new(KIND, NonZeroU32::new(1_000).unwrap(), scorer);
    let (_dir, db) = fresh_db();
    let mut rt = runtime(&db, harness);
    let exec = sqlite::start(&mut rt, &task(Some(plain))).unwrap();
    let ended = report(rt.run_until_blocked(exec).await.unwrap());
    assert_eq!(ended.stop, AgentStop::Completed);
    assert!(
        ended.flow_labels.contains("private_data"),
        "{:?}",
        ended.flow_labels
    );
}

/// A scorer that grades each source. Alpha passes in part. Beta fails with
/// a short reason. Gamma fails with a reason over the bound of a row.
#[derive(Debug)]
struct Graded;

impl Graded {
    const ID: &'static str = "graded";
}

impl Scorer for Graded {
    fn id(&self) -> &'static str {
        Self::ID
    }

    fn score<'a>(
        &'a self,
        input: &'a ScoreInput,
        _cx: &'a ScoreContext<'_>,
    ) -> BoxFuture<'a, Result<Verdict, AgentError>> {
        Box::pin(async move {
            if input.answer.contains("a.example") {
                Verdict::score(0.5)
            } else if input.answer.contains("b.example") {
                Ok(Verdict::reject("the quote is not in the source"))
            } else {
                Ok(Verdict::reject("x".repeat(4 * MAX_SWEEP_REASON_BYTES)))
            }
        })
    }
}

/// Run a parent whose sweep uses the scorer [`Graded`]. Return its history
/// and its one sweep result.
async fn graded_run() -> (
    autumn_harvest_sqlite::ExecutionId,
    Vec<WorkflowEvent>,
    SweepToolResult,
) {
    let model = model(three_items());
    let scorer = autumn_harvest_agent::sampling::ScorerRef::deterministic(Graded::ID).unwrap();
    let setting = SweepTool::new(KIND, NonZeroU32::new(1_000).unwrap(), scorer);
    let (_dir, db) = fresh_db();
    let mut rt = runtime(&db, harness(model).scorer(Arc::new(Graded)));
    let exec = sqlite::start(&mut rt, &task(Some(setting))).unwrap();
    let ended = report(rt.run_until_blocked(exec).await.unwrap());
    assert_eq!(ended.stop, AgentStop::Completed);
    let result = serde_json::from_str(&tool_results(&ended)[0]).unwrap();
    (exec, rt.load_history(exec).unwrap(), result)
}

async fn replay(
    exec: autumn_harvest_sqlite::ExecutionId,
    history: Vec<WorkflowEvent>,
) -> autumn_harvest::testing::ReplayReport {
    WorkflowReplayer::new()
        .register(vec![agent_loop_info()])
        .with_execution_id(exec)
        .replay_from_events(history)
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn each_row_tells_the_model_the_verdict_of_its_scorer() {
    let (_, _, result) = graded_run().await;
    let [alpha, beta, gamma] = result.items.as_slice() else {
        panic!("three rows: {:?}", result.items);
    };
    assert!(alpha.ok);
    assert_eq!(alpha.verdict, Some(Verdict::score(0.5).unwrap()));
    assert!(!beta.ok);
    assert_eq!(
        beta.verdict,
        Some(Verdict::reject("the quote is not in the source"))
    );
    assert!(!gamma.ok);
    let Some(Verdict::Reject(reason)) = &gamma.verdict else {
        panic!("a reject: {gamma:?}");
    };
    assert!(reason.starts_with("xxx"), "{reason}");
    assert!(reason.len() <= MAX_SWEEP_REASON_BYTES, "{}", reason.len());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_did_not_run_has_no_verdict() {
    let model = model(three_items());
    let (_, results) = run(&model, &task(Some(setting(10).concurrency(1)))).await;
    let row = &results[0]["items"][2];
    assert_eq!(row["status"], json!("not_run"), "{row}");
    assert!(row.get("verdict").is_none(), "{row}");
}

/// Remove the verdict of each row from each sweep result in `value`. That
/// is the shape that a worker from before issue #3100 recorded.
fn strip_verdicts(value: &mut Value) {
    match value {
        Value::String(text) => {
            if let Ok(mut result) = serde_json::from_str::<SweepToolResult>(text) {
                for row in &mut result.items {
                    row.verdict = None;
                }
                *text = serde_json::to_string(&result).unwrap();
            }
        }
        Value::Array(values) => values.iter_mut().for_each(strip_verdicts),
        Value::Object(map) => map.values_mut().for_each(strip_verdicts),
        _ => {}
    }
}

/// The rows of a sweep are part of the next model input, which history
/// records. A run from before the field must still replay to that input.
#[tokio::test(flavor = "multi_thread")]
async fn a_history_from_before_the_verdict_still_replays() {
    const MARKER: &str = "patch:agent_sweep_row_verdict";
    let is_marker = |event: &WorkflowEvent| matches!(event, WorkflowEvent::MarkerRecorded { name, .. } if name == MARKER);
    let (exec, history, _) = graded_run().await;
    assert_eq!(history.iter().filter(|event| is_marker(event)).count(), 1);
    let new = replay(exec, history.clone()).await;
    assert!(matches!(new.status, ReplayStatus::ReplaySucceeded), "{new}");

    let mut old = serde_json::to_value(
        history
            .into_iter()
            .filter(|event| !is_marker(event))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let before = old.clone();
    strip_verdicts(&mut old);
    assert_ne!(before, old, "the history holds the sweep rows");
    let old = replay(exec, serde_json::from_value(old).unwrap()).await;
    assert!(matches!(old.status, ReplayStatus::ReplaySucceeded), "{old}");
}

/// A sweep of an opted-in run (issue #3008, the `sweep` rows of section 5.4
/// of `docs/design/DESIGN-2972-0-types.md`).
///
/// Under `Shadow` a sweep whose draws may do more than read is one opaque P
/// step of the unit of the caller. A sweep whose draws only read is Local.
/// A refused sweep starts no child, so it is no step.
mod reversibility {
    use std::collections::BTreeSet;

    use autumn_harvest_agent::ToolEffect;
    use autumn_harvest_agent::reversibility::RevMode;

    use super::*;

    fn shadow_harness(model: Arc<TryFnModel>) -> AgentHarness {
        harness(model)
            .reversibility_ceiling(RevMode::Shadow)
            .expect("phase 1 allows a Shadow ceiling")
    }

    fn shadow_task() -> AgentTask {
        let mut task = task(Some(setting(1_000)));
        task.reversibility = Some(RevMode::Shadow);
        task
    }

    /// Run `task` to its end, check that its history replays strictly, and
    /// return its counters with the runtime and the run.
    async fn counters(
        model: &Arc<TryFnModel>,
        task: &AgentTask,
        rt: &mut autumn_harvest_sqlite::SqliteRuntime,
    ) -> (Value, autumn_harvest_sqlite::ExecutionId) {
        let exec = sqlite::start(rt, task).unwrap();
        let ended = report(rt.run_until_blocked(exec).await.unwrap());
        assert_eq!(ended.stop, AgentStop::Completed);
        let replay = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_execution_id(exec)
            .with_state(shadow_harness(Arc::clone(model)))
            .replay_from_events(rt.load_history(exec).unwrap())
            .await;
        assert!(
            matches!(replay.status, ReplayStatus::ReplaySucceeded),
            "{replay}"
        );
        let counters = serde_json::to_value(&ended.reversibility).unwrap();
        (counters, exec)
    }

    /// The effects of the draws are not known before the sweep runs. So a
    /// sweep of a caller with no effect bound is one opaque P step. Each
    /// item carries the mode to its draws.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_shadow_sweep_with_write_effects_counts_one_opaque_p_step() {
        let model = model(three_items());
        let (_dir, db) = fresh_db();
        let mut rt = runtime(&db, shadow_harness(Arc::clone(&model)));
        let (counters, exec) = counters(&model, &shadow_task(), &mut rt).await;
        assert_eq!(counters["opaque_steps"], json!(1), "{counters}");
        let sweeps = child_inputs(&rt, exec, "agent_sweep");
        let (sweep_id, input) = &sweeps[0];
        assert_eq!(input["reversibility"], json!("shadow"));
        for (_, item) in child_inputs(&rt, *sweep_id, "agent_sample") {
            assert_eq!(item["reversibility"], json!("shadow"), "{item}");
        }
    }

    /// A caller whose effects only read gives read-only draws, so its
    /// sweep is Local and counts no opaque step.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_read_only_sweep_counts_no_opaque_step() {
        let model = model(three_items());
        let (_dir, db) = fresh_db();
        let mut rt = runtime(&db, shadow_harness(Arc::clone(&model)));
        let mut task = shadow_task();
        task.allowed_effects = Some(BTreeSet::from([ToolEffect::ReadOnly]));
        let (counters, _) = counters(&model, &task, &mut rt).await;
        assert!(counters.get("opaque_steps").is_none(), "{counters}");
        assert_eq!(
            counters["calls"],
            json!({"harness_verified": {"internal_clean": 1}}),
            "a read-only sweep is a verified Local call"
        );
    }

    /// A sweep that the workflow refuses starts no child. It is no step,
    /// so it neither commits the unit nor counts.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_sweep_is_no_step() {
        let four = json!({
            "instruction": "Summarize.",
            "items": [
                {"label": "a", "source": "1"},
                {"label": "b", "source": "2"},
                {"label": "c", "source": "3"},
                {"label": "d", "source": "4"}
            ]
        });
        let model = model(four);
        let (_dir, db) = fresh_db();
        let mut rt = runtime(&db, shadow_harness(Arc::clone(&model)));
        let (counters, exec) = counters(&model, &shadow_task(), &mut rt).await;
        assert!(counters.get("opaque_steps").is_none(), "{counters}");
        assert!(
            child_inputs(&rt, exec, "agent_sweep").is_empty(),
            "a refused sweep starts no child"
        );
    }

    /// A caller with no opt-in sends no mode to its sweep, so the child
    /// input keeps its bytes.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_sweep_with_no_opt_in_sends_no_mode() {
        let model = model(three_items());
        let (_dir, db) = fresh_db();
        let mut rt = runtime(&db, harness(Arc::clone(&model)));
        let exec = sqlite::start(&mut rt, &task(Some(setting(1_000)))).unwrap();
        let ended = report(rt.run_until_blocked(exec).await.unwrap());
        assert_eq!(ended.reversibility, None);
        let sweeps = child_inputs(&rt, exec, "agent_sweep");
        assert!(sweeps[0].1.get("reversibility").is_none());
    }
}
