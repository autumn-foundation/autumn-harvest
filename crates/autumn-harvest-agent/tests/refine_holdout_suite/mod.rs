//! The parts that the held-out tests of both backends share (issue #3099).
//!
//! A scripted editor gives one overlay to each stage. A scripted model
//! answers each held-out item from the system prompt. So a test picks the
//! overlay, and the model gives the two held-out scores.

// Each test file uses a part of this module.
#![allow(dead_code)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use autumn_harvest::types::ExecutionId;
use autumn_harvest_agent::refine::{
    Charge, ComposeContext, HoldoutScore, HoldoutVerdict, OverlayComposer, RefineInput, RefineMode,
    RefineReport,
};
use autumn_harvest_agent::sampling::{ScorerRef, SweepItem, SweepItems};
use autumn_harvest_agent::{
    AgentError, AgentHarness, AgentModel, AgentProfile, AgentTask, BoxFuture, ChatRequest,
    ChatResponse, ChatRole, ContentPart, ErrorKind, ExactMatch, FiniteF64, FnTool, OverlayProposer,
    OverlayVersion, ProfileOverlay, ProposeContext, ProposerReply, StopReason, TokenUsage, Tool,
    ToolEffect,
};
use serde_json::json;

/// The registered system prompt. It gives two right answers of four.
pub const BASE: &str = "Help the user. Take your time and explain each step.";

/// The prompt of an edit that gives four right answers.
pub const BETTER: &str = "Help the user. Take your time and explain each step. Check it twice.";

/// The prompt of an edit that is longer and gives the answers of [`BASE`].
pub const LONGER: &str = "Help the user. Take your time and explain each step. Be polite.";

/// The prompt of an edit that is shorter and gives the answers of [`BASE`].
pub const SHORTER: &str = "Help the user.";

/// The prompt of an edit that is shorter and gives no right answer.
pub const WORSE: &str = "Guess.";

/// The task of the source run.
pub const SOURCE_TASK: &str = "Check the refund.";

/// The text that opens each held-out item, and no other input.
pub const HELD: &str = "held-out";

/// The tokens of each model call.
pub const CALL_TOKENS: u64 = 15;

/// The four held-out items. [`BASE`] is right on the first two.
pub fn items() -> Vec<SweepItem> {
    (0..4)
        .map(|n| SweepItem::new(format!("{HELD} {n}")).expected(format!("yes {n}")))
        .collect()
}

pub fn exact() -> ScorerRef {
    ScorerRef::deterministic(ExactMatch::ID).unwrap()
}

/// The text of the messages of `role`.
fn text_of(request: &ChatRequest, role: ChatRole) -> String {
    request
        .messages
        .iter()
        .filter(|message| message.role == role)
        .flat_map(|message| message.content.iter())
        .filter_map(|part| match part {
            ContentPart::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect()
}

/// A change that a test makes between the two sweeps.
pub struct Hook(pub Box<dyn FnOnce() + Send>);

impl std::fmt::Debug for Hook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hook")
    }
}

/// A model that answers each held-out item from the system prompt.
#[derive(Debug, Default)]
pub struct Model {
    requests: Mutex<Vec<ChatRequest>>,
    /// Refuse each held-out call under a prompt other than [`BASE`].
    pub down: AtomicBool,
    /// Ask for the write tool before the answer of each held-out item.
    pub pays: AtomicBool,
    /// Called once, after the base answered each held-out item.
    pub between: Mutex<Option<Hook>>,
    /// The runs of the write tool.
    pub paid: Arc<AtomicUsize>,
}

impl Model {
    /// The system prompt of each held-out call, in call order.
    pub fn held_out(&self) -> Vec<String> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| text_of(request, ChatRole::User).starts_with(HELD))
            .map(|request| text_of(request, ChatRole::System))
            .collect()
    }

    pub fn calls(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

impl AgentModel for Model {
    fn chat<'a>(
        &'a self,
        request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        self.requests.lock().unwrap().push(request.clone());
        if self.held_out().len() == items().len()
            && let Some(hook) = self.between.lock().unwrap().take()
        {
            (hook.0)();
        }
        let system = text_of(request, ChatRole::System);
        let user = text_of(request, ChatRole::User);
        let answered = request
            .messages
            .iter()
            .any(|message| message.role == ChatRole::Tool);
        if self.pays.load(Ordering::SeqCst) && user.starts_with(HELD) && !answered {
            return Box::pin(std::future::ready(Ok(ChatResponse {
                content: vec![ContentPart::ToolCall {
                    id: "pay".to_owned(),
                    name: "refund".to_owned(),
                    arguments: json!({}),
                }],
                stop_reason: StopReason::ToolUse,
                usage: TokenUsage::new(10, 5),
            })));
        }
        let text = match user.strip_prefix(HELD).map(str::trim) {
            None => "done".to_owned(),
            Some(_) if self.down.load(Ordering::SeqCst) && !system.contains(BASE) => {
                let err = AgentError::new(ErrorKind::Provider, "the provider is down");
                return Box::pin(std::future::ready(Err(err)));
            }
            Some(n) if system.contains(BETTER) => format!("yes {n}"),
            Some(_) if system.contains(WORSE) => "no".to_owned(),
            Some(n) if matches!(n, "0" | "1") => format!("yes {n}"),
            Some(_) => "no".to_owned(),
        };
        Box::pin(std::future::ready(Ok(ChatResponse {
            content: vec![ContentPart::Text(text)],
            stop_reason: StopReason::EndTurn,
            usage: TokenUsage::new(10, 5),
        })))
    }
}

/// An editor that gives one system prompt in each stage. It records the
/// debug text of each context that it reads.
#[derive(Debug)]
pub struct Editor {
    system: String,
    pub read: Mutex<Vec<String>>,
}

impl Editor {
    pub fn new(system: &str) -> Arc<Self> {
        Arc::new(Self {
            system: system.to_owned(),
            read: Mutex::new(Vec::new()),
        })
    }

    fn reply(&self, context: String) -> ProposerReply {
        self.read.lock().unwrap().push(context);
        ProposerReply::Overlay(prompt(&self.system))
    }
}

/// An overlay that sets the system prompt only.
pub fn prompt(system: &str) -> ProfileOverlay {
    ProfileOverlay {
        system: Some(system.to_owned()),
        ..ProfileOverlay::default()
    }
}

impl OverlayProposer for Editor {
    fn propose<'a>(
        &'a self,
        context: &'a ProposeContext<'a>,
    ) -> BoxFuture<'a, Result<ProposerReply, AgentError>> {
        context.charge(Charge::new(Some("scripted"), TokenUsage::new(1, 1)));
        let reply = self.reply(format!("{context:?}"));
        Box::pin(std::future::ready(Ok(reply)))
    }
}

impl OverlayComposer for Editor {
    fn compose<'a>(
        &'a self,
        context: &'a ComposeContext<'a>,
    ) -> BoxFuture<'a, Result<ProposerReply, AgentError>> {
        context.charge(Charge::new(Some("scripted"), TokenUsage::new(1, 1)));
        let reply = self.reply(format!("{context:?}"));
        Box::pin(std::future::ready(Ok(reply)))
    }
}

/// A tool with a write effect that counts its runs in `paid`.
fn write_tool(paid: &Arc<AtomicUsize>) -> Arc<dyn Tool> {
    let paid = Arc::clone(paid);
    FnTool::new(
        "refund",
        "Pay a refund.",
        json!({"type": "object"}),
        move |_| {
            paid.fetch_add(1, Ordering::SeqCst);
            async { Ok(json!({"paid": true})) }
        },
    )
    .effect(ToolEffect::Write)
    .shared()
}

/// A harness of `kind` with no overlay store and no source reader.
pub fn harness(kind: &str, model: &Arc<Model>, editor: &Arc<Editor>) -> AgentHarness {
    AgentHarness::new(Arc::clone(model) as Arc<dyn AgentModel>)
        .agent(AgentProfile::new(kind).system(BASE).max_steps(20))
        .tool(write_tool(&model.paid))
        .scorer(Arc::new(ExactMatch::per_item()))
        .proposer(Arc::clone(editor) as Arc<dyn OverlayProposer>)
        .composer(Arc::clone(editor) as Arc<dyn OverlayComposer>)
}

/// The source task of `kind`.
pub fn source_task(kind: &str) -> AgentTask {
    let mut task = AgentTask::new(SOURCE_TASK).kind(kind);
    task.system = Some(BASE.to_owned());
    task
}

/// A refine of `run` with no held-out set.
pub fn plain(kind: &str, run: ExecutionId) -> RefineInput {
    RefineInput::new(kind, vec![run], 1, RefineMode::Sequential, 7)
}

/// A refine of `run` that checks the held-out [`items`].
pub fn held(kind: &str, run: ExecutionId) -> RefineInput {
    plain(kind, run).holdout(SweepItems::inline(items()), exact())
}

/// The version, the item count, the accepted count and the mean of `score`.
fn row(score: &HoldoutScore) -> (Option<OverlayVersion>, u32, u32, Option<f64>) {
    (
        score.overlay_version,
        score.items,
        score.accepted,
        score.mean_score.map(FiniteF64::get),
    )
}

/// Check that `report` holds `verdict` and both held-out scores.
///
/// `base` is the version of the base and its right answers. `accepted` is
/// the right answers of the chosen overlay.
pub fn assert_check(
    report: &RefineReport,
    verdict: &HoldoutVerdict,
    base: (Option<OverlayVersion>, u32),
    accepted: u32,
) {
    let check = report.holdout.as_ref().expect("a held-out check");
    assert_eq!(&check.verdict, verdict, "{check:?}");
    let trial = check.trial.expect("a stored version");
    assert_eq!(
        row(check.base.as_ref().expect("a base score")),
        (base.0, 4, base.1, Some(f64::from(base.1) / 4.0))
    );
    assert_eq!(
        row(check.candidate.as_ref().expect("a candidate score")),
        (
            Some(trial.version),
            4,
            accepted,
            Some(f64::from(accepted) / 4.0)
        )
    );
    let text = serde_json::to_string(report).unwrap();
    assert!(!text.contains(HELD), "the report holds no held-out item");
}
