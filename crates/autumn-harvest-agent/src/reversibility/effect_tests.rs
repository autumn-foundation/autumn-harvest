//! The effect activity body (issue #3037).
//!
//! `AgentHarness::tool_effect_with_starts` runs a guarded write. Section
//! 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! precondition binding. Each refusal comes before the tool runs.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::error::{AgentError, ErrorKind};
use crate::harness::AgentHarness;
use crate::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse};
use crate::reversibility::{
    EFFECT_NOT_OPTED_IN, Executed, GUARD_ON_PLAIN_CALL, Inverse, IrreversibleEffect, OutcomeKind,
    PRECONDITION_WITHOUT_CAPTURE, Precondition, Residue, Reversibility, Role, TargetRef,
    UNKNOWN_PRECONDITION, UNKNOWN_UNDO_INTENT, UndoIntent, UndoToken, Violation,
};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::types::{ToolCallRequest, ToolOutcome};

/// A model that an effect never calls.
#[derive(Debug)]
struct NoModel;

impl AgentModel for NoModel {
    fn chat<'a>(
        &'a self,
        _request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        let err = AgentError::new(ErrorKind::Config, "an effect asks no model");
        Box::pin(std::future::ready(Err(err)))
    }
}

/// The name of the test tool.
const WRITE: &str = "write_x";

/// How the test tool echoes the precondition that it read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Echo {
    Same,
    Missing,
    Different,
}

/// A `Write` tool that counts each plain and each guarded run.
#[derive(Debug)]
struct Writer {
    echo: Echo,
    captures: bool,
    compensates: bool,
    plain: AtomicUsize,
    guarded: AtomicUsize,
    seen: Mutex<Vec<Option<Precondition>>>,
}

impl Writer {
    fn new(echo: Echo, captures: bool, compensates: bool) -> Arc<Self> {
        Arc::new(Self {
            echo,
            captures,
            compensates,
            plain: AtomicUsize::new(0),
            guarded: AtomicUsize::new(0),
            seen: Mutex::new(Vec::new()),
        })
    }

    fn runs(&self) -> (usize, usize) {
        (
            self.plain.load(Ordering::SeqCst),
            self.guarded.load(Ordering::SeqCst),
        )
    }
}

impl Tool for Writer {
    fn name(&self) -> &'static str {
        WRITE
    }

    fn description(&self) -> &'static str {
        "Write the target."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    fn captures(&self) -> bool {
        self.captures
    }

    fn compensates(&self) -> bool {
        self.compensates
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        self.plain.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(json!("plain"))))
    }

    fn execute_effect<'a>(
        &'a self,
        _input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Executed, AgentError>> {
        self.guarded.fetch_add(1, Ordering::SeqCst);
        self.seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(ctx.precondition.clone());
        let token = UndoToken::new(
            ctx.effect_key(),
            TargetRef::new("counter:1").expect("a short target"),
            Inverse::Restore,
        );
        let mut executed = Executed::new(json!("guarded")).with_undo(token);
        executed = match (self.echo, ctx.precondition.clone()) {
            (Echo::Same, Some(sent)) => executed.with_precondition_echo(sent),
            (Echo::Different, _) => executed.with_precondition_echo(if_match("other")),
            (Echo::Same | Echo::Missing, _) => executed,
        };
        Box::pin(std::future::ready(Ok(executed)))
    }
}

fn if_match(version: &str) -> Precondition {
    Precondition::IfMatch {
        version: version.to_owned(),
    }
}

fn harness(tool: &Arc<Writer>) -> AgentHarness {
    AgentHarness::new(Arc::new(NoModel)).tool(Arc::clone(tool) as Arc<dyn Tool>)
}

/// An opted-in request for the test tool.
fn request() -> ToolCallRequest {
    serde_json::from_value(json!({
        "run_id": "run-1",
        "step": 0,
        "call": {"id": "c1", "name": WRITE, "arguments": {"n": 7}},
        "rev": {
            "bound": "irreversible",
            "scope": "write",
            "retriable": false,
            "speculative": false,
            "mode": "shadow",
            "vocab": 1,
        },
    }))
    .expect("the request decodes")
}

fn guarded(precondition: Option<Precondition>, intent: Option<UndoIntent>) -> ToolCallRequest {
    let mut request = request();
    request.precondition = precondition;
    request.undo_intent = intent;
    request
}

async fn effect(harness: &AgentHarness, request: ToolCallRequest) -> ToolOutcome {
    harness
        .tool_effect_with_starts(request, CancellationToken::new(), None, 0)
        .await
        .expect("a harness is installed")
}

async fn call(harness: &AgentHarness, request: ToolCallRequest) -> ToolOutcome {
    harness
        .tool_call_with_starts(request, CancellationToken::new(), None, 0)
        .await
        .expect("a harness is installed")
}

/// Assert that `outcome` is a refusal with `text` before any effect.
fn assert_refused(outcome: &ToolOutcome, text: &str) {
    assert!(outcome.is_error, "{outcome:?}");
    assert!(outcome.content.contains(text), "{outcome:?}");
    assert_eq!(outcome.kind, Some(OutcomeKind::NoEffect), "{outcome:?}");
    assert!(outcome.undo.is_none(), "{outcome:?}");
    assert!(outcome.violations.is_empty(), "{outcome:?}");
}

/// Issue #3037 (M6, R12). The plain activity never passes a precondition
/// or an undo intent to the tool. It refuses such a request before the
/// tool runs.
#[tokio::test]
async fn the_plain_call_refuses_a_precondition_and_an_undo_intent() {
    let tool = Writer::new(Echo::Same, true, true);
    let harness = harness(&tool);
    let cases = [
        guarded(Some(if_match("0")), None),
        guarded(None, Some(UndoIntent::Token)),
        guarded(Some(Precondition::Unknown), Some(UndoIntent::Unknown)),
    ];
    for request in cases {
        let outcome = call(&harness, request).await;
        assert_refused(&outcome, GUARD_ON_PLAIN_CALL);
    }
    assert_eq!(tool.runs(), (0, 0));
    let outcome = call(&harness, request()).await;
    assert!(!outcome.is_error, "{outcome:?}");
    assert!(outcome.undo.is_none(), "{outcome:?}");
    assert_eq!(tool.runs(), (1, 0));
}

/// Issue #3037, lesson (d) of the phase 3 brief. The effect activity
/// refuses a request with no opt-in, and an `Unknown` precondition. It
/// also refuses a precondition for a tool that does not capture, and an
/// `Unknown` undo intent. Each refusal is `NoEffect`, and the tool never
/// runs.
#[tokio::test]
async fn the_effect_refuses_each_request_that_it_cannot_guard() {
    let capturing = Writer::new(Echo::Same, true, true);
    let mut plain = guarded(Some(if_match("0")), None);
    plain.rev = None;
    let outcome = effect(&harness(&capturing), plain).await;
    assert!(outcome.is_error, "{outcome:?}");
    assert!(outcome.content.contains(EFFECT_NOT_OPTED_IN), "{outcome:?}");
    let cases = [
        (
            guarded(Some(Precondition::Unknown), None),
            UNKNOWN_PRECONDITION,
        ),
        (
            guarded(None, Some(UndoIntent::Unknown)),
            UNKNOWN_UNDO_INTENT,
        ),
    ];
    for (request, text) in cases {
        let outcome = effect(&harness(&capturing), request).await;
        assert_refused(&outcome, text);
    }
    assert_eq!(capturing.runs(), (0, 0));
    let blind = Writer::new(Echo::Same, false, true);
    let outcome = effect(&harness(&blind), guarded(Some(if_match("0")), None)).await;
    assert_refused(&outcome, PRECONDITION_WITHOUT_CAPTURE);
    assert_eq!(blind.runs(), (0, 0));
}

/// Issue #3037. The effect activity runs `execute_effect` with the
/// precondition of the request. A matching echo records no violation. The
/// token stays only with the intent `Token` and a tool that compensates.
#[tokio::test]
async fn the_effect_passes_the_precondition_and_keeps_a_token_only_on_intent() {
    let cases = [
        (true, Some(UndoIntent::Token), true),
        (true, None, false),
        (false, Some(UndoIntent::Token), false),
    ];
    for (compensates, intent, kept) in cases {
        let tool = Writer::new(Echo::Same, true, compensates);
        let outcome = effect(&harness(&tool), guarded(Some(if_match("0")), intent)).await;
        let at = format!("{compensates} {intent:?}");
        assert!(!outcome.is_error, "{at} {outcome:?}");
        assert_eq!(outcome.kind, Some(OutcomeKind::Effect), "{at}");
        assert!(outcome.violations.is_empty(), "{at}");
        assert_eq!(outcome.undo.is_some(), kept, "{at}");
        assert_eq!(tool.runs(), (0, 1), "{at}");
        let seen = tool
            .seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        assert_eq!(seen, [Some(if_match("0"))], "{at}");
    }
}

/// Issue #3037. A missing or different echo records
/// [`Violation::PreconditionEcho`]. The call still ran, so the outcome is
/// an effect, and its token goes.
#[tokio::test]
async fn a_missing_or_different_echo_records_a_violation() {
    for echo in [Echo::Missing, Echo::Different] {
        let tool = Writer::new(echo, true, true);
        let request = guarded(Some(if_match("0")), Some(UndoIntent::Token));
        let outcome = effect(&harness(&tool), request).await;
        assert_eq!(outcome.kind, Some(OutcomeKind::Effect), "{echo:?}");
        assert_eq!(
            outcome.violations,
            [Violation::PreconditionEcho],
            "{echo:?}"
        );
        assert!(outcome.undo.is_none(), "{echo:?}");
        assert_eq!(tool.runs(), (0, 1), "{echo:?}");
    }
    // A call with no precondition needs no echo.
    let tool = Writer::new(Echo::Missing, true, true);
    let outcome = effect(&harness(&tool), guarded(None, Some(UndoIntent::Token))).await;
    assert!(outcome.violations.is_empty(), "{outcome:?}");
    assert!(outcome.undo.is_some(), "{outcome:?}");
}

/// A `Write` tool of class `Residue` that compensates. Each call returns a
/// token and reports `residue` and `irreversible`.
#[derive(Debug)]
struct Reporter {
    residue: Vec<Residue>,
    irreversible: Vec<IrreversibleEffect>,
}

impl Tool for Reporter {
    fn name(&self) -> &'static str {
        WRITE
    }

    fn description(&self) -> &'static str {
        "Write the target and report what stays."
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
        Box::pin(std::future::ready(Ok(json!("plain"))))
    }

    fn execute_effect<'a>(
        &'a self,
        _input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Executed, AgentError>> {
        let token = UndoToken::new(
            ctx.effect_key(),
            TargetRef::new("mail:1").expect("a short target"),
            Inverse::Restore,
        );
        let mut executed = Executed::new(json!("sent")).with_undo(token);
        for residue in &self.residue {
            executed = executed.with_residue(residue.clone());
        }
        for effect in &self.irreversible {
            executed = executed.with_irreversible(effect.clone());
        }
        Box::pin(std::future::ready(Ok(executed)))
    }
}

/// Review fix of issue #3052. The effect activity copies the residue and
/// the irreversible effects that the tool reports onto the recorded
/// outcome. A reported irreversible effect survives each compensation, so
/// the recorded class is `Irreversible`, and the call is no C step.
#[tokio::test]
async fn the_effect_records_the_residue_and_the_irreversible_effects_of_the_tool() {
    let residue = Residue::SideChannel {
        code: "audit_log".to_owned(),
    };
    let delivered = IrreversibleEffect::Delivered {
        code: "mail_sent".to_owned(),
    };
    let cases = [
        (vec![residue.clone()], Vec::new(), Reversibility::Residue),
        (
            vec![residue.clone()],
            vec![delivered.clone()],
            Reversibility::Irreversible,
        ),
    ];
    for (reported, irreversible, class) in cases {
        let tool = Arc::new(Reporter {
            residue: reported.clone(),
            irreversible: irreversible.clone(),
        });
        let harness = AgentHarness::new(Arc::new(NoModel)).tool(Arc::clone(&tool) as Arc<dyn Tool>);
        let outcome = effect(&harness, guarded(None, Some(UndoIntent::Token))).await;
        let at = format!("{irreversible:?}");
        assert!(!outcome.is_error, "{at} {outcome:?}");
        assert_eq!(outcome.residue, reported, "{at}");
        assert_eq!(outcome.irreversible, irreversible, "{at}");
        let recorded = outcome
            .class
            .as_ref()
            .expect("an opted-in call records a class");
        assert_eq!(recorded.class, class, "{at}");
        let role = crate::reversibility::kernel::role_in(Some(recorded), true);
        let step = if class == Reversibility::Irreversible {
            Role::P
        } else {
            Role::C
        };
        assert_eq!(role, step, "{at}");
        assert!(
            outcome.undo.is_some(),
            "the token still undoes the rest: {at}"
        );
        // A captured call folds by its accepted class. An enforced
        // precondition lowers it to `Clean`, but never below the report.
        let lifted = crate::reversibility::RevRun {
            mode: crate::reversibility::RevMode::Enforce,
            vocab: crate::reversibility::BASE_VOCAB,
            unknown_outcome: true,
            compensation: true,
        };
        let (folded, _) = crate::reversibility::landing::fold_accepted(
            Some(recorded),
            &crate::reversibility::landing::Reached::Ran(&outcome),
            false,
            lifted,
            Some(Reversibility::Clean),
            true,
        );
        assert_eq!(folded, Some(step), "the fold keeps the report: {at}");
    }
}
