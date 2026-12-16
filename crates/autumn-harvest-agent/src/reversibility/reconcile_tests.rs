//! The reconcile of a call with an unknown outcome (issue #3023).
//!
//! The `agent_tool_reconcile` activity repeats the harness checks, then asks
//! [`Tool::reconcile`]. The workflow reads its result and gives the model
//! one result per call id. Section 5.5 of
//! `docs/design/DESIGN-2972-2-unknown-outcome.md` holds the rule.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES;
use serde_json::{Value, json};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::bounds::json_len;
use crate::error::{AgentError, ErrorKind};
use crate::harness::{AgentHarness, RECONCILE_FAILED, REPORT_RESERVE, max_tool_result_bytes};
use crate::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse};
use crate::reversibility::{
    Classified, Found, OUTCOME_UNKNOWN, OutcomeKind, ReconcileRequest, Reconciled, UnknownCause,
    UnknownOutcome, found, merged,
};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::types::{ToolCallRequest, ToolOutcome};

/// A model that a reconcile never calls.
#[derive(Debug)]
struct NoModel;

impl AgentModel for NoModel {
    fn chat<'a>(
        &'a self,
        _request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        let err = AgentError::new(ErrorKind::Config, "a reconcile asks no model");
        Box::pin(std::future::ready(Err(err)))
    }
}

/// The name of the test tool.
const SEND: &str = "send_x";

/// A `Write` tool whose reconcile gives `answer` and records its attempt.
#[derive(Debug)]
struct Answering {
    answer: fn() -> Result<Reconciled, AgentError>,
    reconciles: bool,
    attempts: Arc<Mutex<Vec<u32>>>,
}

impl Answering {
    fn new(answer: fn() -> Result<Reconciled, AgentError>) -> (Arc<Self>, Arc<Mutex<Vec<u32>>>) {
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let tool = Self {
            answer,
            reconciles: true,
            attempts: Arc::clone(&attempts),
        };
        (Arc::new(tool), attempts)
    }
}

impl Tool for Answering {
    fn name(&self) -> &'static str {
        SEND
    }

    fn description(&self) -> &'static str {
        "Send a message."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        let err = AgentError::new(ErrorKind::Tool, "a reconcile never executes");
        Box::pin(std::future::ready(Err(err)))
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    fn reconciles(&self) -> bool {
        self.reconciles
    }

    fn reconcile<'a>(
        &'a self,
        _input: Value,
        capture: Option<&'a Classified>,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Reconciled, AgentError>> {
        assert!(capture.is_none(), "phase 2 passes no capture");
        assert_eq!(ctx.run_id.as_str(), "run-1", "the key of the call");
        assert_eq!(ctx.call_id, "c1", "the key of the call");
        assert!(ctx.workspace.is_none(), "a reconcile loads no workspace");
        self.attempts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(ctx.attempt);
        Box::pin(std::future::ready((self.answer)()))
    }
}

/// The facts of an unknown outcome at attempt 2.
fn unknown() -> UnknownOutcome {
    UnknownOutcome {
        cause: UnknownCause::Timeout,
        reconcilable: true,
        attempt: 2,
    }
}

/// The reconcile request of one call to `name`.
fn request(name: &str) -> ReconcileRequest {
    let call: ToolCallRequest = serde_json::from_value(json!({
        "run_id": "run-1",
        "step": 0,
        "call": {"id": "c1", "name": name, "arguments": {"to": "ops"}},
    }))
    .unwrap();
    ReconcileRequest::new(call, unknown())
}

/// Run one reconcile of `tool` on a harness with the result cap `cap`.
async fn reconcile(
    tool: Arc<dyn Tool>,
    request: ReconcileRequest,
    cap: u64,
) -> Result<ToolOutcome, String> {
    AgentHarness::new(Arc::new(NoModel))
        .tool(tool)
        .max_result_bytes(cap)
        .tool_reconcile(request, CancellationToken::new(), None)
        .await
}

#[allow(
    clippy::unnecessary_wraps,
    reason = "each answer fits the fn pointer of the test tool"
)]
fn landed() -> Result<Reconciled, AgentError> {
    Ok(Reconciled::landed(json!("sent as #7")))
}

#[allow(
    clippy::unnecessary_wraps,
    reason = "each answer fits the fn pointer of the test tool"
)]
fn not_landed() -> Result<Reconciled, AgentError> {
    Ok(Reconciled::not_landed())
}

#[allow(
    clippy::unnecessary_wraps,
    reason = "each answer fits the fn pointer of the test tool"
)]
fn unknowable() -> Result<Reconciled, AgentError> {
    Ok(Reconciled::unknowable("no lookup by key"))
}

fn transient() -> Result<Reconciled, AgentError> {
    Err(AgentError::new(
        ErrorKind::Unavailable,
        "the lookup is down",
    ))
}

fn failed() -> Result<Reconciled, AgentError> {
    Err(AgentError::new(ErrorKind::Tool, "the lookup failed"))
}

#[allow(
    clippy::unnecessary_wraps,
    reason = "each answer fits the fn pointer of the test tool"
)]
fn escaped() -> Result<Reconciled, AgentError> {
    Ok(Reconciled::landed(json!("\u{1f}\\".repeat(4_000))))
}

fn attempts(of: &Mutex<Vec<u32>>) -> Vec<u32> {
    of.lock().unwrap_or_else(PoisonError::into_inner).clone()
}

/// Each answer maps to its kind. The reconcile reads the recorded attempt
/// plus one, the key of the call and no capture.
#[tokio::test]
async fn each_answer_maps_to_its_kind() {
    for (answer, kind) in [
        (landed as fn() -> _, OutcomeKind::Effect),
        (not_landed, OutcomeKind::NoEffect),
        (unknowable, OutcomeKind::Unknown),
        (failed, OutcomeKind::Unknown),
    ] {
        let (tool, seen) = Answering::new(answer);
        let outcome = reconcile(tool, request(SEND), DEFAULT_MAX_ACTIVITY_RESULT_BYTES)
            .await
            .unwrap();
        assert_eq!(outcome.kind, Some(kind), "{outcome:?}");
        assert_eq!(attempts(&seen), [3], "{kind:?}");
        assert_eq!(outcome.workspace, None);
        if kind == OutcomeKind::Effect {
            assert_eq!(outcome.content, "\"sent as #7\"");
            assert!(!outcome.is_error);
        }
    }
}

/// A transient failure is a retryable activity error, so the retry policy
/// runs the reconcile again until `schedule_to_close` (R10).
#[tokio::test]
async fn a_transient_failure_is_a_retryable_error() {
    let (tool, seen) = Answering::new(transient);
    let err = reconcile(tool, request(SEND), DEFAULT_MAX_ACTIVITY_RESULT_BYTES)
        .await
        .unwrap_err();
    assert!(err.contains(RECONCILE_FAILED), "{err}");
    assert!(err.contains("the lookup is down"), "{err}");
    assert_eq!(attempts(&seen), [3]);
}

/// The activity repeats the harness checks. Four cases stay unknown: a tool
/// out of the mandate, an unknown tool, a refused second check and a tool
/// that does not reconcile. The tool is never asked.
#[tokio::test]
async fn a_failed_check_stays_unknown_and_asks_no_tool() {
    let mut out_of_mandate = request(SEND);
    out_of_mandate.call.allowed_tools = Some(std::iter::once("other".to_owned()).collect());
    let mut read_only = request(SEND);
    read_only.call.read_only = true;
    for (case, request, reconciles) in [
        ("mandate", out_of_mandate, true),
        ("unknown tool", self::request("missing"), true),
        ("read-only run", read_only, true),
        ("no reconcile", request(SEND), false),
    ] {
        let (tool, seen) = Answering::new(landed);
        let tool = Arc::new(Answering {
            answer: tool.answer,
            reconciles,
            attempts: Arc::clone(&seen),
        });
        let outcome = reconcile(tool, request, DEFAULT_MAX_ACTIVITY_RESULT_BYTES)
            .await
            .unwrap();
        assert_eq!(outcome.kind, Some(OutcomeKind::Unknown), "{case}");
        assert!(attempts(&seen).is_empty(), "{case}");
    }
}

/// Lesson (a) of phase 1. A landed output full of escapes fits each
/// result cap, so the engine never rejects the result.
#[tokio::test]
async fn a_landed_output_fits_the_result_cap() {
    for cap in [256, 1_024, 2_048, 4_096, DEFAULT_MAX_ACTIVITY_RESULT_BYTES] {
        for answer in [escaped as fn() -> _, not_landed, unknowable] {
            let (tool, _) = Answering::new(answer);
            let outcome = reconcile(tool, request(SEND), cap).await.unwrap();
            assert!(json_len(&outcome) <= cap, "{cap}: {}", json_len(&outcome));
            if cap >= 1_024 {
                assert!(outcome.kind.is_some(), "{cap}: the kind fits");
            }
        }
    }
}

/// The request refuses an unknown field, so an older worker leaves the
/// call unresolved (#3011). A phase 2 worker refused the phase 3
/// `capture` this way. From issue #3042 on, `capture` decodes, and a
/// request without one keeps its phase 2 bytes.
#[test]
fn a_reconcile_request_refuses_an_unknown_field() {
    let mut value = serde_json::to_value(request(SEND)).unwrap();
    assert!(value.get("capture").is_none(), "{value}");
    let decoded: ReconcileRequest = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(decoded, request(SEND));
    let mut future = value.clone();
    future["entry_digest"] = json!("d1");
    let err = serde_json::from_value::<ReconcileRequest>(future).unwrap_err();
    assert!(err.to_string().contains("entry_digest"), "{err}");
    value["capture"] = json!({"class": "clean", "basis": {"kind": "declared"}, "target": "obj:1"});
    let decoded: ReconcileRequest = serde_json::from_value(value).unwrap();
    assert!(decoded.capture.is_some());
    let missing = json!({"call": serde_json::to_value(request(SEND).call).unwrap()});
    assert!(serde_json::from_value::<ReconcileRequest>(missing).is_err());
}

/// The workflow reads `Effect` as landed and `NoEffect` as not landed. A
/// missing kind, a catch-all kind, any other kind and an undecodable
/// result stay unresolved.
#[test]
fn the_workflow_reads_only_two_kinds_as_an_answer() {
    let with = |kind: Option<&str>| {
        let mut value = serde_json::to_value(ToolOutcome::ok("\"sent\"")).unwrap();
        if let Some(kind) = kind {
            value["kind"] = json!(kind);
        }
        found(value)
    };
    assert_eq!(with(Some("effect")), Found::Landed("\"sent\"".to_owned()));
    assert_eq!(with(Some("no_effect")), Found::NotLanded);
    for kind in [
        None,
        Some("unknown"),
        Some("awaiting_authorization"),
        Some("a_kind_of_a_newer_release"),
    ] {
        assert_eq!(with(kind), Found::Unresolved, "{kind:?}");
    }
    assert_eq!(found(json!("not an outcome")), Found::Unresolved);
}

/// A case per answer: the merged kind (V15) and the text that the model
/// reads. Only an unresolved call keeps its facts.
#[test]
fn each_answer_gives_one_merged_result() {
    let max = max_tool_result_bytes(DEFAULT_MAX_ACTIVITY_RESULT_BYTES);
    let call = || {
        let mut outcome = ToolOutcome::error("the connection reset");
        outcome.kind = Some(OutcomeKind::Unknown);
        outcome.unknown = Some(unknown());
        outcome
    };
    let landed = merged(call(), Found::Landed("\"sent\"".to_owned()), SEND, max);
    assert_eq!(landed.kind, Some(OutcomeKind::Effect));
    assert_eq!(landed.content, "\"sent\"");
    assert!(!landed.is_error);
    assert_eq!(landed.unknown, None);

    let not_landed = merged(call(), Found::NotLanded, SEND, max);
    assert_eq!(not_landed.kind, Some(OutcomeKind::NoEffect));
    let content: Value = serde_json::from_str(&not_landed.content).unwrap();
    assert!(
        content["error"]
            .as_str()
            .unwrap()
            .contains("confirmed by a readback"),
        "{content}"
    );
    assert!(not_landed.is_error);
    assert_eq!(not_landed.unknown, None);

    let unresolved = merged(call(), Found::Unresolved, SEND, max);
    assert_eq!(unresolved.kind, Some(OutcomeKind::Unknown));
    assert_eq!(unresolved.unknown, Some(unknown()));
    assert!(unresolved.is_error);
    let content: Value = serde_json::from_str(&unresolved.content).unwrap();
    assert_eq!(content["error"], OUTCOME_UNKNOWN);
    let detail = content["detail"].as_str().unwrap();
    assert!(detail.contains("A person must confirm"), "{detail}");
    assert!(
        detail.contains("The next send_x call needs approval"),
        "{detail}"
    );

    // A cap too small for the text keeps only the error value.
    let small = merged(call(), Found::Unresolved, SEND, 40);
    assert_eq!(
        small.content,
        ToolOutcome::error(OUTCOME_UNKNOWN).content,
        "{small:?}"
    );
}

/// A `Write` tool whose reconcile ignores its cancellation and never ends.
#[derive(Debug)]
struct Hanging;

impl Tool for Hanging {
    fn name(&self) -> &'static str {
        SEND
    }

    fn description(&self) -> &'static str {
        "Send a message."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        let err = AgentError::new(ErrorKind::Tool, "a reconcile never executes");
        Box::pin(std::future::ready(Err(err)))
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    fn reconciles(&self) -> bool {
        true
    }

    fn reconcile<'a>(
        &'a self,
        _input: Value,
        _capture: Option<&'a Classified>,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Reconciled, AgentError>> {
        Box::pin(std::future::pending())
    }
}

/// A reconcile that ignores its cancellation ends before its deadline. The
/// engine then reads the retryable error, not a timeout. A deadline of a
/// minute or more keeps the full report reserve.
#[tokio::test(start_paused = true)]
async fn a_reconcile_that_ignores_its_cancel_ends_inside_the_deadline() {
    for left in [
        Duration::from_mins(2),
        Duration::from_secs(30),
        Duration::from_secs(4),
    ] {
        let start = Instant::now();
        let deadline = start + left;
        let ended = AgentHarness::new(Arc::new(NoModel))
            .tool(Arc::new(Hanging))
            .tool_timeout(Duration::from_mins(10))
            .tool_reconcile(request(SEND), CancellationToken::new(), Some(deadline))
            .await;
        let err = ended.expect_err("a reconcile that times out is a retryable error");
        assert!(err.contains(RECONCILE_FAILED), "{left:?}: {err}");
        let now = Instant::now();
        assert!(now < deadline, "{left:?}: ended {:?} late", now - deadline);
        let reserve = if left >= Duration::from_mins(1) {
            REPORT_RESERVE
        } else {
            Duration::ZERO
        };
        assert!(
            now + reserve <= deadline,
            "{left:?}: only {:?} of the report reserve is left",
            deadline - now
        );
    }
}
