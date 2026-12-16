//! The capture activity body (issue #3036).
//!
//! `AgentHarness::tool_capture` repeats the harness checks, then asks
//! [`Tool::classify`]. Section 5.4 of
//! `docs/design/DESIGN-2972-3-compensation.md` holds the capture point.
//! A refused, invalid or oversized capture records no before-image.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use autumn_harvest::builder::DEFAULT_MAX_ACTIVITY_RESULT_BYTES;
use autumn_harvest::jiff::Timestamp;
use serde_json::{Value, json};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::bounds::json_len;
use crate::error::{AgentError, ErrorKind};
use crate::harness::{AgentHarness, CAPTURE_FAILED_TYPE};
use crate::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse};
use crate::reversibility::{
    BeforeImage, CAPTURE_FAILED, CAPTURE_INVALID, CAPTURE_REFUSED, CAPTURE_TOO_LARGE,
    CaptureRequest, Captured, Classified, MAX_CAPTURE_BYTES, Precondition, Reversibility,
    TargetRef, capture_limit,
};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::types::ToolCallRequest;

/// A model that a capture never calls.
#[derive(Debug)]
struct NoModel;

impl AgentModel for NoModel {
    fn chat<'a>(
        &'a self,
        _request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        let err = AgentError::new(ErrorKind::Config, "a capture asks no model");
        Box::pin(std::future::ready(Err(err)))
    }
}

/// The name of the test tool.
const WRITE: &str = "write_x";

/// What `classify` of the test tool returns.
type Answer = fn() -> Result<Classified, AgentError>;

/// A `Write` tool whose capture gives `answer`.
#[derive(Debug)]
struct Capturing {
    answer: Answer,
    captures: bool,
    workspace: bool,
    sleeps: bool,
    /// The run id, the call id and whether a workspace was loaded, for
    /// each capture.
    seen: Arc<Mutex<Vec<(String, String, bool)>>>,
}

impl Capturing {
    fn new(answer: Answer) -> Self {
        Self {
            answer,
            captures: true,
            workspace: false,
            sleeps: false,
            seen: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl Tool for Capturing {
    fn name(&self) -> &'static str {
        WRITE
    }

    fn description(&self) -> &'static str {
        "Write the target."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        let err = AgentError::new(ErrorKind::Tool, "a capture never executes");
        Box::pin(std::future::ready(Err(err)))
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    fn uses_workspace(&self) -> bool {
        self.workspace
    }

    fn captures(&self) -> bool {
        self.captures
    }

    fn classify<'a>(
        &'a self,
        _input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Classified, AgentError>> {
        self.seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((
                ctx.run_id.as_str().to_owned(),
                ctx.call_id.clone(),
                ctx.workspace.is_some(),
            ));
        let answer = self.answer;
        let sleeps = self.sleeps;
        Box::pin(async move {
            if sleeps {
                std::future::pending::<()>().await;
            }
            answer()
        })
    }
}

fn target() -> TargetRef {
    TargetRef::new("counter:1").expect("a short target")
}

#[allow(clippy::unnecessary_wraps)]
fn plain() -> Result<Classified, AgentError> {
    Ok(Classified::new(Reversibility::Residue, target())
        .with_before(BeforeImage::inline(json!({"n": 0}))))
}

/// A before-image of escape-heavy text: each pair of bytes encodes to
/// eight.
fn escaped(bytes: usize) -> Classified {
    Classified::new(Reversibility::Residue, target())
        .with_before(BeforeImage::inline(json!("\u{1}\"".repeat(bytes / 2))))
}

#[allow(clippy::unnecessary_wraps)]
fn huge() -> Result<Classified, AgentError> {
    Ok(escaped(40_000))
}

#[allow(clippy::unnecessary_wraps)]
fn unknown_precondition() -> Result<Classified, AgentError> {
    Ok(Classified::new(Reversibility::Residue, target()).with_precondition(Precondition::Unknown))
}

#[allow(clippy::unnecessary_wraps)]
fn remote() -> Result<Classified, AgentError> {
    Ok(Classified::new(Reversibility::Residue, target())
        .with_before(BeforeImage::remote("blob:1", Timestamp::UNIX_EPOCH)))
}

fn failing() -> Result<Classified, AgentError> {
    Err(AgentError::new(ErrorKind::Tool, "the store refused"))
}

fn transient() -> Result<Classified, AgentError> {
    Err(AgentError::new(
        ErrorKind::Transport,
        "the connection reset",
    ))
}

fn harness(tool: Capturing) -> AgentHarness {
    AgentHarness::new(Arc::new(NoModel)).tool(Arc::new(tool))
}

/// An opted-in request for `name`.
fn request(name: &str) -> ToolCallRequest {
    serde_json::from_value(json!({
        "run_id": "run-1",
        "step": 0,
        "call": {"id": "c1", "name": name, "arguments": {"n": 7}},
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

async fn capture(harness: &AgentHarness, request: ToolCallRequest) -> Result<Captured, String> {
    harness
        .tool_capture(CaptureRequest::new(request), CancellationToken::new(), None)
        .await
}

#[tokio::test]
async fn a_capture_records_the_class_and_the_before_image() {
    let tool = Capturing::new(plain);
    let seen = Arc::clone(&tool.seen);
    let harness = harness(tool);
    let captured = capture(&harness, request(WRITE)).await.unwrap();
    let expected = plain().unwrap();
    assert_eq!(captured, Captured::classified(expected));
    let seen = seen.lock().unwrap_or_else(PoisonError::into_inner).clone();
    assert_eq!(
        seen,
        [("run-1".to_owned(), "c1".to_owned(), false)],
        "the capture reads the key of the call and loads no workspace"
    );
}

#[tokio::test]
async fn each_harness_check_refuses_before_classify() {
    type Shape = fn(ToolCallRequest) -> ToolCallRequest;
    let cases: [(&str, &str, Shape); 5] = [
        ("unknown tool", "missing", |request| request),
        ("no opt-in", WRITE, |mut request| {
            request.rev = None;
            request
        }),
        ("mandate", WRITE, |mut request| {
            request.allowed_tools = Some(std::collections::BTreeSet::from(["other".to_owned()]));
            request
        }),
        ("read-only run", WRITE, |mut request| {
            request.read_only = true;
            request
        }),
        ("probe", WRITE, |mut request| {
            request.probe_effects = Some(std::collections::BTreeSet::from([ToolEffect::ReadOnly]));
            request
        }),
    ];
    for (case, name, shape) in cases {
        let tool = Capturing::new(plain);
        let seen = Arc::clone(&tool.seen);
        let harness = harness(tool);
        let captured = capture(&harness, shape(request(name))).await.unwrap();
        assert_eq!(captured, Captured::refused(CAPTURE_REFUSED), "{case}");
        assert!(seen.lock().unwrap().is_empty(), "{case}: classify ran");
    }
}

#[tokio::test]
async fn a_tool_that_does_not_capture_or_uses_the_workspace_is_refused() {
    let quiet = Capturing {
        captures: false,
        ..Capturing::new(plain)
    };
    let workspace = Capturing {
        workspace: true,
        ..Capturing::new(plain)
    };
    for tool in [quiet, workspace] {
        let harness = harness(tool);
        let captured = capture(&harness, request(WRITE)).await.unwrap();
        assert_eq!(captured, Captured::refused(CAPTURE_REFUSED));
    }
}

#[tokio::test]
async fn an_invalid_capture_and_a_tool_error_are_refused() {
    let cases: [(Answer, &str); 3] = [
        (unknown_precondition, CAPTURE_INVALID),
        (failing, CAPTURE_FAILED),
        (remote, ""),
    ];
    for (answer, code) in cases {
        let harness = harness(Capturing::new(answer));
        let captured = capture(&harness, request(WRITE)).await.unwrap();
        if code.is_empty() {
            assert!(
                matches!(captured, Captured::Classified { .. }),
                "a remote image with an expiry passes: {captured:?}"
            );
        } else {
            assert_eq!(captured, Captured::refused(code));
        }
    }
}

#[tokio::test]
async fn a_transient_error_retries_the_activity() {
    let harness = harness(Capturing::new(transient));
    let err = capture(&harness, request(WRITE)).await.unwrap_err();
    assert!(err.contains(CAPTURE_FAILED_TYPE), "{err}");
}

/// Lesson (a) of phase 1 and 2. A capture is measured by its encoded
/// bytes against the lower of the fixed limit and the result cap. One that
/// fits is kept whole. One over the limit is refused, so the activity never
/// fails on its size. Escape-heavy text counts at its escaped length.
#[tokio::test]
async fn a_capture_over_the_limit_is_refused_at_every_cap() {
    for cap in [0, 512, 4096, 65_536, DEFAULT_MAX_ACTIVITY_RESULT_BYTES] {
        let limit = capture_limit(cap);
        let harness = harness(Capturing::new(huge)).max_result_bytes(cap);
        let captured = capture(&harness, request(WRITE)).await.unwrap();
        assert!(json_len(&Captured::classified(escaped(40_000))) > MAX_CAPTURE_BYTES);
        assert_eq!(captured, Captured::refused(CAPTURE_TOO_LARGE), "cap {cap}");

        let harness = harness_fitting(cap);
        let captured = capture(&harness, request(WRITE)).await.unwrap();
        assert!(json_len(&captured) <= limit, "cap {cap}");
        assert!(matches!(captured, Captured::Classified { .. }), "cap {cap}");
    }
}

/// A harness whose capture fits the limit of `cap` only just.
fn harness_fitting(cap: u64) -> AgentHarness {
    #[allow(clippy::unnecessary_wraps)]
    fn small() -> Result<Classified, AgentError> {
        Ok(escaped(32))
    }
    harness(Capturing::new(small)).max_result_bytes(cap)
}

/// Lesson (f) of phase 1 and 2. A capture that ignores its cancellation
/// still ends inside the deadline of its attempt, with a retryable error.
#[tokio::test(start_paused = true)]
async fn a_slow_capture_ends_inside_its_deadline() {
    let tool = Capturing {
        sleeps: true,
        ..Capturing::new(plain)
    };
    let harness = harness(tool);
    let started = Instant::now();
    let deadline = started + Duration::from_secs(120);
    let err = harness
        .tool_capture(
            CaptureRequest::new(request(WRITE)),
            CancellationToken::new(),
            Some(deadline),
        )
        .await
        .unwrap_err();
    assert!(err.contains(CAPTURE_FAILED_TYPE), "{err}");
    assert!(
        Instant::now() < deadline,
        "the capture ends before the deadline"
    );
}
