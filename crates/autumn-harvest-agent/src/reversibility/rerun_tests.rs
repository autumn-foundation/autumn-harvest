//! The re-run guard of a tool call (P3, issue #3020).
//!
//! A re-dispatch runs a call again: a crash, a reclaim, a giveback or a
//! redrive. `earlier_starts` counts the earlier starts of the activity. A
//! call whose earlier start may have acted does not run again, unless a
//! repeat is safe. Section 5.5 of `docs/design/DESIGN-2972-2-unknown-outcome.md`
//! holds the rule.

use std::sync::{Arc, Mutex, PoisonError};

use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::error::{AgentError, ErrorKind};
use crate::harness::AgentHarness;
use crate::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse};
use crate::reversibility::{
    Builtin, Confined, OUTCOME_UNKNOWN, OutcomeKind, UnknownCause, UnknownOutcome,
};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::types::{ToolCallRequest, ToolOutcome};
use crate::workspace::WorkspaceMount;

/// The attempts of a tool that never ran.
const NONE: [u32; 0] = [];

/// A model that a tool-call activity never calls.
#[derive(Debug)]
struct NoModel;

impl AgentModel for NoModel {
    fn chat<'a>(
        &'a self,
        _request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        let err = AgentError::new(ErrorKind::Config, "a tool call asks no model");
        Box::pin(std::future::ready(Err(err)))
    }
}

/// How a test tool declares itself.
#[derive(Debug, Clone, Copy, Default)]
#[allow(
    clippy::struct_excessive_bools,
    reason = "each flag is one declaration of the test tool"
)]
struct Shape {
    effect: Option<ToolEffect>,
    idempotent: bool,
    confined: bool,
    trusted: bool,
    workspace: bool,
}

/// A tool that records the attempt of each run.
#[derive(Debug)]
struct Counted {
    shape: Shape,
    attempts: Arc<Mutex<Vec<u32>>>,
}

impl Counted {
    fn new(shape: Shape) -> (Arc<Self>, Arc<Mutex<Vec<u32>>>) {
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let tool = Self {
            shape,
            attempts: Arc::clone(&attempts),
        };
        (Arc::new(tool), attempts)
    }
}

impl Tool for Counted {
    fn name(&self) -> &'static str {
        name(self.shape)
    }

    fn description(&self) -> &'static str {
        "A tool that counts its runs."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        self.attempts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(ctx.attempt);
        Box::pin(std::future::ready(Ok(json!("sent"))))
    }

    fn effect(&self) -> ToolEffect {
        self.shape.effect.unwrap_or(ToolEffect::Write)
    }

    fn idempotent(&self) -> bool {
        self.shape.idempotent
    }

    fn uses_workspace(&self) -> bool {
        self.shape.workspace
    }

    fn confinement(&self) -> Option<Confined> {
        self.shape.confined.then(Confined::of::<Self>)
    }

    fn builtin(&self) -> Option<Builtin> {
        self.shape
            .trusted
            .then(|| Builtin::entry::<Self>(crate::swarm::BOARD_TOOL))
    }
}

/// The name of a tool of `shape`. A trusted read takes the name of its
/// entry on the fixed list.
const fn name(shape: Shape) -> &'static str {
    if shape.trusted {
        crate::swarm::BOARD_TOOL
    } else {
        "counted"
    }
}

/// A request for the counted tool. With `rev`, the call opts in to
/// `Shadow`.
fn request(rev: bool) -> ToolCallRequest {
    named(rev, "counted")
}

/// A request for the tool `name`.
fn named(rev: bool, name: &str) -> ToolCallRequest {
    let mut value = json!({
        "run_id": "run-1",
        "step": 0,
        "call": {"id": "c1", "name": name, "arguments": {}},
    });
    if rev {
        value["rev"] = json!({
            "bound": "irreversible",
            "scope": "external",
            "retriable": false,
            "speculative": false,
            "mode": "shadow",
            "vocab": 1,
        });
    }
    serde_json::from_value(value).expect("a valid request")
}

/// Run one call of a tool of `shape` after `earlier_starts` earlier starts.
async fn run(
    harness: AgentHarness,
    shape: Shape,
    request: ToolCallRequest,
    earlier_starts: u32,
) -> (ToolOutcome, Vec<u32>) {
    let (tool, attempts) = Counted::new(shape);
    let harness = harness.tool(tool);
    let outcome = harness
        .tool_call_with_starts(request, CancellationToken::new(), None, earlier_starts)
        .await
        .expect("the call returns an outcome");
    let attempts = attempts
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    (outcome, attempts)
}

fn harness() -> AgentHarness {
    AgentHarness::new(Arc::new(NoModel))
}

/// The `error` value of the content of `outcome`.
fn error_of(outcome: &ToolOutcome) -> Value {
    let content: Value = serde_json::from_str(&outcome.content).expect("JSON content");
    content["error"].clone()
}

/// The failing test of issue #3020. A plain write does not run again after
/// an earlier start, in every mode. The model reads `outcome_unknown`.
#[tokio::test]
async fn a_plain_write_does_not_run_again_after_an_earlier_start() {
    for rev in [false, true] {
        for earlier_starts in [1, 3] {
            let (outcome, attempts) =
                run(harness(), Shape::default(), request(rev), earlier_starts).await;
            assert_eq!(attempts, NONE, "rev {rev}: the tool ran {attempts:?}");
            assert!(outcome.is_error, "rev {rev}");
            assert_eq!(error_of(&outcome), json!(OUTCOME_UNKNOWN), "rev {rev}");
            assert_eq!(outcome.kind, Some(OutcomeKind::Unknown), "rev {rev}");
            assert_eq!(
                outcome.unknown,
                Some(UnknownOutcome {
                    cause: UnknownCause::Rerun,
                    reconcilable: false,
                    attempt: earlier_starts + 1,
                }),
                "rev {rev}"
            );
            assert_eq!(
                outcome.class.is_some(),
                rev,
                "only an opted-in call records a class"
            );
            assert!(outcome.workspace.is_none());
        }
    }
}

/// A first start always runs, at attempt 1, and records no new key
/// without an opt-in.
#[tokio::test]
async fn a_first_start_runs_at_attempt_one() {
    let (outcome, attempts) = run(harness(), Shape::default(), request(false), 0).await;
    assert_eq!(attempts, [1]);
    assert!(!outcome.is_error);
    assert_eq!(outcome.kind, None, "no fault and no opt-in records no kind");
    assert_eq!(outcome.unknown, None);
    let (plain, _) = run(harness(), Shape::default(), request(false), 0).await;
    let (old, _) = {
        let (tool, attempts) = Counted::new(Shape::default());
        let outcome = harness()
            .tool(tool)
            .tool_call_with(request(false), CancellationToken::new(), None)
            .await
            .expect("an outcome");
        (outcome, attempts)
    };
    assert_eq!(
        serde_json::to_value(&plain).expect("JSON"),
        serde_json::to_value(&old).expect("JSON"),
        "tool_call_with is the first start"
    );
}

/// A repeat that is safe runs again, and the tool reads the attempt of
/// the re-run.
#[tokio::test]
async fn a_safe_repeat_runs_again_with_its_attempt() {
    let shapes = [
        (
            "idempotent",
            Shape {
                idempotent: true,
                ..Shape::default()
            },
        ),
        (
            "confined",
            Shape {
                confined: true,
                ..Shape::default()
            },
        ),
        (
            "trusted read",
            Shape {
                effect: Some(ToolEffect::ReadOnly),
                trusted: true,
                ..Shape::default()
            },
        ),
    ];
    for (label, shape) in shapes {
        for rev in [false, true] {
            let request = named(rev, name(shape));
            let (outcome, attempts) = run(harness(), shape, request, 1).await;
            assert_eq!(attempts, [2], "{label} rev {rev}");
            assert!(!outcome.is_error, "{label} rev {rev}");
            assert_eq!(outcome.unknown, None, "{label} rev {rev}");
            let kind = rev.then_some(OutcomeKind::Effect);
            assert_eq!(outcome.kind, kind, "{label} rev {rev}");
        }
    }
}

/// An app `ReadOnly` tool is not a trusted read (hub section 1.1), so it
/// does not run again either.
#[tokio::test]
async fn an_app_read_does_not_run_again() {
    let shape = Shape {
        effect: Some(ToolEffect::ReadOnly),
        ..Shape::default()
    };
    let (outcome, attempts) = run(harness(), shape, request(false), 1).await;
    assert_eq!(attempts, NONE);
    assert_eq!(outcome.kind, Some(OutcomeKind::Unknown));
}

/// `rerun_in_doubt(true)` turns the guard off for an app that relied on
/// at-least-once runs.
#[tokio::test]
async fn rerun_in_doubt_runs_the_call_again() {
    for rev in [false, true] {
        let (outcome, attempts) = run(
            harness().rerun_in_doubt(true),
            Shape::default(),
            request(rev),
            2,
        )
        .await;
        assert_eq!(attempts, [3], "rev {rev}");
        assert!(!outcome.is_error, "rev {rev}");
        assert_eq!(outcome.unknown, None, "rev {rev}");
    }
    let (_, attempts) = run(
        harness().rerun_in_doubt(true).rerun_in_doubt(false),
        Shape::default(),
        request(false),
        1,
    )
    .await;
    assert_eq!(attempts, NONE, "the last setting wins");
}

/// The guard runs before the open of the workspace. The harness has no
/// workspace store, so an open would fail the activity.
#[tokio::test]
async fn the_guard_runs_before_the_workspace_opens() {
    let shape = Shape {
        workspace: true,
        ..Shape::default()
    };
    let mut mounted = request(false);
    mounted.workspace = Some(WorkspaceMount {
        scope: WorkspaceMount::agent_scope("counted"),
        head: None,
        generation: 1,
    });
    let (outcome, attempts) = run(harness(), shape, mounted.clone(), 1).await;
    assert_eq!(attempts, NONE);
    assert_eq!(outcome.kind, Some(OutcomeKind::Unknown));
    let (tool, _) = Counted::new(shape);
    let first = harness()
        .tool(tool)
        .tool_call_with_starts(mounted, CancellationToken::new(), None, 0)
        .await;
    assert!(first.is_err(), "a first start opens the workspace");
}

/// Assert that `outcome` is the unknown outcome of a refused re-run at
/// attempt 2, and that it records a class exactly when `class` holds. Only
/// a tool that reconciles makes the outcome reconcilable.
fn assert_rerun(outcome: &ToolOutcome, class: bool, reconcilable: bool, label: &str) {
    assert!(outcome.is_error, "{label}");
    assert_eq!(error_of(outcome), json!(OUTCOME_UNKNOWN), "{label}");
    assert_eq!(outcome.kind, Some(OutcomeKind::Unknown), "{label}");
    assert_eq!(
        outcome.unknown,
        Some(UnknownOutcome {
            cause: UnknownCause::Rerun,
            reconcilable,
            attempt: 2,
        }),
        "{label}"
    );
    assert_eq!(outcome.class.is_some(), class, "{label}");
}

/// P3, issue #3020. A check of the harness refuses a re-dispatch
/// on a worker with another build. The earlier start may have acted, so
/// the refusal is not `NoEffect`. It is `Unknown` with the cause `Rerun`,
/// in every mode, and the model reads `outcome_unknown`.
#[tokio::test]
async fn a_refusal_after_an_earlier_start_is_unknown() {
    for rev in [false, true] {
        let mut read_only = request(rev);
        read_only.read_only = true;
        let (outcome, attempts) = run(harness(), Shape::default(), read_only, 1).await;
        assert_eq!(attempts, NONE);
        assert_rerun(&outcome, rev, false, &format!("read-only rev {rev}"));

        let mut mandate = request(rev);
        mandate.allowed_tools = Some(["other".to_owned()].into());
        let (outcome, attempts) = run(harness(), Shape::default(), mandate, 1).await;
        assert_eq!(attempts, NONE);
        assert_rerun(&outcome, false, false, &format!("mandate rev {rev}"));

        let (outcome, attempts) = run(harness(), Shape::default(), named(rev, "renamed"), 1).await;
        assert_eq!(attempts, NONE);
        assert_rerun(&outcome, false, false, &format!("unknown tool rev {rev}"));

        let idempotent = Shape {
            idempotent: true,
            ..Shape::default()
        };
        let mut refused = request(rev);
        refused.read_only = true;
        let (outcome, attempts) = run(harness(), idempotent, refused, 1).await;
        assert_eq!(attempts, NONE);
        // An idempotent tool reconciles by default, so a reconcile can
        // resolve the outcome under `Enforce`.
        assert_rerun(&outcome, rev, true, &format!("idempotent rev {rev}"));
    }
}

/// A refusal keeps basis 1 on a first start, under `rerun_in_doubt`, and
/// for a tool whose every change the harness holds.
#[tokio::test]
async fn a_refusal_keeps_basis_one_where_no_start_is_in_doubt() {
    let confined = Shape {
        confined: true,
        ..Shape::default()
    };
    let cases = [
        ("first start", harness(), Shape::default(), 0),
        (
            "rerun in doubt",
            harness().rerun_in_doubt(true),
            Shape::default(),
            1,
        ),
        ("confined", harness(), confined, 1),
    ];
    for (label, harness, shape, earlier_starts) in cases {
        let mut refused = named(true, name(shape));
        refused.read_only = true;
        let (outcome, attempts) = run(harness, shape, refused, earlier_starts).await;
        assert_eq!(attempts, NONE, "{label}");
        assert_eq!(outcome.kind, Some(OutcomeKind::NoEffect), "{label}");
        assert_eq!(outcome.unknown, None, "{label}");
        assert_ne!(error_of(&outcome), json!(OUTCOME_UNKNOWN), "{label}");
    }
    let (outcome, _) = run(harness(), Shape::default(), named(false, "renamed"), 0).await;
    assert_eq!(outcome.kind, None, "no opt-in and no fault records no kind");
}

/// The outcome of a refused re-run fits a small result cap, and keeps its
/// kind. A lesson of phase 1 is that a new field must fit under the cap.
#[tokio::test]
async fn a_refused_rerun_fits_a_small_cap() {
    for cap in [512_u64, 1024, 2048] {
        for rev in [false, true] {
            let (outcome, attempts) = run(
                harness().max_result_bytes(cap),
                Shape::default(),
                request(rev),
                1,
            )
            .await;
            assert_eq!(attempts, NONE);
            let len = serde_json::to_vec(&outcome).expect("JSON").len();
            assert!(
                u64::try_from(len).expect("a length") <= cap,
                "cap {cap} rev {rev}: {len}"
            );
            assert!(outcome.is_error);
            assert_eq!(error_of(&outcome), json!(OUTCOME_UNKNOWN), "cap {cap}");
        }
    }
}
