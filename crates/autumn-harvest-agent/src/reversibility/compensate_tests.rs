//! The compensate activity body and its kernel (issue #3038).
//!
//! `agent_tool_compensate` reads the forward call through the undo source
//! of the harness, then runs the inverse at most once. Section 5.4 of
//! `docs/design/DESIGN-2972-3-compensation.md` holds the rules.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use autumn_harvest::context::ActivityContext;
use autumn_harvest::jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};

use super::kernel::{
    AfterFailure, Compensation, KeyPurpose, TokenState, after_failure, fold_token, may_compensate,
    may_execute, settles,
};
use super::{
    CallRef, CompensateRequest, Compensated, CompensationStatus, FindForward, Forward, Inverse,
    SOURCE_UNREADABLE, TargetRef, UNDO_SOURCE_MISSING, UndoToken, effect_key,
};
use crate::error::{AgentError, ErrorKind};
use crate::harness::AgentHarness;
use crate::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::types::ToolCallRequest;
use crate::workflow::tool_compensate_in;

/// A model that a compensate never calls.
#[derive(Debug)]
struct NoModel;

impl AgentModel for NoModel {
    fn chat<'a>(
        &'a self,
        _request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        let err = AgentError::new(ErrorKind::Config, "a compensate asks no model");
        Box::pin(std::future::ready(Err(err)))
    }
}

/// A `Write` tool whose inverse counts each run.
#[derive(Debug, Default)]
struct Inverter {
    runs: AtomicUsize,
}

impl Tool for Inverter {
    fn name(&self) -> &'static str {
        "write_x"
    }

    fn description(&self) -> &'static str {
        "Write x."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    fn compensates(&self) -> bool {
        true
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        Box::pin(std::future::ready(Ok(json!({}))))
    }

    fn compensate<'a>(
        &'a self,
        _token: &'a UndoToken,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(CompensationStatus::Restored)))
    }
}

/// A finder that answers each request with `answer`, and keeps each
/// request.
#[derive(Debug)]
struct Finder {
    answer: Result<Forward, CompensationStatus>,
    asked: Mutex<Vec<CompensateRequest>>,
}

impl FindForward for Finder {
    fn find<'a>(
        &'a self,
        request: &'a CompensateRequest,
    ) -> BoxFuture<'a, Result<Forward, CompensationStatus>> {
        self.asked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.clone());
        Box::pin(std::future::ready(self.answer.clone()))
    }
}

fn forward() -> ToolCallRequest {
    serde_json::from_value(json!({
        "run_id": "run-1",
        "step": 1,
        "call": {"id": "c1", "name": "write_x", "arguments": {}},
        "rev": {
            "bound": "irreversible",
            "scope": "write",
            "retriable": false,
            "speculative": false,
            "mode": "shadow",
            "vocab": 0
        }
    }))
    .expect("the forward request decodes")
}

fn token() -> UndoToken {
    let key = effect_key(KeyPurpose::Forward, "run-1", 1, "c1");
    UndoToken::new(key, TargetRef::new("x").expect("short"), Inverse::Restore)
        .with_valid_until(Timestamp::now() + SignedDuration::from_hours(1))
}

fn request() -> CompensateRequest {
    CompensateRequest::new("run-1", CallRef::new("run-1", 1, "c1"))
}

fn harness(tool: &Arc<Inverter>, finder: Arc<Finder>) -> AgentHarness {
    AgentHarness::new(Arc::new(NoModel))
        .tool(Arc::clone(tool) as Arc<dyn Tool>)
        .with_undo_source(finder)
}

/// Run the activity body on a claim after `earlier_starts` earlier starts.
async fn activity(harness: &AgentHarness, earlier_starts: u32) -> Compensated {
    let ctx = ActivityContext::new_test().with_earlier_starts(earlier_starts);
    tool_compensate_in(harness, &ctx, request())
        .await
        .expect("a status")
}

/// V20. The activity reads the earlier starts of its claim. The first
/// claim runs the inverse. A re-claim gives `InDoubt` and runs nothing.
#[tokio::test]
async fn the_activity_runs_the_inverse_on_the_first_claim_only() {
    let tool = Arc::new(Inverter::default());
    let finder = Arc::new(Finder {
        answer: Ok(Forward::new(forward(), token())),
        asked: Mutex::new(Vec::new()),
    });
    let worker = harness(&tool, Arc::clone(&finder));
    assert_eq!(
        activity(&worker, 0).await.status,
        CompensationStatus::Restored
    );
    assert_eq!(
        activity(&worker, 1).await.status,
        CompensationStatus::InDoubt
    );
    assert_eq!(tool.runs.load(Ordering::SeqCst), 1);
    let asked = finder
        .asked
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert_eq!(asked, [request(), request()], "the finder reads refs only");
}

/// Issue #3034. A status of the source returns before any check and before
/// the inverse. A read failure stays open.
#[tokio::test]
async fn a_source_status_returns_before_the_inverse() {
    for status in [
        CompensationStatus::Erased,
        CompensationStatus::Expired,
        CompensationStatus::refused(SOURCE_UNREADABLE),
    ] {
        let tool = Arc::new(Inverter::default());
        let finder = Arc::new(Finder {
            answer: Err(status.clone()),
            asked: Mutex::new(Vec::new()),
        });
        let worker = harness(&tool, finder);
        assert_eq!(activity(&worker, 0).await.status, status);
        assert_eq!(tool.runs.load(Ordering::SeqCst), 0);
    }
}

/// Issue #3046. After an earlier start, a source status that leaves the
/// token open reads `InDoubt`. The earlier start may have run the inverse,
/// so an open token could run it twice. A settling status stays.
#[tokio::test]
async fn an_open_source_status_after_an_earlier_start_is_in_doubt() {
    for (status, after) in [
        (
            CompensationStatus::refused(SOURCE_UNREADABLE),
            CompensationStatus::InDoubt,
        ),
        (CompensationStatus::Erased, CompensationStatus::Erased),
        (CompensationStatus::Expired, CompensationStatus::Expired),
    ] {
        let tool = Arc::new(Inverter::default());
        let finder = Arc::new(Finder {
            answer: Err(status.clone()),
            asked: Mutex::new(Vec::new()),
        });
        let worker = harness(&tool, finder);
        assert_eq!(activity(&worker, 1).await.status, after, "{status:?}");
        assert_eq!(tool.runs.load(Ordering::SeqCst), 0);
    }
    let tool = Arc::new(Inverter::default());
    let worker = AgentHarness::new(Arc::new(NoModel)).tool(Arc::clone(&tool) as Arc<dyn Tool>);
    assert_eq!(
        activity(&worker, 1).await.status,
        CompensationStatus::InDoubt
    );
}

/// A finder that never answers.
#[derive(Debug)]
struct Hangs;

impl FindForward for Hangs {
    fn find<'a>(
        &'a self,
        _request: &'a CompensateRequest,
    ) -> BoxFuture<'a, Result<Forward, CompensationStatus>> {
        Box::pin(std::future::pending())
    }
}

/// Issue #3046 (lesson f). A hung source read ends inside the deadline of
/// its attempt, with the cancel grace kept. It gives `source_unreadable`,
/// and no inverse runs.
#[tokio::test(start_paused = true)]
async fn a_hung_source_read_ends_inside_the_deadline() {
    let tool = Arc::new(Inverter::default());
    let worker = AgentHarness::new(Arc::new(NoModel))
        .tool(Arc::clone(&tool) as Arc<dyn Tool>)
        .with_undo_source(Arc::new(Hangs));
    let limit = std::time::Duration::from_secs(120);
    let started = tokio::time::Instant::now();
    let deadline = started + limit;
    let ended = worker
        .tool_compensate_with_starts(
            request(),
            tokio_util::sync::CancellationToken::new(),
            Some(deadline),
            0,
        )
        .await
        .expect("a status");
    assert_eq!(ended.status, CompensationStatus::refused(SOURCE_UNREADABLE));
    assert!(
        tokio::time::Instant::now() < deadline,
        "the read ends in time"
    );
    assert_eq!(tool.runs.load(Ordering::SeqCst), 0);
}

/// With no finder installed, each request gives `undo_source_missing`, and
/// the token stays open.
#[tokio::test]
async fn no_source_gives_undo_source_missing() {
    let tool = Arc::new(Inverter::default());
    let worker = AgentHarness::new(Arc::new(NoModel)).tool(Arc::clone(&tool) as Arc<dyn Tool>);
    let ended = activity(&worker, 0).await.status;
    assert_eq!(ended, CompensationStatus::refused(UNDO_SOURCE_MISSING));
    assert!(!ended.settles());
    assert_eq!(tool.runs.load(Ordering::SeqCst), 0);
}

/// `rerun_in_doubt` turns off the guard of a forward call only. The
/// at-most-once rule of a token still holds.
#[tokio::test]
async fn rerun_in_doubt_never_reaches_the_compensate_guard() {
    let tool = Arc::new(Inverter::default());
    let finder = Arc::new(Finder {
        answer: Ok(Forward::new(forward(), token())),
        asked: Mutex::new(Vec::new()),
    });
    let worker = harness(&tool, finder).rerun_in_doubt(true);
    assert_eq!(
        activity(&worker, 1).await.status,
        CompensationStatus::InDoubt
    );
    assert_eq!(tool.runs.load(Ordering::SeqCst), 0);
}

/// Every kernel status, in declaration order.
const ALL: [Compensation; 13] = [
    Compensation::Restored,
    Compensation::AlreadyRestored,
    Compensation::Fenced,
    Compensation::NotLanded,
    Compensation::Expired,
    Compensation::Conflict,
    Compensation::Erased,
    Compensation::NeedsAuthorization,
    Compensation::Refused,
    Compensation::RefusedOpen,
    Compensation::Unsupported,
    Compensation::InDoubt,
    Compensation::Unknown,
];

/// V20 over the full input space. Only a source read failure and an
/// authorization ask leave a token open. A settled token stays settled and
/// never compensates again.
#[test]
fn the_fold_settles_a_token_for_good() {
    for status in ALL {
        let open = matches!(
            status,
            Compensation::RefusedOpen | Compensation::NeedsAuthorization
        );
        assert_eq!(settles(status), !open, "{status:?}");
        assert_eq!(fold_token(TokenState::Settled, status), TokenState::Settled);
        let next = fold_token(TokenState::Open, status);
        assert_eq!(next == TokenState::Settled, settles(status));
    }
    for earlier_starts in [0, 1, u32::MAX] {
        for idempotent in [false, true] {
            assert!(!may_compensate(
                TokenState::Settled,
                earlier_starts,
                idempotent
            ));
            assert_eq!(
                may_compensate(TokenState::Open, earlier_starts, idempotent),
                may_execute(earlier_starts, false, false, idempotent)
            );
        }
    }
    assert!(may_compensate(TokenState::Open, 0, false));
    assert!(!may_compensate(TokenState::Open, 1, false));
}

/// V20. Only a transient failure of an idempotent inverse retries.
#[test]
fn only_a_transient_failure_of_an_idempotent_inverse_retries() {
    assert_eq!(after_failure(true, true), AfterFailure::Retry);
    for (retryable, idempotent) in [(true, false), (false, true), (false, false)] {
        assert_eq!(after_failure(retryable, idempotent), AfterFailure::InDoubt);
    }
}

/// Each status maps to its kernel status. Only the two open codes read
/// `RefusedOpen`.
#[test]
fn each_status_maps_to_its_kernel_status() {
    let cases = [
        (CompensationStatus::Restored, Compensation::Restored),
        (
            CompensationStatus::AlreadyRestored,
            Compensation::AlreadyRestored,
        ),
        (CompensationStatus::Fenced, Compensation::Fenced),
        (CompensationStatus::NotLanded, Compensation::NotLanded),
        (CompensationStatus::Expired, Compensation::Expired),
        (CompensationStatus::Conflict, Compensation::Conflict),
        (CompensationStatus::Erased, Compensation::Erased),
        (
            CompensationStatus::NeedsAuthorization,
            Compensation::NeedsAuthorization,
        ),
        (
            CompensationStatus::refused(UNDO_SOURCE_MISSING),
            Compensation::RefusedOpen,
        ),
        (
            CompensationStatus::refused(SOURCE_UNREADABLE),
            Compensation::RefusedOpen,
        ),
        (
            CompensationStatus::refused("key_mismatch"),
            Compensation::Refused,
        ),
        (CompensationStatus::Unsupported, Compensation::Unsupported),
        (CompensationStatus::InDoubt, Compensation::InDoubt),
        (CompensationStatus::Unknown, Compensation::Unknown),
    ];
    for (status, kernel) in cases {
        assert_eq!(status.kernel(), kernel, "{status:?}");
    }
}

/// A recorded `Compensated` keeps its status and code across a decode
/// (lesson e).
#[test]
fn a_recorded_result_decodes_to_the_same_value() {
    for status in [
        CompensationStatus::refused(SOURCE_UNREADABLE),
        CompensationStatus::InDoubt,
        CompensationStatus::NeedsAuthorization,
    ] {
        let wire = serde_json::to_value(Compensated::new(status.clone())).expect("it encodes");
        let back: Compensated = serde_json::from_value(wire).expect("it decodes");
        assert_eq!(back.status, status);
    }
    let newer: Compensated =
        serde_json::from_value(json!({"status": {"kind": "rolled_forward"}})).expect("decodes");
    assert_eq!(newer.status, CompensationStatus::Unknown);
    assert!(newer.status.settles());
}

/// Issue #3050, lessons a and e. A parked result fits the outcome envelope
/// and keeps its flag across a decode. A result that is not parked and a
/// request with no wait write no new field, so their bytes do not change.
#[test]
fn a_parked_result_fits_and_an_unattended_request_keeps_its_bytes() {
    let parked = serde_json::to_string(&Compensated::parked()).expect("it encodes");
    assert!(
        parked.len() as u64 <= super::MAX_COMPENSATED_BYTES,
        "{parked}"
    );
    let back: Compensated = serde_json::from_str(&parked).expect("it decodes");
    assert_eq!(back, Compensated::parked());
    let plain =
        serde_json::to_value(Compensated::new(CompensationStatus::Restored)).expect("it encodes");
    assert_eq!(plain, json!({"status": {"kind": "restored"}}));

    let unattended = serde_json::to_value(request()).expect("it encodes");
    assert_eq!(unattended.get("park"), None, "{unattended}");
    let attended = request().with_park(Some(super::UndoPark::new(1, 60)));
    let wire = serde_json::to_value(&attended).expect("it encodes");
    assert_eq!(wire["park"], json!({"waits": 1, "timeout_secs": 60}));
    let back: CompensateRequest = serde_json::from_value(wire).expect("it decodes");
    assert_eq!(back, attended);
}

/// A `Write` tool with a remote before-image. Its inverse gives `status`,
/// and each delete of a copy counts.
#[derive(Debug)]
struct Copied {
    status: CompensationStatus,
    discards: AtomicUsize,
}

impl Tool for Copied {
    fn name(&self) -> &'static str {
        "write_x"
    }

    fn description(&self) -> &'static str {
        "Write x."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    fn compensates(&self) -> bool {
        true
    }

    fn discards_before_image(&self) -> bool {
        true
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        Box::pin(std::future::ready(Ok(json!({}))))
    }

    fn compensate<'a>(
        &'a self,
        _token: &'a UndoToken,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
        Box::pin(std::future::ready(Ok(self.status.clone())))
    }

    fn discard_before_image<'a>(
        &'a self,
        _copy: &'a super::RemoteCopy,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        self.discards.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(())))
    }
}

/// Issue #3042 and #3047. A `NotLanded` of an unfenced token queues a
/// readback, so the harness keeps the remote copies for it. The readback
/// itself, and every other settling status, deletes them.
#[tokio::test]
async fn a_not_landed_that_queues_a_readback_keeps_the_remote_copy() {
    let copy = super::RemoteCopy::new("copy-1", Timestamp::now() + SignedDuration::from_hours(1));
    let cases = [
        (CompensationStatus::NotLanded, true, 0),
        (CompensationStatus::NotLanded, false, 1),
        (CompensationStatus::Restored, true, 1),
    ];
    for (status, readback_follows, discards) in cases {
        let tool = Arc::new(Copied {
            status: status.clone(),
            discards: AtomicUsize::new(0),
        });
        let mut found = Forward::new(forward(), token());
        found.copies = vec![copy.clone()];
        let finder = Arc::new(Finder {
            answer: Ok(found),
            asked: Mutex::new(Vec::new()),
        });
        let worker = AgentHarness::new(Arc::new(NoModel))
            .tool(Arc::clone(&tool) as Arc<dyn Tool>)
            .with_undo_source(finder);
        let ask = request().with_readback_follows(readback_follows);
        let ended = worker
            .tool_compensate_with_starts(ask, tokio_util::sync::CancellationToken::new(), None, 0)
            .await
            .expect("a status");
        assert_eq!(ended.status, status);
        assert_eq!(
            tool.discards.load(Ordering::SeqCst),
            discards,
            "{status:?} with a readback to follow: {readback_follows}"
        );
        // The result says when the copies stay, so the caller runs the
        // readback exactly then (review fix of issue #3052).
        assert_eq!(ended.readback, discards == 0, "{status:?}");
        let wire = serde_json::to_vec(&ended).expect("it encodes");
        assert!(
            wire.len() as u64 <= super::MAX_COMPENSATED_BYTES,
            "{ended:?}"
        );
    }
}
