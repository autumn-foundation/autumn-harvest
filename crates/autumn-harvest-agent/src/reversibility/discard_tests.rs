//! The undo window and the remote copies of a before-image (issues #3033
//! and #3047).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. The capture gives the tool its undo deadline and refuses a late
//! copy. The effect clamps the bound of a token and drops a token whose
//! copy outlives it. Each refused or dropped copy is deleted at once.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use autumn_harvest::ActivityExecId;
use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::error::{AgentError, ErrorKind};
use crate::harness::AgentHarness;
use crate::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse};
use crate::reversibility::{
    BeforeImage, BeforeImageRef, CAPTURE_LATE_EXPIRY, CaptureRequest, Captured, Classified,
    DEFAULT_UNDO_WINDOW, Executed, Fence, Inverse, MAX_UNDO_WINDOW, Precondition, RemoteCopy,
    Reversibility, TargetRef, UndoToken, Violation, recorded_copies, undo_deadline,
};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::types::{ToolCallRequest, ToolOutcome};

/// A model that no activity here calls.
#[derive(Debug)]
struct NoModel;

impl AgentModel for NoModel {
    fn chat<'a>(
        &'a self,
        _request: &'a ChatRequest,
    ) -> BoxFuture<'a, Result<ChatResponse, AgentError>> {
        let err = AgentError::new(ErrorKind::Config, "no model here");
        Box::pin(std::future::ready(Err(err)))
    }
}

/// The name of the test tool.
const WRITE: &str = "write_x";

/// The locator of the copy of the test tool.
const LOCATOR: &str = "copy:1";

/// A `Write` tool with a remote copy.
#[derive(Debug)]
struct Remote {
    /// The class of the capture. A `Clean` capture claims `VersionCas`.
    class: Reversibility,
    /// Whether the tool deletes its copies.
    discards: bool,
    /// The expiry of the copy, from the undo deadline. `None` is the
    /// deadline itself.
    late_by: Option<SignedDuration>,
    /// The bound that the token sets, if any.
    valid_until: Option<Timestamp>,
    /// Each undo deadline that the tool read.
    deadlines: Mutex<Vec<Option<Timestamp>>>,
    /// Each locator that the harness deleted.
    deleted: Mutex<Vec<String>>,
}

impl Remote {
    fn new() -> Self {
        Self {
            class: Reversibility::Residue,
            discards: true,
            late_by: None,
            valid_until: None,
            deadlines: Mutex::new(Vec::new()),
            deleted: Mutex::new(Vec::new()),
        }
    }

    fn deleted(&self) -> Vec<String> {
        self.deleted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn deadlines(&self) -> Vec<Option<Timestamp>> {
        self.deadlines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The expiry of the copy for `ctx`. With no deadline it is now.
    fn expiry(&self, ctx: &ToolContext) -> Timestamp {
        self.deadlines
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(ctx.undo_deadline);
        let base = ctx.undo_deadline.unwrap_or_else(Timestamp::now);
        self.late_by.map_or(base, |late| base + late)
    }
}

impl Tool for Remote {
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
        Box::pin(std::future::ready(Ok(json!({"ok": true}))))
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    fn captures(&self) -> bool {
        true
    }

    fn compensates(&self) -> bool {
        true
    }

    fn fence(&self) -> Fence {
        Fence::VersionCas
    }

    fn discards_before_image(&self) -> bool {
        self.discards
    }

    fn classify<'a>(
        &'a self,
        _input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Classified, AgentError>> {
        let target = TargetRef::new("counter:1").expect("a short target");
        let classified = Classified::new(self.class, target)
            .with_precondition(Precondition::IfMatch {
                version: "v0".to_owned(),
            })
            .with_fence(Fence::VersionCas)
            .with_before(BeforeImage::remote(LOCATOR, self.expiry(ctx)));
        Box::pin(std::future::ready(Ok(classified)))
    }

    fn execute_effect<'a>(
        &'a self,
        _input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Executed, AgentError>> {
        let target = TargetRef::new("counter:1").expect("a short target");
        let mut token = UndoToken::new(ctx.effect_key(), target, Inverse::Restore)
            .with_before_image_ref(BeforeImageRef::remote(LOCATOR, self.expiry(ctx)));
        if let Some(at) = self.valid_until {
            token = token.with_valid_until(at);
        }
        let executed = Executed::new(json!({"ok": true}))
            .with_undo(token)
            .with_precondition_echo(Precondition::IfMatch {
                version: "v0".to_owned(),
            });
        Box::pin(std::future::ready(Ok(executed)))
    }

    fn discard_before_image<'a>(
        &'a self,
        copy: &'a RemoteCopy,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        self.deleted
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(copy.locator.clone());
        Box::pin(std::future::ready(Ok(())))
    }
}

fn harness(tool: &Arc<Remote>) -> AgentHarness {
    AgentHarness::new(Arc::new(NoModel)).tool(Arc::clone(tool) as Arc<dyn Tool>)
}

/// An opted-in request for the test tool, with an undo intent and the
/// precondition of the capture.
fn request() -> ToolCallRequest {
    serde_json::from_value(json!({
        "run_id": "run-1",
        "step": 0,
        "call": {"id": "c1", "name": WRITE, "arguments": {}},
        "rev": {
            "bound": "irreversible",
            "scope": "write",
            "retriable": false,
            "speculative": false,
            "mode": "shadow",
            "vocab": 1,
        },
        "precondition": {"kind": "if_match", "version": "v0"},
        "undo_intent": "token",
    }))
    .expect("the request decodes")
}

async fn capture(harness: &AgentHarness) -> Captured {
    let mut request = request();
    request.precondition = None;
    request.undo_intent = None;
    harness
        .tool_capture(CaptureRequest::new(request), CancellationToken::new(), None)
        .await
        .expect("a capture")
}

async fn effect(harness: &AgentHarness) -> ToolOutcome {
    harness
        .tool_effect_with_starts(request(), CancellationToken::new(), None, 0)
        .await
        .expect("an outcome")
}

/// The capture gives the tool a deadline one window after the call. A copy
/// at the deadline is kept. A late copy is refused and deleted.
#[tokio::test]
async fn the_capture_refuses_a_copy_past_the_undo_deadline() {
    let tool = Arc::new(Remote::new());
    let before = Timestamp::now();
    let captured = capture(&harness(&tool)).await;
    assert!(
        matches!(captured, Captured::Classified { .. }),
        "{captured:?}"
    );
    let deadline = tool.deadlines()[0].expect("a capturing tool reads a deadline");
    let window = SignedDuration::try_from(DEFAULT_UNDO_WINDOW).expect("a small window");
    assert!(deadline >= before + window - SignedDuration::from_millis(1));
    assert!(deadline <= Timestamp::now() + window);
    assert_eq!(tool.deleted(), Vec::<String>::new(), "a kept copy stays");

    let late = Arc::new(Remote {
        late_by: Some(SignedDuration::from_secs(1)),
        ..Remote::new()
    });
    let captured = capture(&harness(&late)).await;
    assert_eq!(captured, Captured::refused(CAPTURE_LATE_EXPIRY));
    assert_eq!(late.deleted(), [LOCATOR], "the refused copy is deleted");
}

/// A window of zero gives no deadline. Each remote copy is then late. The
/// copy expires an hour from now, so the delete is not skipped.
#[tokio::test]
async fn a_zero_window_refuses_each_remote_copy() {
    let tool = Arc::new(Remote {
        late_by: Some(SignedDuration::from_hours(1)),
        ..Remote::new()
    });
    let harness = harness(&tool).undo_window(Duration::ZERO);
    assert_eq!(
        capture(&harness).await,
        Captured::refused(CAPTURE_LATE_EXPIRY)
    );
    assert_eq!(tool.deadlines(), [None]);
    assert_eq!(tool.deleted(), [LOCATOR]);

    let outcome = effect(&harness).await;
    assert!(outcome.undo.is_none(), "a zero window keeps no token");
    assert_eq!(outcome.violations, Vec::<Violation>::new());
    assert_eq!(
        tool.deleted(),
        [LOCATOR, LOCATOR],
        "the dropped copy is deleted"
    );
}

/// A tool that cannot delete its copy is `Residue` at most. The same fenced
/// capture of a tool that deletes it stays `Clean`.
#[tokio::test]
async fn a_tool_that_cannot_delete_its_copy_is_residue_at_most() {
    for (discards, class) in [
        (true, Reversibility::Clean),
        (false, Reversibility::Residue),
    ] {
        let tool = Arc::new(Remote {
            class: Reversibility::Clean,
            discards,
            ..Remote::new()
        });
        let Captured::Classified { classified } = capture(&harness(&tool)).await else {
            panic!("the capture is kept");
        };
        assert_eq!(classified.class(), class, "discards {discards}");
    }
}

/// The effect keeps the lower of the tool bound and the window. A token
/// with no bound gets the window.
#[tokio::test]
async fn the_effect_clamps_the_bound_of_a_token_to_the_window() {
    let window = SignedDuration::try_from(DEFAULT_UNDO_WINDOW).expect("a small window");
    let before = Timestamp::now();
    let bare = Arc::new(Remote::new());
    let token = effect(&harness(&bare)).await.undo.expect("a token");
    let until = token.valid_until().expect("a bound");
    assert!(until >= before + window - SignedDuration::from_millis(1));
    assert!(until <= Timestamp::now() + window);

    let early = Timestamp::now() + SignedDuration::from_mins(5);
    let lower = Arc::new(Remote {
        valid_until: Some(early),
        late_by: Some(SignedDuration::from_mins(-(24 * 60 - 1))),
        ..Remote::new()
    });
    let token = effect(&harness(&lower)).await.undo.expect("a token");
    assert!(
        token.valid_until() <= Some(early),
        "an earlier tool bound stays"
    );
    assert_eq!(lower.deleted(), Vec::<String>::new());

    let later = Arc::new(Remote {
        valid_until: Some(Timestamp::now() + SignedDuration::from_hours(48)),
        ..Remote::new()
    });
    let token = effect(&harness(&later)).await.undo.expect("a token");
    assert!(
        token.valid_until() <= Some(Timestamp::now() + window),
        "a later bound goes down"
    );
}

/// A token whose copy outlives its bound is dropped with a violation. The
/// harness deletes the copy, because no record names it.
#[tokio::test]
async fn a_token_whose_copy_outlives_it_is_dropped_with_a_violation() {
    let tool = Arc::new(Remote {
        valid_until: Some(Timestamp::now() + SignedDuration::from_mins(5)),
        ..Remote::new()
    });
    let outcome = effect(&harness(&tool)).await;
    assert!(outcome.undo.is_none());
    assert_eq!(outcome.violations, [Violation::LateExpiry]);
    assert_eq!(tool.deleted(), [LOCATOR]);
}

/// Lesson (a). A result cap too small for the token drops it, and the run
/// goes on. The copy of the dropped token is deleted.
#[tokio::test]
async fn a_token_dropped_by_the_result_cap_deletes_its_copy() {
    let tool = Arc::new(Remote::new());
    let outcome = effect(&harness(&tool).max_result_bytes(256)).await;
    assert!(outcome.undo.is_none(), "{outcome:?}");
    assert!(crate::bounds::json_len(&outcome) <= 256);
    assert_eq!(tool.deleted(), [LOCATOR]);
}

/// The setter cuts a window above the cap down to it.
#[test]
fn the_window_is_cut_to_its_cap() {
    let now = Timestamp::now();
    let cap = SignedDuration::try_from(MAX_UNDO_WINDOW).expect("a small cap");
    let harness = AgentHarness::new(Arc::new(NoModel)).undo_window(MAX_UNDO_WINDOW * 2);
    assert_eq!(harness.undo_window_of(), MAX_UNDO_WINDOW);
    assert!(undo_deadline(now, harness.undo_window_of()) <= Some(now + cap));
    assert_eq!(undo_deadline(now, Duration::ZERO), None);
}

/// A scheduled and completed activity pair of `name`.
fn activity(name: &str, input: Value, output: Value) -> [WorkflowEvent; 2] {
    let id = ActivityExecId::new();
    [
        WorkflowEvent::ActivityScheduled {
            activity_id: id,
            name: name.to_owned(),
            input,
            queue: "default".to_owned(),
            result_cap: None,
        },
        WorkflowEvent::ActivityCompleted {
            activity_id: id,
            output,
        },
    ]
}

/// The scan names each copy once, with its latest expiry. It skips an
/// erased activity and reports a recorded value that does not decode. The
/// copies of one call are the copies of its capture and of its token.
#[test]
fn the_scan_names_each_copy_once() {
    let at: Timestamp = "2026-12-12T10:00:00Z".parse().expect("a time");
    let call = serde_json::to_value(request()).expect("a request");
    let classified = Classified::new(Reversibility::Residue, TargetRef::default())
        .with_before(BeforeImage::remote(LOCATOR, at));
    let later = at + SignedDuration::from_hours(1);
    let token = UndoToken::new("k", TargetRef::default(), Inverse::Restore)
        .with_before_image_ref(BeforeImageRef::remote(LOCATOR, later));
    let mut outcome = ToolOutcome::ok("ok".to_owned());
    outcome.undo = Some(Box::new(token.clone()));
    let mut events = Vec::new();
    events.extend(activity(
        "agent_tool_capture",
        json!({"call": call}),
        serde_json::to_value(Captured::classified(classified)).expect("a capture"),
    ));
    events.extend(activity(
        "agent_tool_effect",
        call,
        serde_json::to_value(&outcome).expect("an outcome"),
    ));
    let (copies, unreadable) = recorded_copies(&events);
    assert_eq!(unreadable, Vec::<String>::new());
    assert_eq!(copies.len(), 1, "one copy, named twice");
    assert_eq!(
        copies[0].1,
        RemoteCopy::new(LOCATOR, later),
        "the later expiry"
    );
    assert_eq!(copies[0].0.call.name, WRITE);
    let forward = request();
    let own = super::discard::call_copies(&events, &forward, &token);
    assert_eq!(own, [RemoteCopy::new(LOCATOR, later)]);
    let mut other = request();
    other.call.id = "c2".to_owned();
    let bare = UndoToken::new("k", TargetRef::default(), Inverse::Restore);
    assert_eq!(
        super::discard::call_copies(&events, &other, &bare),
        Vec::<RemoteCopy>::new()
    );

    let mut erased = events.clone();
    for event in &mut erased {
        let mut value = serde_json::to_value(&*event).expect("an event");
        let _ = autumn_harvest::erase::tombstone_payload_fields(&mut value);
        *event = serde_json::from_value(value).expect("an erased event");
    }
    assert_eq!(recorded_copies(&erased), (Vec::new(), Vec::new()));

    let mut mixed = activity("agent_tool_effect", json!({"x": 1}), json!({})).to_vec();
    mixed.extend(events);
    let (copies, unreadable) = recorded_copies(&mixed);
    assert_eq!(
        copies.len(),
        1,
        "an unreadable activity hides no other copy"
    );
    assert_eq!(unreadable.len(), 1, "{unreadable:?}");
}

/// Two calls of one tool, each under its own principal, keep their own
/// requests. The erasure then deletes each copy under the principal of
/// the call that made it.
#[test]
fn the_scan_keeps_the_request_of_each_call() {
    let at: Timestamp = "2026-12-12T10:00:00Z".parse().expect("a time");
    let mut events = Vec::new();
    for (id, user, locator) in [("c1", "alice", "copy-a"), ("c2", "bob", "copy-b")] {
        let mut call = request();
        call.call.id = id.to_owned();
        call.principal = Some(crate::authorization::Principal::end_user(user));
        let token = UndoToken::new("k", TargetRef::default(), Inverse::Restore)
            .with_before_image_ref(BeforeImageRef::remote(locator, at));
        let mut outcome = ToolOutcome::ok("ok".to_owned());
        outcome.undo = Some(Box::new(token));
        events.extend(activity(
            "agent_tool_effect",
            serde_json::to_value(&call).expect("a request"),
            serde_json::to_value(&outcome).expect("an outcome"),
        ));
    }
    let (copies, unreadable) = recorded_copies(&events);
    assert_eq!(unreadable, Vec::<String>::new());
    let owners: Vec<(String, Option<crate::authorization::Principal>, String)> = copies
        .into_iter()
        .map(|(call, copy)| (call.call.id, call.principal, copy.locator))
        .collect();
    assert_eq!(
        owners,
        [
            (
                "c1".to_owned(),
                Some(crate::authorization::Principal::end_user("alice")),
                "copy-a".to_owned()
            ),
            (
                "c2".to_owned(),
                Some(crate::authorization::Principal::end_user("bob")),
                "copy-b".to_owned()
            ),
        ]
    );
}
