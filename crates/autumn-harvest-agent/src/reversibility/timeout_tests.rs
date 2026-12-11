//! The in-activity timeout of a tool call (P1, issue #3018).
//!
//! Execute ends at the deadline of the attempt less [`SAVE_RESERVE`], so
//! the timeout of the harness fires before `start_to_close`. The save ends
//! inside the deadline too. Section 5.5 of
//! `docs/design/DESIGN-2972-2-unknown-outcome.md` holds the rule. The tests
//! run on paused time, so minutes of budget pass with no wait.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::error::{AgentError, ErrorKind};
use crate::harness::{
    AgentHarness, CANCEL_GRACE, NOT_SAVED_NOTE, REPORT_RESERVE, SAVE_RESERVE, WORKSPACE_TIMEOUT,
};
use crate::model::{AgentModel, BoxFuture, ChatRequest, ChatResponse};
use crate::reversibility::{OUTCOME_UNKNOWN, OutcomeKind, UnknownCause};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::types::{ToolCallRequest, ToolOutcome};
use crate::workspace::{InMemoryWorkspaceBlobs, WorkspaceBlobs, WorkspaceMount, WorkspaceStore};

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

/// What one call of [`Clocked`] saw.
#[derive(Debug, Default)]
struct Seen {
    /// The deadline in the context of each call.
    deadlines: Vec<Option<Instant>>,
    /// When the cancellation of the call fired.
    cancelled_at: Option<Instant>,
}

/// A `Write` tool that works for `work`, and records its deadline and the
/// time its cancellation fires.
#[derive(Debug)]
struct Clocked {
    seen: Arc<Mutex<Seen>>,
    work: Duration,
    /// The tool stops when its cancellation fires.
    honours: bool,
    /// The tool writes one file into its workspace first.
    writes: bool,
}

impl Clocked {
    fn new(work: Duration, honours: bool, writes: bool) -> (Arc<Self>, Arc<Mutex<Seen>>) {
        let seen = Arc::new(Mutex::new(Seen::default()));
        let tool = Self {
            seen: Arc::clone(&seen),
            work,
            honours,
            writes,
        };
        (Arc::new(tool), seen)
    }
}

impl Tool for Clocked {
    fn name(&self) -> &'static str {
        "clocked"
    }

    fn description(&self) -> &'static str {
        "A tool that works for a fixed time."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        Box::pin(async move {
            self.seen
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .deadlines
                .push(ctx.deadline);
            // A clone of the token outlives the dropped call, so the time
            // of the cancellation is known after a drop too.
            let cancel = ctx.cancel.clone();
            let seen = Arc::clone(&self.seen);
            tokio::spawn(async move {
                cancel.cancelled().await;
                seen.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .cancelled_at = Some(Instant::now());
            });
            if let (true, Some(handle)) = (self.writes, &ctx.workspace) {
                handle.with(|files| files.write("a", "bb"))?;
            }
            if self.honours {
                tokio::select! {
                    () = ctx.cancel.cancelled() => {
                        // The spawned watch may not have run yet.
                        self.seen
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .cancelled_at = Some(Instant::now());
                        return Err(AgentError::new(ErrorKind::Tool, "stopped"));
                    }
                    () = tokio::time::sleep(self.work) => {}
                }
            } else {
                tokio::time::sleep(self.work).await;
            }
            Ok(json!("done"))
        })
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    fn uses_workspace(&self) -> bool {
        self.writes
    }
}

/// Blobs whose put never answers within the test.
#[derive(Debug, Default)]
struct SlowBlobs(InMemoryWorkspaceBlobs);

impl WorkspaceBlobs for SlowBlobs {
    fn put<'a>(
        &'a self,
        _scope: &'a str,
        _digest: &'a str,
        _bytes: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        Box::pin(async {
            tokio::time::sleep(Duration::from_hours(1)).await;
            Ok(())
        })
    }

    fn get<'a>(
        &'a self,
        scope: &'a str,
        digest: &'a str,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>, AgentError>> {
        self.0.get(scope, digest)
    }

    fn list<'a>(&'a self, scope: &'a str) -> BoxFuture<'a, Result<Vec<String>, AgentError>> {
        self.0.list(scope)
    }

    fn delete<'a>(
        &'a self,
        scope: &'a str,
        digest: &'a str,
    ) -> BoxFuture<'a, Result<bool, AgentError>> {
        self.0.delete(scope, digest)
    }
}

/// A request for the clocked tool, with no opt-in.
fn request(mounted: bool) -> ToolCallRequest {
    let mut request: ToolCallRequest = serde_json::from_value(json!({
        "run_id": "run-1",
        "step": 0,
        "call": {"id": "c1", "name": "clocked", "arguments": {}},
    }))
    .expect("a valid request");
    if mounted {
        request.workspace = Some(WorkspaceMount {
            scope: WorkspaceMount::agent_scope("clocked"),
            head: None,
            generation: 1,
        });
    }
    request
}

/// The `error` value of the content of `outcome`.
fn error_of(outcome: &ToolOutcome) -> Value {
    let content: Value = serde_json::from_str(&outcome.content).expect("JSON content");
    content["error"].clone()
}

/// The deadlines that the calls read, and when the cancellation fired.
fn seen(seen: &Mutex<Seen>) -> (Vec<Option<Instant>>, Option<Instant>) {
    let seen = seen.lock().unwrap_or_else(PoisonError::into_inner);
    (seen.deadlines.clone(), seen.cancelled_at)
}

/// `at` less `span`.
fn before(at: Instant, span: Duration) -> Instant {
    at.checked_sub(span).expect("a span after the clock start")
}

/// The record row: with `tool_timeout` 9m and a 10m deadline, execute
/// ends at `deadline - SAVE_RESERVE`. The cancellation fires there. A
/// tool that ignores it is dropped after the grace, inside the reserve.
#[tokio::test(start_paused = true)]
async fn execute_ends_at_the_deadline_less_the_save_reserve() {
    for (left, timeout) in [
        // The record row: both terms are 9 minutes.
        (Duration::from_mins(10), Duration::from_mins(9)),
        // Time passed before the call, so the deadline term is the lower.
        (Duration::from_secs(570), Duration::from_mins(9)),
    ] {
        let (tool, watch) = Clocked::new(Duration::from_hours(1), false, false);
        let harness = AgentHarness::new(Arc::new(NoModel))
            .tool(tool)
            .tool_timeout(timeout);
        let start = Instant::now();
        let deadline = start + left;
        let outcome = harness
            .tool_call_with(request(false), CancellationToken::new(), Some(deadline))
            .await
            .expect("a timeout is an outcome, not an activity error");
        let ended = Instant::now();
        let cut = before(deadline, SAVE_RESERVE);
        let (deadlines, cancelled_at) = seen(&watch);
        assert_eq!(
            cancelled_at,
            Some(cut),
            "{left:?}: the cancel fires at the cut"
        );
        assert_eq!(
            deadlines,
            vec![Some(cut)],
            "{left:?}: the tool reads the cut"
        );
        assert_eq!(
            ended,
            cut + CANCEL_GRACE,
            "{left:?}: the grace, then a drop"
        );
        assert!(ended + REPORT_RESERVE < deadline, "{left:?}");
        assert_eq!(error_of(&outcome), json!(OUTCOME_UNKNOWN), "{outcome:?}");
        assert_eq!(outcome.kind, Some(OutcomeKind::Unknown), "{outcome:?}");
        let facts = outcome.unknown.expect("the facts of an unknown outcome");
        assert_eq!(facts.cause, UnknownCause::Timeout);
    }
}

/// A tool that stops on its cancellation ends the call at the cut, with no
/// grace.
#[tokio::test(start_paused = true)]
async fn a_tool_that_stops_on_the_cancel_ends_the_call_at_the_cut() {
    let (tool, watch) = Clocked::new(Duration::from_hours(1), true, false);
    let harness = AgentHarness::new(Arc::new(NoModel))
        .tool(tool)
        .tool_timeout(Duration::from_mins(9));
    let start = Instant::now();
    let deadline = start + Duration::from_mins(10);
    let outcome = harness
        .tool_call_with(request(false), CancellationToken::new(), Some(deadline))
        .await
        .expect("an outcome");
    let cut = before(deadline, SAVE_RESERVE);
    assert_eq!(Instant::now(), cut);
    assert_eq!(seen(&watch).1, Some(cut));
    assert_eq!(error_of(&outcome), json!(OUTCOME_UNKNOWN), "{outcome:?}");
}

/// The record row: a slow save ends inside `start_to_close`. The store
/// does not answer, so the save fails before the deadline. The tool is not
/// confined, so the call returns its output with the not-saved note and
/// never runs again (P2, issue #3019).
#[tokio::test(start_paused = true)]
async fn a_slow_save_ends_inside_the_deadline() {
    let (tool, _) = Clocked::new(Duration::from_mins(8), false, true);
    let store = WorkspaceStore::new(
        Arc::new(SlowBlobs::default()),
        autumn_harvest::payload_codec::PayloadCodecs::default(),
    );
    let harness = AgentHarness::new(Arc::new(NoModel))
        .tool(tool)
        .tool_timeout(Duration::from_mins(9))
        .workspace(store);
    let start = Instant::now();
    let deadline = start + Duration::from_mins(10);
    let outcome = harness
        .tool_call_with(request(true), CancellationToken::new(), Some(deadline))
        .await
        .expect("a save that does not answer after a write is an outcome");
    assert_eq!(Instant::now(), before(deadline, REPORT_RESERVE));
    assert!(!outcome.is_error, "{outcome:?}");
    assert!(outcome.content.starts_with(NOT_SAVED_NOTE), "{outcome:?}");
    assert_eq!(outcome.kind, Some(OutcomeKind::Effect));
    assert_eq!(outcome.workspace, None, "the head does not move");
}

/// A confined tool keeps the retryable workspace timeout of a slow save, so
/// the workflow runs it again from the same head (issue #3019).
#[tokio::test(start_paused = true)]
async fn a_slow_save_of_a_confined_tool_retries() {
    let store = WorkspaceStore::new(
        Arc::new(SlowBlobs::default()),
        autumn_harvest::payload_codec::PayloadCodecs::default(),
    );
    let harness = AgentHarness::new(Arc::new(NoModel))
        .tool(Arc::new(ConfinedWriter))
        .tool_timeout(Duration::from_mins(10))
        .workspace(store);
    let deadline = Instant::now() + Duration::from_mins(10);
    let mut call = request(true);
    call.call.name = ConfinedWriter::NAME.to_owned();
    let err = harness
        .tool_call_with(call, CancellationToken::new(), Some(deadline))
        .await
        .expect_err("a confined save that does not answer is a retryable error");
    assert!(err.contains(WORKSPACE_TIMEOUT), "{err}");
    assert_eq!(Instant::now(), before(deadline, REPORT_RESERVE));
}

/// A confined tool that writes one file into its workspace.
#[derive(Debug)]
struct ConfinedWriter;

impl ConfinedWriter {
    const NAME: &str = "confined_writer";
}

impl Tool for ConfinedWriter {
    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn description(&self) -> &'static str {
        "A confined tool that writes one file."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        Box::pin(async move {
            if let Some(handle) = &ctx.workspace {
                handle.with(|files| files.write("a", "bb"))?;
            }
            Ok(json!("done"))
        })
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Internal
    }

    fn uses_workspace(&self) -> bool {
        true
    }

    fn confinement(&self) -> Option<crate::reversibility::Confined> {
        Some(crate::reversibility::Confined::of::<Self>())
    }
}

/// A deadline shorter than the reserve still leaves the tool a share of
/// the time. The reserve shrinks to a quarter of what is left.
#[tokio::test(start_paused = true)]
async fn a_short_deadline_keeps_a_share_for_the_tool() {
    let (tool, watch) = Clocked::new(Duration::from_hours(1), true, false);
    let harness = AgentHarness::new(Arc::new(NoModel))
        .tool(tool)
        .tool_timeout(Duration::from_mins(9));
    let start = Instant::now();
    let deadline = start + Duration::from_secs(40);
    harness
        .tool_call_with(request(false), CancellationToken::new(), Some(deadline))
        .await
        .expect("an outcome");
    assert_eq!(seen(&watch).1, Some(start + Duration::from_secs(30)));
}

/// A call with no deadline keeps the tool budget, and its tool reads no
/// deadline, as before.
#[tokio::test(start_paused = true)]
async fn a_call_with_no_deadline_keeps_the_tool_budget() {
    let (tool, watch) = Clocked::new(Duration::from_hours(1), true, false);
    let harness = AgentHarness::new(Arc::new(NoModel))
        .tool(tool)
        .tool_timeout(Duration::from_mins(9));
    let start = Instant::now();
    harness
        .tool_call_with(request(false), CancellationToken::new(), None)
        .await
        .expect("an outcome");
    let (deadlines, cancelled_at) = seen(&watch);
    assert_eq!(deadlines, vec![None]);
    assert_eq!(cancelled_at, Some(start + Duration::from_mins(9)));
}
