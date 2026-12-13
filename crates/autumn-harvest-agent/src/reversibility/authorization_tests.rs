//! A compensation that needs the user to connect an account, on SQLite
//! (issue #3050).
//!
//! Section 5.4 of `docs/design/DESIGN-2972-3-compensation.md` holds the
//! rules. The inverse runs under the recorded principal of the forward
//! call. When it raises `authorization_required`:
//!
//! - a live run that can wait, or a post-terminal undo that a person asked
//!   for, parks on `undo_authorization:{call_ref}:{wait}`;
//! - a run that cannot wait, or a post-terminal undo that names no person,
//!   records `NeedsAuthorization`, and the token stays open.
//!
//! A crate test runs these cases, because a C step needs the `Confined`
//! basis while the class clamp holds.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use autumn_harvest::ExecutionId;
use autumn_harvest::jiff::{SignedDuration, Timestamp};
use autumn_harvest_sqlite::{RunState, SqliteRuntime};
use serde_json::{Value, json};

use super::compensation_tests::{assert_waits, close, refs, status};
use super::registry_tests::{
    COMPENSATE, Pause, Rig, Script, answer, assert_replays, calls, last_user_text, scheduled,
};
use super::{
    CallRef, CompensationStatus, Executed, Inverse, Reversibility, TargetRef, TreeUndoRequest,
    UNDO_NOTE_HEAD, UndoRequest, UndoToken, undo_signal,
};
use crate::approval::Approval;
use crate::authorization::{AuthorizationAnswer, AuthorizationRequest, Principal};
use crate::delivery::{AuthorizationNotice, Delivery, Report};
use crate::error::AgentError;
use crate::harness::AgentHarness;
use crate::model::{AgentModel, BoxFuture};
use crate::policy::{Rule, ToolRules};
use crate::tool::{Tool, ToolContext, ToolEffect};
use crate::types::{AgentTask, Probe};
use crate::{RevMode, sqlite};

/// The end user of each forward call.
const USER: &str = "user-7";

/// The integration that the inverse needs.
const INTEGRATION: &str = "ledger-app";

/// A confined `Write` tool whose inverse needs a connected account. Under
/// the class clamp its call is a C step.
///
/// Each inverse records the principal and the connect waits that it saw.
/// It raises `authorization_required` until the test connects the account.
#[derive(Debug, Default)]
struct Gated {
    connected: AtomicBool,
    inverses: Mutex<Vec<(Option<String>, u32)>>,
    /// The tool is `Internal`, not `Write`. Under `Enforce` a probe
    /// dispatches only a verified `Clean` call at or below `Internal`
    /// (V10). Phase 3 acts only under `Enforce` (issue #3052).
    internal: bool,
}

impl Gated {
    fn inverses(&self) -> Vec<(Option<String>, u32)> {
        self.inverses
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn connect(&self) {
        self.connected.store(true, Ordering::SeqCst);
    }
}

impl Tool for Gated {
    fn name(&self) -> &'static str {
        "gated"
    }

    fn description(&self) -> &'static str {
        "Write one row of the ledger app."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn effect(&self) -> ToolEffect {
        if self.internal {
            ToolEffect::Internal
        } else {
            ToolEffect::Write
        }
    }

    fn reversibility(&self) -> Reversibility {
        Reversibility::Clean
    }

    fn compensates(&self) -> bool {
        true
    }

    fn confinement(&self) -> Option<super::Confined> {
        Some(super::Confined::of::<Self>())
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        Box::pin(std::future::ready(Ok(json!({"written": true}))))
    }

    fn execute_effect<'a>(
        &'a self,
        _input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Executed, AgentError>> {
        let target = TargetRef::new(format!("row:{}", ctx.call_id)).expect("a short target");
        let token = UndoToken::new(ctx.effect_key(), target, Inverse::Restore)
            .with_valid_until(Timestamp::now() + SignedDuration::from_hours(1));
        let executed = Executed::new(json!({"written": true})).with_undo(token);
        Box::pin(std::future::ready(Ok(executed)))
    }

    fn compensate<'a>(
        &'a self,
        _token: &'a UndoToken,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
        let user = ctx
            .principal
            .as_ref()
            .map(|principal| principal.end_user_id.as_str().to_owned());
        self.inverses
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((user, ctx.authorization_waits));
        let answer = if self.connected.load(Ordering::SeqCst) {
            Ok(CompensationStatus::Restored)
        } else {
            Err(AgentError::authorization_required(
                AuthorizationRequest::new(INTEGRATION).connect_url("https://app.example/connect"),
            ))
        };
        Box::pin(std::future::ready(answer))
    }
}

/// A delivery that keeps each authorization notice.
#[derive(Debug, Default)]
struct Notices(Mutex<Vec<AuthorizationNotice>>);

impl Notices {
    fn all(&self) -> Vec<AuthorizationNotice> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Delivery for Notices {
    fn deliver<'a>(&'a self, _report: &'a Report) -> BoxFuture<'a, Result<(), AgentError>> {
        Box::pin(std::future::ready(Ok(())))
    }

    fn notify_authorization<'a>(
        &'a self,
        notice: &'a AuthorizationNotice,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(notice.clone());
        Box::pin(std::future::ready(Ok(())))
    }
}

/// A harness with the gated tool and the pause tool, under a ceiling of
/// `Enforce`, where phase 3 acts (issue #3052). The source reader reads
/// `db`.
fn harness(
    model: &Arc<Script>,
    tool: &Arc<Gated>,
    notices: &Arc<Notices>,
    db: &std::path::Path,
) -> AgentHarness {
    AgentHarness::new(Arc::clone(model) as Arc<dyn AgentModel>)
        .tool(Arc::clone(tool) as Arc<dyn Tool>)
        .tool(Arc::new(Pause))
        .delivery(Arc::clone(notices) as Arc<dyn Delivery>)
        .policy(Arc::new(
            ToolRules::new()
                .effect(ToolEffect::Write, Rule::Allow)
                .tool("pause", Rule::Ask),
        ))
        .reversibility_ceiling(RevMode::Enforce)
        .expect("the ceiling is allowed")
        .undo_source(Arc::new(sqlite::Sources::open(db)))
}

/// A task that acts for [`USER`].
fn task() -> AgentTask {
    let mut task = AgentTask::new("write the ledger app").principal(Principal::end_user(USER));
    task.reversibility = Some(RevMode::Enforce);
    task
}

/// The signal name of wait `wait` of the compensation of `call`.
fn wait_name(call: &CallRef, wait: u32) -> String {
    format!(
        "undo_authorization:{}:{}:{}:{wait}",
        call.exec, call.step, call.call_id
    )
}

fn connected() -> Value {
    serde_json::to_value(AuthorizationAnswer::Connected).expect("the answer encodes")
}

/// Run the task until the approval of the pause, send an undo of `w1`, and
/// approve the pause. Returns the run, the ref of `w1` and the next state.
async fn undo_live(rt: &mut SqliteRuntime) -> (ExecutionId, CallRef, RunState) {
    let exec = sqlite::start(rt, &task()).expect("it starts");
    let RunState::WaitingSignal(signal) = rt.run_until_blocked(exec).await.expect("it drives")
    else {
        panic!("the run waits on the approval of the pause");
    };
    let request = serde_json::to_value(UndoRequest::new().requested_by("ops")).expect("encodes");
    rt.send_signal(exec, &undo_signal(0, 0, "w1"), request)
        .expect("the undo is sent");
    sqlite::decide(rt, exec, &signal, &Approval::Approve).expect("the approval is sent");
    let state = rt.run_until_blocked(exec).await.expect("it drives");
    let events = rt.load_history(exec).expect("the history loads");
    let [w1] = refs(&events, exec).try_into().expect("one gated call");
    (exec, w1, state)
}

/// The acceptance row of issue #3050, the attended half. A live run that
/// can wait parks the compensation on `undo_authorization:*`. The app gets
/// one notice for the end user of the forward call. `Connected` runs the
/// inverse again on a new activity, under the same principal, and the
/// model reads `restored`. The run replays strictly.
#[tokio::test(flavor = "multi_thread")]
async fn an_attended_live_undo_waits_for_the_account_under_the_forward_principal() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "gated", json!({}))]),
        calls(&[("p1", "pause", json!({}))]),
        answer(),
    ]);
    let tool = Arc::new(Gated::default());
    let notices = Arc::new(Notices::default());
    let mut rt = rig.runtime(harness(&model, &tool, &notices, &rig.db));
    let (exec, w1, state) = undo_live(&mut rt).await;
    let name = wait_name(&w1, 0);
    assert!(
        matches!(&state, RunState::WaitingSignal(signal) if *signal == name),
        "{state:?}"
    );
    let notices_seen = notices.all();
    assert_eq!(notices_seen.len(), 1, "{notices_seen:?}");
    let wait = &notices_seen[0].wait;
    assert_eq!(wait.signal, name);
    assert_eq!(wait.execution_id, exec);
    assert_eq!(wait.principal, Some(Principal::end_user(USER)));
    assert_eq!(wait.request.integration, INTEGRATION);
    assert_eq!(wait.tool, "gated");

    tool.connect();
    rt.send_signal(exec, &name, connected())
        .expect("the answer is sent");
    let state = rt.run_until_blocked(exec).await.expect("it drives");
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let user = Some(USER.to_owned());
    assert_eq!(tool.inverses(), [(user.clone(), 0), (user, 1)]);
    let events = rt.load_history(exec).expect("the history loads");
    assert_eq!(scheduled(&events, COMPENSATE), 2, "a new activity per run");
    let requests = model.requests();
    let note = last_user_text(&requests[2].messages).expect("a note before the third turn");
    assert!(note.starts_with(UNDO_NOTE_HEAD), "{note}");
    assert!(
        note.contains("call w1 (round 0, position 0): restored"),
        "{note}"
    );
    let replay = Script::new(Vec::new());
    assert_replays(harness(&replay, &tool, &notices, &rig.db), exec, events).await;
}

/// A declined answer ends the wait. The model reads `needs an
/// authorization`, and the token stays open.
#[tokio::test(flavor = "multi_thread")]
async fn a_declined_live_wait_records_needs_authorization() {
    let rig = Rig::new();
    let model = Script::new(vec![
        calls(&[("w1", "gated", json!({}))]),
        calls(&[("p1", "pause", json!({}))]),
        answer(),
    ]);
    let tool = Arc::new(Gated::default());
    let notices = Arc::new(Notices::default());
    let mut rt = rig.runtime(harness(&model, &tool, &notices, &rig.db));
    let (exec, w1, state) = undo_live(&mut rt).await;
    let name = wait_name(&w1, 0);
    assert!(
        matches!(&state, RunState::WaitingSignal(signal) if *signal == name),
        "{state:?}"
    );
    let declined = AuthorizationAnswer::Declined {
        reason: "not now".to_owned(),
    };
    rt.send_signal(
        exec,
        &name,
        serde_json::to_value(declined).expect("encodes"),
    )
    .expect("the answer is sent");
    let state = rt.run_until_blocked(exec).await.expect("it drives");
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(tool.inverses(), [(Some(USER.to_owned()), 0)]);
    let requests = model.requests();
    let note = last_user_text(&requests[2].messages).expect("a note before the third turn");
    assert!(note.contains("needs an authorization"), "{note}");
    assert!(
        !note.contains("not now"),
        "the note holds no answer text: {note}"
    );
    let events = rt.load_history(exec).expect("the history loads");
    let replay = Script::new(Vec::new());
    assert_replays(harness(&replay, &tool, &notices, &rig.db), exec, events).await;
}

/// The acceptance row of issue #3050, the unattended half. A probe cannot
/// wait for a person. Its end compensation records `NeedsAuthorization`
/// under the forward principal. No notice goes out, and the run does not
/// park.
#[tokio::test(flavor = "multi_thread")]
async fn an_unattended_end_records_needs_authorization_under_the_forward_principal() {
    let rig = Rig::new();
    let model = Script::new(vec![calls(&[("w1", "gated", json!({}))]), answer()]);
    let tool = Arc::new(Gated {
        internal: true,
        ..Gated::default()
    });
    let notices = Arc::new(Notices::default());
    let mut rt = rig.runtime(harness(&model, &tool, &notices, &rig.db));
    let mut task = task();
    task.probe = Some(Probe::new(ToolEffect::ALL));
    let exec = sqlite::start(&mut rt, &task).expect("it starts");
    let state = rt.run_until_blocked(exec).await.expect("it drives");
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    assert_eq!(tool.inverses(), [(Some(USER.to_owned()), 0)]);
    assert!(
        notices.all().is_empty(),
        "an unattended run sends no notice"
    );
    let events = rt.load_history(exec).expect("the history loads");
    assert_eq!(scheduled(&events, COMPENSATE), 1);
    let replay = Script::new(Vec::new());
    assert_replays(harness(&replay, &tool, &notices, &rig.db), exec, events).await;
}

/// Run the task to its end. Returns the run and the ref of `w1`.
async fn run_source(rt: &mut SqliteRuntime) -> (ExecutionId, CallRef) {
    let exec = sqlite::start(rt, &task()).expect("it starts");
    let state = rt.run_until_blocked(exec).await.expect("it drives");
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let events = rt.load_history(exec).expect("the history loads");
    let [w1] = refs(&events, exec).try_into().expect("one gated call");
    (exec, w1)
}

/// A post-terminal undo that a person asked for parks the compensation
/// run on `undo_authorization:*`. The notice names the end user of the
/// forward call and the compensation run. `Connected` runs the inverse
/// again under the same principal, and the call is `Restored`.
#[tokio::test(flavor = "multi_thread")]
async fn a_person_requested_tree_undo_waits_under_the_forward_principal() {
    let rig = Rig::new();
    let model = Script::new(vec![calls(&[("w1", "gated", json!({}))]), answer()]);
    let tool = Arc::new(Gated::default());
    let notices = Arc::new(Notices::default());
    let mut rt = rig.runtime(harness(&model, &tool, &notices, &rig.db));
    let (root, w1) = run_source(&mut rt).await;
    let request = TreeUndoRequest::new(vec![w1.clone()]).requested_by("ops");
    let run = sqlite::undo_tree(&mut rt, root, &request)
        .expect("the request is recorded")
        .exec_id;
    let state = rt.run_until_blocked(run).await.expect("it drives");
    let name = wait_name(&w1, 0);
    assert!(
        matches!(&state, RunState::WaitingSignal(signal) if *signal == name),
        "{state:?}"
    );
    let notices_seen = notices.all();
    assert_eq!(notices_seen.len(), 1, "{notices_seen:?}");
    let wait = &notices_seen[0].wait;
    assert_eq!(wait.signal, name);
    assert_eq!(
        wait.execution_id, run,
        "the answer goes to the compensation run"
    );
    assert_eq!(wait.principal, Some(Principal::end_user(USER)));

    tool.connect();
    rt.send_signal(run, &name, connected())
        .expect("the answer is sent");
    let state = rt.run_until_blocked(run).await.expect("it drives");
    assert_waits(&state);
    let user = Some(USER.to_owned());
    assert_eq!(tool.inverses(), [(user.clone(), 0), (user, 1)]);
    let ended = close(&mut rt, run).await;
    assert_eq!(status(&ended, &w1), CompensationStatus::Restored);
    let events = rt.load_history(run).expect("the history loads");
    assert_eq!(scheduled(&events, COMPENSATE), 2);
    let text = serde_json::to_string(&events).expect("the history encodes");
    assert!(
        !text.contains(USER),
        "the compensation history names no end user"
    );
    assert!(
        !text.contains(INTEGRATION),
        "the compensation history holds no request"
    );
    let replay = Script::new(Vec::new());
    super::compensation_tests::assert_replays(
        harness(&replay, &tool, &notices, &rig.db),
        run,
        events,
    )
    .await;
}

/// A post-terminal undo that names no person is unattended. It records
/// `NeedsAuthorization` under the forward principal and sends no notice.
/// The token stays open, so a later request that a person makes
/// compensates it.
#[tokio::test(flavor = "multi_thread")]
async fn an_unattended_tree_undo_records_needs_authorization_and_the_token_stays_open() {
    let rig = Rig::new();
    let model = Script::new(vec![calls(&[("w1", "gated", json!({}))]), answer()]);
    let tool = Arc::new(Gated::default());
    let notices = Arc::new(Notices::default());
    let mut rt = rig.runtime(harness(&model, &tool, &notices, &rig.db));
    let (root, w1) = run_source(&mut rt).await;
    let run = sqlite::undo_tree(&mut rt, root, &TreeUndoRequest::new(vec![w1.clone()]))
        .expect("the request is recorded")
        .exec_id;
    let state = rt.run_until_blocked(run).await.expect("it drives");
    assert_waits(&state);
    assert_eq!(tool.inverses(), [(Some(USER.to_owned()), 0)]);
    assert!(
        notices.all().is_empty(),
        "an unattended undo sends no notice"
    );

    tool.connect();
    let again = TreeUndoRequest::new(vec![w1.clone()]).requested_by("ops");
    let attached = sqlite::undo_tree(&mut rt, root, &again).expect("the request is recorded");
    assert_eq!(attached.exec_id, run, "the request attaches");
    let state = rt.run_until_blocked(run).await.expect("it drives");
    assert_waits(&state);
    let ended = close(&mut rt, run).await;
    assert_eq!(status(&ended, &w1), CompensationStatus::Restored);
    assert_eq!(tool.inverses().len(), 2);
}
