//! The connect wait of a tool call on the SQLite backend (issue #2954).
//!
//! A tool asks the end user to connect an account. The tests cover:
//!
//! - the tool sees the principal of the run, of a durable agent op, and the
//!   count of its earlier waits;
//! - a call that asks parks, sends one notice, and runs again after
//!   `connected`, with the same idempotency key;
//! - a decline, an unreadable answer and a deadline refuse the call, and the
//!   model reads the link;
//! - a tool that keeps asking stops after `MAX_AUTHORIZATION_WAITS` waits;
//! - an unattended run never parks;
//! - the open waits list by run and by end user, and each answer, deadline
//!   and interrupt takes its wait off the list (issue #2965);
//! - each history replays strictly.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_agent::authorization::{AUTHORIZATION_REQUIRED, authorization_call_id};
use autumn_harvest_agent::delivery::{AuthorizationNotice, Delivery, Report};
use autumn_harvest_agent::reversibility::Classified;
use autumn_harvest_agent::{
    AgentError, AgentHarness, AgentId, AgentOp, AgentProfile, AgentStop, AgentTask, Approval,
    AuthorizationAnswer, AuthorizationRequest, BoxFuture, EndUserId, ErrorKind, FnTool,
    MAX_AUTHORIZATION_WAITS, OutcomeKind, PendingAuthorization, Principal, Reconciled, RevMode,
    Rule, Tool, ToolContext, ToolEffect, ToolOutcome, ToolRules, Urgency, agent_info,
    agent_loop_info, sqlite,
};
use autumn_harvest_sqlite::{ExecutionId, RunState, SqliteRuntime};
use common::{ScriptedModel, answer, calls, report, runtime, tool_results};
use serde_json::{Value, json};

const CONNECT_URL: &str = "https://app.example/connect?integration=github";

fn fresh_db() -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().expect("a temporary directory");
    let path = dir.path().join("agent.db");
    (dir, path)
}

fn later(seconds: i64) -> jiff::Timestamp {
    jiff::Timestamp::now() + jiff::SignedDuration::from_secs(seconds)
}

/// What the tool saw on one run.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Seen {
    run_id: String,
    call_id: String,
    step: u32,
    end_user: Option<String>,
    waits: u32,
    /// `ToolContext::attempt`: the earlier starts of the activity, plus 1
    /// (issue #3020).
    attempt: u32,
}

/// A GitHub tool that asks until the account is connected.
#[derive(Debug, Default)]
struct Account {
    connected: AtomicBool,
    /// Ask on every run, whatever the account says.
    always_ask: bool,
    seen: Mutex<Vec<Seen>>,
}

impl Account {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn stubborn() -> Arc<Self> {
        Arc::new(Self {
            always_ask: true,
            ..Self::default()
        })
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    fn connect(&self) {
        self.connected.store(true, Ordering::SeqCst);
    }

    fn tool(self: &Arc<Self>) -> Arc<dyn autumn_harvest_agent::Tool> {
        let account = Arc::clone(self);
        FnTool::with_context(
            "github_issues",
            "List the GitHub issues of the user.",
            json!({"type": "object"}),
            move |_input: Value, ctx: ToolContext| {
                let account = Arc::clone(&account);
                async move {
                    account.seen.lock().unwrap().push(Seen {
                        run_id: ctx.run_id.as_str().to_owned(),
                        call_id: ctx.call_id.clone(),
                        step: ctx.step,
                        end_user: ctx
                            .principal
                            .as_ref()
                            .map(|p| p.end_user_id.as_str().to_owned()),
                        waits: ctx.authorization_waits,
                        attempt: ctx.attempt,
                    });
                    if account.always_ask || !account.connected.load(Ordering::SeqCst) {
                        return Err(AgentError::authorization_required(
                            AuthorizationRequest::new("github")
                                .connect_url(CONNECT_URL)
                                .reason("connect GitHub to list issues"),
                        ));
                    }
                    Ok(json!({"issues": [1, 2]}))
                }
            },
        )
        .effect(ToolEffect::ReadOnly)
        .shared()
    }
}

/// A delivery that keeps each authorization notice.
#[derive(Debug, Default)]
struct Notices {
    seen: Mutex<Vec<AuthorizationNotice>>,
}

impl Notices {
    fn seen(&self) -> Vec<AuthorizationNotice> {
        self.seen.lock().unwrap().clone()
    }
}

impl Delivery for Notices {
    fn deliver<'a>(&'a self, _report: &'a Report) -> BoxFuture<'a, Result<(), AgentError>> {
        Box::pin(async { Ok(()) })
    }

    fn notify_authorization<'a>(
        &'a self,
        notice: &'a AuthorizationNotice,
    ) -> BoxFuture<'a, Result<(), AgentError>> {
        self.seen.lock().unwrap().push(notice.clone());
        Box::pin(async { Ok(()) })
    }
}

fn harness(
    replies: Vec<common::Reply>,
    account: &Arc<Account>,
    notices: &Arc<Notices>,
) -> AgentHarness {
    AgentHarness::new(ScriptedModel::new(replies))
        .tool(account.tool())
        .delivery(Arc::clone(notices) as Arc<dyn Delivery>)
}

fn script() -> Vec<common::Reply> {
    vec![
        calls(&[("g1", "github_issues", json!({}))], 1),
        answer("two issues", 1),
    ]
}

fn task() -> AgentTask {
    AgentTask::new("list my issues")
        .principal(Principal::end_user("u-1"))
        .authorization_timeout(Duration::from_secs(600))
}

/// Run `exec` and return the connect signal it waits on.
async fn parked(rt: &mut SqliteRuntime, exec: ExecutionId) -> String {
    match rt.run_until_blocked(exec).await.unwrap() {
        RunState::WaitingSignal(signal) if signal.starts_with("tool_authorization:") => signal,
        other => panic!("the call waits for a connect answer, got {other:?}"),
    }
}

/// Replay the history of `exec` strictly.
///
/// The history loads before the await, so the future holds no borrow of the
/// runtime.
fn assert_replays(
    rt: &SqliteRuntime,
    exec: ExecutionId,
) -> impl std::future::Future<Output = ()> + Send + 'static {
    let events = rt.load_history(exec).unwrap();
    replays(events, exec)
}

async fn replays(events: Vec<autumn_harvest::event::WorkflowEvent>, exec: ExecutionId) {
    let replay = WorkflowReplayer::new()
        .register(vec![agent_loop_info()])
        .with_execution_id(exec)
        .replay_from_events(events)
        .await;
    assert!(
        matches!(replay.status, ReplayStatus::ReplaySucceeded),
        "{replay}"
    );
}

/// The tool result that the model read, as JSON.
fn refusal(report: &autumn_harvest_agent::AgentReport) -> Value {
    let results = tool_results(report);
    assert_eq!(results.len(), 1, "{results:?}");
    serde_json::from_str(&results[0]).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_that_asks_parks_and_runs_again_after_connect() {
    let (_dir, db) = fresh_db();
    let (account, notices) = (Account::new(), Arc::new(Notices::default()));
    let mut rt = runtime(&db, harness(script(), &account, &notices));
    let exec = sqlite::start(&mut rt, &task()).unwrap();

    let signal = parked(&mut rt, exec).await;
    assert_eq!(authorization_call_id(&signal), Some("g1"));
    let seen = notices.seen();
    assert_eq!(seen.len(), 1, "one notice for one wait");
    let notice = &seen[0].wait;
    assert_eq!(notice.signal, signal);
    assert_eq!(notice.execution_id, exec);
    assert_eq!(notice.tool, "github_issues");
    assert_eq!(notice.principal, Some(Principal::end_user("u-1")));
    assert_eq!(notice.request.integration, "github");
    assert_eq!(notice.request.connect_url.as_deref(), Some(CONNECT_URL));
    assert_eq!(notice.timeout_secs, 600);

    account.connect();
    sqlite::authorize(&mut rt, exec, &signal, &AuthorizationAnswer::Connected).unwrap();
    let report = report(rt.run_until_blocked(exec).await.unwrap());
    assert_eq!(report.stop, AgentStop::Completed);
    assert_eq!(report.text, "two issues");
    assert_eq!(
        tool_results(&report),
        vec![json!({"issues": [1, 2]}).to_string()]
    );

    let seen = account.seen();
    assert_eq!(seen.len(), 2, "{seen:?}");
    // The run after the connect keeps the idempotency key.
    assert_eq!(
        (&seen[0].run_id, &seen[0].call_id, seen[0].step),
        (&seen[1].run_id, &seen[1].call_id, seen[1].step)
    );
    assert_eq!((seen[0].waits, seen[1].waits), (0, 1));
    // The run after the connect is a new activity, not a re-run of the
    // first. It has no earlier start, so the re-run guard lets it run
    // (V13, issue #3020).
    assert_eq!((seen[0].attempt, seen[1].attempt), (1, 1));
    assert!(seen.iter().all(|s| s.end_user.as_deref() == Some("u-1")));
    assert_eq!(notices.seen().len(), 1, "the resume sends no notice");
    assert_replays(&rt, exec).await;
}

async fn refused_by(answer: Option<Value>, advance: Option<i64>) -> (Value, Arc<Account>) {
    let (_dir, db) = fresh_db();
    let (account, notices) = (Account::new(), Arc::new(Notices::default()));
    let mut rt = runtime(&db, harness(script(), &account, &notices));
    let exec = sqlite::start(&mut rt, &task()).unwrap();
    let signal = parked(&mut rt, exec).await;
    if let Some(answer) = answer {
        rt.send_signal(exec, &signal, answer).unwrap();
    }
    let state = match advance {
        Some(seconds) => rt.run_until_blocked_as_of(exec, later(seconds)).await,
        None => rt.run_until_blocked(exec).await,
    }
    .unwrap();
    let report = report(state);
    assert_eq!(report.stop, AgentStop::Completed);
    assert_replays(&rt, exec).await;
    assert_eq!(
        sqlite::pending_authorizations(&rt, exec).unwrap().len(),
        0,
        "an ended wait is off the list"
    );
    (refusal(&report), account)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_decline_refuses_the_call_with_the_link() {
    let declined = json!({"outcome": "declined", "reason": "not now"});
    let (text, account) = refused_by(Some(declined), None).await;
    assert_eq!(text["error"], AUTHORIZATION_REQUIRED);
    assert_eq!(text["integration"], "github");
    assert_eq!(text["connect_url"], CONNECT_URL);
    assert_eq!(text["detail"], "the user declined: not now");
    assert_eq!(
        account.seen().len(),
        1,
        "a decline never runs the call again"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_answer_refuses_the_call() {
    let (text, account) = refused_by(Some(json!("connected")), None).await;
    assert!(
        text["detail"]
            .as_str()
            .unwrap()
            .starts_with("the answer was not readable"),
        "{text}"
    );
    assert_eq!(account.seen().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wait_with_no_answer_ends_at_its_deadline() {
    let (text, account) = refused_by(None, Some(601)).await;
    assert_eq!(text["detail"], "no answer arrived within 600s");
    assert_eq!(
        account.seen().len(),
        1,
        "a deadline never runs the call again"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tool_that_keeps_asking_stops_after_the_bound() {
    let (_dir, db) = fresh_db();
    let (account, notices) = (Account::stubborn(), Arc::new(Notices::default()));
    let mut rt = runtime(&db, harness(script(), &account, &notices));
    let exec = sqlite::start(&mut rt, &task()).unwrap();
    let mut signals = Vec::new();
    for _ in 0..MAX_AUTHORIZATION_WAITS {
        let signal = parked(&mut rt, exec).await;
        sqlite::authorize(&mut rt, exec, &signal, &AuthorizationAnswer::Connected).unwrap();
        signals.push(signal);
    }
    let report = report(rt.run_until_blocked(exec).await.unwrap());
    let text = refusal(&report);
    assert_eq!(
        text["detail"],
        format!("the tool still asks after {MAX_AUTHORIZATION_WAITS} connect waits")
    );
    let waits: Vec<u32> = account.seen().iter().map(|s| s.waits).collect();
    assert_eq!(waits, (0..=MAX_AUTHORIZATION_WAITS).collect::<Vec<_>>());
    // Each run after a connect starts for the first time (issue #3020).
    assert!(account.seen().iter().all(|s| s.attempt == 1));
    // Each wait has its own signal, so a late answer never ends the next.
    let mut unique = signals.clone();
    unique.dedup();
    assert_eq!(unique.len(), signals.len(), "{signals:?}");
    assert_eq!(notices.seen().len(), signals.len());
    assert_replays(&rt, exec).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unattended_run_never_parks() {
    let (_dir, db) = fresh_db();
    let (account, notices) = (Account::new(), Arc::new(Notices::default()));
    let mut rt = runtime(&db, harness(script(), &account, &notices));
    let mut task = task();
    task.unattended = true;
    let exec = sqlite::start(&mut rt, &task).unwrap();
    let report = report(rt.run_until_blocked(exec).await.unwrap());
    let text = refusal(&report);
    assert_eq!(
        text["detail"],
        "this run cannot wait for the user to connect the account"
    );
    assert_eq!(text["connect_url"], CONNECT_URL);
    assert!(notices.seen().is_empty(), "nobody waits, so nobody is told");
    assert_eq!(account.seen().len(), 1);
    assert_replays(&rt, exec).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tool_request_with_a_bad_link_is_a_plain_error() {
    let (_dir, db) = fresh_db();
    let notices = Arc::new(Notices::default());
    let tool = FnTool::new(
        "bad",
        "A tool.",
        json!({"type": "object"}),
        |_input| async {
            Err(AgentError::authorization_required(
                AuthorizationRequest::new("github").connect_url("javascript:alert(1)"),
            ))
        },
    )
    .effect(ToolEffect::ReadOnly)
    .shared();
    let harness = AgentHarness::new(ScriptedModel::new(vec![
        calls(&[("b1", "bad", json!({}))], 1),
        answer("done", 1),
    ]))
    .tool(tool)
    .delivery(Arc::clone(&notices) as Arc<dyn Delivery>);
    let mut rt = runtime(&db, harness);
    let exec = sqlite::start(&mut rt, &task()).unwrap();
    let report = report(rt.run_until_blocked(exec).await.unwrap());
    let text = refusal(&report);
    assert!(
        text["error"]
            .as_str()
            .unwrap()
            .contains("not an http or https URL"),
        "{text}"
    );
    assert_eq!(notices.seen().len(), 0, "a bad request parks nothing");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_over_the_result_cap_is_a_plain_error() {
    let (_dir, db) = fresh_db();
    let notices = Arc::new(Notices::default());
    let long = format!("https://app.example/connect?pad={}", "p".repeat(1_900));
    let tool = FnTool::new("big", "A tool.", json!({"type": "object"}), move |_input| {
        let long = long.clone();
        async move {
            Err(AgentError::authorization_required(
                AuthorizationRequest::new("github").connect_url(long),
            ))
        }
    })
    .effect(ToolEffect::ReadOnly)
    .shared();
    let harness = AgentHarness::new(ScriptedModel::new(vec![
        calls(&[("b1", "big", json!({}))], 1),
        answer("done", 1),
    ]))
    .tool(tool)
    .delivery(Arc::clone(&notices) as Arc<dyn Delivery>)
    .max_result_bytes(8 * 1024);
    let mut rt = runtime(&db, harness);
    let exec = sqlite::start(&mut rt, &task()).unwrap();
    let report = report(rt.run_until_blocked(exec).await.unwrap());
    let text = refusal(&report);
    assert!(
        text["error"]
            .as_str()
            .unwrap()
            .contains("does not fit the tool result cap"),
        "{text}"
    );
    assert_eq!(
        notices.seen().len(),
        0,
        "a request over the cap parks nothing"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_agent_op_acts_for_the_sender() {
    let (_dir, db) = fresh_db();
    let (account, notices) = (Account::new(), Arc::new(Notices::default()));
    account.connect();
    let harness = harness(script(), &account, &notices).agent(AgentProfile::new("support"));
    let mut rt = runtime(&db, harness);
    let agent = AgentId::new("support", "acct-1").unwrap();
    let op = AgentOp::message("list my issues").acting_for(Principal::end_user("u-9"));
    sqlite::send(&mut rt, &agent, &op, None).unwrap();
    sqlite::drive(&mut rt, &agent).await.unwrap();
    let seen = account.seen();
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0].end_user.as_deref(), Some("u-9"));

    let exec = sqlite::current_run(&rt, &agent).unwrap().unwrap();
    sqlite::delete(&mut rt, &agent, None).unwrap();
    sqlite::drive(&mut rt, &agent).await.unwrap();
    let replay = WorkflowReplayer::new()
        .register(vec![agent_info()])
        .with_execution_id(exec)
        .with_workflow_id(agent.as_str())
        .replay_from_events(rt.load_history(exec).unwrap())
        .await;
    assert!(
        matches!(replay.status, ReplayStatus::ReplaySucceeded),
        "{replay}"
    );
}

/// Send `op` to a durable agent and return the connect signal it waits on.
async fn agent_parked(rt: &mut SqliteRuntime, agent: &AgentId, op: &AgentOp) -> String {
    sqlite::send(rt, agent, op, None).unwrap();
    match sqlite::drive(rt, agent).await.unwrap() {
        Some(RunState::WaitingSignal(signal)) if signal.starts_with("tool_authorization:") => {
            signal
        }
        other => panic!("the op waits for a connect answer, got {other:?}"),
    }
}

/// The tool results in the transcript of `agent`.
fn agent_results(
    rt: &SqliteRuntime,
    agent: &AgentId,
) -> impl std::future::Future<Output = Vec<String>> + Send + 'static {
    let query = Box::pin(sqlite::state(rt, agent));
    async move {
        let state = query.await.unwrap().expect("the agent runs");
        state
            .transcript
            .iter()
            .flat_map(|message| message.content.iter())
            .filter_map(|part| match part {
                autumn_harvest_agent::ContentPart::ToolResult { content, .. } => {
                    Some(content.clone())
                }
                _ => None,
            })
            .collect()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_durable_agent_resumes_after_connect() {
    let (_dir, db) = fresh_db();
    let (account, notices) = (Account::new(), Arc::new(Notices::default()));
    let harness = harness(script(), &account, &notices).agent(AgentProfile::new("support"));
    let mut rt = runtime(&db, harness);
    let agent = AgentId::new("support", "acct-2").unwrap();
    let op = AgentOp::message("list my issues").acting_for(Principal::end_user("u-2"));
    let signal = agent_parked(&mut rt, &agent, &op).await;
    let seen = notices.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].wait.agent_id.as_ref(), Some(&agent));
    assert_eq!(seen[0].wait.principal, Some(Principal::end_user("u-2")));

    let exec = sqlite::current_run(&rt, &agent).unwrap().unwrap();
    assert_eq!(
        signals(&sqlite::waiting_authorizations(&rt, &EndUserId::new("u-2")).unwrap()),
        vec![signal.clone()],
        "the live wait of a durable agent lists for its end user"
    );
    assert_eq!(
        signals(&sqlite::pending_authorizations(&rt, exec).unwrap()),
        vec![signal.clone()]
    );

    account.connect();
    sqlite::authorize(&mut rt, exec, &signal, &AuthorizationAnswer::Connected).unwrap();
    sqlite::drive(&mut rt, &agent).await.unwrap();
    assert_eq!(
        sqlite::waiting_authorizations(&rt, &EndUserId::new("u-2"))
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        agent_results(&rt, &agent).await,
        vec![json!({"issues": [1, 2]}).to_string()]
    );
    assert_eq!(account.seen().len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_interrupt_ends_a_connect_wait() {
    let (_dir, db) = fresh_db();
    let (account, notices) = (Account::new(), Arc::new(Notices::default()));
    let replies = vec![
        calls(&[("g1", "github_issues", json!({}))], 1),
        answer("stopped", 1),
        answer("the new answer", 1),
    ];
    let harness = harness(replies, &account, &notices).agent(AgentProfile::new("support"));
    let mut rt = runtime(&db, harness);
    let agent = AgentId::new("support", "acct-3").unwrap();
    agent_parked(&mut rt, &agent, &AgentOp::message("list my issues")).await;
    let exec = sqlite::current_run(&rt, &agent).unwrap().unwrap();
    assert_eq!(sqlite::pending_authorizations(&rt, exec).unwrap().len(), 1);
    let stop = AgentOp::urgent("never mind", "m-2", Urgency::Interrupt);
    sqlite::send(&mut rt, &agent, &stop, Some("m-2")).unwrap();
    sqlite::drive(&mut rt, &agent).await.unwrap();
    let exec = sqlite::current_run(&rt, &agent).unwrap().unwrap();
    assert_eq!(
        sqlite::pending_authorizations(&rt, exec).unwrap().len(),
        0,
        "an interrupt takes the wait off the list"
    );
    let results = agent_results(&rt, &agent).await;
    assert_eq!(results.len(), 1, "{results:?}");
    assert!(results[0].contains("interrupted"), "{results:?}");
    assert_eq!(
        account.seen().len(),
        1,
        "an interrupt never runs the call again"
    );
}

#[test]
fn a_heartbeat_op_acts_for_nobody() {
    let op = AgentOp::HeartbeatTick.acting_for(Principal::end_user("u-1"));
    assert!(matches!(op, AgentOp::HeartbeatTick));
}

/// The signals of `waits`, in order.
fn signals(waits: &[PendingAuthorization]) -> Vec<String> {
    waits.iter().map(|wait| wait.signal.clone()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_open_waits_list_by_run_and_by_end_user() {
    let (_dir, db) = fresh_db();
    let (account, notices) = (Account::new(), Arc::new(Notices::default()));
    let replies = vec![
        calls(&[("g1", "github_issues", json!({}))], 1),
        calls(&[("g2", "github_issues", json!({}))], 1),
        answer("two issues", 1),
    ];
    let mut rt = runtime(&db, harness(replies, &account, &notices));
    let first = sqlite::start(&mut rt, &task()).unwrap();
    let first_signal = parked(&mut rt, first).await;
    let other = task().principal(Principal::end_user("u-2"));
    let second = sqlite::start(&mut rt, &other).unwrap();
    let second_signal = parked(&mut rt, second).await;

    let open = sqlite::pending_authorizations(&rt, first).unwrap();
    assert_eq!(signals(&open), vec![first_signal.clone()]);
    assert_eq!(open[0].execution_id, first);
    assert_eq!(open[0].end_user(), Some(&EndUserId::new("u-1")));
    assert_eq!(open[0].integration(), Some("github"));
    let notice = open[0].notice.as_ref().expect("the notice");
    assert_eq!(notice.request.connect_url.as_deref(), Some(CONNECT_URL));
    assert_eq!(notice.tool, "github_issues");

    let mine = sqlite::waiting_authorizations(&rt, &EndUserId::new("u-1")).unwrap();
    assert_eq!(signals(&mine), vec![first_signal.clone()]);
    let theirs = sqlite::waiting_authorizations(&rt, &EndUserId::new("u-2")).unwrap();
    assert_eq!(signals(&theirs), vec![second_signal]);
    assert_eq!(theirs[0].execution_id, second);
    assert_eq!(
        sqlite::waiting_authorizations(&rt, &EndUserId::new("u-3"))
            .unwrap()
            .len(),
        0
    );

    account.connect();
    for wait in mine {
        sqlite::authorize(
            &mut rt,
            wait.execution_id,
            &wait.signal,
            &AuthorizationAnswer::Connected,
        )
        .unwrap();
    }
    let done = report(rt.run_until_blocked(first).await.unwrap());
    assert_eq!(done.text, "two issues");
    assert_eq!(sqlite::pending_authorizations(&rt, first).unwrap().len(), 0);
    assert_eq!(
        sqlite::waiting_authorizations(&rt, &EndUserId::new("u-1"))
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        sqlite::waiting_authorizations(&rt, &EndUserId::new("u-2"))
            .unwrap()
            .len(),
        1,
        "the answer for one user leaves the other wait open"
    );
}

/// The outcome of each completed tool call in `events`.
fn tool_outcomes(events: &[WorkflowEvent]) -> Vec<ToolOutcome> {
    let calls: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityScheduled {
                activity_id, name, ..
            } if name == "agent_tool_call" => Some(*activity_id),
            _ => None,
        })
        .collect();
    events
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityCompleted {
                activity_id,
                output,
            } if calls.contains(activity_id) => {
                Some(serde_json::from_value(output.clone()).unwrap())
            }
            _ => None,
        })
        .collect()
}

/// Record section 9 of the phase 2 record (V13). A tool asks, the user
/// connects, and the call runs again with no earlier start. Under `Shadow`
/// the two outcomes record `AwaitingAuthorization`, then `Effect`, never
/// `Unknown`.
#[tokio::test(flavor = "multi_thread")]
async fn a_connect_and_rerun_records_awaiting_authorization_then_effect() {
    let (_dir, db) = fresh_db();
    let (account, notices) = (Account::new(), Arc::new(Notices::default()));
    let harness = harness(script(), &account, &notices)
        .reversibility_ceiling(RevMode::Shadow)
        .unwrap();
    let mut rt = runtime(&db, harness);
    let mut task = task();
    task.reversibility = Some(RevMode::Shadow);
    let exec = sqlite::start(&mut rt, &task).unwrap();
    let signal = parked(&mut rt, exec).await;
    account.connect();
    sqlite::authorize(&mut rt, exec, &signal, &AuthorizationAnswer::Connected).unwrap();
    let report = report(rt.run_until_blocked(exec).await.unwrap());
    assert_eq!(report.stop, AgentStop::Completed);
    let seen = account.seen();
    assert!(
        seen.len() <= MAX_AUTHORIZATION_WAITS as usize + 1,
        "{seen:?}"
    );
    assert_eq!((seen[0].attempt, seen[1].attempt), (1, 1));
    let outcomes = tool_outcomes(&rt.load_history(exec).unwrap());
    let kinds: Vec<_> = outcomes.iter().map(|outcome| outcome.kind).collect();
    assert_eq!(
        kinds,
        [
            Some(OutcomeKind::AwaitingAuthorization),
            Some(OutcomeKind::Effect)
        ]
    );
    assert!(outcomes.iter().all(|outcome| outcome.unknown.is_none()));
    assert_replays(&rt, exec).await;
}

/// A write tool that asks until the account is connected. After the
/// connect its call fails after it may have acted, so its outcome is
/// `Unknown`. Its reconcile records the connect waits that it read.
#[derive(Debug, Default)]
struct DoubtfulAccount {
    connected: AtomicBool,
    reconciled: Mutex<Vec<u32>>,
}

impl Tool for DoubtfulAccount {
    fn name(&self) -> &'static str {
        "github_comment"
    }

    fn description(&self) -> &'static str {
        "Comment on a GitHub issue."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn execute<'a>(
        &'a self,
        _input: Value,
        _ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        let err = if self.connected.load(Ordering::SeqCst) {
            AgentError::new(ErrorKind::Tool, "the connection reset")
        } else {
            AgentError::authorization_required(
                AuthorizationRequest::new("github").connect_url(CONNECT_URL),
            )
        };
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
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Reconciled, AgentError>> {
        self.reconciled
            .lock()
            .unwrap()
            .push(ctx.authorization_waits);
        Box::pin(std::future::ready(Ok(Reconciled::landed(json!("posted")))))
    }
}

/// Issue #3023. The reconcile of a call that passed a
/// connect wait gets the request that the workflow dispatched last. So the
/// tool reads one connect wait, not zero.
#[tokio::test(flavor = "multi_thread")]
async fn the_reconcile_reads_the_connect_waits_of_the_last_dispatch() {
    let (_dir, db) = fresh_db();
    let tool = Arc::new(DoubtfulAccount::default());
    let script = vec![
        calls(&[("g1", "github_comment", json!({}))], 1),
        answer("posted", 1),
    ];
    let harness = AgentHarness::new(ScriptedModel::new(script))
        .tool(Arc::clone(&tool) as Arc<dyn Tool>)
        .policy(Arc::new(
            ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
        ))
        .reversibility_ceiling(RevMode::Enforce)
        .unwrap();
    let mut rt = runtime(&db, harness);
    let mut task = task();
    task.reversibility = Some(RevMode::Enforce);
    let exec = sqlite::start(&mut rt, &task).unwrap();
    let mut state = rt.run_until_blocked(exec).await.unwrap();
    for _ in 0..8 {
        match &state {
            RunState::WaitingSignal(signal) if signal.starts_with("tool_authorization:") => {
                tool.connected.store(true, Ordering::SeqCst);
                sqlite::authorize(&mut rt, exec, signal, &AuthorizationAnswer::Connected).unwrap();
            }
            RunState::WaitingSignal(signal) if signal.starts_with("tool_approval:") => {
                sqlite::decide(&mut rt, exec, signal, &Approval::Approve).unwrap();
            }
            _ => break,
        }
        state = rt.run_until_blocked(exec).await.unwrap();
    }
    let report = report(state);
    assert_eq!(report.stop, AgentStop::Completed);
    assert_eq!(tool_results(&report), vec!["\"posted\"".to_owned()]);
    assert_eq!(*tool.reconciled.lock().unwrap(), [1]);
    assert_replays(&rt, exec).await;
}
