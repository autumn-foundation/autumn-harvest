//! A process crash in the middle of the loop. The resumed run repeats no
//! completed model call and no completed tool call.
//!
//! Each test runs its own binary again as a child process. The child drives
//! one run and calls `abort` inside the second tool call, or inside the second
//! model call. The parent then opens the same database and finishes the run.
//! Both processes append to one log, so the test can count every call across
//! the crash.
//!
//! A tool call that the crash cut off starts again on the resume. The
//! re-run guard runs it only when a repeat is safe (P3, issue #3020).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
use autumn_harvest_agent::model::BoxFuture;
use autumn_harvest_agent::reversibility::OUTCOME_UNKNOWN;
use autumn_harvest_agent::{AgentError, AgentHarness, AgentReport, AgentStop, AgentTask, sqlite};
use autumn_harvest_agent::{Tool, ToolContext, ToolEffect, agent_loop_info};
use autumn_harvest_sqlite::{ExecutionId, RunState};
use common::{Reply, ScriptedModel, answer, calls, report, runtime, tool_results};
use serde_json::{Value, json};

const DB_ENV: &str = "AGENT_CRASH_DB";
const LOG_ENV: &str = "AGENT_CRASH_LOG";
const AT_ENV: &str = "AGENT_CRASH_AT";
const KIND_ENV: &str = "AGENT_CRASH_KIND";

/// How the `step` tool declares itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// An app `ReadOnly` tool. It is not a trusted read.
    Read,
    /// A `Write` tool that is not idempotent.
    Write,
    /// A `Write` tool that is idempotent.
    Idempotent,
}

impl Kind {
    fn parse(text: &str) -> Self {
        match text {
            "read" => Self::Read,
            "write" => Self::Write,
            "idempotent" => Self::Idempotent,
            other => panic!("unknown tool kind {other:?}"),
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Idempotent => "idempotent",
        }
    }
}

/// The full script: two tool rounds, then an answer.
fn script() -> Vec<Reply> {
    vec![
        calls(&[("c1", "step", json!({"n": 1}))], 1),
        calls(&[("c2", "step", json!({"n": 2, "crash": true}))], 1),
        answer("done", 1),
    ]
}

fn log(path: &Path, line: &str) {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .unwrap();
    writeln!(file, "{line}").unwrap();
    file.sync_all().unwrap();
}

/// A model that logs each call, then answers from `replies`. With
/// `abort_on` set, it aborts the process inside that call, after the log.
fn logged_model(
    replies: Vec<Reply>,
    log_path: PathBuf,
    who: &'static str,
    abort_on: Option<usize>,
) -> Arc<LoggedModel> {
    Arc::new(LoggedModel {
        inner: ScriptedModel::new(replies),
        log_path,
        who,
        abort_on,
    })
}

#[derive(Debug)]
struct LoggedModel {
    inner: Arc<ScriptedModel>,
    log_path: PathBuf,
    who: &'static str,
    abort_on: Option<usize>,
}

impl autumn_harvest_agent::AgentModel for LoggedModel {
    fn chat<'a>(
        &'a self,
        request: &'a autumn_harvest_agent::ChatRequest,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<
                        autumn_harvest_agent::ChatResponse,
                        autumn_harvest_agent::AgentError,
                    >,
                > + Send
                + 'a,
        >,
    > {
        log(&self.log_path, &format!("{} model", self.who));
        if self.abort_on == Some(self.inner.calls() + 1) {
            std::process::abort();
        }
        self.inner.chat(request)
    }
}

/// The `step` tool. It logs each run with its attempt. In the child it
/// aborts on a call that asks for a crash, after it logged the start.
#[derive(Debug)]
struct Step {
    log_path: PathBuf,
    who: &'static str,
    crash: bool,
    kind: Kind,
}

impl Tool for Step {
    fn name(&self) -> &'static str {
        "step"
    }

    fn description(&self) -> &'static str {
        "One step of work."
    }

    fn input_schema(&self) -> Value {
        json!({"type": "object"})
    }

    fn execute<'a>(
        &'a self,
        input: Value,
        ctx: &'a ToolContext,
    ) -> BoxFuture<'a, Result<Value, AgentError>> {
        log(
            &self.log_path,
            &format!("{} tool {} attempt {}", self.who, input["n"], ctx.attempt),
        );
        if self.crash && input["crash"] == json!(true) {
            std::process::abort();
        }
        Box::pin(std::future::ready(Ok(json!({"ok": input["n"]}))))
    }

    fn effect(&self) -> ToolEffect {
        match self.kind {
            Kind::Read => ToolEffect::ReadOnly,
            Kind::Write | Kind::Idempotent => ToolEffect::Write,
        }
    }

    fn idempotent(&self) -> bool {
        self.kind == Kind::Idempotent
    }
}

fn step_tool(log_path: PathBuf, who: &'static str, crash: bool, kind: Kind) -> Arc<dyn Tool> {
    Arc::new(Step {
        log_path,
        who,
        crash,
        kind,
    })
}

/// The child half. It does nothing unless the parent set the environment.
#[tokio::test(flavor = "multi_thread")]
async fn child_runs_until_it_crashes() {
    let (Some(db), Some(log_path), Some(at), Ok(kind)) = (
        std::env::var_os(DB_ENV),
        std::env::var_os(LOG_ENV),
        std::env::var_os(AT_ENV),
        std::env::var(KIND_ENV),
    ) else {
        return;
    };
    let log_path = PathBuf::from(log_path);
    let in_model = at == "model";
    let model = logged_model(script(), log_path.clone(), "child", in_model.then_some(2));
    let tool = step_tool(log_path, "child", !in_model, Kind::parse(&kind));
    let harness = AgentHarness::new(model).tool(tool);
    let mut rt = runtime(Path::new(&db), harness);
    let exec = sqlite::start(&mut rt, &AgentTask::new("work")).unwrap();
    std::fs::write(exec_file(Path::new(&db)), exec.to_string()).unwrap();
    let _ = rt.run_until_blocked(exec).await;
    panic!("the child must abort before the run ends");
}

/// Run the child until it aborts at `at`, with a `step` tool of `kind`.
/// Returns the database, the log, and the temporary directory that holds
/// them.
fn crash_child(at: &str, kind: Kind) -> (tempfile::TempDir, PathBuf, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("agent.db");
    let log_path = dir.path().join("calls.log");
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_runs_until_it_crashes", "--nocapture"])
        .env(DB_ENV, &db)
        .env(LOG_ENV, &log_path)
        .env(AT_ENV, at)
        .env(KIND_ENV, kind.name())
        .status()
        .unwrap();
    assert!(!status.success(), "the child must crash, not finish");
    (dir, db, log_path)
}

/// Finish the crashed run in this process with `rest` as the model script,
/// and a `step` tool of `kind`. `shape` sets the harness further. Returns
/// the report and the lines this process logged.
async fn resume(
    db: &Path,
    log_path: &Path,
    rest: Vec<Reply>,
    kind: Kind,
    shape: fn(AgentHarness) -> AgentHarness,
) -> (AgentReport, Vec<String>) {
    let harness = AgentHarness::new(logged_model(rest, log_path.to_path_buf(), "parent", None))
        .tool(step_tool(log_path.to_path_buf(), "parent", false, kind));
    let harness = shape(harness);
    let mut rt = runtime(db, harness);
    let exec: ExecutionId = std::fs::read_to_string(exec_file(db))
        .unwrap()
        .parse()
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    let parent = std::fs::read_to_string(log_path)
        .unwrap()
        .lines()
        .filter(|line| line.starts_with("parent"))
        .map(str::to_owned)
        .collect();
    (report(state), parent)
}

#[tokio::test(flavor = "multi_thread")]
async fn crash_inside_a_model_call_resends_only_that_call() {
    let (_dir, db, log_path) = crash_child("model", Kind::Read);
    let before = std::fs::read_to_string(&log_path).unwrap();
    assert_eq!(
        before.lines().collect::<Vec<_>>(),
        ["child model", "child tool 1 attempt 1", "child model"],
        "the child dies inside the second model call"
    );

    // The parent knows the turn in flight and the one after it.
    let mut rest = script();
    rest.drain(..1);
    let (report, parent) = resume(&db, &log_path, rest, Kind::Read, std::convert::identity).await;

    assert_eq!(report.stop, AgentStop::Completed);
    assert_eq!(report.text, "done");
    // The first model call and the first tool call completed before the
    // crash. Neither runs again. The model call in flight is sent again.
    // The second tool call starts for the first time, so it runs.
    assert_eq!(
        parent,
        ["parent model", "parent tool 2 attempt 1", "parent model"]
    );
}

/// Crash the child inside the second tool call, with a `step` tool of
/// `kind`. Returns the directory, the database and the log.
fn crash_in_the_second_tool_call(kind: Kind) -> (tempfile::TempDir, PathBuf, PathBuf) {
    let (dir, db, log_path) = crash_child("tool", kind);
    let before = std::fs::read_to_string(&log_path).unwrap();
    assert_eq!(
        before.lines().collect::<Vec<_>>(),
        [
            "child model",
            "child tool 1 attempt 1",
            "child model",
            "child tool 2 attempt 1"
        ],
        "the child dies inside the second tool call"
    );
    (dir, db, log_path)
}

/// The script of the turn that the child never reached.
fn rest_after_the_crash() -> Vec<Reply> {
    let mut rest = script();
    rest.drain(..2);
    rest
}

/// The `ReadOnly` case of issue #3020. An app with `rerun_in_doubt(true)`
/// keeps the at-least-once run of a tool call.
#[tokio::test(flavor = "multi_thread")]
async fn crash_mid_loop_resumes_without_rerunning_completed_calls() {
    let (_dir, db, log_path) = crash_in_the_second_tool_call(Kind::Read);
    let (report, parent) = resume(
        &db,
        &log_path,
        rest_after_the_crash(),
        Kind::Read,
        |harness| harness.rerun_in_doubt(true),
    )
    .await;

    assert_eq!(report.stop, AgentStop::Completed);
    assert_eq!(report.text, "done");
    assert_eq!(report.steps_used, 2);
    // Two model calls and the first tool call completed before the crash.
    // None of them runs again. The tool call that was in flight runs again,
    // because the app turned the re-run guard off. It reads attempt 2.
    assert_eq!(parent, ["parent tool 2 attempt 2", "parent model"]);
}

/// The failing test of issue #3020. A `Write` tool that is not idempotent
/// does not run again after the crash. The model reads `outcome_unknown`.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_cut_off_by_a_crash_does_not_run_again() {
    let (_dir, db, log_path) = crash_in_the_second_tool_call(Kind::Write);
    let (report, parent) = resume(
        &db,
        &log_path,
        rest_after_the_crash(),
        Kind::Write,
        std::convert::identity,
    )
    .await;

    assert_eq!(report.stop, AgentStop::Completed);
    assert_eq!(report.text, "done");
    assert_eq!(report.steps_used, 2);
    assert_eq!(parent, ["parent model"], "the write never runs again");
    let results = tool_results(&report);
    assert_eq!(results.len(), 2, "{results:?}");
    let unknown: Value = serde_json::from_str(&results[1]).unwrap();
    assert_eq!(unknown["error"], json!(OUTCOME_UNKNOWN), "{results:?}");

    // The refused re-run is an activity result, so the history replays
    // strictly with no new event.
    let rt = autumn_harvest_sqlite::SqliteRuntime::open(&db).unwrap();
    let exec: ExecutionId = std::fs::read_to_string(exec_file(&db))
        .unwrap()
        .parse()
        .unwrap();
    let events = rt.load_history(exec).unwrap();
    let harness = AgentHarness::new(ScriptedModel::new(Vec::new())).tool(step_tool(
        log_path.clone(),
        "replay",
        false,
        Kind::Write,
    ));
    let replayed = WorkflowReplayer::new()
        .register(vec![agent_loop_info()])
        .with_state(harness)
        .with_execution_id(exec)
        .replay_from_events(events)
        .await;
    assert!(
        matches!(replayed.status, ReplayStatus::ReplaySucceeded),
        "{replayed}"
    );
}

/// An idempotent tool runs again, and reads attempt 2.
#[tokio::test(flavor = "multi_thread")]
async fn an_idempotent_write_runs_again_at_attempt_two() {
    let (_dir, db, log_path) = crash_in_the_second_tool_call(Kind::Idempotent);
    let (report, parent) = resume(
        &db,
        &log_path,
        rest_after_the_crash(),
        Kind::Idempotent,
        std::convert::identity,
    )
    .await;

    assert_eq!(report.stop, AgentStop::Completed);
    assert_eq!(parent, ["parent tool 2 attempt 2", "parent model"]);
    let results = tool_results(&report);
    assert_eq!(results[1], json!({"ok": 2}).to_string(), "{results:?}");
}

/// An app `ReadOnly` tool is not a trusted read (hub section 1.1). With the
/// guard on, it does not run again either.
#[tokio::test(flavor = "multi_thread")]
async fn an_app_read_cut_off_by_a_crash_does_not_run_again() {
    let (_dir, db, log_path) = crash_in_the_second_tool_call(Kind::Read);
    let (report, parent) = resume(
        &db,
        &log_path,
        rest_after_the_crash(),
        Kind::Read,
        std::convert::identity,
    )
    .await;

    assert_eq!(report.stop, AgentStop::Completed);
    assert_eq!(parent, ["parent model"]);
    let unknown: Value = serde_json::from_str(&tool_results(&report)[1]).unwrap();
    assert_eq!(unknown["error"], json!(OUTCOME_UNKNOWN));
}

/// Run the crashed parent on a runtime whose shared state `share` sets,
/// around the `sqlite::register` call. Returns the report and the parent
/// lines of the log.
async fn resume_shared(
    db: &Path,
    log_path: &Path,
    share: impl FnOnce(&mut autumn_harvest_sqlite::SqliteRuntime, Arc<AgentHarness>),
) -> (AgentReport, Vec<String>) {
    let model = logged_model(
        rest_after_the_crash(),
        log_path.to_path_buf(),
        "parent",
        None,
    );
    let harness = AgentHarness::new(model).tool(step_tool(
        log_path.to_path_buf(),
        "parent",
        false,
        Kind::Write,
    ));
    let mut rt = autumn_harvest_sqlite::SqliteRuntime::open(db).unwrap();
    share(&mut rt, Arc::new(harness));
    let exec: ExecutionId = std::fs::read_to_string(exec_file(db))
        .unwrap()
        .parse()
        .unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    let parent: Vec<String> = std::fs::read_to_string(log_path)
        .unwrap()
        .lines()
        .filter(|line| line.starts_with("parent"))
        .map(str::to_owned)
        .collect();
    (report(state), parent)
}

/// A runtime whose shared state the app holds has no harness there. The
/// tool call still reads its context, so the guard holds and the write
/// does not run again.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_shared_state_keeps_the_guard() {
    let (_dir, db, log_path) = crash_in_the_second_tool_call(Kind::Write);
    let held = autumn_harvest::context::empty_shared_state();
    let (report, parent) = resume_shared(&db, &log_path, |rt, harness| {
        rt.set_shared_state(Arc::clone(&held));
        sqlite::register(rt, harness);
    })
    .await;
    assert_eq!(report.stop, AgentStop::Completed);
    assert_eq!(parent, ["parent model"]);
    let unknown: Value = serde_json::from_str(&tool_results(&report)[1]).unwrap();
    assert_eq!(unknown["error"], json!(OUTCOME_UNKNOWN));
    drop(held);
}

/// Issue #3020. An app that sets its shared state after
/// `sqlite::register` drops the harness from the map. Its tool calls still
/// run, and the guard holds.
#[tokio::test(flavor = "multi_thread")]
async fn a_shared_state_set_after_register_keeps_the_tool_calls() {
    let (_dir, db, log_path) = crash_in_the_second_tool_call(Kind::Write);
    let (report, parent) = resume_shared(&db, &log_path, |rt, harness| {
        sqlite::register(rt, harness);
        rt.set_shared_state(autumn_harvest::context::empty_shared_state());
    })
    .await;
    assert_eq!(report.stop, AgentStop::Completed);
    assert_eq!(parent, ["parent model"]);
    let unknown: Value = serde_json::from_str(&tool_results(&report)[1]).unwrap();
    assert_eq!(unknown["error"], json!(OUTCOME_UNKNOWN));
}

/// The file where the child records its execution id.
fn exec_file(db: &Path) -> PathBuf {
    db.with_extension("exec")
}

/// Issue #3042. The crash cases of a guarded write with an unknown outcome.
///
/// The `set` tool writes a counter file under `If-Match v0` and stamps the
/// forward key with the same write. Its reconcile looks the key stamp up,
/// strongly consistently. The child aborts after the write or before it.
mod guarded {
    use std::path::{Path, PathBuf};
    use std::process::Command;
    use std::sync::Arc;

    use autumn_harvest::event::WorkflowEvent;
    use autumn_harvest::jiff::{SignedDuration, Timestamp};
    use autumn_harvest::testing::{ReplayStatus, WorkflowReplayer};
    use autumn_harvest_agent::model::BoxFuture;
    use autumn_harvest_agent::reversibility::kernel::FenceStep;
    use autumn_harvest_agent::reversibility::{
        Absence, BeforeImage, Classified, CompensationStatus, Executed, Fence, Inverse,
        KeyPlacement, NOT_LANDED, OutcomeKind, Precondition, Presence, Reconciled, Reversibility,
        TargetRef, UndoToken, plan_fence,
    };
    use autumn_harvest_agent::{
        AgentError, AgentHarness, AgentReport, AgentTask, Approval, ErrorKind, RevMode, Rule, Tool,
        ToolCallRequest, ToolContext, ToolEffect, ToolOutcome, ToolRules, agent_loop_info, sqlite,
    };
    use autumn_harvest_sqlite::{ExecutionId, RunState, SqliteRuntime};
    use serde_json::{Value, json};
    use tokio_util::sync::CancellationToken;

    use super::{exec_file, log};
    use crate::common::{Reply, ScriptedModel, answer, calls, report, tool_results};

    const DB_ENV: &str = "AGENT_GUARDED_DB";
    const LOG_ENV: &str = "AGENT_GUARDED_LOG";
    const AT_ENV: &str = "AGENT_GUARDED_AT";

    /// The counter file: a value, a write counter, the stamp of the last
    /// write and the key of the last fencing write.
    fn read(state: &Path) -> Value {
        std::fs::read_to_string(state).map_or_else(
            |_| json!({"value": 0, "version": 0, "stamp": null, "fence": null}),
            |text| serde_json::from_str(&text).unwrap(),
        )
    }

    fn write(state: &Path, value: &Value) {
        std::fs::write(state, value.to_string()).unwrap();
    }

    fn version_of(precondition: Option<&Precondition>) -> Option<u64> {
        match precondition {
            Some(Precondition::IfMatch { version }) => version.parse().ok(),
            _ => None,
        }
    }

    /// The `set` tool over the counter file `state`. In the child it aborts
    /// at `crash`: `after` the write, or `before` it.
    #[derive(Debug)]
    struct Set {
        state: PathBuf,
        log_path: PathBuf,
        who: &'static str,
        crash: Option<String>,
    }

    impl Set {
        /// Write `value` while the counter is at `v0`, and stamp `stamp`.
        fn write_if(&self, v0: u64, value: Option<i64>, stamp: Option<&str>) -> bool {
            let mut current = read(&self.state);
            if current["version"].as_u64() != Some(v0) {
                return false;
            }
            if let Some(value) = value {
                current["value"] = json!(value);
            }
            if let Some(stamp) = stamp {
                current["stamp"] = json!(stamp);
            }
            current["version"] = json!(v0 + 1);
            write(&self.state, &current);
            true
        }

        fn token(key: &str, before: i64, v0: u64, post: u64) -> UndoToken {
            let target = TargetRef::new("counter").unwrap();
            let data = json!({"value": before, "v0": v0.to_string()});
            UndoToken::new(key, target, Inverse::Native { data })
                .with_post_version(post.to_string())
                .with_fence(Fence::VersionCas)
                .with_valid_until(Timestamp::now() + SignedDuration::from_hours(1))
        }
    }

    impl Tool for Set {
        fn name(&self) -> &'static str {
            "set"
        }

        fn description(&self) -> &'static str {
            "Set the counter."
        }

        fn input_schema(&self) -> Value {
            json!({"type": "object"})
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

        fn reconciles(&self) -> bool {
            true
        }

        fn fence(&self) -> Fence {
            Fence::VersionCas
        }

        fn key_placement(&self) -> Option<KeyPlacement> {
            Some(KeyPlacement::Metadata {
                strongly_consistent: true,
            })
        }

        fn classify<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Classified, AgentError>> {
            let current = read(&self.state);
            let classified =
                Classified::new(Reversibility::Clean, TargetRef::new("counter").unwrap())
                    .with_precondition(Precondition::IfMatch {
                        version: current["version"].to_string(),
                    })
                    .with_before(BeforeImage::inline(current["value"].clone()))
                    .with_fence(Fence::VersionCas);
            Box::pin(std::future::ready(Ok(classified)))
        }

        fn execute<'a>(
            &'a self,
            _input: Value,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Value, AgentError>> {
            let err = AgentError::new(ErrorKind::Refused, "a guarded tool");
            Box::pin(std::future::ready(Err(err)))
        }

        fn execute_effect<'a>(
            &'a self,
            input: Value,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Executed, AgentError>> {
            log(&self.log_path, &format!("{} effect", self.who));
            let Some(v0) = version_of(ctx.precondition.as_ref()) else {
                let err = AgentError::new(ErrorKind::Refused, "no If-Match");
                return Box::pin(std::future::ready(Err(err)));
            };
            if self.crash.as_deref() == Some("before") {
                std::process::abort();
            }
            let before = read(&self.state)["value"].as_i64().unwrap_or_default();
            let key = ctx.effect_key();
            if !self.write_if(v0, input["n"].as_i64(), Some(&key)) {
                let err = AgentError::new(ErrorKind::Refused, "the version moved");
                return Box::pin(std::future::ready(Err(err)));
            }
            if self.crash.as_deref() == Some("after") {
                std::process::abort();
            }
            let token = Self::token(&key, before, v0, v0 + 1);
            let mut executed = Executed::new(json!({"set": input["n"]})).with_undo(token);
            if let Some(sent) = ctx.precondition.clone() {
                executed = executed.with_precondition_echo(sent);
            }
            Box::pin(std::future::ready(Ok(executed)))
        }

        fn reconcile<'a>(
            &'a self,
            _input: Value,
            capture: Option<&'a Classified>,
            ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<Reconciled, AgentError>> {
            log(&self.log_path, &format!("{} reconcile", self.who));
            let current = read(&self.state);
            let version = current["version"].as_u64().unwrap_or_default();
            let key = ctx.effect_key();
            let v0 = capture.and_then(|c| version_of(c.precondition()));
            let before = capture
                .and_then(Classified::before)
                .and_then(|before| match before {
                    BeforeImage::Inline { value } => value.as_i64(),
                    _ => None,
                })
                .unwrap_or_default();
            let result = if current["stamp"].as_str() == Some(key.as_str()) {
                let token = Self::token(&key, before, v0.unwrap_or_default(), version);
                Reconciled::landed(json!({"set": current["value"]}))
                    .with_undo(token)
                    .with_presence(Presence::key_stamp(key, version.to_string()))
            } else if v0 == Some(version) && self.write_if(version, None, None) {
                // The fencing write bumps the counter under the fence key.
                let mut fenced = read(&self.state);
                fenced["fence"] = json!(ctx.fence_key());
                write(&self.state, &fenced);
                Reconciled::not_landed().with_absence(Absence::at_version(version.to_string()))
            } else {
                Reconciled::unknowable("the counter moved")
            };
            Box::pin(std::future::ready(Ok(result)))
        }

        fn compensate<'a>(
            &'a self,
            token: &'a UndoToken,
            _ctx: &'a ToolContext,
        ) -> BoxFuture<'a, Result<CompensationStatus, AgentError>> {
            log(&self.log_path, &format!("{} inverse", self.who));
            let Inverse::Native { data } = token.inverse() else {
                return Box::pin(std::future::ready(Ok(CompensationStatus::Unsupported)));
            };
            let v0 = data["v0"].as_str().map(str::to_owned);
            let current = read(&self.state)["version"].to_string();
            let Some(plan) = plan_fence(token, v0.as_deref(), Some(&current)) else {
                return Box::pin(std::future::ready(Ok(CompensationStatus::Unsupported)));
            };
            let guard = version_of(plan.guard());
            let landed = match (plan.step(), guard) {
                (FenceStep::Undo, Some(at)) => self.write_if(at, data["value"].as_i64(), None),
                (FenceStep::Bump, Some(at)) => self.write_if(at, None, None),
                _ => false,
            };
            Box::pin(std::future::ready(Ok(plan.status(landed))))
        }
    }

    fn script() -> Vec<Reply> {
        vec![
            calls(&[("c1", "set", json!({"n": 7}))], 1),
            answer("done", 1),
        ]
    }

    fn harness(model: Arc<ScriptedModel>, set: Set) -> AgentHarness {
        AgentHarness::new(model)
            .tool(Arc::new(set))
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
            ))
            .reversibility_ceiling(RevMode::Enforce)
            .unwrap()
    }

    fn state_file(db: &Path) -> PathBuf {
        db.with_extension("counter")
    }

    /// Drive `exec` until it blocks on something other than an approval.
    async fn drive(rt: &mut SqliteRuntime, exec: ExecutionId) -> RunState {
        loop {
            match rt.run_until_blocked(exec).await.unwrap() {
                RunState::WaitingSignal(signal) if signal.starts_with("tool_approval:") => {
                    sqlite::decide(rt, exec, &signal, &Approval::Approve).unwrap();
                }
                state => return state,
            }
        }
    }

    /// The child half. It does nothing unless the parent set the
    /// environment.
    #[tokio::test(flavor = "multi_thread")]
    async fn child_runs_a_guarded_write_until_it_crashes() {
        let (Some(db), Some(log_path), Ok(at)) = (
            std::env::var_os(DB_ENV),
            std::env::var_os(LOG_ENV),
            std::env::var(AT_ENV),
        ) else {
            return;
        };
        let db = PathBuf::from(db);
        let set = Set {
            state: state_file(&db),
            log_path: PathBuf::from(log_path),
            who: "child",
            crash: Some(at),
        };
        let mut rt = crate::common::runtime(&db, harness(ScriptedModel::new(script()), set));
        let mut task = AgentTask::new("set it");
        task.reversibility = Some(RevMode::Enforce);
        let exec = sqlite::start(&mut rt, &task).unwrap();
        std::fs::write(exec_file(&db), exec.to_string()).unwrap();
        let _ = drive(&mut rt, exec).await;
        panic!("the child must abort before the run ends");
    }

    /// Run the child until it aborts `at` the write, then finish the run
    /// here. Returns the directory, the database, the report, the history
    /// and the lines that this process logged.
    async fn crash_and_resume(
        at: &str,
    ) -> (
        tempfile::TempDir,
        PathBuf,
        AgentReport,
        Vec<WorkflowEvent>,
        Vec<String>,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("agent.db");
        let log_path = dir.path().join("calls.log");
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "guarded::child_runs_a_guarded_write_until_it_crashes",
            ])
            .env(DB_ENV, &db)
            .env(LOG_ENV, &log_path)
            .env(AT_ENV, at)
            .status()
            .unwrap();
        assert!(!status.success(), "the child must crash, not finish");
        let set = Set {
            state: state_file(&db),
            log_path: log_path.clone(),
            who: "parent",
            crash: None,
        };
        let rest = script().split_off(1);
        let mut rt = crate::common::runtime(&db, harness(ScriptedModel::new(rest), set));
        let exec: ExecutionId = std::fs::read_to_string(exec_file(&db))
            .unwrap()
            .parse()
            .unwrap();
        let state = drive(&mut rt, exec).await;
        assert!(matches!(state, RunState::Completed(_)), "{state:?}");
        let events = rt.load_history(exec).unwrap();
        let parent = std::fs::read_to_string(&log_path)
            .unwrap()
            .lines()
            .filter(|line| line.starts_with("parent"))
            .map(str::to_owned)
            .collect();
        (dir, db, report(state), events, parent)
    }

    /// The input of the first activity named `name`, and its output.
    fn activity(events: &[WorkflowEvent], name: &str) -> (Value, Option<Value>) {
        let (id, input) = events
            .iter()
            .find_map(|event| match event {
                WorkflowEvent::ActivityScheduled {
                    activity_id,
                    name: n,
                    input,
                    ..
                } if n == name => Some((*activity_id, input.clone())),
                _ => None,
            })
            .unwrap_or_else(|| panic!("no {name} in the history"));
        let output = events.iter().find_map(|event| match event {
            WorkflowEvent::ActivityCompleted {
                activity_id,
                output,
                ..
            } if *activity_id == id => Some(output.clone()),
            _ => None,
        });
        (input, output)
    }

    async fn assert_replays(db: &Path, events: Vec<WorkflowEvent>) {
        let exec: ExecutionId = std::fs::read_to_string(exec_file(db))
            .unwrap()
            .parse()
            .unwrap();
        let set = Set {
            state: db.with_extension("replay"),
            log_path: db.with_extension("replay.log"),
            who: "replay",
            crash: None,
        };
        let replayed = WorkflowReplayer::new()
            .register(vec![agent_loop_info()])
            .with_state(harness(ScriptedModel::new(Vec::new()), set))
            .with_execution_id(exec)
            .replay_from_events(events)
            .await;
        assert!(
            matches!(replayed.status, ReplayStatus::ReplaySucceeded),
            "{replayed}"
        );
    }

    /// Issue #3042. A crash after the remote write. The re-run guard runs no
    /// second write. The reconcile finds the key stamp, so its token is
    /// recorded. The compensation restores once: a second claim of the same
    /// inverse is `InDoubt` and runs nothing. The history replays strictly
    /// before and after.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_crash_after_the_write_reconciles_by_the_key_stamp_and_restores_once() {
        let (_dir, db, report, events, parent) = crash_and_resume("after").await;
        assert_eq!(parent, ["parent reconcile"], "no second write");
        assert_eq!(tool_results(&report), [json!({"set": 7}).to_string()]);
        assert_eq!(read(&state_file(&db))["version"], json!(1));
        let (forward, _) = activity(&events, "agent_tool_effect");
        let forward: ToolCallRequest = serde_json::from_value(forward).unwrap();
        let (_, output) = activity(&events, "agent_tool_reconcile");
        let outcome: ToolOutcome = serde_json::from_value(output.unwrap()).unwrap();
        assert_eq!(outcome.kind, Some(OutcomeKind::Effect));
        let token = outcome
            .undo
            .as_deref()
            .cloned()
            .expect("the stamp keeps the token");
        assert_replays(&db, events.clone()).await;

        let log_path = db.parent().unwrap().join("calls.log");
        let set = Set {
            state: state_file(&db),
            log_path: log_path.clone(),
            who: "undo",
            crash: None,
        };
        let worker = harness(ScriptedModel::new(Vec::new()), set);
        for starts in [0, 1] {
            let status = worker
                .compensate_call_with_starts(
                    &forward,
                    &token,
                    CancellationToken::new(),
                    None,
                    starts,
                )
                .await
                .unwrap()
                .status;
            let expected = if starts == 0 {
                CompensationStatus::Restored
            } else {
                CompensationStatus::InDoubt
            };
            assert_eq!(status, expected, "earlier starts {starts}");
        }
        let undo: Vec<String> = std::fs::read_to_string(&log_path)
            .unwrap()
            .lines()
            .filter(|line| line.starts_with("undo"))
            .map(str::to_owned)
            .collect();
        assert_eq!(undo, ["undo inverse"], "the inverse ran once");
        let state = read(&state_file(&db));
        assert_eq!(
            (state["value"].clone(), state["version"].clone()),
            (json!(0), json!(2))
        );
        assert_replays(&db, events).await;
    }

    /// Issue #3042. A crash before the remote write. The reconcile reads the
    /// counter at `v0` and bumps it under the fence key. The harness keeps
    /// `NotLanded`, so the model reads that the call did not land. A delayed
    /// zombie of the forward then fails, and the value stays.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_crash_before_the_write_fences_the_version_and_a_zombie_fails() {
        let (_dir, db, report, events, parent) = crash_and_resume("before").await;
        assert_eq!(parent, ["parent reconcile"], "no second write");
        let results = tool_results(&report);
        assert!(results[0].contains(NOT_LANDED), "{results:?}");
        let state = read(&state_file(&db));
        assert_eq!(
            (state["value"].clone(), state["version"].clone()),
            (json!(0), json!(1))
        );
        assert!(
            state["fence"].as_str().unwrap().starts_with("ah1x-"),
            "{state}"
        );
        assert_replays(&db, events.clone()).await;

        let (forward, _) = activity(&events, "agent_tool_effect");
        let forward: ToolCallRequest = serde_json::from_value(forward).unwrap();
        let zombie = Set {
            state: state_file(&db),
            log_path: db.with_extension("zombie.log"),
            who: "zombie",
            crash: None,
        };
        let mut ctx = ToolContext::new(
            autumn_harvest_agent::RunId::new(forward.run_id.clone()),
            forward.call.id.clone(),
        );
        ctx.step = forward.step;
        ctx.precondition = forward.precondition.clone();
        let late = zombie.execute_effect(json!({"n": 9}), &ctx).await;
        assert!(late.is_err(), "the zombie fails: {late:?}");
        assert_eq!(read(&state_file(&db))["value"], json!(0));
    }
}
