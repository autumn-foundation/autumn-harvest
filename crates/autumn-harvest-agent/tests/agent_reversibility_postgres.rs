//! The re-run guard of a tool call on a real Postgres worker (P3, issue
//! #3020).
//!
//! A quarantine and a redrive start a tool call again. The redriven row
//! starts at attempt 1, so `attempt` alone misses the earlier start.
//! `ActivityContext::earlier_starts` counts it from the history, and the
//! harness then refuses a second run of a plain write.
//!
//! The test builds a real history. A first worker runs the model turn, and
//! the call parks for an approval. A second worker polls only the workflow
//! queue, so the approved tool call waits on the `default` queue. The test
//! claims it and appends its start as a worker that then dies. A sweep at
//! threshold 1 quarantines it, and a redrive enqueues it again. A third
//! worker then runs the redriven call.
//!
//! The test reads the recorded outcome of that call. The run then goes on:
//! the model sees the unknown outcome and ends the run (issue #3095).
//!
//! A second test lists a run with a pending entry by the search attribute
//! `agent_unknown_outcome` (issue #3026).
//!
//! Two tests read the undo source of a compensation through
//! `postgres::Sources` (issue #3046). An erased source gives `Erased`
//! before any decode. A reader with the wrong codecs fails closed.
//!
//! A test sends two post-terminal undo requests for one tree, and both
//! attach to one `agent_compensation` run (issue #3048).
//!
//! The test uses `HARVEST_TEST_DATABASE_URL` when it is set. Point it at a
//! dedicated database, and pass `--test-threads=1`. The sweep scans the
//! whole database. Without the variable, the test starts a Postgres
//! container.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use autumn_harvest::event::WorkflowEvent;
use autumn_harvest::jiff::{SignedDuration, Timestamp};
use autumn_harvest::models::TaskQueueItem;
use autumn_harvest::payload_codec::{CodecError, PayloadCodec, PayloadCodecs};
use autumn_harvest::queue;
use autumn_harvest::schema::{harvest_dead_letters, harvest_task_queue};
use autumn_harvest::telemetry::NoOpMetrics;
use autumn_harvest::worker::{DbPool, Worker, WorkerRuntimeConfig};
use autumn_harvest::{ExecutionId, HarvestBuilder, ShardId, WorkerConfig, migrate, store};
use autumn_harvest_agent::postgres::{self, PostgresAgents, RunState};
use autumn_harvest_agent::reversibility::{
    CallRef, CompensateRequest, CompensationReport, CompensationStatus, Executed, Inverse,
    NOT_IN_TREE, OUTCOME_UNKNOWN, OutcomeKind, Precondition, Reversibility, SOURCE_UNREADABLE,
    Settled, TargetRef, TreeUndoRequest, UNIT_COMMITTED, UndoToken, UnknownCause,
    compensation_workflow_id, reconcile_signal,
};
use autumn_harvest_agent::{
    AgentError, AgentHarness, AgentTask, Approval, ErrorKind, FnTool, RevMode, Rule, ToolEffect,
    ToolOutcome, ToolRules, UNKNOWN_OUTCOME_ATTR,
};
use common::{Recorder, ScriptedModel, calls, recorded_tool};
use diesel::prelude::*;
use diesel_async::pooled_connection::AsyncDieselConnectionManager;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use serde_json::{Value, json};
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;

/// How long a test waits for a worker.
const LIMIT: Duration = Duration::from_secs(60);

/// The queue of the agent activities, which name no queue of their own.
const ACTIVITY_QUEUE: &str = "default";

/// The name of the tool-call activity.
const TOOL_CALL: &str = "agent_tool_call";

/// The name of the guarded-write activity in a history (issue #3037).
const EFFECT: &str = "agent_tool_effect";

/// A migrated database, and the container that serves it, if any.
async fn database() -> (String, Option<ContainerAsync<Postgres>>) {
    let (url, container) = if let Ok(url) = std::env::var("HARVEST_TEST_DATABASE_URL") {
        (url, None)
    } else {
        let container = Postgres::default()
            .with_tag("16")
            .start()
            .await
            .expect("postgres container should start");
        let host = container.get_host().await.expect("container host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("container port");
        (
            format!("postgres://postgres:postgres@{host}:{port}/postgres"),
            Some(container),
        )
    };
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    migrate::apply_to_connection(&mut conn, &migrate::embedded())
        .await
        .expect("migrate");
    (url, container)
}

fn pool(url: &str) -> DbPool {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    deadpool::managed::Pool::builder(manager)
        .max_size(16)
        .build()
        .expect("pool")
}

/// A name that no earlier test or run used, so a reused database works.
fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |at| at.as_nanos());
    format!("{prefix}-{nanos}")
}

/// A running worker. Dropping it stops the worker.
struct Running {
    worker: Arc<Worker>,
    handle: tokio::task::JoinHandle<()>,
}

impl Running {
    /// Stop the worker and wait for its end.
    async fn stop(self) {
        self.worker.shutdown();
        let _ = tokio::time::timeout(LIMIT, async {
            while !self.handle.is_finished() {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await;
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.worker.shutdown();
        self.handle.abort();
    }
}

/// Start a worker of the agent workflows that polls `queues`, with
/// `harness`.
fn run_worker(url: &str, queues: &[&str], harness: AgentHarness) -> Running {
    let mut config = WorkerConfig::default()
        .with_queues(queues.iter().copied())
        .with_shard_assignments([ShardId::new(0)]);
    config.max_concurrent_workflows = 8;
    config.max_concurrent_activities = 8;
    let (registry, _dags, _schedules, config) = postgres::register(HarvestBuilder::new(), harness)
        .worker(config)
        .build()
        .into_worker_parts();
    let mut runtime = WorkerRuntimeConfig::from(config);
    runtime.poll_interval = Duration::from_millis(25);
    let worker = Arc::new(Worker::new(runtime, Arc::new(registry)).expect("worker"));
    let handle = tokio::spawn({
        let worker = Arc::clone(&worker);
        let pool = pool(url);
        async move { worker.run(&pool).await }
    });
    Running { worker, handle }
}

/// A harness whose `send` tool is a plain write that asks for an approval.
fn harness(model: Arc<ScriptedModel>, sends: &Arc<Recorder>) -> AgentHarness {
    AgentHarness::new(model)
        .tool(recorded_tool("send", ToolEffect::Write, sends))
        .policy(Arc::new(
            ToolRules::new().effect(ToolEffect::Write, Rule::Ask),
        ))
}

/// The task rows of the tool call of `exec`, oldest first.
async fn tool_call_rows(conn: &mut AsyncPgConnection, exec: ExecutionId) -> Vec<TaskQueueItem> {
    harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec.as_uuid())))
        .filter(harvest_task_queue::task_type.eq("activity"))
        .order(harvest_task_queue::created_at.asc())
        .select(TaskQueueItem::as_select())
        .load(conn)
        .await
        .expect("load the activity rows")
        .into_iter()
        .filter(|row| row.activity_name.as_deref() == Some(TOOL_CALL))
        .collect()
}

/// Wait for the pending tool call of `exec`.
async fn pending_tool_call(conn: &mut AsyncPgConnection, exec: ExecutionId) -> TaskQueueItem {
    let deadline = tokio::time::Instant::now() + LIMIT;
    loop {
        if let Some(row) = tool_call_rows(conn, exec)
            .await
            .into_iter()
            .find(|row| row.state == "PENDING")
        {
            return row;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the tool call was not scheduled in time"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The outcome of each completed tool call in `events`.
fn tool_outcomes(events: &[WorkflowEvent]) -> Vec<ToolOutcome> {
    let calls: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            WorkflowEvent::ActivityScheduled {
                activity_id, name, ..
            } if name == TOOL_CALL => Some(*activity_id),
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
                Some(serde_json::from_value(output.clone()).expect("a tool outcome"))
            }
            _ => None,
        })
        .collect()
}

/// Claim `pending` as a worker that appends its start and dies. A sweep at
/// threshold 1 then quarantines it. Returns the id of its dead letter.
async fn start_and_quarantine(
    conn: &mut AsyncPgConnection,
    exec: ExecutionId,
    pending: &TaskQueueItem,
) -> autumn_harvest::uuid::Uuid {
    // A worker claims the call, appends its start, and dies.
    let dead = unique("rev-dead");
    let claimed = queue::claim_task_by_id_on_shard(
        conn,
        pending.id,
        &[ACTIVITY_QUEUE.to_owned()],
        &dead,
        "",
        None,
        &[],
        &[],
        None,
    )
    .await
    .expect("claim the tool call")
    .expect("the tool call is claimable");
    let started = autumn_harvest::worker::append_activity_started_for_test(
        conn,
        &claimed,
        exec,
        TOOL_CALL,
        &dead,
        &PayloadCodecs::default(),
    )
    .await
    .expect("append ActivityStarted");
    assert!(started.is_some(), "the start appends ActivityStarted");

    // A threshold of 1 quarantines the orphan on its first strike.
    let summary = autumn_harvest::poison_pill::reclaim_orphaned_tasks(
        conn,
        1,
        60,
        None,
        &NoOpMetrics,
        &PayloadCodecs::default(),
    )
    .await
    .expect("quarantine the orphan");
    assert!(summary.quarantined >= 1, "the orphan is quarantined");
    harvest_dead_letters::table
        .filter(harvest_dead_letters::workflow_exec_id.eq(Some(exec.as_uuid())))
        .select(harvest_dead_letters::id)
        .first(conn)
        .await
        .expect("the quarantine writes a dead letter")
}

/// The record row of issue #3020. A dead worker starts a tool call. A
/// quarantine at threshold 1 and a redrive follow. The redriven call sees
/// the earlier start and does not run the tool.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_redriven_write_does_not_run_again() {
    let (url, _container) = database().await;
    let queue = unique("rev-redrive");
    let sends = Arc::new(Recorder::default());
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let pg = PostgresAgents::single(pool(&url)).with_queue(&queue);

    // The model turn runs, and the call parks for an approval.
    let first = ScriptedModel::new(vec![calls(&[("s1", "send", json!({"to": "a"}))], 3)]);
    let worker = run_worker(&url, &[&queue, ACTIVITY_QUEUE], harness(first, &sends));
    let exec = postgres::start(&pg, &AgentTask::new("Send it."))
        .await
        .unwrap();
    let RunState::WaitingSignal(signal) = postgres::wait_run(&pg, exec, LIMIT).await.unwrap()
    else {
        panic!("the run should wait for an approval");
    };
    worker.stop().await;

    // A worker of the workflow queue only schedules the approved call.
    let scheduler = run_worker(
        &url,
        &[&queue],
        harness(ScriptedModel::new(Vec::new()), &sends),
    );
    postgres::decide(&pg, exec, &signal, &Approval::Approve)
        .await
        .unwrap();
    let pending = pending_tool_call(&mut conn, exec).await;
    scheduler.stop().await;

    let dead_letter = start_and_quarantine(&mut conn, exec, &pending).await;
    let outcome = autumn_harvest::dlq::redrive_dead_letter(&mut conn, dead_letter, None, None)
        .await
        .expect("redrive the dead letter");
    assert!(
        matches!(outcome, autumn_harvest::dlq::RedriveOutcome::Redriven(_)),
        "{outcome:?}"
    );
    let redriven = pending_tool_call(&mut conn, exec).await;
    assert!(redriven.activity_id.is_none(), "a redriven row has no id");
    assert_eq!(redriven.attempt, 0, "a redriven row starts again");

    // The redriven call sees the earlier start, so the write never runs.
    let last = ScriptedModel::new(vec![common::answer("The send is unknown.", 1)]);
    let worker = run_worker(
        &url,
        &[&queue, ACTIVITY_QUEUE],
        harness(Arc::clone(&last), &sends),
    );
    let outcome = settled_tool_call(&mut conn, exec).await;
    assert!(sends.runs().is_empty(), "the write never ran");
    assert!(outcome.is_error);
    let content: Value = serde_json::from_str(&outcome.content).unwrap();
    assert_eq!(content["error"], json!(OUTCOME_UNKNOWN), "{content}");

    // The activity result records the unknown outcome with no opt-in.
    assert_eq!(outcome.kind, Some(OutcomeKind::Unknown));
    let facts = outcome.unknown.expect("the facts of the unknown outcome");
    assert_eq!(facts.cause, UnknownCause::Rerun);
    assert_eq!(
        facts.attempt, 2,
        "one earlier start, so the re-run is attempt 2"
    );

    // The run goes on after the redriven call, and the write still never ran.
    let state = postgres::wait_run(&pg, exec, LIMIT).await.unwrap();
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");
    worker.stop().await;
    assert_eq!(last.calls(), 1, "the model sees the outcome once");
    assert!(sends.runs().is_empty(), "the write never ran");

    let history = store::load_history(&mut conn, exec).await.unwrap();
    let settled = history
        .events
        .iter()
        .position(|event| matches!(event, WorkflowEvent::WorkflowRedriven { .. }))
        .expect("the redrive event");
    let (before, after) = history.events.split_at(settled);
    let starts = before
        .iter()
        .filter(|event| matches!(event, WorkflowEvent::ActivityStarted { .. }))
        .count();
    assert_eq!(starts, 3, "the model turn, the notice and the dead start");
    let tool_calls = after
        .iter()
        .filter(|event| {
            matches!(event, WorkflowEvent::ActivityCompleted { activity_id, .. }
                if Some(activity_id.as_uuid()) == pending.activity_id)
        })
        .count();
    assert_eq!(tool_calls, 1, "the redriven call completes once");
}

/// Wait for the completed tool call of `exec`, and return its outcome.
async fn settled_tool_call(conn: &mut AsyncPgConnection, exec: ExecutionId) -> ToolOutcome {
    let deadline = tokio::time::Instant::now() + LIMIT;
    loop {
        let history = store::load_history(conn, exec).await.unwrap();
        if let Some(outcome) = tool_outcomes(&history.events).pop() {
            return outcome;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the redriven tool call did not complete in time: {:#?}",
            history.events
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The next approval wait of `exec` after the wait `previous`.
async fn next_wait(pg: &PostgresAgents, exec: ExecutionId, previous: Option<&str>) -> String {
    let deadline = tokio::time::Instant::now() + LIMIT;
    loop {
        match postgres::wait_run(pg, exec, LIMIT).await.unwrap() {
            RunState::WaitingSignal(signal) if Some(signal.as_str()) != previous => return signal,
            RunState::WaitingSignal(_) | RunState::Running => {}
            other => panic!("the run should wait for an approval: {other:?}"),
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the next wait did not come in time"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Whether a list query of the running `agent_loop` runs by the search
/// attribute `agent_unknown_outcome` finds `exec`.
async fn listed(conn: &mut AsyncPgConnection, exec: ExecutionId) -> bool {
    let attrs = json!({ UNKNOWN_OUTCOME_ATTR: true });
    autumn_harvest::execution::list_running_with_search_attrs(conn, "agent_loop", &attrs, None, 500)
        .await
        .expect("list the runs by the attribute")
        .iter()
        .any(|(found, _)| *found == exec)
}

/// Issue #3026. Under `Enforce`, a call with an unknown outcome leaves a
/// pending entry, and a list query by `agent_unknown_outcome` finds the
/// run. The `landed` answer lifts the entry at the next call of the tool,
/// and the query no longer finds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pending_run_is_listed_by_its_attribute() {
    let (url, _container) = database().await;
    let queue = unique("rev-attr");
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let pg = PostgresAgents::single(pool(&url)).with_queue(&queue);

    // The first send fails after it may have acted, so it is `Unknown`.
    let sends = Arc::new(AtomicUsize::new(0));
    let send = {
        let sends = Arc::clone(&sends);
        FnTool::new("send", "Send it.", json!({"type": "object"}), move |_| {
            let run = sends.fetch_add(1, Ordering::SeqCst);
            async move {
                if run == 0 {
                    Err(AgentError::new(ErrorKind::Tool, "the connection reset"))
                } else {
                    Ok(json!("sent"))
                }
            }
        })
        .effect(ToolEffect::Write)
        .shared()
    };
    let model = ScriptedModel::new(vec![
        calls(&[("s1", "send", json!({"to": 1}))], 3),
        calls(&[("s2", "send", json!({"to": 2}))], 3),
        calls(&[("s3", "send", json!({"to": 3}))], 3),
        common::answer("done", 1),
    ]);
    let harness = AgentHarness::new(model)
        .tool(send)
        .policy(Arc::new(
            ToolRules::new().effect(ToolEffect::Write, Rule::Ask),
        ))
        .reversibility_ceiling(RevMode::Enforce)
        .expect("phase 2 allows an Enforce ceiling");
    let _worker = run_worker(&url, &[&queue, ACTIVITY_QUEUE], harness);
    let mut task = AgentTask::new("Send it three times.");
    task.reversibility = Some(RevMode::Enforce);
    let exec = postgres::start(&pg, &task).await.unwrap();

    let first = next_wait(&pg, exec, None).await;
    assert!(!listed(&mut conn, exec).await, "no entry before the call");
    postgres::decide(&pg, exec, &first, &Approval::Approve)
        .await
        .unwrap();

    let second = next_wait(&pg, exec, Some(&first)).await;
    assert!(listed(&mut conn, exec).await, "the pending run is listed");
    let answer = reconcile_signal(0, 0, "s1");
    autumn_harvest::signal::send_signal(&mut conn, exec, &answer, json!({"verdict": "landed"}))
        .await
        .unwrap();
    postgres::decide(&pg, exec, &second, &Approval::Approve)
        .await
        .unwrap();

    let third = next_wait(&pg, exec, Some(&second)).await;
    assert!(!listed(&mut conn, exec).await, "the last answer clears it");
    postgres::decide(&pg, exec, &third, &Approval::Approve)
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + LIMIT;
    loop {
        match postgres::wait_run(&pg, exec, LIMIT).await.unwrap() {
            RunState::Completed(_) => break,
            RunState::WaitingSignal(_) | RunState::Running => {}
            other => panic!("the run should complete: {other:?}"),
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the run did not end"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        sends.load(Ordering::SeqCst),
        3,
        "each approved send ran once"
    );
}

/// A `Write` tool that captures its counter before each call (issue
/// #3036). The capture binds `If-Match` on the write count, and the
/// guarded write echoes it (issue #3037).
#[derive(Debug, Default)]
struct Counter {
    value: std::sync::atomic::AtomicI64,
    captures: AtomicUsize,
    writes: AtomicUsize,
}

impl autumn_harvest_agent::Tool for Counter {
    fn name(&self) -> &'static str {
        "count"
    }

    fn description(&self) -> &'static str {
        "Set the counter."
    }

    fn input_schema(&self) -> serde_json::Value {
        json!({"type": "object"})
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::Write
    }

    fn captures(&self) -> bool {
        true
    }

    fn classify<'a>(
        &'a self,
        _input: serde_json::Value,
        _ctx: &'a autumn_harvest_agent::ToolContext,
    ) -> autumn_harvest_agent::model::BoxFuture<
        'a,
        Result<autumn_harvest_agent::reversibility::Classified, AgentError>,
    > {
        use autumn_harvest_agent::reversibility::{BeforeImage, Classified};
        self.captures.fetch_add(1, Ordering::SeqCst);
        let before = json!({"n": self.value.load(Ordering::SeqCst)});
        let target = TargetRef::new("counter:pg").expect("a short target");
        let version = self.writes.load(Ordering::SeqCst).to_string();
        let classified = Classified::new(Reversibility::Irreversible, target)
            .with_before(BeforeImage::inline(before))
            .with_precondition(Precondition::IfMatch { version });
        Box::pin(std::future::ready(Ok(classified)))
    }

    fn execute_effect<'a>(
        &'a self,
        input: serde_json::Value,
        ctx: &'a autumn_harvest_agent::ToolContext,
    ) -> autumn_harvest_agent::model::BoxFuture<
        'a,
        Result<autumn_harvest_agent::reversibility::Executed, AgentError>,
    > {
        use autumn_harvest_agent::reversibility::Executed;
        let current = self.writes.load(Ordering::SeqCst).to_string();
        let Some(Precondition::IfMatch { version }) = ctx.precondition.clone() else {
            let err = AgentError::new(ErrorKind::Refused, "no precondition");
            return Box::pin(std::future::ready(Err(err)));
        };
        if version != current {
            let err = AgentError::new(ErrorKind::Refused, "the version moved");
            return Box::pin(std::future::ready(Err(err)));
        }
        self.writes.fetch_add(1, Ordering::SeqCst);
        self.value
            .store(input["n"].as_i64().unwrap_or(0), Ordering::SeqCst);
        let echo = Precondition::IfMatch { version };
        let executed = Executed::new(json!("set")).with_precondition_echo(echo);
        Box::pin(std::future::ready(Ok(executed)))
    }

    fn execute<'a>(
        &'a self,
        input: serde_json::Value,
        _ctx: &'a autumn_harvest_agent::ToolContext,
    ) -> autumn_harvest_agent::model::BoxFuture<'a, Result<serde_json::Value, AgentError>> {
        self.value
            .store(input["n"].as_i64().unwrap_or(0), Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(json!("set"))))
    }
}

/// Wait until `exec` completes. Each approval wait, such as the table Ask
/// of `Enforce`, is approved once. Phase 3 acts only under `Enforce`
/// (issue #3052), so each phase 3 case here runs there.
async fn complete_approving(pg: &PostgresAgents, exec: ExecutionId) {
    let deadline = tokio::time::Instant::now() + LIMIT;
    let mut decided = std::collections::BTreeSet::new();
    loop {
        match postgres::wait_run(pg, exec, LIMIT).await.unwrap() {
            RunState::Completed(_) => return,
            RunState::WaitingSignal(signal) if signal.starts_with("tool_approval:") => {
                if decided.insert(signal.clone()) {
                    postgres::decide(pg, exec, &signal, &Approval::Approve)
                        .await
                        .unwrap();
                }
            }
            RunState::WaitingSignal(_) | RunState::Running => {}
            other => panic!("the run should complete: {other:?}"),
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the run did not end"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// Issue #3036. On a Postgres worker, an opted-in run records the
/// `agent_tool_capture` result before it dispatches the call. The capture
/// holds the counter before the write.
///
/// Issue #3037. The call then runs on `agent_tool_effect`, never on
/// `agent_tool_call`. Its request carries the precondition of the capture,
/// and the tool echoes it, so the outcome holds no violation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_capture_is_recorded_before_the_dispatch_on_postgres() {
    let (url, _container) = database().await;
    let queue = unique("rev-capture");
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let pg = PostgresAgents::single(pool(&url)).with_queue(&queue);
    let counter = Arc::new(Counter::default());
    let model = ScriptedModel::new(vec![
        calls(&[("c1", "count", json!({"n": 5}))], 3),
        common::answer("done", 1),
    ]);
    let harness = AgentHarness::new(model)
        .tool(Arc::clone(&counter) as Arc<dyn autumn_harvest_agent::Tool>)
        .policy(Arc::new(
            ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
        ))
        .reversibility_ceiling(RevMode::Enforce)
        .expect("an Enforce ceiling");
    let _worker = run_worker(&url, &[&queue, ACTIVITY_QUEUE], harness);
    let mut task = AgentTask::new("Set the counter.");
    task.reversibility = Some(RevMode::Enforce);
    let exec = postgres::start(&pg, &task).await.unwrap();
    complete_approving(&pg, exec).await;
    assert_eq!(counter.captures.load(Ordering::SeqCst), 1);
    assert_eq!(counter.value.load(Ordering::SeqCst), 5);

    let events = store::load_history(&mut conn, exec).await.unwrap().events;
    let mut capture_id = None;
    let mut effect_id = None;
    let mut captured = None;
    let mut sent = None;
    let mut effected = None;
    let mut order = Vec::new();
    for event in &events {
        match event {
            WorkflowEvent::ActivityScheduled {
                activity_id,
                name,
                input,
                ..
            } if name == "agent_tool_capture" || name == TOOL_CALL || name == EFFECT => {
                order.push(name.clone());
                if name == "agent_tool_capture" {
                    capture_id = Some(*activity_id);
                }
                if name == EFFECT {
                    effect_id = Some(*activity_id);
                    sent = Some(input.clone());
                }
            }
            WorkflowEvent::ActivityCompleted {
                activity_id,
                output,
                ..
            } if Some(*activity_id) == capture_id => {
                order.push("capture_completed".to_owned());
                captured = Some(output.clone());
            }
            WorkflowEvent::ActivityCompleted {
                activity_id,
                output,
                ..
            } if Some(*activity_id) == effect_id => {
                effected = Some(output.clone());
            }
            _ => {}
        }
    }
    assert_eq!(
        order,
        ["agent_tool_capture", "capture_completed", EFFECT],
        "the capture is recorded before the dispatch"
    );
    let captured = captured.expect("the capture completed");
    assert_eq!(captured["kind"], json!("classified"), "{captured}");
    assert_eq!(captured["classified"]["before"]["value"], json!({"n": 0}));
    let sent = sent.expect("the effect was scheduled");
    assert_eq!(
        sent["precondition"],
        json!({"kind": "if_match", "version": "0"}),
        "{sent}"
    );
    let effected = effected.expect("the effect completed");
    assert_eq!(effected["kind"], json!("effect"), "{effected}");
    assert!(effected.get("violations").is_none(), "{effected}");
    assert_eq!(counter.writes.load(Ordering::SeqCst), 1);
}

/// Start a worker of an old fleet: every agent activity but
/// `agent_tool_effect` (issue #3037). Its capability-miss budget is large,
/// so it releases the task again and again, and never fails it.
fn run_old_worker(url: &str, queues: &[&str], harness: AgentHarness) -> Running {
    use autumn_harvest_agent::{activities, workflows};

    let mut config = WorkerConfig::default()
        .with_queues(queues.iter().copied())
        .with_shard_assignments([ShardId::new(0)]);
    config.max_concurrent_workflows = 8;
    config.max_concurrent_activities = 8;
    let kept: Vec<_> = activities()
        .into_iter()
        .filter(|info| info.name != EFFECT)
        .collect();
    let (registry, _dags, _schedules, config) = HarvestBuilder::new()
        .workflows(workflows())
        .activities(kept)
        .state(harness)
        .worker(config)
        .build()
        .into_worker_parts();
    let mut runtime = WorkerRuntimeConfig::from(config);
    runtime.poll_interval = Duration::from_millis(25);
    runtime.capability_miss_max_redeliveries = 1_000_000;
    let worker = Arc::new(Worker::new(runtime, Arc::new(registry)).expect("worker"));
    let handle = tokio::spawn({
        let worker = Arc::clone(&worker);
        let pool = pool(url);
        async move { worker.run(&pool).await }
    });
    Running { worker, handle }
}

/// The workflow task rows of `exec`, oldest first.
async fn workflow_rows(conn: &mut AsyncPgConnection, exec: ExecutionId) -> Vec<TaskQueueItem> {
    harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec.as_uuid())))
        .filter(harvest_task_queue::task_type.eq("workflow"))
        .order(harvest_task_queue::created_at.asc())
        .select(TaskQueueItem::as_select())
        .load(conn)
        .await
        .expect("load the workflow rows")
}

/// The task rows of `exec` for the activity `name`, oldest first.
async fn activity_rows(
    conn: &mut AsyncPgConnection,
    exec: ExecutionId,
    name: &str,
) -> Vec<TaskQueueItem> {
    harvest_task_queue::table
        .filter(harvest_task_queue::workflow_exec_id.eq(Some(exec.as_uuid())))
        .filter(harvest_task_queue::task_type.eq("activity"))
        .order(harvest_task_queue::created_at.asc())
        .select(TaskQueueItem::as_select())
        .load(conn)
        .await
        .expect("load the activity rows")
        .into_iter()
        .filter(|row| row.activity_name.as_deref() == Some(name))
        .collect()
}

/// Issue #3037 (R12), on Postgres. A worker of an old fleet has no
/// `agent_tool_effect`. It releases the workflow task that would schedule
/// the guarded write by capability miss, so the tool never runs unguarded.
/// A worker of this release then runs the write once, through
/// `agent_tool_effect`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_fleet_releases_a_guarded_write_on_postgres() {
    let (url, _container) = database().await;
    let queue = unique("rev-effect");
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let pg = PostgresAgents::single(pool(&url)).with_queue(&queue);
    let counter = Arc::new(Counter::default());
    // Both workers share one script, so the new worker answers the next
    // turn, not the first one again.
    let script = ScriptedModel::new(vec![
        calls(&[("c1", "count", json!({"n": 5}))], 3),
        common::answer("done", 1),
    ]);
    let harness = |model: Arc<ScriptedModel>| {
        AgentHarness::new(model)
            .tool(Arc::clone(&counter) as Arc<dyn autumn_harvest_agent::Tool>)
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
            ))
            .reversibility_ceiling(RevMode::Enforce)
            .expect("an Enforce ceiling")
    };
    let old = run_old_worker(
        &url,
        &[&queue, ACTIVITY_QUEUE],
        harness(Arc::clone(&script)),
    );
    let mut task = AgentTask::new("Set the counter.");
    task.reversibility = Some(RevMode::Enforce);
    let exec = postgres::start(&pg, &task).await.unwrap();

    // The table of `Enforce` asks for the write first.
    let RunState::WaitingSignal(signal) = postgres::wait_run(&pg, exec, LIMIT).await.unwrap()
    else {
        panic!("the run should wait for an approval");
    };
    postgres::decide(&pg, exec, &signal, &Approval::Approve)
        .await
        .unwrap();

    // The workflow task that would schedule the guarded write needs a
    // handler of `agent_tool_effect`. The old worker releases that task by
    // capability miss, so the write is never even scheduled.
    let deadline = tokio::time::Instant::now() + LIMIT;
    loop {
        let missed = workflow_rows(&mut conn, exec).await.into_iter().any(|row| {
            row.capability_misses >= 2
                && row.capability_miss_handler.as_deref() == Some("activity:agent_tool_effect")
        });
        if missed {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the old worker did not release the workflow task"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(activity_rows(&mut conn, exec, EFFECT).await.is_empty());
    assert_eq!(counter.writes.load(Ordering::SeqCst), 0);
    assert_eq!(
        counter.value.load(Ordering::SeqCst),
        0,
        "no unguarded write"
    );
    assert!(
        activity_rows(&mut conn, exec, TOOL_CALL).await.is_empty(),
        "the guarded write never goes to agent_tool_call"
    );
    let state = postgres::wait_run(&pg, exec, Duration::from_millis(100))
        .await
        .unwrap();
    assert!(!matches!(state, RunState::Completed(_)), "{state:?}");
    old.stop().await;

    // A worker of this release drains the task.
    let _new = run_worker(
        &url,
        &[&queue, ACTIVITY_QUEUE],
        harness(Arc::clone(&script)),
    );
    complete_approving(&pg, exec).await;
    assert_eq!(counter.writes.load(Ordering::SeqCst), 1);
    assert_eq!(counter.value.load(Ordering::SeqCst), 5);
    let events = store::load_history(&mut conn, exec).await.unwrap().events;
    let effects = events
        .iter()
        .filter(|event| {
            matches!(event, WorkflowEvent::ActivityScheduled { name, .. } if name == EFFECT)
        })
        .count();
    assert_eq!(effects, 1);
}

/// An app `Write` tool that returns a token for each call and counts each
/// inverse (issue #3046).
#[derive(Debug, Default)]
struct Undoable {
    inverses: AtomicUsize,
}

impl autumn_harvest_agent::Tool for Undoable {
    fn name(&self) -> &'static str {
        "write"
    }

    fn description(&self) -> &'static str {
        "Write the record."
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
        _ctx: &'a autumn_harvest_agent::ToolContext,
    ) -> autumn_harvest_agent::model::BoxFuture<'a, Result<Value, AgentError>> {
        Box::pin(std::future::ready(Ok(json!({"written": true}))))
    }

    fn execute_effect<'a>(
        &'a self,
        _input: Value,
        ctx: &'a autumn_harvest_agent::ToolContext,
    ) -> autumn_harvest_agent::model::BoxFuture<'a, Result<Executed, AgentError>> {
        let target = TargetRef::new("record:1").expect("a short target");
        let until = Timestamp::now() + SignedDuration::from_hours(1);
        let token =
            UndoToken::new(ctx.effect_key(), target, Inverse::Restore).with_valid_until(until);
        let executed = Executed::new(json!({"written": true})).with_undo(token);
        Box::pin(std::future::ready(Ok(executed)))
    }

    fn compensate<'a>(
        &'a self,
        _token: &'a UndoToken,
        _ctx: &'a autumn_harvest_agent::ToolContext,
    ) -> autumn_harvest_agent::model::BoxFuture<'a, Result<CompensationStatus, AgentError>> {
        self.inverses.fetch_add(1, Ordering::SeqCst);
        Box::pin(std::future::ready(Ok(CompensationStatus::Restored)))
    }
}

/// A codec that flips each byte, so a reader without it cannot decode a
/// stored payload (issue #3046).
struct Flip;

impl PayloadCodec for Flip {
    fn codec_id(&self) -> &'static str {
        "flip-test"
    }

    fn encode(&self, raw: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(raw.iter().map(|byte| !byte).collect())
    }

    fn decode(&self, encoded: &[u8]) -> Result<Vec<u8>, CodecError> {
        Ok(encoded.iter().map(|byte| !byte).collect())
    }
}

/// The codecs of a worker that encodes each payload with [`Flip`].
fn flipped() -> PayloadCodecs {
    let mut codecs = PayloadCodecs::default();
    codecs.set_default(Arc::new(Flip));
    codecs
}

/// Start a worker that polls `queues` with `harness` and `codecs`.
fn run_coded_worker(
    url: &str,
    queues: &[&str],
    harness: AgentHarness,
    codecs: PayloadCodecs,
) -> Running {
    let mut config = WorkerConfig::default()
        .with_queues(queues.iter().copied())
        .with_shard_assignments([ShardId::new(0)]);
    config.max_concurrent_workflows = 8;
    config.max_concurrent_activities = 8;
    let (registry, _dags, _schedules, config) = postgres::register(HarvestBuilder::new(), harness)
        .worker(config)
        .build()
        .into_worker_parts();
    let registry = registry.with_payload_codecs(codecs);
    let mut runtime = WorkerRuntimeConfig::from(config);
    runtime.poll_interval = Duration::from_millis(25);
    let worker = Arc::new(Worker::new(runtime, Arc::new(registry)).expect("worker"));
    let handle = tokio::spawn({
        let worker = Arc::clone(&worker);
        let pool = pool(url);
        async move { worker.run(&pool).await }
    });
    Running { worker, handle }
}

/// A harness with the undoable tool, under a ceiling of `Enforce`.
fn undo_harness(model: Arc<ScriptedModel>, tool: &Arc<Undoable>) -> AgentHarness {
    AgentHarness::new(model)
        .tool(Arc::clone(tool) as Arc<dyn autumn_harvest_agent::Tool>)
        .policy(Arc::new(
            ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
        ))
        .reversibility_ceiling(RevMode::Enforce)
        .expect("an Enforce ceiling")
}

/// Run `runs` tasks to completion on `pg`, each one write of `w1` and an
/// answer. Returns their execution ids.
async fn written_runs(pg: &PostgresAgents, runs: usize) -> Vec<ExecutionId> {
    let mut task = AgentTask::new("Write the record.");
    task.reversibility = Some(RevMode::Enforce);
    let mut execs = Vec::new();
    for _ in 0..runs {
        let exec = postgres::start(pg, &task).await.unwrap();
        complete_approving(pg, exec).await;
        execs.push(exec);
    }
    execs
}

/// The ref of the write `w1` of `exec`. Every run records it at the same
/// step, so the step of one clean history serves each run.
async fn write_ref(conn: &mut AsyncPgConnection, exec: ExecutionId, clean: ExecutionId) -> CallRef {
    let events = store::load_history(conn, clean).await.unwrap().events;
    let step = events
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::ActivityScheduled { name, input, .. } if name == EFFECT => {
                Some(input["step"].as_u64().expect("a step"))
            }
            _ => None,
        })
        .expect("the write ran through agent_tool_effect");
    CallRef::new(
        exec.to_string(),
        u32::try_from(step).expect("a small step"),
        "w1",
    )
}

/// Run the compensate activity body for `call` in its own tree.
async fn compensate(harness: &AgentHarness, call: &CallRef) -> CompensationStatus {
    harness
        .tool_compensate_with_starts(
            CompensateRequest::new(call.exec.clone(), call.clone()),
            tokio_util::sync::CancellationToken::new(),
            None,
            0,
        )
        .await
        .expect("a status")
        .status
}

/// The acceptance row of issue #3046. `postgres::Sources` reads the
/// forward call of a token, and the inverse runs. The erasure of a run
/// tombstones its payloads, and its source then gives `Erased` before any
/// decode. No inverse runs for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_erased_postgres_source_gives_erased_with_no_decode() {
    let (url, _container) = database().await;
    let queue = unique("rev-source");
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let pg = PostgresAgents::single(pool(&url)).with_queue(&queue);
    let tool = Arc::new(Undoable::default());
    let script = ScriptedModel::new(vec![
        calls(&[("w1", "write", json!({}))], 1),
        common::answer("done", 1),
        calls(&[("w1", "write", json!({}))], 1),
        common::answer("done", 1),
    ]);
    let _worker = run_worker(
        &url,
        &[&queue, ACTIVITY_QUEUE],
        undo_harness(Arc::clone(&script), &tool),
    );
    let execs = written_runs(&pg, 2).await;
    let (clean, erased) = (execs[0], execs[1]);
    let undoer = undo_harness(ScriptedModel::new(Vec::new()), &tool)
        .undo_source(Arc::new(postgres::Sources::new(pg.clone())));

    let clean_ref = write_ref(&mut conn, clean, clean).await;
    assert_eq!(
        compensate(&undoer, &clean_ref).await,
        CompensationStatus::Restored
    );
    assert_eq!(tool.inverses.load(Ordering::SeqCst), 1);

    autumn_harvest::erase::erase_workflow_payloads(&mut conn, erased, "test")
        .await
        .expect("the run is erased");
    let erased_ref = write_ref(&mut conn, erased, clean).await;
    let events = store::load_history(&mut conn, erased).await.unwrap().events;
    let input = events
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::ActivityScheduled { name, input, .. } if name == EFFECT => Some(input),
            _ => None,
        })
        .expect("the erased history keeps its events");
    assert!(
        serde_json::from_value::<autumn_harvest_agent::ToolCallRequest>(input.clone()).is_err(),
        "a decode of the erased input fails, so only the tombstone check gives Erased"
    );
    assert_eq!(
        compensate(&undoer, &erased_ref).await,
        CompensationStatus::Erased
    );
    assert_eq!(tool.inverses.load(Ordering::SeqCst), 1, "no inverse ran");

    // A ref outside the tree of the root runs nothing.
    let foreign = CompensateRequest::new(erased.to_string(), clean_ref);
    let ended = undoer
        .tool_compensate_with_starts(foreign, tokio_util::sync::CancellationToken::new(), None, 0)
        .await
        .expect("a status");
    assert_eq!(ended.status, CompensationStatus::refused(NOT_IN_TREE));
    assert_eq!(tool.inverses.load(Ordering::SeqCst), 1);
}

/// Issue #3048 on Postgres. Two requests for one tree attach to one
/// `agent_compensation` run. Its admission refuses a token whose unit a
/// pivot committed, and no inverse runs. A request after the close starts
/// a fresh run, and `list_runs_by_workflow_id` lists both runs, oldest
/// first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tree_undo_attaches_to_one_compensation_run_on_postgres() {
    let (url, _container) = database().await;
    let queue = unique("rev-tree");
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let pg = PostgresAgents::single(pool(&url)).with_queue(&queue);
    let tool = Arc::new(Undoable::default());
    let script = ScriptedModel::new(vec![
        calls(&[("w1", "write", json!({}))], 1),
        common::answer("done", 1),
    ]);
    let worker_harness = || {
        undo_harness(Arc::clone(&script), &tool)
            .undo_source(Arc::new(postgres::Sources::new(pg.clone())))
    };
    let worker = run_worker(&url, &[&queue, ACTIVITY_QUEUE], worker_harness());
    let root = written_runs(&pg, 1).await[0];
    let call = write_ref(&mut conn, root, root).await;

    // No worker runs while the two requests land, so the second one finds
    // the first run in flight.
    worker.stop().await;
    let other = CallRef::new(root.to_string(), call.step, "w-other");
    let first = postgres::undo_tree(&pg, root, &TreeUndoRequest::new(vec![call.clone()]))
        .await
        .expect("the first request is recorded");
    let second = postgres::undo_tree(&pg, root, &TreeUndoRequest::new(vec![other.clone()]))
        .await
        .expect("the second request is recorded");
    assert!(first.started_fresh);
    assert!(!second.started_fresh, "the second request attaches");
    assert_eq!(first.exec_id, second.exec_id);
    let _worker = run_worker(&url, &[&queue, ACTIVITY_QUEUE], worker_harness());
    let state = postgres::wait_run(&pg, first.exec_id, LIMIT)
        .await
        .expect("the run ends");
    let RunState::Completed(value) = state else {
        panic!("expected a completed compensation run, got {state:?}");
    };
    let report: CompensationReport = serde_json::from_value(value).expect("a report");
    assert_eq!(report.statuses.len(), 2, "{:?}", report.statuses);
    assert!(report.statuses.contains(&Settled::new(
        call.clone(),
        CompensationStatus::refused(UNIT_COMMITTED)
    )));
    assert_eq!(tool.inverses.load(Ordering::SeqCst), 0, "no inverse ran");

    let third = postgres::undo_tree(&pg, root, &TreeUndoRequest::new(vec![call]))
        .await
        .expect("the third request is recorded");
    let _ = postgres::wait_run(&pg, third.exec_id, LIMIT)
        .await
        .expect("the run ends");
    let id = compensation_workflow_id(&root.to_string());
    let runs = autumn_harvest::execution::list_runs_by_workflow_id(
        &mut conn,
        "agent_compensation",
        &id,
        autumn_harvest::execution::MAX_RUNS_BY_WORKFLOW_ID,
    )
    .await
    .expect("the runs list");
    assert!(
        third.started_fresh,
        "a request after the close starts a fresh run"
    );
    let listed: Vec<ExecutionId> = runs.iter().map(|run| run.exec_id).collect();
    assert_eq!(listed, [first.exec_id, third.exec_id], "oldest first");
    assert_eq!(tool.inverses.load(Ordering::SeqCst), 0);
}

/// An app tool whose write stays compensable, so its unit stays open to the
/// end of the run. Its first inverse lands and never returns, as when the
/// worker dies before the result is recorded (issue #2975).
#[derive(Debug, Default)]
struct LostResult {
    inverses: AtomicUsize,
    landed: tokio::sync::Notify,
}

impl autumn_harvest_agent::Tool for LostResult {
    fn name(&self) -> &'static str {
        "write"
    }

    fn description(&self) -> &'static str {
        "Write the record."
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
        _ctx: &'a autumn_harvest_agent::ToolContext,
    ) -> autumn_harvest_agent::model::BoxFuture<'a, Result<Value, AgentError>> {
        Box::pin(std::future::ready(Ok(json!({"written": true}))))
    }

    fn execute_effect<'a>(
        &'a self,
        _input: Value,
        ctx: &'a autumn_harvest_agent::ToolContext,
    ) -> autumn_harvest_agent::model::BoxFuture<'a, Result<Executed, AgentError>> {
        let target = TargetRef::new("record:1").expect("a short target");
        let until = Timestamp::now() + SignedDuration::from_hours(1);
        let token =
            UndoToken::new(ctx.effect_key(), target, Inverse::Restore).with_valid_until(until);
        let executed = Executed::new(json!({"written": true})).with_undo(token);
        Box::pin(std::future::ready(Ok(executed)))
    }

    fn compensate<'a>(
        &'a self,
        _token: &'a UndoToken,
        _ctx: &'a autumn_harvest_agent::ToolContext,
    ) -> autumn_harvest_agent::model::BoxFuture<'a, Result<CompensationStatus, AgentError>> {
        if self.inverses.fetch_add(1, Ordering::SeqCst) == 0 {
            self.landed.notify_one();
            return Box::pin(std::future::pending());
        }
        Box::pin(std::future::ready(Ok(CompensationStatus::Restored)))
    }
}

/// Issue #2975 on Postgres (V20). The worker dies after the inverse landed,
/// and the compensation run ends with no recorded result. A restart through
/// signal-with-start gives the token `InDoubt`, and the inverse ran once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_after_a_lost_result_gives_in_doubt_on_postgres() {
    let (url, _container) = database().await;
    let queue = unique("rev-lost");
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let pg = PostgresAgents::single(pool(&url)).with_queue(&queue);
    let tool = Arc::new(LostResult::default());
    let script = ScriptedModel::new(vec![
        calls(&[("w1", "write", json!({}))], 1),
        common::answer("done", 1),
    ]);
    let worker_harness = || {
        AgentHarness::new(Arc::clone(&script) as Arc<dyn autumn_harvest_agent::AgentModel>)
            .tool(Arc::clone(&tool) as Arc<dyn autumn_harvest_agent::Tool>)
            .policy(Arc::new(
                ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
            ))
            .reversibility_ceiling(RevMode::Enforce)
            .expect("an Enforce ceiling")
            .undo_source(Arc::new(postgres::Sources::new(pg.clone())))
    };
    let worker = run_worker(&url, &[&queue, ACTIVITY_QUEUE], worker_harness());
    let root = written_runs(&pg, 1).await[0];
    let call = write_ref(&mut conn, root, root).await;
    let undo = TreeUndoRequest::new(vec![call.clone()]);

    let first = postgres::undo_tree(&pg, root, &undo)
        .await
        .expect("the first request is recorded");
    tokio::time::timeout(LIMIT, tool.landed.notified())
        .await
        .expect("the inverse lands");
    // The worker dies with the attempt in flight.
    worker.handle.abort();
    drop(worker);
    autumn_harvest::execution::terminate_workflow_execution(
        &mut conn,
        first.exec_id,
        "the run ends with no result",
        &autumn_harvest::telemetry::NoOpMetrics,
    )
    .await
    .expect("the run ends");
    let events = store::load_history(&mut conn, first.exec_id)
        .await
        .unwrap()
        .events;
    let attempt = events
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::ActivityScheduled {
                activity_id, name, ..
            } if name == "agent_tool_compensate" => Some(*activity_id),
            _ => None,
        })
        .expect("the run scheduled the compensate");
    assert!(
        !events.iter().any(|event| matches!(
            event,
            WorkflowEvent::ActivityCompleted { activity_id, .. }
            | WorkflowEvent::ActivityFailed { activity_id, .. }
            | WorkflowEvent::ActivityTimedOut { activity_id, .. } if *activity_id == attempt
        )),
        "the attempt has no recorded result"
    );

    let _worker = run_worker(&url, &[&queue, ACTIVITY_QUEUE], worker_harness());
    let second = postgres::undo_tree(&pg, root, &undo)
        .await
        .expect("the second request is recorded");
    assert!(second.started_fresh, "the restart is a fresh run");
    let state = postgres::wait_run(&pg, second.exec_id, LIMIT)
        .await
        .expect("the run ends");
    let RunState::Completed(value) = state else {
        panic!("expected a completed compensation run, got {state:?}");
    };
    let report: CompensationReport = serde_json::from_value(value).expect("a report");
    assert_eq!(
        report.statuses,
        [Settled::new(call, CompensationStatus::InDoubt)]
    );
    assert_eq!(report.compensations, 0);
    assert_eq!(
        tool.inverses.load(Ordering::SeqCst),
        1,
        "the inverse ran once"
    );
}

/// The #3034 row. A reader with identity codecs over encoded rows gives
/// `source_unreadable`. No inverse runs, and the token stays open. A later
/// request through a reader with the right codecs compensates.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_read_with_the_wrong_codecs_is_unreadable_and_stays_open() {
    let (url, _container) = database().await;
    let queue = unique("rev-codec");
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let pg = PostgresAgents::single(pool(&url))
        .with_queue(&queue)
        .with_codecs(flipped());
    let tool = Arc::new(Undoable::default());
    let script = ScriptedModel::new(vec![
        calls(&[("w1", "write", json!({}))], 1),
        common::answer("done", 1),
    ]);
    let _worker = run_coded_worker(
        &url,
        &[&queue, ACTIVITY_QUEUE],
        undo_harness(Arc::clone(&script), &tool),
        flipped(),
    );
    let exec = written_runs(&pg, 1).await[0];
    let events = store::load_history_with_codecs(&mut conn, exec, &flipped())
        .await
        .unwrap()
        .events;
    let step = events
        .iter()
        .find_map(|event| match event {
            WorkflowEvent::ActivityScheduled { name, input, .. } if name == EFFECT => {
                Some(input["step"].as_u64().expect("a step"))
            }
            _ => None,
        })
        .expect("the write ran through agent_tool_effect");
    let call = CallRef::new(exec.to_string(), u32::try_from(step).unwrap(), "w1");

    let plain = PostgresAgents::single(pool(&url)).with_queue(&queue);
    let wrong = undo_harness(ScriptedModel::new(Vec::new()), &tool)
        .undo_source(Arc::new(postgres::Sources::new(plain)));
    let ended = compensate(&wrong, &call).await;
    assert_eq!(ended, CompensationStatus::refused(SOURCE_UNREADABLE));
    assert!(!ended.settles(), "the token stays open");
    assert_eq!(tool.inverses.load(Ordering::SeqCst), 0);

    let right = undo_harness(ScriptedModel::new(Vec::new()), &tool)
        .undo_source(Arc::new(postgres::Sources::new(pg.clone())));
    assert_eq!(
        compensate(&right, &call).await,
        CompensationStatus::Restored
    );
    assert_eq!(tool.inverses.load(Ordering::SeqCst), 1);
}

/// A harness with the copier tool, under a ceiling of `Enforce`.
fn copier_harness(model: Arc<ScriptedModel>, tool: &Arc<common::Copier>) -> AgentHarness {
    AgentHarness::new(model)
        .tool(Arc::clone(tool) as Arc<dyn autumn_harvest_agent::Tool>)
        .policy(Arc::new(
            ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
        ))
        .reversibility_ceiling(RevMode::Enforce)
        .expect("an Enforce ceiling")
}

/// An `ActivityScheduled` event of the effect activity on the activity queue.
fn effect_scheduled(activity_id: autumn_harvest::ActivityExecId, input: Value) -> WorkflowEvent {
    WorkflowEvent::ActivityScheduled {
        activity_id,
        name: EFFECT.to_owned(),
        input,
        queue: ACTIVITY_QUEUE.to_owned(),
        result_cap: None,
    }
}

/// The acceptance row of issue #3047. A Postgres erasure discards the
/// `Remote` image of the run before it tombstones the history. The hook
/// deletes the copy once, though the capture and the token both name it.
/// A compensation that settles a token deletes its copy too. A hook whose
/// worker does not know the tool reports the copy that stays, and the
/// erasure goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_postgres_erasure_discards_the_remote_image() {
    let (url, _container) = database().await;
    let queue = unique("rev-discard");
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let pg = PostgresAgents::single(pool(&url)).with_queue(&queue);
    let tool = common::Copier::new(common::CopyExpiry::AtDeadline);
    let mut turns = Vec::new();
    for _ in 0..4 {
        turns.push(calls(&[("w1", "write", json!({}))], 1));
        turns.push(common::answer("done", 1));
    }
    let _worker = run_worker(
        &url,
        &[&queue, ACTIVITY_QUEUE],
        copier_harness(ScriptedModel::new(turns), &tool),
    );
    let execs = written_runs(&pg, 4).await;
    let (erased, undone, unknown, garbled) = (execs[0], execs[1], execs[2], execs[3]);
    assert!(tool.deleted().is_empty(), "each run keeps its copy");

    let hook = postgres::Discards::new(
        pg.clone(),
        copier_harness(ScriptedModel::new(Vec::new()), &tool),
    )
    .register();
    let outcome = autumn_harvest::erase::erase_workflow_payloads(&mut conn, erased, "test")
        .await
        .expect("the run is erased");
    assert!(outcome.failures.is_empty(), "{:?}", outcome.failures);
    assert!(outcome.events_scrubbed > 0);
    assert_eq!(
        tool.deleted(),
        [common::Copier::locator(&erased.to_string())],
        "the erasure deleted the remote copy once"
    );

    let undoer = copier_harness(ScriptedModel::new(Vec::new()), &tool)
        .undo_source(Arc::new(postgres::Sources::new(pg.clone())));
    let undone_ref = write_ref(&mut conn, undone, undone).await;
    assert_eq!(
        compensate(&undoer, &undone_ref).await,
        CompensationStatus::Restored
    );
    assert_eq!(
        tool.deleted(),
        [
            common::Copier::locator(&erased.to_string()),
            common::Copier::locator(&undone.to_string()),
        ],
        "the compensation deleted the copy of its token"
    );

    // An activity that does not decode is one failure. The scan goes on,
    // so the copy of the run is still deleted.
    let broken = autumn_harvest::ActivityExecId::new();
    let unreadable = [
        effect_scheduled(broken, json!({"x": 1})),
        WorkflowEvent::ActivityCompleted {
            activity_id: broken,
            output: json!({}),
        },
    ];
    for event in unreadable {
        store::append_single_event(&mut conn, garbled, event)
            .await
            .unwrap();
    }
    let outcome = autumn_harvest::erase::erase_workflow_payloads(&mut conn, garbled, "test")
        .await
        .expect("the run is erased");
    assert_eq!(outcome.failures.len(), 1, "{:?}", outcome.failures);
    assert!(
        outcome.failures[0].reason.contains("does not decode"),
        "{:?}",
        outcome.failures
    );
    assert!(outcome.events_scrubbed > 0);
    assert_eq!(
        tool.deleted().last(),
        Some(&common::Copier::locator(&garbled.to_string()))
    );
    drop(hook);

    // A worker that does not know the tool cannot delete the copy. The
    // outcome names it, and the erasure still tombstones the run.
    let blind = postgres::Discards::new(
        pg.clone(),
        AgentHarness::new(ScriptedModel::new(Vec::new())),
    )
    .register();
    let outcome = autumn_harvest::erase::erase_workflow_payloads(&mut conn, unknown, "test")
        .await
        .expect("the run is erased");
    assert_eq!(outcome.failures.len(), 1, "{:?}", outcome.failures);
    assert!(
        outcome.failures[0]
            .reason
            .contains(&common::Copier::locator(&unknown.to_string())),
        "{:?}",
        outcome.failures
    );
    assert!(outcome.events_scrubbed > 0);
    assert_eq!(tool.deleted().len(), 3);
    drop(blind);
}

/// Start a worker of the agent workflows, with the write ledger switch set
/// to `ledger` (issue #3073).
fn run_ledger_worker(
    url: &str,
    queues: &[&str],
    harness: AgentHarness,
    ledger: Option<autumn_harvest::write_ledger::WriteLedgerConfig>,
) -> Running {
    let mut config = WorkerConfig::default()
        .with_queues(queues.iter().copied())
        .with_shard_assignments([ShardId::new(0)]);
    config.max_concurrent_workflows = 8;
    config.max_concurrent_activities = 8;
    let mut builder = postgres::register(HarvestBuilder::new(), harness).worker(config);
    if let Some(ledger) = ledger {
        builder = builder.write_ledger(ledger);
    }
    let (registry, _dags, _schedules, config) = builder.build().into_worker_parts();
    let mut runtime = WorkerRuntimeConfig::from(config);
    runtime.poll_interval = Duration::from_millis(25);
    let worker = Arc::new(Worker::new(runtime, Arc::new(registry)).expect("worker"));
    let handle = tokio::spawn({
        let worker = Arc::clone(&worker);
        let pool = pool(url);
        async move { worker.run(&pool).await }
    });
    Running { worker, handle }
}

/// Run an agent that calls `send` twice in one turn, under `Shadow`.
/// Returns the run.
async fn run_ledger_agent(
    url: &str,
    ledger: Option<autumn_harvest::write_ledger::WriteLedgerConfig>,
) -> ExecutionId {
    let queue = unique("rev-ledger");
    let pg = PostgresAgents::single(pool(url)).with_queue(&queue);
    let sends = Arc::new(Recorder::default());
    let model = ScriptedModel::new(vec![
        calls(
            &[
                ("c1", "send", json!({"to": "a"})),
                ("c2", "send", json!({"to": "b"})),
            ],
            3,
        ),
        common::answer("done", 1),
    ]);
    let harness = AgentHarness::new(model)
        .tool(recorded_tool("send", ToolEffect::Write, &sends))
        .policy(Arc::new(
            ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
        ))
        .reversibility_ceiling(RevMode::Shadow)
        .expect("a Shadow ceiling");
    let worker = run_ledger_worker(url, &[&queue, ACTIVITY_QUEUE], harness, ledger);
    let mut task = AgentTask::new("Send both.");
    task.reversibility = Some(RevMode::Shadow);
    let exec = postgres::start(&pg, &task).await.unwrap();
    complete_approving(&pg, exec).await;
    worker.stop().await;
    assert_eq!(sends.runs().len(), 2, "each call ran once");
    exec
}

/// The write ledger config of these cases.
fn ledger_config() -> autumn_harvest::write_ledger::WriteLedgerConfig {
    use autumn_harvest::ledger_digest::LedgerRoot;
    use autumn_harvest::write_ledger::LedgerCode;
    let root = LedgerRoot::from_bytes(&[0x3c; 32]).unwrap();
    autumn_harvest_agent::reversibility::ledger::write_ledger_config(
        LedgerCode::new("root-1").unwrap(),
        root,
    )
    .unwrap()
}

/// Issue #3073. An agent run on a Postgres worker that does not opt in
/// writes no ledger row and no key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_opt_in_writes_no_ledger_row_on_postgres() {
    use autumn_harvest::write_ledger::pg::{entries_of, load_key};
    let (url, _container) = database().await;
    let exec = run_ledger_agent(&url, None).await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    assert_eq!(entries_of(&mut conn, exec).await.unwrap().len(), 0);
    assert_eq!(load_key(&mut conn, exec).await.unwrap(), None);
}

/// Issue #3073. With the switch on, each resolved call of the agent records
/// one row on a Postgres worker, with the outcome, the class and keyed
/// digests.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_resolved_agent_call_records_one_row_on_postgres() {
    use autumn_harvest::ledger_digest::{DigestRole, LedgerRoot};
    use autumn_harvest::write_ledger::pg::{entries_of, load_key};
    use autumn_harvest::write_ledger::{LedgerId, LedgerStep, ROLE_TOOL_ARGS, StoredLedgerKey};
    let (url, _container) = database().await;
    let exec = run_ledger_agent(&url, Some(ledger_config())).await;
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let rows = entries_of(&mut conn, exec).await.unwrap();
    assert_eq!(rows.len(), 2, "one row per call: {rows:?}");
    let Some(StoredLedgerKey::Live { sealed, .. }) = load_key(&mut conn, exec).await.unwrap()
    else {
        panic!("a run that digests a value has a live key");
    };
    let key = sealed.unseal(&LedgerRoot::from_bytes(&[0x3c; 32]).unwrap(), exec);
    let args = DigestRole::new(ROLE_TOOL_ARGS).unwrap();
    let mut ids = Vec::new();
    for row in &rows {
        let entry = &row.entry;
        assert_eq!(entry.step, LedgerStep::Call);
        assert_eq!(entry.tool.as_ref().map(LedgerId::as_str), Some("send"));
        assert!(entry.outcome.is_some(), "{entry:?}");
        assert!(entry.class.is_some(), "{entry:?}");
        let call = entry.call.as_ref().expect("a call ref");
        assert_eq!(call.execution_id, exec);
        ids.push(call.call_id.as_str().to_owned());
        let to = if call.call_id.as_str() == "c1" {
            "a"
        } else {
            "b"
        };
        let input = serde_json::to_vec(&json!({"to": to})).unwrap();
        let digest = entry.input_digest.as_ref().expect("an input digest");
        assert!(key.matches(args, &input, digest));
        assert!(entry.output_digest.is_some());
    }
    ids.sort();
    assert_eq!(ids, ["c1", "c2"]);
}

/// Issue #3076: the end-to-end case of phase 5 on Postgres.
///
/// An opted-in agent calls a write tool twice on a real worker. The
/// worker's own export resident streams both rows under the keyed chain.
/// Erasure then destroys the key of the run. The export still verifies, and
/// nobody can recompute an old digest. The `SQLite` twin is in
/// `agent_reversibility.rs`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_opted_in_tool_call_exports_and_survives_erasure_end_to_end() {
    use autumn_harvest::write_ledger::LEDGER_STREAM;
    use autumn_harvest::write_ledger::pg::{entries_of, load_key, verify_export_chain};
    use common::ledger::{
        Keep, SECRET_A, SECRET_B, chain_key, check_after_erasure, check_export, config, unseal,
    };

    let (url, _container) = database().await;
    let queue = unique("rev-ledger-e2e");
    let pg = PostgresAgents::single(pool(&url)).with_queue(&queue);
    let sends = Arc::new(Recorder::default());
    let model = ScriptedModel::new(vec![
        calls(
            &[
                ("c1", "send", json!({"to": SECRET_A})),
                ("c2", "send", json!({"to": SECRET_B})),
            ],
            3,
        ),
        common::answer("done", 1),
    ]);
    let harness = AgentHarness::new(model)
        .tool(recorded_tool("send", ToolEffect::Write, &sends))
        .policy(Arc::new(
            ToolRules::new().effect(ToolEffect::Write, Rule::Allow),
        ))
        .reversibility_ceiling(RevMode::Shadow)
        .expect("a Shadow ceiling");
    let sink = Arc::new(Keep::default());
    let switch = config(&sink);
    let worker = run_ledger_worker(
        &url,
        &[&queue, ACTIVITY_QUEUE],
        harness,
        Some(switch.clone()),
    );

    // Opt in and call.
    let mut task = AgentTask::new("Send both.");
    task.reversibility = Some(RevMode::Shadow);
    let exec = postgres::start(&pg, &task).await.unwrap();
    complete_approving(&pg, exec).await;
    let RunState::Completed(output) = postgres::wait_run(&pg, exec, LIMIT).await.unwrap() else {
        panic!("the run completed");
    };
    let report: autumn_harvest_agent::AgentReport = serde_json::from_value(output).unwrap();
    let results = common::tool_results(&report);
    assert_eq!(results.len(), 2, "{results:?}");
    assert_eq!(sends.runs().len(), 2, "each call ran once");

    // Export: the resident of the worker streams both rows.
    let deadline = tokio::time::Instant::now() + LIMIT;
    while sink.records_of(exec).len() < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the worker did not export the rows of the run"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    worker.stop().await;
    let records = sink.records_of(exec);
    let mut conn = AsyncPgConnection::establish(&url).await.expect("connect");
    let stored = entries_of(&mut conn, exec).await.unwrap();
    let key = unseal(load_key(&mut conn, exec).await.unwrap(), exec);
    check_export(exec, &records, &stored, &key, "send", &results);
    drop(key);

    // Erase.
    let outcome = autumn_harvest::erase::erase_workflow_payloads(&mut conn, exec, "gdpr")
        .await
        .expect("erase");
    assert!(outcome.execution_row_scrubbed, "{outcome:?}");
    assert_eq!(
        entries_of(&mut conn, exec).await.unwrap(),
        stored,
        "erasure changes no ledger row"
    );

    // Verify: the stored chain, the delivered records and the digests. A
    // reused database holds the rows of earlier runs on the same stream.
    let keys = [chain_key().secret().clone()];
    let chain = verify_export_chain(&mut conn, &LEDGER_STREAM, 0, &keys, None)
        .await
        .unwrap();
    assert!(chain.is_intact(), "{chain:?}");
    assert!(chain.checked >= 2, "{chain:?}");
    let stored_key = load_key(&mut conn, exec).await.unwrap();
    check_after_erasure(exec, &records, stored_key, &switch, &results);
}
