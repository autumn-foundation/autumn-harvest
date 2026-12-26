//! A verdict whose local body ran keeps its attempts until its settle commits.
//!
//! The decider runs the local activity of a batch, and its verdict carries
//! the attempts. A settle that fails before its commit, such as on a full
//! disk, must not lose that verdict. A republished decision would run the
//! body again. So the driver keeps the decision, and the same verdict
//! settles on the next try. The same holds when the driver restarts: the
//! market row of the verdict outlives the process, and the new driver
//! adopts it.
//!
//! A trigger that raises stands for a transient failure. The test drops it
//! to end the failure. Each history replays with `ReplaySucceeded` on the
//! core.
// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;
use std::time::Duration;

use autumn_harvest::policy::RetryPolicy;
use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RemoteDecision, RemoteVerdict, RunState, SqliteRuntime, StartOptions};
use serde_json::json;

use super::dispatch_support::{T0, TestClock, assert_replays};

/// The queue that only the decider serves.
const FAR: &str = "far";

/// The count of the local bodies that ran, by the key of each test.
static BODIES: Mutex<Option<HashMap<String, u32>>> = Mutex::new(None);

/// Count one body of `key`, and return the new count.
fn count_body(key: &str) -> u32 {
    let mut guard = BODIES.lock().unwrap();
    let count = guard
        .get_or_insert_with(HashMap::new)
        .entry(key.to_owned())
        .or_default();
    *count += 1;
    let now = *count;
    drop(guard);
    now
}

/// The count of the local bodies of `key` that ran.
fn bodies(key: &str) -> u32 {
    let guard = BODIES.lock().unwrap();
    guard
        .as_ref()
        .and_then(|counts| counts.get(key).copied())
        .unwrap_or(0)
}

/// A local activity that only the decider registers. It counts each body.
#[activity(local = true)]
async fn once_local(_ctx: &ActivityContext, key: String) -> Result<String, String> {
    count_body(&key);
    Ok(format!("ran:{key}"))
}

/// A local activity that fails its first attempt and passes its second.
#[activity(local = true, retry = RetryPolicy::fixed(3, Duration::ZERO))]
async fn flaky_local(_ctx: &ActivityContext, key: String) -> Result<String, String> {
    if count_body(&key) == 1 {
        return Err("not yet".to_owned());
    }
    Ok(format!("ran:{key}"))
}

/// Tells the test that the body of [`paused_local`] runs.
static PAUSED_BODY_STARTED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Lets the first body of [`paused_local`] end.
static PAUSED_BODY_RELEASE: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// A local activity with one attempt. Its first body waits until the test
/// paused its run. A second body ends at once, so a test that runs it
/// fails and does not hang.
#[activity(local = true, retry = RetryPolicy::fixed(1, Duration::ZERO))]
async fn paused_local(_ctx: &ActivityContext, key: String) -> Result<String, String> {
    if count_body(&key) == 1 {
        PAUSED_BODY_STARTED.notify_one();
        PAUSED_BODY_RELEASE.notified().await;
    }
    Ok(format!("ran:{key}"))
}

/// Runs [`paused_local`] for `key`, under a one second run timeout.
#[workflow(execution_timeout = "1s")]
async fn paused_flow(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    ctx.execute_local_activity(&paused_local_info(), key)
        .await
        .map_err(|e| e.to_string())
}

/// How long the first body of an outliving local activity runs, on the
/// real clock. It is longer than the one second run timeout of its flow,
/// and shorter than its own ten second attempt budget.
const OUTLIVE: Duration = Duration::from_millis(1_500);

/// Count one body of `key`. The first body tells `started`, then runs for
/// [`OUTLIVE`]. A later body ends at once, so a test that runs it fails and
/// does not hang.
async fn outlive_body(key: String, started: &tokio::sync::Notify) -> Result<String, String> {
    if count_body(&key) == 1 {
        started.notify_one();
        tokio::time::sleep(OUTLIVE).await;
    }
    Ok(format!("ran:{key}"))
}

/// Tells the test that the first body of [`outlive_paused_local`] runs.
static OUTLIVE_PAUSED_STARTED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// A local activity with one attempt. Its first body outlives the run
/// deadline of its decision, within its own attempt budget.
#[activity(local = true, start_to_close = "10s", retry = RetryPolicy::fixed(1, Duration::ZERO))]
async fn outlive_paused_local(_ctx: &ActivityContext, key: String) -> Result<String, String> {
    outlive_body(key, &OUTLIVE_PAUSED_STARTED).await
}

/// Runs [`outlive_paused_local`] for `key`, under a one second run timeout.
#[workflow(execution_timeout = "1s")]
async fn outlive_paused_flow(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    ctx.execute_local_activity(&outlive_paused_local_info(), key)
        .await
        .map_err(|e| e.to_string())
}

/// Tells the test that the first body of [`outlive_late_local`] runs.
static OUTLIVE_LATE_STARTED: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// The twin of [`outlive_paused_local`] for a run with no pause.
#[activity(local = true, start_to_close = "10s", retry = RetryPolicy::fixed(1, Duration::ZERO))]
async fn outlive_late_local(_ctx: &ActivityContext, key: String) -> Result<String, String> {
    outlive_body(key, &OUTLIVE_LATE_STARTED).await
}

/// Runs [`outlive_late_local`] for `key`, under a one second run timeout.
#[workflow(execution_timeout = "1s")]
async fn outlive_late_flow(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    ctx.execute_local_activity(&outlive_late_local_info(), key)
        .await
        .map_err(|e| e.to_string())
}

/// Runs [`once_local`] for `key`.
#[workflow]
async fn once_flow(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    ctx.execute_local_activity(&once_local_info(), key)
        .await
        .map_err(|e| e.to_string())
}

/// Runs [`flaky_local`] for `key`.
#[workflow]
async fn flaky_flow(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    ctx.execute_local_activity(&flaky_local_info(), key)
        .await
        .map_err(|e| e.to_string())
}

/// Runs [`once_local`] for `key`, then for `key` with a `:next` suffix.
#[workflow]
async fn two_once_flow(ctx: &WorkflowContext, key: String) -> Result<String, String> {
    let _: String = ctx
        .execute_local_activity(&once_local_info(), key.clone())
        .await
        .map_err(|e| e.to_string())?;
    ctx.execute_local_activity(&once_local_info(), format!("{key}:next"))
        .await
        .map_err(|e| e.to_string())
}

/// Register the workflow types of this suite on `rt`.
fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&once_flow_info());
    rt.register_workflow(&two_once_flow_info());
    rt.register_workflow(&flaky_flow_info());
    rt.register_workflow(&paused_flow_info());
    rt.register_workflow(&outlive_paused_flow_info());
    rt.register_workflow(&outlive_late_flow_info());
}

/// The driver of the file `path`. It serves only `default`.
fn driver_at(path: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// A serving process with no file of its own. Only it registers the local
/// activities.
fn decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt.register_activity(&once_local_info());
    rt.register_activity(&flaky_local_info());
    rt.register_activity(&paused_local_info());
    rt.register_activity(&outlive_paused_local_info());
    rt.register_activity(&outlive_late_local_info());
    rt.set_worker_id("decider");
    rt
}

/// Start `workflow` on the `far` queue with `key`.
fn start_far(rt: &mut SqliteRuntime, workflow: &str, key: &str) -> ExecutionId {
    rt.start_workflow_with_options(workflow, json!(key), StartOptions::new().queue(FAR))
        .unwrap()
        .exec_id
}

/// Drive `exec` until it waits for a decision, and take that decision.
async fn published(rt: &mut SqliteRuntime, exec: ExecutionId) -> RemoteDecision {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let mut decisions = rt.take_remote_decisions();
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    decisions.remove(0)
}

/// Publish the first decision of `exec` and decide it on `far`. The batch
/// schedules the local activity, and no body runs: the driver commits the
/// batch under the caps first.
async fn scheduling(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    exec: ExecutionId,
) -> RemoteVerdict {
    let decision = published(rt, exec).await;
    let verdict = far.decide_remote(&decision).await;
    assert!(!verdict.cycle.ran_a_local_body(), "{verdict:?}");
    verdict
}

/// Settle the scheduling decision of `exec`, then decide the next decision
/// on `far`. That decision admits the body, and the body runs there. The
/// verdict carries its attempts.
async fn decided(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    exec: ExecutionId,
) -> (RemoteDecision, RemoteVerdict) {
    let verdict = scheduling(rt, far, exec).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let decision = published(rt, exec).await;
    assert!(decision.admitted_local.is_some(), "{decision:?}");
    let verdict = far.decide_remote(&decision).await;
    assert!(verdict.cycle.ran_a_local_body(), "{verdict:?}");
    (decision, verdict)
}

/// Make each insert of an event of type `kind` into the file `path` fail,
/// until [`heal`] drops the trigger.
fn fail_inserts_of(path: &Path, kind: &str) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER transient_fault BEFORE INSERT ON harvest_events \
             WHEN json_extract(NEW.event_json, '$.type') = '{kind}' \
             BEGIN SELECT RAISE(ABORT, 'transient fault'); END;"
        ))
        .unwrap();
}

/// End the failure of [`fail_inserts_of`].
fn heal(path: &Path) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch("DROP TRIGGER transient_fault;")
        .unwrap();
}

/// The count of the events of type `kind` that `exec` stores.
fn stored_of(rt: &SqliteRuntime, exec: ExecutionId, kind: &str) -> usize {
    rt.load_history(exec)
        .unwrap()
        .iter()
        .filter(|event| event.type_name() == kind)
        .count()
}

/// Assert that the drive of `exec` publishes no fresh decision: the
/// decision of the kept verdict still waits.
async fn publishes_nothing(rt: &mut SqliteRuntime, exec: ExecutionId) {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    assert!(
        rt.take_remote_decisions().is_empty(),
        "a kept verdict blocks a fresh decision"
    );
    assert_eq!(rt.remote_decisions_running().unwrap().len(), 1);
}

/// Decide each published decision of `exec` on `far`, until the run ends.
async fn decide_to_the_end(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    exec: ExecutionId,
) -> RunState {
    for _ in 0..16 {
        let state = rt.run_until_blocked(exec).await.unwrap();
        if !matches!(state, RunState::WaitingDelivery) {
            return state;
        }
        for decision in rt.take_remote_decisions() {
            let verdict = far.decide_remote(&decision).await;
            assert!(rt.apply_remote_decision(verdict).await.unwrap());
        }
    }
    panic!("the run did not end");
}

/// End `exec`, then check that `key` ran its body `runs` times, that one
/// local result is stored and that the history replays.
async fn ends_once(
    rt: &mut SqliteRuntime,
    far: &mut SqliteRuntime,
    exec: ExecutionId,
    (key, runs): (&str, u32),
    workflow: WorkflowInfo,
) {
    let state = decide_to_the_end(rt, far, exec).await;
    let expected = json!(format!("ran:{key}"));
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &expected),
        "{state:?}"
    );
    assert_eq!(bodies(key), runs, "no body runs again");
    assert_eq!(stored_of(rt, exec, "LocalActivityCompleted"), 1);
    let history = rt.load_history(exec).unwrap();
    assert_replays(workflow.name, workflow.handler, history).await;
}

// The commit of the batch fails. Nothing of the verdict is stored, and the
// decision keeps waiting. The same verdict settles once the fault ends. The
// batch commits before any body runs, so no body ran in the fault.
#[tokio::test]
async fn a_failed_batch_commit_keeps_the_verdict() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("batch.db");
    let mut rt = driver_at(&path);
    let mut far = decider();
    let key = "batch";
    let exec = start_far(&mut rt, "once_flow", key);
    let verdict = scheduling(&mut rt, &mut far, exec).await;
    assert_eq!(bodies(key), 0);

    fail_inserts_of(&path, "LocalActivityScheduled");
    let error = rt.apply_remote_decision(verdict.clone()).await.unwrap_err();
    assert!(error.to_string().contains("transient fault"), "{error}");
    assert_eq!(stored_of(&rt, exec, "LocalActivityScheduled"), 0);
    assert!(rt.remote_decision_waits(&verdict.decision_id));
    publishes_nothing(&mut rt, exec).await;

    heal(&path);
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(bodies(key), 0, "the next decision runs the body");
    ends_once(&mut rt, &mut far, exec, (key, 1), once_flow_info()).await;
}

// The batch commits, and the commit of the attempt fails. The retry
// appends only the attempt, after the batch that is already stored.
#[tokio::test]
async fn a_failed_attempt_commit_keeps_the_verdict() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("attempt.db");
    let mut rt = driver_at(&path);
    let mut far = decider();
    let key = "attempt";
    let exec = start_far(&mut rt, "once_flow", key);
    let (_, verdict) = decided(&mut rt, &mut far, exec).await;

    fail_inserts_of(&path, "LocalActivityCompleted");
    assert!(rt.apply_remote_decision(verdict.clone()).await.is_err());
    assert_eq!(stored_of(&rt, exec, "LocalActivityScheduled"), 1);
    assert_eq!(stored_of(&rt, exec, "LocalActivityCompleted"), 0);
    publishes_nothing(&mut rt, exec).await;

    heal(&path);
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(stored_of(&rt, exec, "LocalActivityScheduled"), 1);
    ends_once(&mut rt, &mut far, exec, (key, 1), once_flow_info()).await;
}

// The first attempt fails and the second passes, in one verdict. A decider
// of an older build sends such a verdict. The failed attempt commits, then
// the commit of the second fails. The retry appends only the second attempt.
#[tokio::test]
async fn a_retry_appends_only_the_attempts_that_are_not_stored() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("flaky.db");
    let mut rt = driver_at(&path);
    let mut far = decider();
    let key = "flaky";
    let exec = start_far(&mut rt, "flaky_flow", key);
    let (_, mut verdict) = decided(&mut rt, &mut far, exec).await;
    assert_eq!(bodies(key), 1, "a decision runs one attempt");
    with_older_second_attempt(&mut verdict, key);

    fail_inserts_of(&path, "LocalActivityCompleted");
    assert!(rt.apply_remote_decision(verdict.clone()).await.is_err());
    assert_eq!(stored_of(&rt, exec, "LocalActivityFailed"), 1);
    publishes_nothing(&mut rt, exec).await;

    heal(&path);
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(stored_of(&rt, exec, "LocalActivityFailed"), 1);
    ends_once(&mut rt, &mut far, exec, (key, 1), flaky_flow_info()).await;
}

/// Add a passed second attempt of `key` to the recorded local of `verdict`.
/// A decider of an older build runs it in the same decision.
fn with_older_second_attempt(verdict: &mut RemoteVerdict, key: &str) {
    let local = verdict.cycle.local.as_mut().unwrap();
    assert_eq!(local.attempts.len(), 1, "{local:?}");
    let mut second = local.attempts[0].clone();
    second.attempt = 2;
    second.result = Ok(json!(format!("ran:{key}")));
    local.attempts.push(second);
}

// The first attempt fails, and its verdict settles. The retry runs in the
// next decision, under a fresh admission. The commit of its result fails,
// and the retry of that settle appends only the second attempt.
#[tokio::test]
async fn a_retry_in_the_next_decision_keeps_its_verdict() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("next.db");
    let mut rt = driver_at(&path);
    let mut far = decider();
    let key = "next";
    let exec = start_far(&mut rt, "flaky_flow", key);
    let (_, verdict) = decided(&mut rt, &mut far, exec).await;
    assert_eq!(bodies(key), 1, "a decision runs one attempt");
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(stored_of(&rt, exec, "LocalActivityFailed"), 1);

    let decision = published(&mut rt, exec).await;
    assert!(decision.admitted_local.is_some(), "{decision:?}");
    let verdict = far.decide_remote(&decision).await;
    assert!(verdict.cycle.ran_a_local_body(), "{verdict:?}");
    assert_eq!(bodies(key), 2, "the next decision runs the retry");

    fail_inserts_of(&path, "LocalActivityCompleted");
    assert!(rt.apply_remote_decision(verdict.clone()).await.is_err());
    assert_eq!(stored_of(&rt, exec, "LocalActivityFailed"), 1);
    publishes_nothing(&mut rt, exec).await;

    heal(&path);
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(stored_of(&rt, exec, "LocalActivityFailed"), 1);
    ends_once(&mut rt, &mut far, exec, (key, 2), flaky_flow_info()).await;
}

// A fault that never ends keeps the verdict, and each try fails again. The
// run does not advance, as an inline cycle with the same fault does not. An
// operator close ends that state: the decision no longer waits.
#[tokio::test]
async fn a_lasting_fault_waits_until_the_run_closes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lasting.db");
    let mut rt = driver_at(&path);
    let mut far = decider();
    let exec = start_far(&mut rt, "once_flow", "lasting");
    let verdict = scheduling(&mut rt, &mut far, exec).await;

    fail_inserts_of(&path, "LocalActivityScheduled");
    for _ in 0..3 {
        assert!(rt.apply_remote_decision(verdict.clone()).await.is_err());
        assert!(rt.remote_decision_waits(&verdict.decision_id));
    }
    heal(&path);
    rt.terminate(exec, "operator").unwrap();
    assert!(!rt.apply_remote_decision(verdict.clone()).await.unwrap());
    assert!(!rt.remote_decision_waits(&verdict.decision_id));
    assert_eq!(
        rt.remote_decisions_running().unwrap(),
        [] as [autumn_harvest_sqlite::RemoteRunning; 0]
    );
}

// The driver restarts after the body ran and before the settle. The new
// driver makes a fresh decision of the same tail. The market keeps the
// row of the posted verdict and publishes no fresh decision. The driver
// adopts the decision of the row in place of its own. The verdict then
// settles, and the body never runs again.
#[tokio::test]
async fn a_restarted_driver_adopts_the_decision_of_a_posted_verdict() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restart.db");
    let mut far = decider();
    let key = "restart";
    let (exec, decision, verdict) = {
        let mut rt = driver_at(&path);
        let exec = start_far(&mut rt, "once_flow", key);
        let (decision, verdict) = decided(&mut rt, &mut far, exec).await;
        (exec, decision, verdict)
    };

    let mut rt = driver_at(&path);
    let fresh = published(&mut rt, exec).await;
    assert_eq!(fresh.tail_seq, decision.tail_seq, "the same tail");
    assert_ne!(fresh.decision_id, decision.decision_id);
    assert!(
        !rt.adopt_remote_decision(decision.clone(), None).unwrap(),
        "a published decision of the run is never replaced"
    );
    assert!(
        rt.adopt_remote_decision(decision, Some(&fresh.decision_id))
            .unwrap()
    );
    assert!(!rt.remote_decision_waits(&fresh.decision_id));
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    ends_once(&mut rt, &mut far, exec, (key, 1), once_flow_info()).await;
}

// A verdict of a paused run waits for the resume. The driver keeps its
// decision, so the market keeps its row. A restart in the pause loses
// nothing: the new driver adopts the decision and settles the verdict
// after the resume.
#[tokio::test]
async fn a_verdict_held_over_a_pause_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("held.db");
    let mut far = decider();
    let key = "held";
    let (exec, decision, verdict) = {
        let mut rt = driver_at(&path);
        let exec = start_far(&mut rt, "once_flow", key);
        let (decision, verdict) = decided(&mut rt, &mut far, exec).await;
        rt.pause_workflow(exec, None, "oncall").unwrap();
        assert!(!rt.apply_remote_decision(verdict.clone()).await.unwrap());
        assert!(
            rt.remote_decision_waits(&verdict.decision_id),
            "a held verdict keeps its decision"
        );
        (exec, decision, verdict)
    };

    let mut rt = driver_at(&path);
    assert!(rt.adopt_remote_decision(decision, None).unwrap());
    assert!(!rt.apply_remote_decision(verdict.clone()).await.unwrap());
    rt.resume_workflow(exec, "oncall").unwrap();
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    ends_once(&mut rt, &mut far, exec, (key, 1), once_flow_info()).await;
}

// The run is paused while its admitted local body runs on the decider. The
// run deadline of the decision passes in the pause, and the resume moves
// that deadline. The decider keeps the attempt, so the verdict waits for
// the resume. The settle then reads the moved deadline and commits the
// attempt. The body runs once, although the activity has one attempt.
#[tokio::test]
async fn a_local_attempt_that_ends_in_a_pause_past_the_run_deadline_is_kept() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("paused_local.db");
    let mut rt = driver_at(&path);
    let clock = TestClock::install(&mut rt, T0);
    let mut far = decider();
    clock.share(&mut far);
    let key = "paused_local";
    let exec = start_far(&mut rt, "paused_flow", key);
    let verdict = scheduling(&mut rt, &mut far, exec).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let decision = published(&mut rt, exec).await;
    assert!(decision.admitted_local.is_some(), "{decision:?}");
    let deadline = decision.attempt_deadline().expect("the run deadline");

    let (verdict, ()) = tokio::join!(far.decide_remote(&decision), async {
        PAUSED_BODY_STARTED.notified().await;
        rt.pause_workflow(exec, None, "oncall").unwrap();
        clock.advance(deadline.saturating_sub(clock.now()).saturating_add(1_000));
        PAUSED_BODY_RELEASE.notify_one();
    });
    assert_eq!(bodies(key), 1);
    assert!(clock.now() > deadline, "the frozen run deadline passed");
    assert!(
        verdict.cycle.ran_a_local_body(),
        "the decider keeps the attempt that ran: {:?}",
        verdict.cycle.local
    );
    assert!(
        verdict
            .cycle
            .local
            .as_ref()
            .is_some_and(|local| local.attempts.iter().all(|attempt| !attempt.deadline_cut)),
        "a body that ends by itself is no cut: {:?}",
        verdict.cycle.local
    );
    assert!(!rt.apply_remote_decision(verdict.clone()).await.unwrap());
    assert!(
        rt.remote_decision_waits(&verdict.decision_id),
        "a held verdict keeps its decision"
    );
    rt.resume_workflow(exec, "oncall").unwrap();
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    ends_once(&mut rt, &mut far, exec, (key, 1), paused_flow_info()).await;
}

// The run is paused while its first local attempt fails on the decider.
// The settle holds the verdict until the resume, so no decision runs the
// retry in the pause. The resume settles the failed attempt, and the next
// decision runs the retry. The Postgres twin is
// `pause_tests::a_pause_in_a_failed_local_attempt_holds_the_retry`.
#[tokio::test]
async fn a_pause_in_a_failed_local_attempt_holds_the_retry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("paused_retry.db");
    let mut rt = driver_at(&path);
    let mut far = decider();
    let key = "paused_retry";
    let exec = start_far(&mut rt, "flaky_flow", key);
    let (_, verdict) = decided(&mut rt, &mut far, exec).await;
    assert_eq!(bodies(key), 1, "a decision runs one attempt");

    rt.pause_workflow(exec, None, "oncall").unwrap();
    assert!(!rt.apply_remote_decision(verdict.clone()).await.unwrap());
    assert!(
        rt.remote_decision_waits(&verdict.decision_id),
        "a held verdict keeps its decision"
    );
    rt.run_until_blocked(exec).await.unwrap();
    assert!(
        rt.take_remote_decisions().is_empty(),
        "a paused run publishes no decision"
    );
    assert_eq!(bodies(key), 1, "no attempt runs in the pause");

    rt.resume_workflow(exec, "oncall").unwrap();
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(stored_of(&rt, exec, "LocalActivityFailed"), 1);
    ends_once(&mut rt, &mut far, exec, (key, 2), flaky_flow_info()).await;
}

// The run is paused while its first local body runs on the decider, and
// the body completes. The settle holds the verdict until the resume, so no
// decision runs the next local activity in the pause. The Postgres twin is
// `pause_tests::a_pause_in_a_local_attempt_holds_the_next_local_activity`.
#[tokio::test]
async fn a_pause_in_a_local_attempt_holds_the_next_local_activity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("paused_next.db");
    let mut rt = driver_at(&path);
    let mut far = decider();
    let key = "paused_next";
    let next = format!("{key}:next");
    let exec = start_far(&mut rt, "two_once_flow", key);
    let (_, verdict) = decided(&mut rt, &mut far, exec).await;
    assert_eq!(bodies(key), 1);

    rt.pause_workflow(exec, None, "oncall").unwrap();
    assert!(!rt.apply_remote_decision(verdict.clone()).await.unwrap());
    rt.run_until_blocked(exec).await.unwrap();
    assert!(
        rt.take_remote_decisions().is_empty(),
        "a paused run publishes no decision"
    );
    assert_eq!(bodies(&next), 0, "no next body runs in the pause");
    assert_eq!(stored_of(&rt, exec, "LocalActivityScheduled"), 1);

    rt.resume_workflow(exec, "oncall").unwrap();
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let state = decide_to_the_end(&mut rt, &mut far, exec).await;
    let expected = json!(format!("ran:{next}"));
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &expected),
        "{state:?}"
    );
    assert_eq!([bodies(key), bodies(&next)], [1, 1], "each body runs once");
    assert_eq!(stored_of(&rt, exec, "LocalActivityCompleted"), 2);
    let history = rt.load_history(exec).unwrap();
    let workflow = two_once_flow_info();
    assert_replays(workflow.name, workflow.handler, history).await;
}

// The run is paused while its admitted local body runs on the decider. The
// body outlives the run deadline that the decision froze, within its own
// attempt budget. The decider cannot see the pause, so that frozen deadline
// does not bound the body: the body ends by itself. The resume moves the run
// deadline, and the settle commits the result under the moved deadline. No
// premature failure lands, and the body runs once. A Postgres worker bounds
// a local body by its own budget too, see
// `pause_tests::a_local_attempt_in_a_pause_past_the_run_deadline_is_kept`.
#[tokio::test]
async fn a_local_body_that_outlives_the_frozen_deadline_in_a_pause_completes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("outlive_paused.db");
    let mut rt = driver_at(&path);
    let clock = TestClock::install(&mut rt, T0);
    let mut far = decider();
    clock.share(&mut far);
    let key = "outlive_paused";
    let exec = start_far(&mut rt, "outlive_paused_flow", key);
    let verdict = scheduling(&mut rt, &mut far, exec).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let decision = published(&mut rt, exec).await;
    assert!(decision.admitted_local.is_some(), "{decision:?}");
    let deadline = decision.attempt_deadline().expect("the run deadline");

    let (verdict, ()) = tokio::join!(far.decide_remote(&decision), async {
        OUTLIVE_PAUSED_STARTED.notified().await;
        rt.pause_workflow(exec, None, "oncall").unwrap();
        clock.advance(deadline.saturating_sub(clock.now()).saturating_add(1_000));
    });
    assert_eq!(bodies(key), 1);
    let local = verdict.cycle.local.as_ref().expect("the local activity");
    let expected = Ok(json!(format!("ran:{key}")));
    assert!(
        matches!(
            local.attempts.as_slice(),
            [done] if done.result == expected && !done.deadline_cut
        ),
        "the body runs on its own attempt budget: {local:?}"
    );
    assert!(!rt.apply_remote_decision(verdict.clone()).await.unwrap());
    assert!(
        rt.remote_decision_waits(&verdict.decision_id),
        "a held verdict keeps its decision"
    );
    rt.resume_workflow(exec, "oncall").unwrap();
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    assert_eq!(
        stored_of(&rt, exec, "LocalActivityFailed"),
        0,
        "a deadline that moved records no failure"
    );
    ends_once(
        &mut rt,
        &mut far,
        exec,
        (key, 1),
        outlive_paused_flow_info(),
    )
    .await;
}

// The twin of the test above with no pause. The body outlives the run
// deadline and ends by itself. That deadline is still in force at the
// settle, so the driver ends the run `TIMED_OUT`, and no result of the
// attempt lands.
#[tokio::test]
async fn a_local_body_past_the_run_deadline_with_no_pause_ends_timed_out() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("outlive_late.db");
    let mut rt = driver_at(&path);
    let clock = TestClock::install(&mut rt, T0);
    let mut far = decider();
    clock.share(&mut far);
    let key = "outlive_late";
    let exec = start_far(&mut rt, "outlive_late_flow", key);
    let verdict = scheduling(&mut rt, &mut far, exec).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let decision = published(&mut rt, exec).await;
    assert!(decision.admitted_local.is_some(), "{decision:?}");
    let deadline = decision.attempt_deadline().expect("the run deadline");

    let (verdict, ()) = tokio::join!(far.decide_remote(&decision), async {
        OUTLIVE_LATE_STARTED.notified().await;
        clock.advance(deadline.saturating_sub(clock.now()).saturating_add(1_000));
    });
    assert_eq!(bodies(key), 1);
    let local = verdict.cycle.local.as_ref().expect("the local activity");
    let ended = Ok(json!(format!("ran:{key}")));
    assert!(
        matches!(local.attempts.as_slice(), [done] if done.result == ended),
        "the body ends by itself past the run deadline: {local:?}"
    );
    rt.apply_remote_decision(verdict).await.unwrap();
    let state = rt.run_until_blocked(exec).await.unwrap();
    let expected = autumn_harvest::HarvestError::Timeout {
        timeout_type: autumn_harvest::TimeoutType::WorkflowExecution,
        task_name: "outlive_late_flow".to_owned(),
    }
    .to_string();
    assert!(
        matches!(state, RunState::TimedOut(ref error) if error == &expected),
        "expected the timeout {expected:?}, got {state:?}"
    );
    assert_eq!(stored_of(&rt, exec, "LocalActivityCompleted"), 0);
    assert_eq!(stored_of(&rt, exec, "LocalActivityFailed"), 0);
    assert_eq!(bodies(key), 1, "no body runs again");
    let history = rt.load_history(exec).unwrap();
    assert_replays(
        "outlive_late_flow",
        outlive_late_flow_info().handler,
        history,
    )
    .await;
}

// A decision of an older tail is not adopted: the run moved past it, and
// its row goes. A closed run adopts nothing either.
#[tokio::test]
async fn a_stale_or_closed_decision_is_not_adopted() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stale.db");
    let mut rt = driver_at(&path);
    let mut far = decider();
    let key = "stale";
    let exec = start_far(&mut rt, "once_flow", key);
    let (decision, verdict) = decided(&mut rt, &mut far, exec).await;
    assert!(rt.apply_remote_decision(verdict).await.unwrap());

    let fresh = published(&mut rt, exec).await;
    assert_ne!(fresh.tail_seq, decision.tail_seq);
    assert!(
        !rt.adopt_remote_decision(decision, Some(&fresh.decision_id))
            .unwrap(),
        "a decision of an older tail replaces nothing"
    );
    assert!(rt.remote_decision_waits(&fresh.decision_id));
    rt.terminate(exec, "operator").unwrap();
    assert!(!rt.adopt_remote_decision(fresh, None).unwrap());
}
