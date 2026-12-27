//! A queue hold and the remote decisions of the task market.
//!
//! A Postgres claim takes no workflow task of a held queue. Here the market
//! does not read the holds of a file. So the sync withdraws each pending
//! decision row of a held queue, and the driver refuses the admission of a
//! claim of a held queue. A claim of a decision that carries an admitted
//! local body waits for that admission, so no body runs in the hold.
//!
//! Postgres twin: `a_queue_pause_holds_the_workflow_tasks_of_the_queue` in
//! `queue_pause_tests.rs` of the core crate.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RunState, StartOptions};
use serde_json::json;

use super::*;

/// The file of the rows of this suite.
const KEY: &str = "hold-0";

/// The queue that only the deciders of this suite serve.
const REMOTE: &str = "remote";

/// An unkeyed type with no activity.
#[workflow]
async fn hold_plain(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// A keyed type with no activity.
#[workflow(concurrency(key = "input.doc", limit = 1))]
async fn hold_keyed(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// The count of the bodies of [`hold_body`] that ran.
static HOLD_BODIES: AtomicU32 = AtomicU32::new(0);

/// A local activity that only the deciders register.
#[activity(local = true)]
async fn hold_body(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    HOLD_BODIES.fetch_add(1, Ordering::SeqCst);
    Ok(n * 3)
}

/// An unkeyed type that runs [`hold_body`] as a local activity.
#[workflow]
async fn hold_local(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_local_activity(&hold_body_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// The count of the bodies of [`older_body`] that ran.
static OLDER_BODIES: AtomicU32 = AtomicU32::new(0);

/// A local activity with one attempt that only the deciders register.
#[activity(local = true, retry = autumn_harvest::policy::RetryPolicy::fixed(1, std::time::Duration::ZERO))]
async fn older_body(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    OLDER_BODIES.fetch_add(1, Ordering::SeqCst);
    Ok(n * 3)
}

/// An unkeyed type that runs [`older_body`] as a local activity.
#[workflow]
async fn hold_older(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_local_activity(&older_body_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// A driver that the test and the driver task share.
type Shared = Arc<tokio::sync::Mutex<SqliteRuntime>>;

/// A market on a fresh control database in `dir` that serves `remote`.
async fn ready_market(dir: &Path) -> Market {
    let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
        url: Some(format!("sqlite://{}", dir.join("control.db").display())),
        ..autumn_web::config::DatabaseConfig::default()
    })
    .unwrap()
    .unwrap();
    let config = autumn_harvest::builder::WorkerConfig {
        queues: vec![REMOTE.to_owned()],
        ..autumn_harvest::builder::WorkerConfig::default()
    };
    let market = Market::new(pool, &config);
    market.ready().await.unwrap();
    market
}

/// Register each type of this suite on `rt`.
fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&hold_plain_info());
    rt.register_workflow(&hold_keyed_info());
    rt.register_workflow(&hold_local_info());
    rt.register_workflow(&hold_older_info());
}

/// The driver of the file `path`. It sends the runs of `remote` to the
/// market.
fn file_driver(path: &Path) -> Shared {
    let mut rt = SqliteRuntime::open(path).unwrap();
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    Arc::new(tokio::sync::Mutex::new(rt))
}

/// A decider in memory. Only it registers the local activity.
fn decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
    rt.register_activity(&hold_body_info());
    rt.register_activity(&older_body_info());
    rt.set_worker_id("w-1");
    rt
}

/// Run each command of the driver `rt` on its own task, as the driver loop
/// does.
fn drive(rt: Shared) -> mpsc::Sender<Command> {
    let (sender, mut commands) = mpsc::channel::<Command>(16);
    tokio::spawn(async move {
        while let Some(command) = commands.recv().await {
            match command {
                Command::Run(job) => job(&mut *rt.lock().await),
                Command::ApplyRemoteDecision { verdict, reply } => {
                    let mut guard = rt.lock().await;
                    let applied = super::super::driver::apply_decision(&mut guard, verdict).await;
                    drop(guard);
                    let _ = reply.send(applied);
                }
                _ => {}
            }
        }
    });
    sender
}

/// One pass of the driver `sender` with the fresh `decisions`.
async fn pass_with(market: &Market, sender: &mpsc::Sender<Command>, decisions: &[RemoteDecision]) {
    let (reply, answer) = oneshot::channel();
    let job: Box<dyn FnOnce(&mut SqliteRuntime) + Send> = Box::new(move |rt| {
        let _ = reply.send(rt.remote_decisions_running().unwrap());
    });
    sender.send(Command::Run(job)).await.unwrap();
    let running = answer.await.unwrap();
    let fresh = Fresh {
        tasks: &[],
        decisions,
    };
    market
        .sync(KEY, fresh, &running, &sender.downgrade())
        .await
        .unwrap();
}

/// One pass of the driver `sender` with no fresh decision.
async fn pass(market: &Market, sender: &mpsc::Sender<Command>) {
    pass_with(market, sender, &[]).await;
}

/// Start a run of `workflow` with `input` on the `remote` queue.
async fn start(rt: &Shared, workflow: &str, input: Value) -> ExecutionId {
    rt.lock()
        .await
        .start_workflow_with_options(workflow, input, StartOptions::new().queue(REMOTE))
        .unwrap()
        .exec_id
}

/// Drive `exec` until it blocks, and take each decision that waits for its
/// publish.
async fn drive_and_take(rt: &Shared, exec: ExecutionId) -> (RunState, Vec<RemoteDecision>) {
    let mut guard = rt.lock().await;
    let state = guard.run_until_blocked(exec).await.unwrap();
    let decisions = guard.take_remote_decisions();
    drop(guard);
    (state, decisions)
}

/// The one decision that a drive of `exec` publishes.
async fn one_decision(rt: &Shared, exec: ExecutionId) -> RemoteDecision {
    let (state, mut decisions) = drive_and_take(rt, exec).await;
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    let decision = decisions.remove(0);
    assert_eq!(decision.exec_id, exec);
    decision
}

/// Hold the `remote` queue of the driver `rt`.
async fn hold(rt: &Shared) {
    rt.lock()
        .await
        .pause_queue(REMOTE, "decider outage", "oncall")
        .unwrap();
}

/// Release the hold of the `remote` queue of the driver `rt`.
async fn release(rt: &Shared) {
    rt.lock().await.resume_queue(REMOTE, "oncall").unwrap();
}

/// Assert that a drive of the held run `exec` publishes nothing.
async fn assert_held(rt: &Shared, exec: ExecutionId) {
    let (state, decisions) = drive_and_take(rt, exec).await;
    assert!(
        matches!(&state, RunState::QueueHeld(queue) if queue == REMOTE),
        "{state:?}"
    );
    assert!(
        decisions.is_empty(),
        "a held run publishes nothing: {decisions:?}"
    );
}

/// The row of `decision`, if any.
async fn row_of(market: &Market, decision: &RemoteDecision) -> Option<Row> {
    market
        .rows_of(KEY)
        .await
        .unwrap()
        .into_iter()
        .find(|row| row.task_id == decision.decision_id)
}

/// Whether the row of `decision` holds an admission.
async fn admitted(market: &Market, decision: &RemoteDecision) -> bool {
    row_of(market, decision)
        .await
        .is_some_and(|row| row.admission.is_some())
}

/// Claim the oldest decision of `name`, if any.
async fn try_claim(market: &Market, name: &str) -> Option<DecisionClaim> {
    market
        .claim_decision(&[name.to_owned()], "w-1")
        .await
        .unwrap()
}

/// Claim the oldest decision of `name`.
async fn claim(market: &Market, name: &str) -> DecisionClaim {
    try_claim(market, name).await.expect("a pending decision")
}

/// Decide `claim`, post its verdict and settle it with one pass.
async fn decide_and_settle(market: &Market, sender: &mpsc::Sender<Command>, claim: &DecisionClaim) {
    let verdict = decider().decide_remote(&claim.decision).await;
    assert!(market.post_verdict(claim, &verdict).await.unwrap());
    pass(market, sender).await;
}

/// Publish, claim, admit and decide each decision of `exec`, until the run
/// ends.
async fn decide_to_the_end(
    market: &Market,
    sender: &mpsc::Sender<Command>,
    rt: &Shared,
    exec: ExecutionId,
) -> RunState {
    for _ in 0..8 {
        let (state, decisions) = drive_and_take(rt, exec).await;
        if !matches!(state, RunState::WaitingDelivery) {
            return state;
        }
        pass_with(market, sender, &decisions).await;
        for decision in &decisions {
            let claimed = claim(market, &decision.workflow_name).await;
            pass(market, sender).await;
            decide_and_settle(market, sender, &claimed).await;
        }
    }
    panic!("the run did not end");
}

/// A decision that the market published before a queue hold is not
/// claimed in the hold. The next sync withdraws its pending row, and the
/// held run publishes nothing. After the release, the run publishes again
/// and a decider claims it. Twin:
/// `a_queue_pause_holds_the_workflow_tasks_of_the_queue`.
#[tokio::test]
async fn a_decision_published_before_a_hold_is_not_claimed_in_the_hold() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pending.db");
    let market = ready_market(dir.path()).await;
    let rt = file_driver(&path);
    let sender = drive(Arc::clone(&rt));
    let exec = start(&rt, "hold_plain", json!({ "n": 1 })).await;
    let first = one_decision(&rt, exec).await;
    pass_with(&market, &sender, std::slice::from_ref(&first)).await;
    assert!(
        row_of(&market, &first)
            .await
            .is_some_and(|row| row.state == "PENDING"),
        "the row waits for a claim"
    );

    hold(&rt).await;
    pass(&market, &sender).await;
    assert!(
        row_of(&market, &first).await.is_none(),
        "the sync withdraws the pending row of a held queue"
    );
    assert!(
        try_claim(&market, "hold_plain").await.is_none(),
        "no decider claims a decision of a held queue"
    );
    assert_held(&rt, exec).await;

    release(&rt).await;
    let again = one_decision(&rt, exec).await;
    pass_with(&market, &sender, std::slice::from_ref(&again)).await;
    let claimed = claim(&market, "hold_plain").await;
    assert_eq!(claimed.decision.decision_id, again.decision_id);
    decide_and_settle(&market, &sender, &claimed).await;
    let (state, _) = drive_and_take(&rt, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!({ "n": 1 })),
        "{state:?}"
    );
}

/// A decider claims a keyed decision, and then an operator holds its
/// queue. The driver refuses the admission of the claim, so the market
/// deletes its row and the claimant decides nothing. After the release,
/// the run publishes again, and the driver admits its claim. Twin:
/// `a_queue_pause_holds_the_workflow_tasks_of_the_queue`.
#[tokio::test]
async fn a_hold_refuses_the_admission_of_a_claimed_keyed_decision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("keyed.db");
    let market = ready_market(dir.path()).await;
    let rt = file_driver(&path);
    let sender = drive(Arc::clone(&rt));
    let exec = start(&rt, "hold_keyed", json!({ "doc": "k" })).await;
    let first = one_decision(&rt, exec).await;
    assert!(first.slot_admission, "{first:?}");
    pass_with(&market, &sender, std::slice::from_ref(&first)).await;
    let claimed = claim(&market, "hold_keyed").await;
    assert!(!admitted(&market, &first).await, "the claim waits");

    hold(&rt).await;
    pass(&market, &sender).await;
    assert!(
        row_of(&market, &first).await.is_none(),
        "the driver refuses the admission in the hold"
    );
    assert_eq!(
        market.admission_at(&claimed.fence()).await.unwrap(),
        None,
        "the claim is gone, so its claimant decides nothing"
    );
    assert_held(&rt, exec).await;

    release(&rt).await;
    let again = one_decision(&rt, exec).await;
    pass_with(&market, &sender, std::slice::from_ref(&again)).await;
    let retry = claim(&market, "hold_keyed").await;
    pass(&market, &sender).await;
    assert!(admitted(&market, &again).await, "the release admits it");
    decide_and_settle(&market, &sender, &retry).await;
    let (state, _) = drive_and_take(&rt, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!({ "doc": "k" })),
        "{state:?}"
    );
}

/// The decision of an unkeyed run that carries an admitted local body
/// waits for its admission. A hold placed after its claim grants no
/// admission, so no body runs in the hold. The claim goes back to
/// `PENDING` at the grace, and the next sync withdraws its row. After the
/// release, the run publishes again, and the body runs once. Twin:
/// `a_queue_pause_holds_the_workflow_tasks_of_the_queue`.
#[tokio::test]
async fn a_hold_runs_no_admitted_body_of_an_unkeyed_claim() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("body.db");
    let market = ready_market(dir.path()).await;
    let rt = file_driver(&path);
    let sender = drive(Arc::clone(&rt));
    let exec = start(&rt, "hold_local", json!(2)).await;
    let before = HOLD_BODIES.load(Ordering::SeqCst);

    // The first decision schedules the local activity and runs no body.
    let scheduling = one_decision(&rt, exec).await;
    assert!(scheduling.admitted_local.is_none(), "{scheduling:?}");
    pass_with(&market, &sender, std::slice::from_ref(&scheduling)).await;
    let first = claim(&market, "hold_local").await;
    decide_and_settle(&market, &sender, &first).await;

    let body = one_decision(&rt, exec).await;
    assert!(body.admitted_local.is_some(), "{body:?}");
    pass_with(&market, &sender, std::slice::from_ref(&body)).await;
    let claimed = claim(&market, "hold_local").await;
    assert!(
        !admitted(&market, &body).await,
        "a claim of a body waits for its admission"
    );

    hold(&rt).await;
    pass(&market, &sender).await;
    assert_eq!(
        market.admission_at(&claimed.fence()).await.unwrap(),
        Some(None),
        "the driver grants no admission in the hold"
    );
    assert!(
        market.unclaim(&claimed.fence()).await.unwrap(),
        "the claimant puts the claim back at the grace"
    );
    pass(&market, &sender).await;
    assert!(
        row_of(&market, &body).await.is_none(),
        "the sync withdraws the row of a held queue"
    );
    assert_held(&rt, exec).await;
    assert_eq!(HOLD_BODIES.load(Ordering::SeqCst), before, "no body ran");

    release(&rt).await;
    let again = one_decision(&rt, exec).await;
    assert_eq!(again.admitted_local, body.admitted_local);
    pass_with(&market, &sender, std::slice::from_ref(&again)).await;
    let retry = claim(&market, "hold_local").await;
    pass(&market, &sender).await;
    assert!(admitted(&market, &again).await, "the release admits it");
    decide_and_settle(&market, &sender, &retry).await;
    let state = decide_to_the_end(&market, &sender, &rt, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(6)),
        "{state:?}"
    );
    assert_eq!(
        HOLD_BODIES.load(Ordering::SeqCst),
        before + 1,
        "one body ran"
    );
}

/// A decider of an older build claims the decision of an unkeyed run that
/// carries an admitted local body. It reads no body admission, so it runs
/// the body at once. Then an operator holds the queue. The driver cannot
/// tell that claim from one that waits, so the sync keeps its row and its
/// decision, and grants no admission. The verdict then waits for the
/// release, as the verdict of a paused run waits, and the body runs once.
/// Twin:
/// `a_queue_pause_holds_the_workflow_tasks_of_the_queue`.
#[tokio::test]
async fn a_hold_keeps_the_body_claim_of_an_older_decider() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("older.db");
    let market = ready_market(dir.path()).await;
    let rt = file_driver(&path);
    let sender = drive(Arc::clone(&rt));
    let exec = start(&rt, "hold_older", json!(4)).await;

    let scheduling = one_decision(&rt, exec).await;
    pass_with(&market, &sender, std::slice::from_ref(&scheduling)).await;
    let first = claim(&market, "hold_older").await;
    decide_and_settle(&market, &sender, &first).await;

    let body = one_decision(&rt, exec).await;
    assert!(body.needs_admission(), "{body:?}");
    pass_with(&market, &sender, std::slice::from_ref(&body)).await;
    let claimed = claim(&market, "hold_older").await;
    let before = OLDER_BODIES.load(Ordering::SeqCst);
    let verdict = decider().decide_remote(&claimed.decision).await;
    assert!(verdict.cycle.ran_a_local_body(), "{verdict:?}");
    assert_eq!(OLDER_BODIES.load(Ordering::SeqCst), before + 1);

    hold(&rt).await;
    pass(&market, &sender).await;
    assert!(
        row_of(&market, &body)
            .await
            .is_some_and(|row| row.state == "RUNNING" && row.admission.is_none()),
        "the sync keeps the claim, and grants no admission in the hold"
    );
    assert!(
        market.post_verdict(&claimed, &verdict).await.unwrap(),
        "the claim of the older decider is current"
    );
    pass(&market, &sender).await;
    assert!(
        row_of(&market, &body).await.is_some(),
        "the verdict waits for the release"
    );

    release(&rt).await;
    pass(&market, &sender).await;
    assert!(
        row_of(&market, &body).await.is_none(),
        "the verdict settles after the release"
    );
    let state = decide_to_the_end(&market, &sender, &rt, exec).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!(12)),
        "{state:?}"
    );
    assert_eq!(
        OLDER_BODIES.load(Ordering::SeqCst),
        before + 1,
        "the body runs once"
    );
}
