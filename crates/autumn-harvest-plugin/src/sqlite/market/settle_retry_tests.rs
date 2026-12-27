//! The market keeps a posted verdict until its decision no longer waits.
//!
//! The decider runs the local activity that its decision admits, so its
//! verdict reports a body that ran. A settle that fails, a verdict of a paused run and a
//! restart of the driver must not lose that verdict. A fresh decision of
//! the same tail would run the body again.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RunState, StartOptions};
use serde_json::json;

use super::*;

/// The file of the rows of this suite.
const KEY: &str = "slot-0";

/// The count of the bodies of [`settle_body`] that ran, by input. Each
/// test starts its run with its own input.
static BODIES: Mutex<Option<HashMap<i64, u32>>> = Mutex::new(None);

/// The count of the bodies of [`settle_body`] that ran for `n`.
fn bodies(n: i64) -> u32 {
    let guard = BODIES.lock().unwrap();
    guard
        .as_ref()
        .and_then(|counts| counts.get(&n).copied())
        .unwrap_or(0)
}

/// A local activity that only the decider registers. It counts each body.
#[activity(local = true)]
async fn settle_body(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    *BODIES
        .lock()
        .unwrap()
        .get_or_insert_with(HashMap::new)
        .entry(n)
        .or_default() += 1;
    Ok(n + 1)
}

/// A child type that only the decider registers.
#[workflow]
async fn settle_child(_ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    Ok(n * 2)
}

/// Awaits a [`settle_child`] run.
#[workflow]
async fn settle_parent(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.spawn_child_workflow::<_, i64>(&settle_child_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Runs [`settle_body`] as a local activity.
#[workflow]
async fn settle_flow(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_local_activity(&settle_body_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// A market on a fresh control database in `dir` that serves `remote`.
async fn ready_market(dir: &Path) -> Market {
    let pool = autumn_web::db::create_pool(&autumn_web::config::DatabaseConfig {
        url: Some(format!("sqlite://{}", dir.join("control.db").display())),
        ..autumn_web::config::DatabaseConfig::default()
    })
    .unwrap()
    .unwrap();
    let config = autumn_harvest::builder::WorkerConfig {
        queues: vec!["remote".to_owned()],
        ..autumn_harvest::builder::WorkerConfig::default()
    };
    let market = Market::new(pool, &config);
    market.ready().await.unwrap();
    market
}

/// The driver of the file `path`. It sends the runs of `remote` to the
/// market.
fn file_driver(path: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&settle_flow_info());
    rt.register_workflow(&settle_parent_info());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// A decider in memory. Only it registers [`settle_body`] and
/// [`settle_child`].
fn decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&settle_flow_info());
    rt.register_workflow(&settle_parent_info());
    rt.register_workflow(&settle_child_info());
    rt.register_activity(&settle_body_info());
    rt.set_worker_id("w-1");
    rt
}

/// Run each command of the driver `rt` on its own task, as the driver loop
/// does.
fn drive(mut rt: SqliteRuntime) -> mpsc::Sender<Command> {
    let (sender, mut commands) = mpsc::channel::<Command>(16);
    tokio::spawn(async move {
        while let Some(command) = commands.recv().await {
            match command {
                Command::Run(job) => job(&mut rt),
                Command::ApplyRemoteDecision { verdict, reply } => {
                    let applied = super::super::driver::apply_decision(&mut rt, verdict).await;
                    let _ = reply.send(applied);
                }
                _ => {}
            }
        }
    });
    sender
}

/// Run `job` on the driver `sender`, and return its answer.
async fn on_driver<T: Send + 'static>(
    sender: &mpsc::Sender<Command>,
    job: impl FnOnce(&mut SqliteRuntime) -> T + Send + 'static,
) -> T {
    let (reply, answer) = oneshot::channel();
    let job: Box<dyn FnOnce(&mut SqliteRuntime) + Send> = Box::new(move |runtime| {
        let _ = reply.send(job(runtime));
    });
    sender.send(Command::Run(job)).await.unwrap();
    answer.await.unwrap()
}

/// One pass of the driver `sender` with the fresh `decisions`: the market
/// syncs them and the waiting work of the driver.
async fn pass_with(market: &Market, sender: &mpsc::Sender<Command>, decisions: &[RemoteDecision]) {
    // A pass reads the waiting work before the sync. A fresh decision
    // already waits, so it is part of that work.
    let running = on_driver(sender, |rt| rt.remote_decisions_running().unwrap()).await;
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

/// Drive the run `exec` on `rt` until it waits for its decision, and take
/// that decision.
async fn published(rt: &mut SqliteRuntime, exec: ExecutionId) -> RemoteDecision {
    let state = rt.run_until_blocked(exec).await.unwrap();
    assert!(matches!(state, RunState::WaitingDelivery), "{state:?}");
    let mut decisions = rt.take_remote_decisions();
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    decisions.remove(0)
}

/// The one row of [`KEY`], if any.
async fn row(market: &Market) -> Option<Row> {
    market.rows_of(KEY).await.unwrap().pop()
}

/// Start a run of [`settle_flow`] with `n` on `remote` on the driver of
/// `path`, and start the driver loop. The first decision schedules the
/// local activity and runs no body. Its settle admits the body, and the
/// market gets the next decision, which runs it.
async fn started(market: &Market, path: &Path, n: i64) -> (mpsc::Sender<Command>, ExecutionId) {
    let mut rt = file_driver(path);
    let exec = rt
        .start_workflow_with_options("settle_flow", json!(n), StartOptions::new().queue("remote"))
        .unwrap()
        .exec_id;
    let scheduling = published(&mut rt, exec).await;
    let verdict = decider().decide_remote(&scheduling).await;
    assert!(!verdict.cycle.ran_a_local_body(), "{verdict:?}");
    assert!(rt.apply_remote_decision(verdict).await.unwrap());
    let decision = published(&mut rt, exec).await;
    assert!(decision.admitted_local.is_some(), "{decision:?}");
    let sender = drive(rt);
    pass_with(market, &sender, std::slice::from_ref(&decision)).await;
    (sender, exec)
}

/// Claim the one decision of `market` for `w-1`, decide it and post its
/// verdict. The body of the local activity runs here.
async fn claim_and_post(market: &Market) -> RemoteVerdict {
    let claim = market
        .claim_decision(&["settle_flow".to_owned()], "w-1")
        .await
        .unwrap()
        .expect("a pending decision");
    let verdict = decider().decide_remote(&claim.decision).await;
    assert!(verdict.cycle.ran_a_local_body(), "{verdict:?}");
    assert!(market.post_verdict(&claim, &verdict).await.unwrap());
    verdict
}

/// Make each insert of a `LocalActivityCompleted` event into `path` fail,
/// until [`heal`] drops the trigger. So the settle of a verdict whose body
/// ran fails at the commit of its attempt.
fn fail_attempts(path: &Path) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(
            "CREATE TRIGGER transient_fault BEFORE INSERT ON harvest_events \
             WHEN json_extract(NEW.event_json, '$.type') = 'LocalActivityCompleted' \
             BEGIN SELECT RAISE(ABORT, 'transient fault'); END;",
        )
        .unwrap();
}

/// End the failure of [`fail_attempts`].
fn heal(path: &Path) {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch("DROP TRIGGER transient_fault;")
        .unwrap();
}

/// The count of the stored local results of `exec`.
async fn local_results(sender: &mpsc::Sender<Command>, exec: ExecutionId) -> usize {
    on_driver(sender, move |rt| {
        rt.load_history(exec)
            .unwrap()
            .iter()
            .filter(|event| matches!(event, WorkflowEvent::LocalActivityCompleted { .. }))
            .count()
    })
    .await
}

/// A settle that fails keeps the `DONE` row, and the decision keeps
/// waiting. The next sync gives the same verdict again, and the row goes
/// once it settles. The body ran once.
#[tokio::test]
async fn a_failed_settle_keeps_the_verdict_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fault.db");
    let market = ready_market(dir.path()).await;
    let (sender, exec) = started(&market, &path, 10).await;
    claim_and_post(&market).await;

    fail_attempts(&path);
    pass(&market, &sender).await;
    assert_eq!(row(&market).await.unwrap().state, "DONE", "the row stays");
    assert_eq!(local_results(&sender, exec).await, 0);
    pass(&market, &sender).await;
    assert_eq!(row(&market).await.unwrap().state, "DONE", "again");

    heal(&path);
    pass(&market, &sender).await;
    assert!(row(&market).await.is_none(), "the settled row goes");
    assert_eq!(local_results(&sender, exec).await, 1);
    assert_eq!(bodies(10), 1, "one body ran");
}

/// A verdict of a paused run keeps its `DONE` row through the pause. It
/// settles after the resume.
#[tokio::test]
async fn a_held_verdict_keeps_its_row_through_the_pause() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("held.db");
    let market = ready_market(dir.path()).await;
    let (sender, exec) = started(&market, &path, 20).await;
    claim_and_post(&market).await;
    on_driver(&sender, move |rt| {
        rt.pause_workflow(exec, None, "oncall").unwrap()
    })
    .await;

    pass(&market, &sender).await;
    pass(&market, &sender).await;
    assert_eq!(row(&market).await.unwrap().state, "DONE", "the row waits");
    assert_eq!(local_results(&sender, exec).await, 0);

    on_driver(&sender, move |rt| {
        rt.resume_workflow(exec, "oncall").unwrap()
    })
    .await;
    pass(&market, &sender).await;
    assert!(row(&market).await.is_none());
    assert_eq!(local_results(&sender, exec).await, 1);
    assert_eq!(bodies(20), 1, "one body ran");
}

/// A driver that restarts after the post adopts the decision of the row.
/// It publishes no fresh decision of the same tail, so no second claim
/// runs the body. The verdict then settles.
#[tokio::test]
async fn a_restarted_driver_adopts_the_posted_decision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restart.db");
    let market = ready_market(dir.path()).await;
    let (first, exec) = started(&market, &path, 30).await;
    let verdict = claim_and_post(&market).await;
    let mut rt = restart(first, &path).await;
    let fresh = published(&mut rt, exec).await;
    assert_ne!(fresh.decision_id, verdict.decision_id);
    let second = drive(rt);
    pass_with(&market, &second, std::slice::from_ref(&fresh)).await;
    let rows = market.rows_of(KEY).await.unwrap();
    assert_eq!(rows.len(), 1, "no fresh decision is published: {rows:?}");
    assert_eq!(rows[0].task_id, verdict.decision_id);
    let waits = verdict.decision_id.clone();
    assert!(on_driver(&second, move |rt| rt.remote_decision_waits(&waits)).await);

    pass(&market, &second).await;
    assert!(row(&market).await.is_none());
    assert_eq!(local_results(&second, exec).await, 1);
    assert_eq!(bodies(30), 1, "one body ran");
}

/// Wait for the writer lock of `path` to go with the driver `first`, and
/// open the file again as a fresh driver.
async fn restart(first: mpsc::Sender<Command>, path: &Path) -> SqliteRuntime {
    drop(first);
    // The first driver task ends once its sender is gone, and its runtime
    // drops with the writer lock.
    let mut reopened = None;
    for _ in 0..200 {
        if let Ok(rt) = SqliteRuntime::open(path) {
            reopened = Some(rt);
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(reopened.expect("the file opens again"));
    file_driver(path)
}

/// A foreign append moves the tail of the run after the post. A restarted
/// driver then plans its fresh decision on a later tail. It still adopts the
/// posted decision, so its verdict settles and the body runs once.
#[tokio::test]
async fn a_restarted_driver_adopts_the_posted_decision_over_a_moved_tail() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("moved.db");
    let market = ready_market(dir.path()).await;
    let (first, exec) = started(&market, &path, 40).await;
    let verdict = claim_and_post(&market).await;
    // A pause and a resume are foreign appends. They move the tail.
    on_driver(&first, move |rt| {
        rt.pause_workflow(exec, None, "oncall").unwrap();
        rt.resume_workflow(exec, "oncall").unwrap();
    })
    .await;
    let mut rt = restart(first, &path).await;
    let fresh = published(&mut rt, exec).await;
    assert!(fresh.tail_seq > verdict.tail_seq, "{fresh:?}");
    let second = drive(rt);
    pass_with(&market, &second, std::slice::from_ref(&fresh)).await;
    let rows = market.rows_of(KEY).await.unwrap();
    assert_eq!(rows.len(), 1, "no fresh decision is published: {rows:?}");
    assert_eq!(rows[0].task_id, verdict.decision_id);

    pass(&market, &second).await;
    assert!(row(&market).await.is_none());
    assert_eq!(local_results(&second, exec).await, 1);
    assert_eq!(bodies(40), 1, "one body ran");
}

/// A restarted driver adopts a decision row that no claimant took yet. A
/// claim can take the row at any time during the sync, so the row stays.
/// The claimant then runs the admitted body once.
#[tokio::test]
async fn a_restarted_driver_adopts_a_pending_decision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pending.db");
    let market = ready_market(dir.path()).await;
    let (first, exec) = started(&market, &path, 50).await;
    let pending = row(&market).await.unwrap();
    assert_eq!(pending.state, "PENDING");
    let mut rt = restart(first, &path).await;
    let fresh = published(&mut rt, exec).await;
    let second = drive(rt);
    pass_with(&market, &second, std::slice::from_ref(&fresh)).await;
    let rows = market.rows_of(KEY).await.unwrap();
    assert_eq!(rows.len(), 1, "no fresh decision is published: {rows:?}");
    assert_eq!(rows[0].task_id, pending.task_id);

    claim_and_post(&market).await;
    pass(&market, &second).await;
    assert!(row(&market).await.is_none());
    assert_eq!(local_results(&second, exec).await, 1);
    assert_eq!(bodies(50), 1, "one body ran");
}

/// Two rows of one run wait for a restarted driver: an older row whose
/// delete did not happen, and the last published decision. The driver
/// adopts the last one, whatever the order of the rows.
#[tokio::test]
async fn a_restarted_driver_adopts_the_last_published_decision_of_a_run() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("newest.db");
    let market = ready_market(dir.path()).await;
    let (first, exec) = started(&market, &path, 60).await;
    let last_id = row(&market).await.unwrap().task_id;
    let last = market.decision_of(KEY, &last_id).await.unwrap().unwrap();
    let mut older = last.clone();
    older.decision_id = RemoteDecision::id_of(exec, older.tail_seq.saturating_sub(1));
    older.published_at = older.published_at.saturating_sub(1_000);
    older.admitted_local = None;
    let mut rt = restart(first, &path).await;
    // The older row comes first in the table.
    rusqlite::Connection::open(dir.path().join("control.db"))
        .unwrap()
        .execute("DELETE FROM harvest_fleet_tasks", [])
        .unwrap();
    market.publish_decision(KEY, &older).await.unwrap();
    market.publish_decision(KEY, &last).await.unwrap();
    let fresh = published(&mut rt, exec).await;
    let second = drive(rt);
    pass_with(&market, &second, std::slice::from_ref(&fresh)).await;
    let rows = market.rows_of(KEY).await.unwrap();
    assert_eq!(rows.len(), 1, "only the last decision stays: {rows:?}");
    assert_eq!(rows[0].task_id, last_id);
}

/// A posted verdict that reads a stale view settles nothing, and its
/// decision goes. Its row goes in the same sync. So no later sync adopts the
/// row again, in place of the fresh decision of the run.
#[tokio::test]
async fn a_stale_verdict_row_goes_with_its_decision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stale.db");
    let market = ready_market(dir.path()).await;
    let mut rt = file_driver(&path);
    let exec = rt
        .start_workflow_with_options(
            "settle_flow",
            json!(70),
            StartOptions::new().queue("remote"),
        )
        .unwrap()
        .exec_id;
    let scheduling = published(&mut rt, exec).await;
    let sender = drive(rt);
    pass_with(&market, &sender, std::slice::from_ref(&scheduling)).await;
    let claim = market
        .claim_decision(&["settle_flow".to_owned()], "w-1")
        .await
        .unwrap()
        .expect("a pending decision");
    let verdict = decider().decide_remote(&claim.decision).await;
    assert!(!verdict.cycle.ran_a_local_body(), "{verdict:?}");
    // A pause and a resume move the tail. The verdict ran no body, so it is
    // stale.
    on_driver(&sender, move |rt| {
        rt.pause_workflow(exec, None, "oncall").unwrap();
        rt.resume_workflow(exec, "oncall").unwrap();
    })
    .await;
    assert!(market.post_verdict(&claim, &verdict).await.unwrap());

    pass(&market, &sender).await;
    assert!(row(&market).await.is_none(), "the stale verdict row goes");
    let id = verdict.decision_id.clone();
    assert!(!on_driver(&sender, move |rt| rt.remote_decision_waits(&id)).await);

    pass(&market, &sender).await;
    assert!(
        row(&market).await.is_none(),
        "the stale row never comes back"
    );
}

/// A settle of a verdict that ran no body fails for good. An older decider
/// froze no type for a child that only the decider registers. The verdict
/// loses its decision, so its row goes in the same sync. The next drive
/// then publishes a fresh decision, which a newer decider can decide. The
/// SQLite `remote_frozen_wins` module drives that run to its end.
#[tokio::test]
async fn a_failed_settle_of_a_verdict_with_no_body_drops_its_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nobody.db");
    let market = ready_market(dir.path()).await;
    let mut rt = file_driver(&path);
    let exec = rt
        .start_workflow_with_options(
            "settle_parent",
            json!(80),
            StartOptions::new().queue("remote"),
        )
        .unwrap()
        .exec_id;
    let decision = published(&mut rt, exec).await;
    let sender = drive(rt);
    pass_with(&market, &sender, std::slice::from_ref(&decision)).await;
    let claim = market
        .claim_decision(&["settle_parent".to_owned()], "w-1")
        .await
        .unwrap()
        .expect("a pending decision");
    let mut verdict = decider().decide_remote(&claim.decision).await;
    assert!(!verdict.cycle.ran_a_local_body(), "{verdict:?}");
    assert!(
        !verdict.cycle.runs.is_empty(),
        "the decider freezes the child"
    );
    // An older decider freezes no child type.
    verdict.cycle.runs.clear();
    assert!(market.post_verdict(&claim, &verdict).await.unwrap());

    pass(&market, &sender).await;
    assert!(
        row(&market).await.is_none(),
        "the row of the failed settle goes"
    );
    let id = verdict.decision_id.clone();
    assert!(!on_driver(&sender, move |rt| rt.remote_decision_waits(&id)).await);
}
