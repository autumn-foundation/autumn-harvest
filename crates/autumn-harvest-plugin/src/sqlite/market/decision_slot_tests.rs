//! The concurrency slot of a remote decision on the task market.
//!
//! A Postgres claim of a workflow task counts the claimed workflow tasks of
//! its key. A pending task holds no slot. So the claim of a decision of a
//! keyed run waits for the driver of its file. The driver admits the claim
//! while the key has a free slot. At a full key, the driver drops the
//! decision, and the market deletes its row.
//!
//! Postgres twin: `workflow_task_key_gate_db_tests.rs` of the core crate.

// The `#[workflow]` macro needs an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::{RunState, StartOptions};
use serde_json::json;

use super::*;

/// The file of the rows of this suite.
const KEY: &str = "slot-0";

/// A keyed type that the deciders of this suite claim.
#[workflow(concurrency(key = "input.doc", limit = 1))]
async fn slot_near(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// A keyed type with the same key. Only a claim that names it takes it.
#[workflow(concurrency(key = "input.doc", limit = 1))]
async fn slot_far(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
}

/// A keyed type with the same key on the served queue. It runs inline.
#[workflow(concurrency(key = "input.doc", limit = 1))]
async fn slot_inline(_ctx: &WorkflowContext, input: Value) -> Result<Value, String> {
    Ok(input)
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
        queues: vec!["remote".to_owned()],
        ..autumn_harvest::builder::WorkerConfig::default()
    };
    let market = Market::new(pool, &config);
    market.ready().await.unwrap();
    market
}

/// Register each type of this suite on `rt`.
fn register(rt: &mut SqliteRuntime) {
    rt.register_workflow(&slot_near_info());
    rt.register_workflow(&slot_far_info());
    rt.register_workflow(&slot_inline_info());
}

/// The driver of the file `path`. It sends the runs of `remote` to the
/// market.
fn file_driver(path: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).unwrap();
    register(&mut rt);
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    rt
}

/// A decider in memory.
fn decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    register(&mut rt);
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

/// Start a run of `workflow` with the key `doc` on `queue`.
async fn start(rt: &Shared, workflow: &str, doc: &str, queue: &str) -> ExecutionId {
    rt.lock()
        .await
        .start_workflow_with_options(
            workflow,
            json!({ "doc": doc }),
            StartOptions::new().queue(queue),
        )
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
    assert!(decision.slot_admission, "{decision:?}");
    decision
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

/// Claim the oldest decision of `names` for `claimant`.
async fn claim(market: &Market, names: &[&str], claimant: &str) -> DecisionClaim {
    let names: Vec<String> = names.iter().map(|name| (*name).to_owned()).collect();
    market
        .claim_decision(&names, claimant)
        .await
        .unwrap()
        .expect("a pending decision")
}

/// A pending decision that no decider claims holds no slot. The claim of
/// another run of its key takes the slot, and the limit holds at the next
/// claim. Twin: `a_pending_task_blocks_no_claim_of_its_key`.
#[tokio::test]
async fn a_pending_decision_blocks_no_claim_of_another_run_of_its_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pending.db");
    let market = ready_market(dir.path()).await;
    let rt: Shared = Arc::new(tokio::sync::Mutex::new(file_driver(&path)));
    let sender = drive(Arc::clone(&rt));
    let a = start(&rt, "slot_far", "d", "remote").await;
    let stuck = one_decision(&rt, a).await;
    let b = start(&rt, "slot_near", "d", "remote").await;
    let (_, none) = drive_and_take(&rt, b).await;
    assert!(
        none.is_empty(),
        "the decision of a holds its slot: {none:?}"
    );

    // The sync sees the row of `a` pending, so `b` publishes.
    pass_with(&market, &sender, std::slice::from_ref(&stuck)).await;
    let claimable = one_decision(&rt, b).await;
    pass_with(&market, &sender, std::slice::from_ref(&claimable)).await;
    let first = claim(&market, &["slot_near"], "w-1").await;
    assert_eq!(first.decision.exec_id, b);
    assert!(!admitted(&market, &claimable).await, "the claim waits");
    pass(&market, &sender).await;
    assert!(admitted(&market, &claimable).await, "the driver admits it");

    // The limit holds at the claim of `a`.
    let late = claim(&market, &["slot_far"], "w-2").await;
    assert_eq!(late.decision.exec_id, a);
    pass(&market, &sender).await;
    assert!(
        row_of(&market, &stuck).await.is_none(),
        "the driver drops the decision of a full key"
    );

    // The verdict of `b` frees the slot. The run `a` publishes again, and
    // its claim gets the slot.
    let verdict = decider().decide_remote(&first.decision).await;
    assert!(market.post_verdict(&first, &verdict).await.unwrap());
    pass(&market, &sender).await;
    let again = one_decision(&rt, a).await;
    pass_with(&market, &sender, std::slice::from_ref(&again)).await;
    let retry = claim(&market, &["slot_far"], "w-2").await;
    assert_eq!(retry.decision.exec_id, a);
    pass(&market, &sender).await;
    assert!(admitted(&market, &again).await, "the free slot admits a");
}

/// A returned claim frees the slot until the next claim. The first claim
/// of the two runs then takes it. Twin: `a_lost_lease_frees_the_key`.
#[tokio::test]
async fn a_returned_claim_frees_the_slot_until_the_next_claim() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("returned.db");
    let market = ready_market(dir.path()).await;
    let rt: Shared = Arc::new(tokio::sync::Mutex::new(file_driver(&path)));
    let sender = drive(Arc::clone(&rt));
    let a = start(&rt, "slot_near", "t", "remote").await;
    let b = start(&rt, "slot_near", "t", "remote").await;
    let first = one_decision(&rt, a).await;
    pass_with(&market, &sender, std::slice::from_ref(&first)).await;
    let lost = claim(&market, &["slot_near"], "w-1").await;
    pass(&market, &sender).await;
    assert!(admitted(&market, &first).await);
    let (_, none) = drive_and_take(&rt, b).await;
    assert!(
        none.is_empty(),
        "the admitted claim holds the slot: {none:?}"
    );

    // The claimant dies, and the sweep returns its claim.
    assert!(market.give_back(&lost.fence(), None).await.unwrap());
    pass(&market, &sender).await;
    let (_, decisions) = drive_and_take(&rt, b).await;
    let runs: HashSet<ExecutionId> = decisions.iter().map(|decision| decision.exec_id).collect();
    assert_eq!(
        runs,
        HashSet::from([a, b]),
        "the slot is free: {decisions:?}"
    );
    pass_with(&market, &sender, &decisions).await;

    let one = claim(&market, &["slot_near"], "w-2").await;
    let other = claim(&market, &["slot_near"], "w-3").await;
    pass(&market, &sender).await;
    let rows = market.rows_of(KEY).await.unwrap();
    assert_eq!(rows.len(), 1, "the driver drops the second claim: {rows:?}");
    assert!(rows[0].admission.is_some(), "{rows:?}");
    let held = [one.decision.decision_id, other.decision.decision_id];
    assert!(held.contains(&rows[0].task_id), "{rows:?}");
}

/// A restarted driver runs no cycle of a key before its first sync adopts
/// the claimed decisions of the file. The adopted claim then holds its
/// slot until its verdict settles. Twin:
/// `two_workflow_tasks_of_one_key_never_run_at_once`.
#[tokio::test]
async fn a_restarted_driver_runs_no_cycle_of_the_key_before_it_adopts() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("restart.db");
    let market = ready_market(dir.path()).await;
    let rt: Shared = Arc::new(tokio::sync::Mutex::new(file_driver(&path)));
    let sender = drive(Arc::clone(&rt));
    let a = start(&rt, "slot_near", "r", "remote").await;
    let first = one_decision(&rt, a).await;
    pass_with(&market, &sender, std::slice::from_ref(&first)).await;
    let held = claim(&market, &["slot_near"], "w-1").await;
    pass(&market, &sender).await;
    assert!(admitted(&market, &first).await);

    // The driver restarts. The plugin holds the keyed cycles of a driver
    // until its first sync.
    drop(sender);
    let mut ended = false;
    for _ in 0..200 {
        if Arc::strong_count(&rt) == 1 {
            ended = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(ended, "the driver task ends");
    drop(rt);
    let mut fresh = file_driver(&path);
    fresh.expect_decision_adoption();
    let rt: Shared = Arc::new(tokio::sync::Mutex::new(fresh));
    let inline = start(&rt, "slot_inline", "r", "default").await;
    let (state, _) = drive_and_take(&rt, inline).await;
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "the inline cycle waits for the first sync: {state:?}"
    );

    let sender = drive(Arc::clone(&rt));
    pass(&market, &sender).await;
    let (state, _) = drive_and_take(&rt, inline).await;
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "the adopted claim holds the slot: {state:?}"
    );

    let verdict = decider().decide_remote(&held.decision).await;
    assert!(market.post_verdict(&held, &verdict).await.unwrap());
    pass(&market, &sender).await;
    let (state, _) = drive_and_take(&rt, inline).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!({ "doc": "r" })),
        "{state:?}"
    );
}

/// A decider decides a keyed decision only once the driver admits its
/// claim. A Postgres worker runs a workflow task only after its claim
/// passed the key gate.
#[tokio::test]
async fn a_decider_waits_for_the_admission_of_a_keyed_claim() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("decider.db");
    let market = Arc::new(ready_market(dir.path()).await);
    let rt: Shared = Arc::new(tokio::sync::Mutex::new(file_driver(&path)));
    let a = start(&rt, "slot_near", "w", "remote").await;
    let decision = one_decision(&rt, a).await;
    market.publish_decision(KEY, &decision).await.unwrap();

    let workers = Workers::open(
        None,
        dir.path().join("control.db"),
        &[],
        None,
        "w-1".to_owned(),
    )
    .await
    .unwrap();
    let serving = Serving {
        market: Arc::clone(&market),
        workers: Arc::new(workers),
        handlers: HashMap::new(),
        state: autumn_harvest::context::empty_shared_state(),
        codecs: PayloadCodecs::default(),
        worker_id: "w-1".to_owned(),
        fleet: Arc::new(OnceLock::new()),
        decider: Mutex::new(Some(decider())),
        labels: HashMap::new(),
        cost_hold: None,
        breakers: Arc::new(autumn_harvest::circuit_breaker::CircuitBreakerRegistry::empty()),
        metrics: Arc::new(autumn_harvest::telemetry::NoOpMetrics),
        worker_build: String::new(),
        task_outcomes: Arc::default(),
        write_ledger: None,
        result_caps: HashMap::new(),
        slots: 1,
    };
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving.run(stop.clone()));
    let start = Instant::now();
    loop {
        let row = row_of(&market, &decision).await.unwrap();
        if row.state == "RUNNING" {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(10), "{row:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(POLL + Duration::from_millis(500)).await;
    let row = row_of(&market, &decision).await.unwrap();
    assert_eq!(row.state, "RUNNING", "the claim waits: {row:?}");
    assert!(row.result.is_none(), "no verdict before the admission");

    let mut conn = market.conn().await.unwrap();
    conn.batch_execute(
        "UPDATE harvest_fleet_tasks SET admission = 'true' \
         WHERE state = 'RUNNING' AND admission IS NULL",
    )
    .await
    .unwrap();
    drop(conn);
    let start = Instant::now();
    loop {
        let row = row_of(&market, &decision).await.unwrap();
        if row.state == "DONE" {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(10), "{row:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop.cancel();
    loops.await.unwrap();
}

/// Write the row of `decision` as an older driver does: with no admission.
async fn as_older_driver(market: &Market, decision: &RemoteDecision) {
    let mut conn = market.conn().await.unwrap();
    diesel::sql_query("UPDATE harvest_fleet_tasks SET admission = NULL WHERE task_id = ?")
        .bind::<Text, _>(decision.decision_id.clone())
        .execute(&mut conn)
        .await
        .unwrap();
}

/// The decision of a new run of `workflow` with the key `doc` in the file
/// `path`. It is published as an older driver publishes it: with no slot
/// admission. Its row is `PENDING`.
async fn older_decision(market: &Market, path: &Path, workflow: &str, doc: &str) -> RemoteDecision {
    let rt: Shared = Arc::new(tokio::sync::Mutex::new(file_driver(path)));
    let a = start(&rt, workflow, doc, "remote").await;
    let published = one_decision(&rt, a).await;
    drop(rt);
    let old = RemoteDecision {
        slot_admission: false,
        ..published
    };
    market.publish_decision(KEY, &old).await.unwrap();
    as_older_driver(market, &old).await;
    old
}

/// A restarted driver that waits for its first adoption, and its task.
fn restarted(path: &Path) -> (Shared, mpsc::Sender<Command>) {
    let mut fresh = file_driver(path);
    fresh.expect_decision_adoption();
    let rt: Shared = Arc::new(tokio::sync::Mutex::new(fresh));
    let sender = drive(Arc::clone(&rt));
    (rt, sender)
}

/// The sweep with `claimant` dead.
async fn sweep_dead(market: &Market, claimant: &str) {
    let rows = market.running_rows().await.unwrap();
    let dead = HashMap::from([(claimant.to_owned(), Sighting::Dead)]);
    market
        .sweep_rows(rows, &dead, Instant::now())
        .await
        .unwrap();
}

/// A claim of an older driver decides at once, with no admission. So a
/// restarted driver keeps that claim, and the claim holds its slot. Twin:
/// `two_workflow_tasks_of_one_key_never_run_at_once`.
#[tokio::test]
async fn an_older_driver_claim_holds_its_slot_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("older-claim.db");
    let market = ready_market(dir.path()).await;
    let old = older_decision(&market, &path, "slot_near", "o").await;
    let held = claim(&market, &["slot_near"], "w-1").await;
    assert!(!held.decision.slot_admission, "{:?}", held.decision);

    // The first sync adopts the claim, and the next one admits it.
    let (rt, sender) = restarted(&path);
    pass(&market, &sender).await;
    pass(&market, &sender).await;
    assert!(admitted(&market, &old).await, "the driver keeps the claim");
    let inline = start(&rt, "slot_inline", "o", "default").await;
    let (state, _) = drive_and_take(&rt, inline).await;
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "the claim of the older driver holds the slot: {state:?}"
    );

    let verdict = decider().decide_remote(&held.decision).await;
    assert!(market.post_verdict(&held, &verdict).await.unwrap());
    pass(&market, &sender).await;
    let (state, _) = drive_and_take(&rt, inline).await;
    assert!(
        matches!(state, RunState::Completed(ref v) if v == &json!({ "doc": "o" })),
        "{state:?}"
    );
}

/// A pending decision of an older driver holds its slot. Its next claim
/// decides at once, so the driver cannot gate that claim. The decision
/// keeps the slot through its claim and its return. Twin:
/// `two_workflow_tasks_of_one_key_never_run_at_once`.
#[tokio::test]
async fn an_older_driver_pending_decision_holds_its_slot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("older-pending.db");
    let market = ready_market(dir.path()).await;
    let old = older_decision(&market, &path, "slot_near", "p").await;

    let (rt, sender) = restarted(&path);
    pass(&market, &sender).await;
    let inline = start(&rt, "slot_inline", "p", "default").await;
    let (state, _) = drive_and_take(&rt, inline).await;
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "the pending decision holds the slot: {state:?}"
    );

    let held = claim(&market, &["slot_near"], "w-1").await;
    pass(&market, &sender).await;
    assert!(admitted(&market, &old).await, "the driver keeps the claim");
    let (state, _) = drive_and_take(&rt, inline).await;
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "the claim holds the slot: {state:?}"
    );

    assert!(market.give_back(&held.fence(), None).await.unwrap());
    pass(&market, &sender).await;
    let (state, again) = drive_and_take(&rt, inline).await;
    assert!(
        matches!(state, RunState::WaitingDelivery),
        "the returned decision holds the slot: {state:?}"
    );
    let ids: Vec<&str> = again.iter().map(|d| d.decision_id.as_str()).collect();
    assert_eq!(
        ids,
        [old.decision_id.as_str()],
        "the decision publishes again"
    );
}

/// A restarted driver adopts two claims of one key that wait for their
/// admission. Neither holds a slot, so the driver admits one and drops the
/// other. Twin: `two_workflow_tasks_of_one_key_never_run_at_once`.
#[tokio::test]
async fn a_restarted_driver_admits_one_of_two_waiting_claims_of_a_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("two-waiting.db");
    let market = ready_market(dir.path()).await;
    let rt: Shared = Arc::new(tokio::sync::Mutex::new(file_driver(&path)));
    let sender = drive(Arc::clone(&rt));
    let a = start(&rt, "slot_near", "q", "remote").await;
    let first = one_decision(&rt, a).await;
    pass_with(&market, &sender, std::slice::from_ref(&first)).await;
    let b = start(&rt, "slot_near", "q", "remote").await;
    let second = one_decision(&rt, b).await;
    pass_with(&market, &sender, std::slice::from_ref(&second)).await;
    claim(&market, &["slot_near"], "w-1").await;
    claim(&market, &["slot_near"], "w-2").await;
    drop(sender);
    let mut ended = false;
    for _ in 0..200 {
        if Arc::strong_count(&rt) == 1 {
            ended = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(ended, "the driver task ends");
    drop(rt);

    // The first sync adopts the claims, and the next one admits them.
    let (_rt, sender) = restarted(&path);
    pass(&market, &sender).await;
    pass(&market, &sender).await;
    let rows = market.rows_of(KEY).await.unwrap();
    assert_eq!(rows.len(), 1, "the driver drops the second claim: {rows:?}");
    assert!(rows[0].admission.is_some(), "{rows:?}");
}

/// A claim that waits for its slot ran no decision. When its decider dies,
/// the sweep puts it back to `PENDING` with no crash strike. A Postgres
/// claim passes the key gate before it exists, so a task that waits for
/// its key holds no claim. Twin: `a_task_that_waits_for_its_key_gets_no_strike`.
#[tokio::test]
async fn a_dead_claim_that_waits_for_its_slot_returns_with_no_strike() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sweep-wait.db");
    let market = ready_market(dir.path()).await;
    let rt: Shared = Arc::new(tokio::sync::Mutex::new(file_driver(&path)));
    let a = start(&rt, "slot_near", "s", "remote").await;
    let decision = one_decision(&rt, a).await;
    market.publish_decision(KEY, &decision).await.unwrap();
    claim(&market, &["slot_near"], "dead").await;

    sweep_dead(&market, "dead").await;
    let row = row_of(&market, &decision).await.unwrap();
    assert_eq!(
        (
            row.state.as_str(),
            row.crash_strikes,
            row.claimant.as_deref()
        ),
        ("PENDING", 0, None),
        "{row:?}"
    );
}

/// A claim of an older driver decides with no admission. When its decider
/// dies, the sweep returns it with a crash strike, as it does for any
/// decision that ran. Twin:
/// `dead_worker_stuck_workflow_task_goes_through_the_crash_strike_path_only`.
#[tokio::test]
async fn a_dead_claim_of_an_older_driver_gets_a_strike() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sweep-older.db");
    let market = ready_market(dir.path()).await;
    let old = older_decision(&market, &path, "slot_near", "t").await;
    claim(&market, &["slot_near"], "dead").await;

    sweep_dead(&market, "dead").await;
    let row = row_of(&market, &old).await.unwrap();
    assert_eq!(
        (row.state.as_str(), row.crash_strikes),
        ("RETURNED", 1),
        "{row:?}"
    );
}

/// The put back of a decider wins the row after the driver admitted its
/// claim. The decider reads no admission, so it decides nothing. The next
/// sync sees the row pending and frees the slot, so another run of the key
/// publishes. Twin: `a_lost_lease_frees_the_key`.
#[tokio::test]
async fn a_decision_admission_that_loses_to_the_put_back_frees_its_slot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lost-admission.db");
    let market = ready_market(dir.path()).await;
    let rt: Shared = Arc::new(tokio::sync::Mutex::new(file_driver(&path)));
    let sender = drive(Arc::clone(&rt));
    let a = start(&rt, "slot_near", "l", "remote").await;
    let first = one_decision(&rt, a).await;
    pass_with(&market, &sender, std::slice::from_ref(&first)).await;
    let held = claim(&market, &["slot_near"], "w-1").await;
    let read = row_of(&market, &first).await.unwrap();

    let admitted = rt.lock().await.admit_remote_decision(&read.key()).unwrap();
    assert_eq!(admitted, DecisionAdmit::Admitted);
    assert!(market.unclaim(&held.fence()).await.unwrap());
    assert!(
        !market
            .record_admission(&read, DECISION_ADMITTED.to_owned())
            .await
            .unwrap(),
        "the row takes no admission"
    );
    assert_eq!(market.admission_at(&held.fence()).await.unwrap(), None);
    let b = start(&rt, "slot_near", "l", "remote").await;
    let (_, none) = drive_and_take(&rt, b).await;
    assert!(none.is_empty(), "the admission holds the slot: {none:?}");

    pass(&market, &sender).await;
    let (_, decisions) = drive_and_take(&rt, b).await;
    let runs: Vec<ExecutionId> = decisions.iter().map(|decision| decision.exec_id).collect();
    assert_eq!(runs, [b], "the pending row gave back its slot");
}
