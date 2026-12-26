//! An admission that loses its market row to an unclaim.
//!
//! The driver of a file admits a claim in two steps. The file commits the
//! start first, and then the market row takes the admission. A put back of
//! the claimant, or a sweep of a dead claimant, can unclaim the row between
//! the two steps. The claimant then reads no admission and runs no body.
//! The next sync takes the admission back in the file. So the task holds no
//! slot of its key and no rate token, and the next claim passes each gate
//! again.
//!
//! Postgres has one store, so a claim and its start are one row. Twins:
//! `claim_concurrency_tests::every_task_runs_once_under_concurrent_claims`
//! and `integration_e2e::returned_claim_frees_its_key_slot`.

// The `#[workflow]` and `#[activity]` macros need an `async fn`.
#![allow(clippy::unused_async)]

use std::path::Path;

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::RunState;
use serde_json::json;

use super::*;

/// The file of the rows of this suite.
const KEY: &str = "slot-0";

/// Runs on the market queue. It holds the one slot of the key `race`, and
/// its rate limit gives one token in 1000 seconds.
#[activity(
    queue = "remote",
    max_concurrent = 1,
    concurrency_key = "race",
    rate_limit_rps = 0.001,
    rate_limit_burst = 1.0
)]
async fn race_far(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs inline, with the same key as [`race_far`].
#[activity(max_concurrent = 1, concurrency_key = "race")]
async fn race_near(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs [`race_far`] or [`race_near`], as `name` says.
#[workflow]
async fn race_flow(ctx: &WorkflowContext, name: String) -> Result<i64, String> {
    let info = if name == "far" {
        race_far_info()
    } else {
        race_near_info()
    };
    ctx.execute_activity::<_, i64>(&info, 1)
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
        queues: vec!["remote".to_owned()],
        ..autumn_harvest::builder::WorkerConfig::default()
    };
    let market = Market::new(pool, &config);
    market.ready().await.unwrap();
    market
}

/// The driver of the file `path`. It sends the tasks of `remote` to the
/// market.
fn file_driver(path: &Path) -> Shared {
    let mut rt = SqliteRuntime::open(path).unwrap();
    rt.register_workflow(&race_flow_info());
    rt.register_activity(&race_far_info());
    rt.register_activity(&race_near_info());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    Arc::new(tokio::sync::Mutex::new(rt))
}

/// Run each command of the driver `rt` on its own task, as the driver loop
/// does.
fn drive(rt: Shared) -> mpsc::Sender<Command> {
    let (sender, mut commands) = mpsc::channel::<Command>(16);
    tokio::spawn(async move {
        while let Some(command) = commands.recv().await {
            if let Command::Run(job) = command {
                job(&mut *rt.lock().await);
            }
        }
    });
    sender
}

/// One pass of the driver `sender`: the publish, then the sync.
async fn pass(market: &Market, sender: &mpsc::Sender<Command>) {
    let (reply, answer) = oneshot::channel();
    let job: Box<dyn FnOnce(&mut SqliteRuntime) + Send> = Box::new(move |rt| {
        let published = rt.publish_remote_tasks(PUBLISH_BATCH).unwrap();
        let running = rt.remote_running_tasks().unwrap();
        let _ = reply.send((published, running));
    });
    sender.send(Command::Run(job)).await.unwrap();
    let (published, running) = answer.await.unwrap();
    let fresh = Fresh {
        tasks: &published,
        decisions: &[],
    };
    market
        .sync(KEY, fresh, &running, &sender.downgrade())
        .await
        .unwrap();
}

/// Start `race_flow` on `name`, and drive it until it blocks.
async fn start(rt: &Shared, name: &str) -> (ExecutionId, RunState) {
    let mut guard = rt.lock().await;
    let exec = guard.start_workflow("race_flow", json!(name)).unwrap();
    let state = guard.run_until_blocked(exec).await.unwrap();
    drop(guard);
    (exec, state)
}

/// Claim the one row of [`race_far`] for `claimant`.
async fn claim(market: &Market, claimant: &str) -> Claim {
    static LABELS: std::sync::LazyLock<HashMap<String, String>> =
        std::sync::LazyLock::new(HashMap::new);
    let filter = ClaimFilter {
        labels: &LABELS,
        cost_hold: None,
    };
    market
        .claim(&["race_far".to_owned()], claimant, &filter)
        .await
        .unwrap()
        .expect("a pending row")
}

/// The one row of the file, as a sync reads it.
async fn the_row(market: &Market) -> Row {
    let mut rows = market.rows_of(KEY).await.unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    rows.remove(0)
}

/// The admission of the task of `row` in the file of `rt`.
async fn admit_in_file(rt: &Shared, row: &Row) -> String {
    let admitted = rt.lock().await.admit_remote_start(&row.key(), "").unwrap();
    let RemoteAdmit::Admitted(admission) = admitted else {
        panic!("the key has a free slot and a token: {admitted:?}");
    };
    serde_json::to_string(&admission).unwrap()
}

/// What the file holds after a lost admission. The task holds no slot of
/// its key: an inline task of the key runs. The task holds no rate token:
/// the next claim gets an admission. The task spent no attempt and no
/// reclaim.
async fn assert_taken_back(market: &Market, sender: &mpsc::Sender<Command>, rt: &Shared) {
    assert_eq!(
        rt.lock().await.remote_running_tasks().unwrap(),
        [] as [RemoteRunning; 0],
        "the file takes back the admission that no row holds"
    );
    let (_, state) = start(rt, "near").await;
    assert!(
        matches!(state, RunState::Completed(_)),
        "the key has a free slot: {state:?}"
    );

    pass(market, sender).await;
    let again = claim(market, "w-2").await;
    assert_eq!((again.task.attempt, again.task.reclaims), (0, 0));
    pass(market, sender).await;
    assert!(
        market
            .admission_of(&again)
            .await
            .unwrap()
            .flatten()
            .is_some(),
        "the rate token came back, so the next claim gets an admission"
    );
}

/// The put back of the claimant wins the row after the file admitted the
/// claim. The claimant reads no admission, and the next sync frees the
/// slot and the token of the task.
#[tokio::test]
async fn an_admission_that_loses_to_the_put_back_frees_its_slot_and_token() {
    let dir = tempfile::tempdir().unwrap();
    let market = ready_market(dir.path()).await;
    let rt = file_driver(&dir.path().join("put-back.db"));
    let sender = drive(Arc::clone(&rt));
    let (_, state) = start(&rt, "far").await;
    assert!(!matches!(state, RunState::Completed(_)), "{state:?}");
    pass(&market, &sender).await;

    let held = claim(&market, "w-1").await;
    let read = the_row(&market).await;
    assert!(read.waits_for_admission(), "{read:?}");
    let admission = admit_in_file(&rt, &read).await;
    assert!(
        market.unclaim(&held.fence()).await.unwrap(),
        "the grace wait of the claimant ends first"
    );
    assert!(
        !market.record_admission(&read, admission).await.unwrap(),
        "the row takes no admission"
    );
    assert_eq!(
        market.admission_of(&held).await.unwrap(),
        None,
        "the claimant reads no admission, so it runs no body"
    );

    pass(&market, &sender).await;
    assert_taken_back(&market, &sender, &rt).await;
}

/// The sweep returns the claim of a dead claimant after the sync read its
/// row. The admission of that read then reaches no row, and the next sync
/// frees the slot and the token of the task.
#[tokio::test]
async fn an_admission_that_loses_to_the_sweep_frees_its_slot_and_token() {
    let dir = tempfile::tempdir().unwrap();
    let market = ready_market(dir.path()).await;
    let rt = file_driver(&dir.path().join("sweep.db"));
    let sender = drive(Arc::clone(&rt));
    start(&rt, "far").await;
    pass(&market, &sender).await;

    claim(&market, "dead").await;
    let read = the_row(&market).await;
    let rows = market.running_rows().await.unwrap();
    let sightings = HashMap::from([("dead".to_owned(), Sighting::Dead)]);
    market
        .sweep_rows(rows, &sightings, Instant::now())
        .await
        .unwrap();
    assert_eq!(the_row(&market).await.state, "PENDING");

    market.admit(&read, &sender.downgrade()).await.unwrap();
    let row = the_row(&market).await;
    assert_eq!(
        (row.state.as_str(), row.admission),
        ("PENDING", None),
        "the admission reaches no row"
    );

    pass(&market, &sender).await;
    assert_taken_back(&market, &sender, &rt).await;
}
