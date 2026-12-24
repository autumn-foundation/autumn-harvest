//! The claim lifecycle of a serving process: drain, post and start
//! deadline.
//!
//! Each test runs the serving loops of one process on a fresh control
//! database. No driver runs. A test reads the market row to see what the
//! serving process did with its claim.

// `#[activity]` needs an `async fn`. The activity macro reads an unused,
// underscore-named input.
#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use std::sync::atomic::{AtomicUsize, Ordering};

use autumn_harvest::prelude::*;

use super::*;

/// The runs of [`late`]. Only one test runs it.
static LATE_RUNS: AtomicUsize = AtomicUsize::new(0);

/// Answers at once.
#[activity(queue = "remote")]
async fn quick(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    Ok(Value::Null)
}

/// Answers at once, and counts its runs.
#[activity(queue = "remote")]
async fn late(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    LATE_RUNS.fetch_add(1, Ordering::SeqCst);
    Ok(Value::Null)
}

/// Never answers.
#[activity(queue = "remote")]
async fn stall(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    std::future::pending::<()>().await;
    Ok(Value::Null)
}

/// A market on a fresh control database in `dir`.
fn market(dir: &std::path::Path) -> Arc<Market> {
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
    Arc::new(Market::new(pool, &config))
}

/// A published task of the `remote` queue that runs `name`.
fn task(name: &str) -> RemoteTask {
    RemoteTask {
        task_id: uuid::Uuid::new_v4().to_string(),
        exec_id: autumn_harvest::ExecutionId::new(),
        activity_id: autumn_harvest::ActivityExecId::new(),
        name: name.to_owned(),
        queue: "remote".to_owned(),
        input: Value::Null,
        attempt: 0,
        reclaims: 0,
        max_attempts: 3,
        start_to_close_ms: None,
        schedule_to_close_at: None,
        schedule_to_start_at: None,
        heartbeat_timeout_ms: None,
        heartbeat_details: None,
        last_error: None,
        workflow_id: "w".to_owned(),
        workflow_type: "flow".to_owned(),
        tenant: None,
        context_headers: None,
        published_at: 0,
        builds: None,
    }
}

/// The serving loops of the worker `w-1` on `market`, with the bodies
/// [`quick`], [`late`] and [`stall`].
async fn serving(market: &Arc<Market>, dir: &std::path::Path) -> Serving {
    let workers = Workers::open(None, dir.join("control.db"), &[], None, "w-1".to_owned())
        .await
        .unwrap();
    Serving {
        market: Arc::clone(market),
        workers: Arc::new(workers),
        handlers: HashMap::from([
            ("quick".to_owned(), quick_info().handler),
            ("late".to_owned(), late_info().handler),
            ("stall".to_owned(), stall_info().handler),
        ]),
        state: autumn_harvest::context::empty_shared_state(),
        codecs: PayloadCodecs::default(),
        worker_id: "w-1".to_owned(),
        fleet: Arc::new(OnceLock::new()),
        decider: Mutex::new(None),
    }
}

/// The state, the claimant and the crash strikes of the one row of
/// `slot-0`.
async fn row_of(market: &Market) -> (String, Option<String>, i32) {
    let row = market.rows_of("slot-0").await.unwrap().remove(0);
    (row.state, row.claimant, row.crash_strikes)
}

/// Wait up to `within` for the one row of `slot-0` to reach `state`.
async fn wait_for(market: &Market, state: &str, within: Duration) {
    let start = Instant::now();
    loop {
        let (now, _, _) = row_of(market).await;
        if now == state {
            return;
        }
        assert!(start.elapsed() < within, "the row stays {now}, not {state}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A drained process claims no new task, as a draining Postgres worker
/// stops its poll. Twin of
/// `drain_release_tests::release_unstarted_claim_restores_the_claim_and_is_fenced`.
#[tokio::test]
async fn a_draining_worker_claims_no_market_task() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    market.drain();
    market.publish("slot-0", &task("quick")).await.unwrap();
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));

    tokio::time::sleep(POLL + Duration::from_millis(500)).await;
    assert_eq!(row_of(&market).await, ("PENDING".to_owned(), None, 0));
    stop.cancel();
    loops.await.unwrap();
}

/// At the drain deadline, a claim in flight goes back with no crash
/// strike, and its body stops. The worker row can then go `Stopped`, and
/// no sweep returns a claim whose body still runs. Twin of
/// `drain_release_tests::drain_joins_a_cooperative_activity_and_a_peer_retries_it`.
#[tokio::test]
async fn a_drain_deadline_releases_a_market_claim_without_a_strike() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    market.publish("slot-0", &task("stall")).await.unwrap();
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));
    wait_for(&market, "RUNNING", Duration::from_secs(10)).await;
    assert_eq!(market.in_flight(), 1, "the claim counts as in flight");

    market.drain();
    market.release_in_flight().await;
    assert_eq!(market.in_flight(), 0, "the body stopped");
    let (state, _, strikes) = row_of(&market).await;
    assert_eq!((state.as_str(), strikes), ("RETURNED", 0));
    stop.cancel();
    loops.await.unwrap();
}

/// A post that fails keeps its result. The serving process retries it
/// until the row takes it, as the Postgres terminal write waits out a
/// transient lock and keeps its claim. Twin of
/// `terminal_write_ownership_tests::the_guard_waits_out_a_transient_lock_and_keeps_the_claim_2252`.
#[tokio::test]
async fn a_failed_post_is_retried_until_the_claim_settles() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    let mut conn = market.conn().await.unwrap();
    conn.batch_execute(
        "CREATE TRIGGER fail_post BEFORE UPDATE OF state ON harvest_fleet_tasks \
         WHEN NEW.state = 'DONE' BEGIN SELECT RAISE(ABORT, 'injected post fault'); END",
    )
    .await
    .unwrap();
    market.publish("slot-0", &task("quick")).await.unwrap();
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));
    wait_for(&market, "RUNNING", Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(row_of(&market).await.0, "RUNNING", "each post fails");

    conn.batch_execute("DROP TRIGGER fail_post").await.unwrap();
    wait_for(&market, "DONE", Duration::from_secs(10)).await;
    stop.cancel();
    loops.await.unwrap();
}

/// A claim that comes after the start deadline of its task runs no body.
/// The serving process gives it back with no crash strike, and the driver
/// times the task out. Twin of
/// `activity_timeout_retry_tests::schedule_to_start_timeout_stays_terminal`.
#[tokio::test]
async fn a_claim_past_its_start_deadline_runs_no_body() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    let late = RemoteTask {
        schedule_to_start_at: Some(1),
        ..task("late")
    };
    market.publish("slot-0", &late).await.unwrap();
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));

    wait_for(&market, "RETURNED", Duration::from_secs(10)).await;
    assert_eq!(row_of(&market).await.2, 0, "no crash strike");
    assert_eq!(LATE_RUNS.load(Ordering::SeqCst), 0, "no body ran");
    stop.cancel();
    loops.await.unwrap();
}
