//! The claim lifecycle of a serving process: drain, post, start
//! deadline, admission wait and give back.
//!
//! Each test runs the serving loops of one process on a fresh control
//! database. No driver runs, so a test that needs a body admits each claim
//! itself. A test reads the market row to see what the serving process did
//! with its claim.

// `#[activity]` needs an `async fn`. The activity macro reads an unused,
// underscore-named input.
#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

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

/// The runs of [`closed`]. Only one test runs it.
static CLOSED_RUNS: AtomicUsize = AtomicUsize::new(0);

/// Answers at once, and counts its runs.
#[activity(queue = "remote")]
async fn closed(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    CLOSED_RUNS.fetch_add(1, Ordering::SeqCst);
    Ok(Value::Null)
}

/// The runs of [`unadmitted`]. No test admits a claim of it to its body,
/// so each test reads zero.
static UNADMITTED_RUNS: AtomicUsize = AtomicUsize::new(0);

/// Answers at once, and counts its runs.
#[activity(queue = "remote")]
async fn unadmitted(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    UNADMITTED_RUNS.fetch_add(1, Ordering::SeqCst);
    Ok(Value::Null)
}

/// The runs of [`raced`]. Only one test runs it.
static RACED_RUNS: AtomicUsize = AtomicUsize::new(0);

/// Answers at once, and counts its runs.
#[activity(queue = "remote")]
async fn raced(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    RACED_RUNS.fetch_add(1, Ordering::SeqCst);
    Ok(Value::Null)
}

/// Beats once, then never answers.
#[activity(queue = "remote")]
async fn beat_once(ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    ctx.heartbeat(serde_json::json!({ "step": 1 }))
        .await
        .map_err(|error| error.to_string())?;
    std::future::pending::<()>().await;
    Ok(Value::Null)
}

/// The step that [`beat_to`] beats next. Only one test runs it.
static BEAT_TO: AtomicU64 = AtomicU64::new(0);

/// Beats each step that [`BEAT_TO`] names, once, and never answers.
#[activity(queue = "remote")]
async fn beat_to(ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    let mut sent = 0;
    loop {
        let step = BEAT_TO.load(Ordering::SeqCst);
        if step != sent {
            ctx.heartbeat(serde_json::json!({ "step": step }))
                .await
                .map_err(|error| error.to_string())?;
            sent = step;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Never answers.
#[activity(queue = "remote")]
async fn stall(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    std::future::pending::<()>().await;
    Ok(Value::Null)
}

/// A market on a fresh control database in `dir`.
fn market(dir: &std::path::Path) -> Arc<Market> {
    Arc::new(bare_market(dir))
}

/// A market on a fresh control database in `dir`, whose claims wait
/// `grace` for their admission.
fn market_with_grace(dir: &std::path::Path, grace: Duration) -> Arc<Market> {
    let mut market = bare_market(dir);
    market.grace = grace;
    Arc::new(market)
}

/// A market on a fresh control database in `dir`, with the default grace.
fn bare_market(dir: &std::path::Path) -> Market {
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
    Market::new(pool, &config)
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
        retry_policy: None,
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
        required_capabilities: None,
        result_offload_bytes: None,
        claim_order: autumn_harvest_sqlite::ClaimOrder::default(),
    }
}

/// The serving loops of the worker `w-1` on `market`, with the bodies of
/// this suite.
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
            ("closed".to_owned(), closed_info().handler),
            ("stall".to_owned(), stall_info().handler),
            ("unadmitted".to_owned(), unadmitted_info().handler),
            ("raced".to_owned(), raced_info().handler),
            ("beat_once".to_owned(), beat_once_info().handler),
            ("beat_to".to_owned(), beat_to_info().handler),
        ]),
        state: autumn_harvest::context::empty_shared_state(),
        codecs: PayloadCodecs::default(),
        worker_id: "w-1".to_owned(),
        fleet: Arc::new(OnceLock::new()),
        decider: Mutex::new(None),
        labels: HashMap::new(),
        cost_hold: None,
        breakers: Arc::new(autumn_harvest::circuit_breaker::CircuitBreakerRegistry::empty()),
        metrics: Arc::new(autumn_harvest::telemetry::NoOpMetrics),
        worker_build: String::new(),
        task_outcomes: Arc::default(),
        write_ledger: None,
        result_caps: HashMap::new(),
    }
}

/// Admit each claim of `market` at once, as the driver of its file does.
/// These tests have no driver, and a claim runs its body only after its
/// admission.
fn admit_claims(market: &Arc<Market>) -> tokio::task::JoinHandle<()> {
    let market = Arc::clone(market);
    tokio::spawn(async move {
        loop {
            if let Ok(mut conn) = market.conn().await {
                let _ = conn
                    .batch_execute(
                        "UPDATE harvest_fleet_tasks \
                         SET admission = '{\"started_at\":0,\"llm_budget\":null}' \
                         WHERE state = 'RUNNING' AND admission IS NULL",
                    )
                    .await;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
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
    let admit = admit_claims(&market);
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
    admit.abort();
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
    let admit = admit_claims(&market);
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));
    wait_for(&market, "RUNNING", Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(row_of(&market).await.0, "RUNNING", "each post fails");

    conn.batch_execute("DROP TRIGGER fail_post").await.unwrap();
    wait_for(&market, "DONE", Duration::from_secs(10)).await;
    stop.cancel();
    loops.await.unwrap();
    admit.abort();
}

/// A claim runs no body before the file of its task admits the start. The
/// file holds each gate of the start: a pause, the rate limit or a build.
/// At the stop, the claim goes back to `PENDING` with no crash strike, as
/// no body ran.
#[tokio::test]
async fn a_claim_runs_no_body_before_its_admission() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    market.publish("slot-0", &task("unadmitted")).await.unwrap();
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));
    wait_for(&market, "RUNNING", Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(UNADMITTED_RUNS.load(Ordering::SeqCst), 0, "no body ran");
    assert_eq!(row_of(&market).await.0, "RUNNING", "the claim waits");

    stop.cancel();
    loops.await.unwrap();
    assert_eq!(row_of(&market).await, ("PENDING".to_owned(), None, 0));
    assert_eq!(UNADMITTED_RUNS.load(Ordering::SeqCst), 0, "no body ran");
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

/// The admission that the driver of a file writes.
const ADMISSION: &str = r#"'{"started_at":0,"llm_budget":null}'"#;

/// The driver can admit a claim before the total deadline of its task,
/// while the claimant reads that admission only after the deadline. The
/// claim then runs no body. It goes back with no admission and no crash
/// strike, and the driver times the task out. A Postgres claim reads the
/// clock again after its wait for the bucket lock. A deadline that passes
/// in that wait rejects the claim and debits no rate token. Postgres twins:
/// `claim_batched_tests::batched_claim_attempt_rejects_a_deadline_that_passes_while_waiting_on_the_bucket_lock`
/// and
/// `claim_batched_tests::batched_claim_attempt_never_debits_rate_limit_for_a_candidate_past_its_deadline`.
///
/// The serving loops exist before the clock read, so a slow setup takes
/// none of the window. The claimant reads the admission again one poll
/// after its claim, and the deadline comes before that read.
#[tokio::test]
async fn an_admission_read_after_the_close_deadline_runs_no_body() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    let serving = serving(&market, dir.path()).await;
    let close_at = now_ms() + 800;
    let closing = RemoteTask {
        schedule_to_close_at: Some(close_at),
        ..task("closed")
    };
    market.publish("slot-0", &closing).await.unwrap();
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving.run(stop.clone()));
    wait_for(&market, "RUNNING", Duration::from_secs(10)).await;
    // The claimant read no admission. Its next read comes one poll later.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut conn = market.conn().await.unwrap();
    conn.batch_execute(&format!(
        "UPDATE harvest_fleet_tasks SET admission = {ADMISSION} WHERE state = 'RUNNING'"
    ))
    .await
    .unwrap();
    assert!(
        now_ms() < close_at,
        "the admission comes before the deadline"
    );

    let start = Instant::now();
    while row_of(&market).await.0 == "RUNNING" {
        assert!(start.elapsed() < Duration::from_secs(10), "the claim stays");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(CLOSED_RUNS.load(Ordering::SeqCst), 0, "no body ran");
    let row = market.rows_of("slot-0").await.unwrap().remove(0);
    assert_eq!(row.state, "RETURNED", "{row:?}");
    assert_eq!(row.admission, None, "the rate token goes back: {row:?}");
    assert_eq!(row.crash_strikes, 0, "no crash strike: {row:?}");
    stop.cancel();
    loops.await.unwrap();
}

/// A trigger that admits a claim inside its unclaim. The driver then wins
/// the race against the unclaim, and the unclaim changes no row.
fn admit_first_sql() -> String {
    format!(
        "CREATE TRIGGER admit_first BEFORE UPDATE OF state ON harvest_fleet_tasks \
         WHEN NEW.state = 'PENDING' AND OLD.admission IS NULL BEGIN \
         UPDATE harvest_fleet_tasks SET admission = {ADMISSION} \
         WHERE target_key = OLD.target_key AND task_id = OLD.task_id; \
         SELECT RAISE(IGNORE); END"
    )
}

/// The driver can admit a claim after the last read of the wait and before
/// its unclaim. The lost unclaim then reads the admission again, and the
/// body runs. The claim never stays `RUNNING` with no body.
#[tokio::test]
async fn an_admission_that_wins_the_unclaim_runs_its_body() {
    let dir = tempfile::tempdir().unwrap();
    let market = market_with_grace(dir.path(), Duration::from_millis(500));
    market.ready().await.unwrap();
    let mut conn = market.conn().await.unwrap();
    conn.batch_execute(&admit_first_sql()).await.unwrap();
    market.publish("slot-0", &task("raced")).await.unwrap();
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));

    wait_for(&market, "DONE", Duration::from_secs(10)).await;
    assert_eq!(RACED_RUNS.load(Ordering::SeqCst), 1, "the body ran once");
    stop.cancel();
    loops.await.unwrap();
}

/// At the stop, a lost unclaim of an admitted claim gives the claim back.
/// The driver then puts the task back to `PENDING`, and no claim stays
/// `RUNNING` on a live process.
#[tokio::test]
async fn an_admission_that_wins_the_unclaim_at_the_stop_goes_back() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    let mut conn = market.conn().await.unwrap();
    conn.batch_execute(&admit_first_sql()).await.unwrap();
    market.publish("slot-0", &task("unadmitted")).await.unwrap();
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));
    wait_for(&market, "RUNNING", Duration::from_secs(10)).await;

    stop.cancel();
    loops.await.unwrap();
    assert_eq!(
        row_of(&market).await,
        ("RETURNED".to_owned(), Some("w-1".to_owned()), 0)
    );
    assert_eq!(UNADMITTED_RUNS.load(Ordering::SeqCst), 0, "no body ran");
}

/// An unclaim that fails runs again until the claim goes back. A drained
/// process takes no new claim, so the row then stays `PENDING`.
#[tokio::test]
async fn a_failed_unclaim_is_retried_until_the_claim_goes_back() {
    let dir = tempfile::tempdir().unwrap();
    let market = market_with_grace(dir.path(), Duration::from_millis(500));
    market.ready().await.unwrap();
    let mut conn = market.conn().await.unwrap();
    conn.batch_execute(
        "CREATE TRIGGER fail_unclaim BEFORE UPDATE OF state ON harvest_fleet_tasks \
         WHEN NEW.state = 'PENDING' BEGIN SELECT RAISE(ABORT, 'injected unclaim fault'); END",
    )
    .await
    .unwrap();
    market.publish("slot-0", &task("unadmitted")).await.unwrap();
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));
    wait_for(&market, "RUNNING", Duration::from_secs(10)).await;
    market.drain();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(row_of(&market).await.0, "RUNNING", "each unclaim fails");

    conn.batch_execute("DROP TRIGGER fail_unclaim")
        .await
        .unwrap();
    wait_for(&market, "PENDING", Duration::from_secs(10)).await;
    assert_eq!(row_of(&market).await, ("PENDING".to_owned(), None, 0));
    stop.cancel();
    loops.await.unwrap();
}

/// A give back that fails runs again until the claim goes back, as a
/// failed post does. The claim of a task past its start deadline then
/// goes `RETURNED`, and the driver times the task out.
#[tokio::test]
async fn a_failed_give_back_is_retried_until_the_claim_returns() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    let mut conn = market.conn().await.unwrap();
    conn.batch_execute(
        "CREATE TRIGGER fail_return BEFORE UPDATE OF state ON harvest_fleet_tasks \
         WHEN NEW.state = 'RETURNED' BEGIN SELECT RAISE(ABORT, 'injected return fault'); END",
    )
    .await
    .unwrap();
    let late = RemoteTask {
        schedule_to_start_at: Some(1),
        ..task("quick")
    };
    market.publish("slot-0", &late).await.unwrap();
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));
    wait_for(&market, "RUNNING", Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(row_of(&market).await.0, "RUNNING", "each give back fails");

    conn.batch_execute("DROP TRIGGER fail_return")
        .await
        .unwrap();
    wait_for(&market, "RETURNED", Duration::from_secs(10)).await;
    assert_eq!(row_of(&market).await.2, 0, "no crash strike");
    stop.cancel();
    loops.await.unwrap();
}

/// A heartbeat write that fails keeps its details. The next flush writes
/// them again, and a give back carries them, so a retry resumes from the
/// last beat of the body.
#[tokio::test]
async fn a_failed_heartbeat_write_keeps_its_details() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    let mut conn = market.conn().await.unwrap();
    conn.batch_execute(
        "CREATE TRIGGER fail_beat BEFORE UPDATE OF heartbeat ON harvest_fleet_tasks \
         WHEN OLD.state = 'RUNNING' AND NEW.state = 'RUNNING' \
         BEGIN SELECT RAISE(ABORT, 'injected heartbeat fault'); END",
    )
    .await
    .unwrap();
    market.publish("slot-0", &task("beat_once")).await.unwrap();
    let admit = admit_claims(&market);
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));
    wait_for(&market, "RUNNING", Duration::from_secs(10)).await;
    tokio::time::sleep(market.flush.saturating_mul(3)).await;

    market.drain();
    market.release_in_flight().await;
    let row = market.rows_of("slot-0").await.unwrap().remove(0);
    assert_eq!(row.state, "RETURNED");
    assert!(
        row.heartbeat.is_some(),
        "the give back carries the last beat"
    );
    stop.cancel();
    loops.await.unwrap();
    admit.abort();
}

/// The step of the stored heartbeat of the one row of `slot-0`.
async fn stored_step(market: &Market) -> Option<u64> {
    let row = market.rows_of("slot-0").await.unwrap().remove(0);
    let sealed: Value = serde_json::from_str(row.heartbeat.as_deref()?).unwrap();
    let details = remote_wire::open_heartbeat(&PayloadCodecs::default(), &sealed).unwrap();
    details["step"].as_u64()
}

/// A stop while a heartbeat write waits for the database lets the write
/// end. The serving loop then exits cleanly, also on a current-thread
/// runtime. The claim goes back with its last beat.
///
/// The write in flight holds step 2. The body beats step 3 while that write
/// waits. So only a give back that carries the last beat stores step 3.
#[tokio::test]
async fn a_stop_during_a_heartbeat_write_exits_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let mut bare = bare_market(dir.path());
    bare.flush = Duration::from_millis(40);
    let market = Arc::new(bare);
    market.ready().await.unwrap();
    BEAT_TO.store(1, Ordering::SeqCst);
    market.publish("slot-0", &task("beat_to")).await.unwrap();
    let admit = admit_claims(&market);
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));
    let start = Instant::now();
    while stored_step(&market).await != Some(1) {
        assert!(start.elapsed() < Duration::from_secs(10), "no heartbeat");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // The lock holds each write of the market. The flush of step 2 waits
    // on it, and step 3 comes while that write waits.
    let lock = rusqlite::Connection::open(dir.path().join("control.db")).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    BEAT_TO.store(2, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(200)).await;
    BEAT_TO.store(3, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(100)).await;
    stop.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
    lock.execute_batch("COMMIT").unwrap();

    let exit = tokio::time::timeout(Duration::from_secs(10), loops).await;
    exit.expect("the serving loops exit")
        .expect("the serving loops exit with no panic");
    let row = market.rows_of("slot-0").await.unwrap().remove(0);
    assert_eq!(row.state, "RETURNED");
    assert_eq!(
        stored_step(&market).await,
        Some(3),
        "the give back carries the last beat, not the step of the write in flight"
    );
    admit.abort();
}
