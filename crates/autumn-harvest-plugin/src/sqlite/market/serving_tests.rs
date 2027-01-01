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

/// The bodies of [`stall`] that started. Only one test runs it.
static STALL_STARTS: AtomicUsize = AtomicUsize::new(0);

/// Never answers. It counts each start of its body first.
#[activity(queue = "remote")]
async fn stall(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    STALL_STARTS.fetch_add(1, Ordering::SeqCst);
    std::future::pending::<()>().await;
    Ok(Value::Null)
}

/// The bodies of [`orphaned`] that started, and those that stopped. Only
/// one test runs it.
static ORPHANED_STARTS: AtomicUsize = AtomicUsize::new(0);
static ORPHANED_STOPS: AtomicUsize = AtomicUsize::new(0);

/// Counts a stop of an [`orphaned`] body when the body drops.
struct CountStop;

impl Drop for CountStop {
    fn drop(&mut self) {
        ORPHANED_STOPS.fetch_add(1, Ordering::SeqCst);
    }
}

/// Never answers. It counts its starts, and its stops when the serving
/// process drops it.
#[activity(queue = "remote")]
async fn orphaned(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    ORPHANED_STARTS.fetch_add(1, Ordering::SeqCst);
    let _stop = CountStop;
    std::future::pending::<()>().await;
    Ok(Value::Null)
}

/// The bodies of [`cut`] that started, and those that stopped. The tests
/// that run it hold [`CUT_LOCK`].
static CUT_STARTS: AtomicUsize = AtomicUsize::new(0);
static CUT_STOPS: AtomicUsize = AtomicUsize::new(0);

/// Counts a stop of a [`cut`] body when the body drops.
struct CountCut;

impl Drop for CountCut {
    fn drop(&mut self) {
        CUT_STOPS.fetch_add(1, Ordering::SeqCst);
    }
}

/// Never answers. It counts its starts, and its stops when the serving
/// process drops it.
#[activity(queue = "remote")]
async fn cut(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    CUT_STARTS.fetch_add(1, Ordering::SeqCst);
    let _stop = CountCut;
    std::future::pending::<()>().await;
    Ok(Value::Null)
}

/// Keeps the tests that run [`cut`] one at a time.
static CUT_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Opens [`gated`] bodies, one for each permit.
static GATE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);
/// The bodies of [`gated`] that started, and those that ended.
static GATED_STARTS: AtomicUsize = AtomicUsize::new(0);
static GATED_ENDS: AtomicUsize = AtomicUsize::new(0);

/// Waits for a permit of [`GATE`], then answers. It counts its starts and
/// its ends. The tests that run it hold [`GATED_LOCK`].
#[activity(queue = "remote")]
async fn gated(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    GATED_STARTS.fetch_add(1, Ordering::SeqCst);
    GATE.acquire()
        .await
        .map_err(|error| error.to_string())?
        .forget();
    GATED_ENDS.fetch_add(1, Ordering::SeqCst);
    Ok(Value::Null)
}

/// Keeps the tests that run [`gated`] one at a time.
static GATED_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Counts each attempt metric.
#[derive(Default)]
struct Attempts(AtomicUsize);

impl autumn_harvest::telemetry::MetricsRecorder for Attempts {
    fn record_activity_attempt_for_build(
        &self,
        _activity_name: &str,
        _queue: &str,
        _build_id: &str,
        _outcome: autumn_harvest::telemetry::ActivityStatus,
    ) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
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
            ("orphaned".to_owned(), orphaned_info().handler),
            ("unadmitted".to_owned(), unadmitted_info().handler),
            ("raced".to_owned(), raced_info().handler),
            ("beat_once".to_owned(), beat_once_info().handler),
            ("beat_to".to_owned(), beat_to_info().handler),
            ("gated".to_owned(), gated_info().handler),
            ("cut".to_owned(), cut_info().handler),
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
        slots: 1,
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

/// Wait up to `within` for `done` to answer `true`.
async fn wait_until(within: Duration, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < within, "the condition stays false");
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
    // A claim goes `RUNNING` before its admission. A drain in the admission
    // wait puts the claim back to `PENDING`, because no body ran. So the
    // drain waits for the body.
    wait_until(Duration::from_secs(10), || {
        STALL_STARTS.load(Ordering::SeqCst) == 1
    })
    .await;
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

/// The return reason of the one row of `slot-0`.
async fn return_reason_of(market: &Market) -> Option<String> {
    market
        .rows_of("slot-0")
        .await
        .unwrap()
        .remove(0)
        .return_reason
}

/// A body whose claim is gone stops at its next flush. The driver deletes
/// the row of a task that an expiry, a cancel or a reset took. The serving
/// loop runs one claim at a time, so the next task then runs. A Postgres
/// worker cancels a body whose claim it lost the same way. Twin of
/// `activity_claim_epoch_tests::heartbeat_flusher_cancels_the_token_when_the_lease_is_lost`.
#[tokio::test]
async fn a_body_whose_claim_is_gone_stops_and_frees_the_loop() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    market.publish("slot-0", &task("orphaned")).await.unwrap();
    let admit = admit_claims(&market);
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));
    wait_until(Duration::from_secs(10), || {
        ORPHANED_STARTS.load(Ordering::SeqCst) == 1
    })
    .await;
    market.publish("slot-1", &task("quick")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let later = market.rows_of("slot-1").await.unwrap().remove(0);
    assert_eq!(later.state, "PENDING", "the loop is busy with one claim");

    let row = market.rows_of("slot-0").await.unwrap().remove(0);
    market.delete(&row).await.unwrap();
    wait_until(Duration::from_secs(10), || {
        ORPHANED_STOPS.load(Ordering::SeqCst) == 1
    })
    .await;
    let start = Instant::now();
    loop {
        let later = market.rows_of("slot-1").await.unwrap().remove(0);
        if later.state == "DONE" {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(10), "{later:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(ORPHANED_STARTS.load(Ordering::SeqCst), 1, "no second start");
    stop.cancel();
    loops.await.unwrap();
    admit.abort();
}

/// A claim whose admission does not parse goes back unrun as a release.
/// No body ran, and the claimant read no deadline. So the driver keeps the
/// start deadline of the task, as a Postgres `release_unstarted_claim`
/// keeps it.
#[tokio::test]
async fn a_damaged_admission_gives_the_claim_back_as_a_release() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    market.publish("slot-0", &task("unadmitted")).await.unwrap();
    let damage = {
        let market = Arc::clone(&market);
        tokio::spawn(async move {
            loop {
                if let Ok(mut conn) = market.conn().await {
                    let _ = conn
                        .batch_execute(
                            "UPDATE harvest_fleet_tasks SET admission = 'not json' \
                             WHERE state = 'RUNNING' AND admission IS NULL",
                        )
                        .await;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
    };
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));
    wait_for(&market, "RETURNED", Duration::from_secs(10)).await;
    assert_eq!(return_reason_of(&market).await.as_deref(), Some("released"));
    assert_eq!(UNADMITTED_RUNS.load(Ordering::SeqCst), 0, "no body ran");
    stop.cancel();
    loops.await.unwrap();
    damage.abort();
}

/// A claim of a task past its start deadline goes back unrun as late. The
/// driver judges the deadlines again with its own clock.
#[tokio::test]
async fn a_claim_past_its_deadline_gives_the_claim_back_as_late() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    let mut late = task("unadmitted");
    late.schedule_to_start_at = Some(1);
    market.publish("slot-0", &late).await.unwrap();
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));
    wait_for(&market, "RETURNED", Duration::from_secs(10)).await;
    assert_eq!(return_reason_of(&market).await.as_deref(), Some("late"));
    assert_eq!(UNADMITTED_RUNS.load(Ordering::SeqCst), 0, "no body ran");
    stop.cancel();
    loops.await.unwrap();
}

/// A new publish of a returned task clears its return reason, so the next
/// claim starts with none.
#[tokio::test]
async fn a_new_publish_clears_the_return_reason() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    let published = task("quick");
    market.publish("slot-0", &published).await.unwrap();
    let mut conn = market.conn().await.unwrap();
    conn.batch_execute(
        "UPDATE harvest_fleet_tasks SET state = 'RETURNED', return_reason = 'released'",
    )
    .await
    .unwrap();
    assert_eq!(return_reason_of(&market).await.as_deref(), Some("released"));

    let mut again = published;
    again.reclaims = 1;
    market.publish("slot-0", &again).await.unwrap();
    assert_eq!(return_reason_of(&market).await, None);
}

/// Run one [`gated`] body on a market whose flush never comes in the test.
/// `take` runs while the body waits. The gate then opens, and the serving
/// loop posts and settles its records. Returns the attempt metrics of the
/// serving process and the return reason of the row.
async fn race_gated(lose: Lose, gated_task: RemoteTask) -> (usize, Option<String>) {
    let (attempts, reason, _) = race_gated_breaker(lose, gated_task).await;
    (attempts, reason)
}

/// [`race_gated`], with a breaker on the gated body. Also returns the
/// failures that the breaker counted.
async fn race_gated_breaker(lose: Lose, gated_task: RemoteTask) -> (usize, Option<String>, u32) {
    let take = lose != Lose::Nothing;
    let _one = GATED_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let mut bare = bare_market(dir.path());
    bare.flush = Duration::from_secs(600);
    let market = Arc::new(bare);
    market.ready().await.unwrap();
    market.publish("slot-0", &gated_task).await.unwrap();
    let admit = admit_claims(&market);
    let attempts = Arc::new(Attempts::default());
    let mut serving = serving(&market, dir.path()).await;
    serving.metrics = Arc::clone(&attempts) as Arc<dyn autumn_harvest::telemetry::MetricsRecorder>;
    let policy = autumn_harvest::policy::CircuitBreakerPolicy {
        failure_threshold: 100,
        window: Duration::from_secs(600),
        cooldown: Duration::from_secs(600),
        open_mode: autumn_harvest::policy::CircuitOpenMode::default(),
    };
    let breakers = Arc::new(
        autumn_harvest::circuit_breaker::CircuitBreakerRegistry::new(HashMap::from([(
            gated_task.name.clone(),
            policy,
        )])),
    );
    serving.breakers = Arc::clone(&breakers);
    let started = GATED_STARTS.load(Ordering::SeqCst);
    let ended = GATED_ENDS.load(Ordering::SeqCst);
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving.run(stop.clone()));
    wait_until(Duration::from_secs(10), || {
        GATED_STARTS.load(Ordering::SeqCst) > started
    })
    .await;

    let row = market.rows_of("slot-0").await.unwrap().remove(0);
    match lose {
        Lose::Nothing => {}
        Lose::Expiry => {
            assert!(market.take_for_expiry(&row).await.unwrap());
            assert!(!market.take_for_expiry(&row).await.unwrap(), "fenced");
        }
        Lose::Sweep => assert!(market.strike(&row, "RETURNED", None).await.unwrap()),
    }
    GATE.add_permits(1);
    wait_until(Duration::from_secs(10), || {
        GATED_ENDS.load(Ordering::SeqCst) > ended
    })
    .await;
    if take {
        // The failed post and the read of the reason take a few
        // milliseconds. The stop must not cut them.
        tokio::time::sleep(Duration::from_millis(500)).await;
    } else {
        wait_for(&market, "DONE", Duration::from_secs(10)).await;
    }
    // The stop comes after the body ended. The loop still posts once and
    // settles its records before it exits.
    stop.cancel();
    loops.await.unwrap();
    admit.abort();
    let failures = breakers
        .snapshot(&gated_task.name, std::time::Instant::now())
        .map_or(0, |snapshot| snapshot.rolling_failure_count);
    (
        attempts.0.load(Ordering::SeqCst),
        return_reason_of(&market).await,
        failures,
    )
}

/// What takes the claim of a [`gated`] body while it waits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lose {
    Nothing,
    Expiry,
    Sweep,
}

/// The market expiry takes a claim while its body runs, and the body then
/// ends. The post finds the claim gone and the reason `expired`. So the
/// serving process records no attempt: the driver of the expiry records it.
/// Twin of
/// `activity_timeout_retry_tests::a_failed_write_on_a_held_claim_leaves_the_count_to_the_enforcer`.
#[tokio::test]
async fn an_expiry_that_takes_the_claim_leaves_the_attempt_to_the_driver() {
    let (attempts, reason, failures) = race_gated_breaker(Lose::Expiry, task("gated")).await;
    assert_eq!(reason.as_deref(), Some("expired"));
    assert_eq!(attempts, 0, "the serving process records nothing");
    assert_eq!(failures, 0, "the expiry on the driver counts the breaker");
}

/// A post that wins the race records the attempt on the serving process,
/// once.
#[tokio::test]
async fn a_post_that_wins_the_race_records_the_attempt_once() {
    let (attempts, reason) = race_gated(Lose::Nothing, task("gated")).await;
    assert_eq!(reason, None);
    assert_eq!(attempts, 1);
}

/// A give back at a stop writes the reason `stopped`. The driver then
/// records no attempt for it, because a live claimant records its own.
#[tokio::test]
async fn a_give_back_at_a_stop_writes_the_reason_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    market.publish("slot-0", &task("beat_once")).await.unwrap();
    let admit = admit_claims(&market);
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving(&market, dir.path()).await.run(stop.clone()));
    wait_for(&market, "RUNNING", Duration::from_secs(10)).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    market.drain();
    market.release_in_flight().await;
    wait_for(&market, "RETURNED", Duration::from_secs(10)).await;
    assert_eq!(return_reason_of(&market).await.as_deref(), Some("stopped"));
    stop.cancel();
    loops.await.unwrap();
    admit.abort();
}

/// A sweep returns the claim of a live but silent claimant, and its body
/// then ends. The task has a heartbeat timeout, so the reclaim on the
/// driver records the attempt. The serving process records nothing. Twin
/// of `poison_pill_tests::orphan_at_threshold_is_quarantined`, whose
/// enforcer counts the timeout of a dead worker.
#[tokio::test]
async fn a_sweep_that_takes_a_timed_claim_leaves_the_attempt_to_the_driver() {
    let timed = RemoteTask {
        heartbeat_timeout_ms: Some(1_000),
        ..task("gated")
    };
    let (attempts, reason, failures) = race_gated_breaker(Lose::Sweep, timed).await;
    assert_eq!(reason, None);
    assert_eq!(attempts, 0, "the reclaim on the driver records it");
    assert_eq!(
        failures, 1,
        "the reclaim reports no breaker, so the body does"
    );
}

/// A sweep returns the claim of a task with no attempt timeout. No reclaim
/// records such an attempt, so the serving process records its body once.
#[tokio::test]
async fn a_sweep_that_takes_an_untimed_claim_leaves_the_attempt_to_the_body() {
    let (attempts, _) = race_gated(Lose::Sweep, task("gated")).await;
    assert_eq!(attempts, 1);
}

/// A give back at a stop that the row took owns the attempt of the body.
/// The driver returns a `stopped` row with no record, and can publish the
/// task again with more reclaims before the body settles. A read of the
/// row then looks like a sweep. So the body commits with no read.
#[test]
fn a_taken_give_back_at_a_stop_leaves_the_attempt_to_the_body() {
    assert!(super::body_owns(Some(true), false), "a taken post");
    assert!(super::body_owns(None, true), "a taken give back");
    assert!(
        !super::body_owns(None, false),
        "a lost give back reads the row"
    );
    assert!(
        !super::body_owns(Some(false), false),
        "a lost post reads the row"
    );
}

/// What takes the claim of a [`cut`] body while it runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Cut {
    /// A sweep returns the claim.
    Sweep,
    /// The market expiry takes the claim.
    Expiry,
    /// A cancel deletes the row.
    Delete,
    /// The process stops.
    Stop,
}

/// Run one [`cut`] body of `cut_task` behind a breaker, take its claim as
/// `how` says, and wait for the body to drop. Returns the failures that the
/// breaker of the serving process counted.
async fn cut_body(how: Cut, cut_task: RemoteTask) -> u32 {
    let _one = CUT_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let mut bare = bare_market(dir.path());
    bare.flush = Duration::from_millis(50);
    let market = Arc::new(bare);
    market.ready().await.unwrap();
    market.publish("slot-0", &cut_task).await.unwrap();
    let admit = admit_claims(&market);
    let mut serving = serving(&market, dir.path()).await;
    let policy = autumn_harvest::policy::CircuitBreakerPolicy {
        failure_threshold: 100,
        window: Duration::from_secs(600),
        cooldown: Duration::from_secs(600),
        open_mode: autumn_harvest::policy::CircuitOpenMode::default(),
    };
    let breakers = Arc::new(
        autumn_harvest::circuit_breaker::CircuitBreakerRegistry::new(HashMap::from([(
            cut_task.name.clone(),
            policy,
        )])),
    );
    serving.breakers = Arc::clone(&breakers);
    let started = CUT_STARTS.load(Ordering::SeqCst);
    let stopped = CUT_STOPS.load(Ordering::SeqCst);
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving.run(stop.clone()));
    wait_until(Duration::from_secs(10), || {
        CUT_STARTS.load(Ordering::SeqCst) > started
    })
    .await;

    let row = market.rows_of("slot-0").await.unwrap().remove(0);
    match how {
        Cut::Sweep => assert!(market.strike(&row, "RETURNED", None).await.unwrap()),
        Cut::Expiry => assert!(market.take_for_expiry(&row).await.unwrap()),
        Cut::Delete => market.delete(&row).await.unwrap(),
        Cut::Stop => stop.cancel(),
    }
    wait_until(Duration::from_secs(10), || {
        CUT_STOPS.load(Ordering::SeqCst) > stopped
    })
    .await;
    stop.cancel();
    loops.await.unwrap();
    admit.abort();
    breakers
        .snapshot(&cut_task.name, std::time::Instant::now())
        .map_or(0, |snapshot| snapshot.rolling_failure_count)
}

/// A sweep reclaims the claim of a task with a heartbeat timeout while its
/// body runs. The next fence check cuts the body, so no records come. The
/// reclaim on the driver records the attempt and reports no breaker, so
/// the cut reports the timeout to the breaker of the serving process. Twin
/// of `activity_claim_epoch_tests::heartbeat_flusher_cancels_the_token_when_the_lease_is_lost`,
/// whose timeout enforcer counts the breaker of a lost claim.
#[tokio::test]
async fn a_fence_check_that_cuts_a_swept_timed_body_counts_the_breaker() {
    let timed = RemoteTask {
        heartbeat_timeout_ms: Some(60_000),
        ..task("cut")
    };
    assert_eq!(cut_body(Cut::Sweep, timed).await, 1);
}

/// A sweep of a task with a start-to-close timeout counts the same way.
#[tokio::test]
async fn a_fence_check_that_cuts_a_swept_start_to_close_body_counts_the_breaker() {
    let timed = RemoteTask {
        start_to_close_ms: Some(60_000),
        ..task("cut")
    };
    assert_eq!(cut_body(Cut::Sweep, timed).await, 1);
}

/// A sweep of a task with no attempt timeout records no attempt on the
/// driver. So the cut body reports nothing to its breaker.
#[tokio::test]
async fn a_fence_check_that_cuts_a_swept_untimed_body_counts_nothing() {
    assert_eq!(cut_body(Cut::Sweep, task("cut")).await, 0);
}

/// The market expiry counts the breaker on the driver. So the cut body
/// reports nothing to the breaker of the serving process.
#[tokio::test]
async fn a_fence_check_that_cuts_an_expired_body_counts_nothing() {
    let timed = RemoteTask {
        heartbeat_timeout_ms: Some(60_000),
        ..task("cut")
    };
    assert_eq!(cut_body(Cut::Expiry, timed).await, 0);
}

/// A cancel deletes the row. The call did not fail, so the cut body
/// reports nothing to its breaker.
#[tokio::test]
async fn a_fence_check_that_cuts_a_cancelled_body_counts_nothing() {
    let timed = RemoteTask {
        heartbeat_timeout_ms: Some(60_000),
        ..task("cut")
    };
    assert_eq!(cut_body(Cut::Delete, timed).await, 0);
}

/// A stop cuts the body. The call did not fail, so the body reports
/// nothing to its breaker.
#[tokio::test]
async fn a_stop_that_cuts_a_timed_body_counts_nothing() {
    let timed = RemoteTask {
        heartbeat_timeout_ms: Some(60_000),
        ..task("cut")
    };
    assert_eq!(cut_body(Cut::Stop, timed).await, 0);
}

/// A process runs up to its slot count of claims at once, as a Postgres
/// worker runs up to `max_concurrent_activities` activity tasks. A full set
/// of slots claims nothing more. The next claim starts when one body ends.
/// Twin of `claim_concurrency_tests::concurrent_claims_never_exceed_the_activity_permits`.
#[tokio::test]
async fn a_process_runs_up_to_its_slot_count_of_claims_at_once() {
    let _one = GATED_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    for slot in 0..3 {
        market
            .publish(&format!("slot-{slot}"), &task("gated"))
            .await
            .unwrap();
    }
    let admit = admit_claims(&market);
    let mut serving = serving(&market, dir.path()).await;
    serving.slots = 2;
    let started = GATED_STARTS.load(Ordering::SeqCst);
    let ended = GATED_ENDS.load(Ordering::SeqCst);
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving.run(stop.clone()));
    wait_until(Duration::from_secs(10), || {
        GATED_STARTS.load(Ordering::SeqCst) == started + 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        GATED_STARTS.load(Ordering::SeqCst),
        started + 2,
        "a full set of slots claims nothing more"
    );

    GATE.add_permits(1);
    wait_until(Duration::from_secs(10), || {
        GATED_STARTS.load(Ordering::SeqCst) == started + 3
    })
    .await;
    GATE.add_permits(2);
    wait_until(Duration::from_secs(10), || {
        GATED_ENDS.load(Ordering::SeqCst) == ended + 3
    })
    .await;
    for slot in 0..3 {
        let start = Instant::now();
        loop {
            let row = market
                .rows_of(&format!("slot-{slot}"))
                .await
                .unwrap()
                .remove(0);
            if row.state == "DONE" {
                break;
            }
            assert!(start.elapsed() < Duration::from_secs(10), "{row:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    stop.cancel();
    loops.await.unwrap();
    admit.abort();
}

/// A stop with claims in flight gives each claim back, and the loop ends
/// only after the last one. Twin of
/// `claim_concurrency_tests::no_claim_starts_after_a_concurrent_worker_stops`.
#[tokio::test]
async fn a_stop_gives_back_each_claim_in_flight() {
    let _one = CUT_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let market = market(dir.path());
    market.ready().await.unwrap();
    for slot in 0..2 {
        market
            .publish(&format!("slot-{slot}"), &task("cut"))
            .await
            .unwrap();
    }
    let admit = admit_claims(&market);
    let mut serving = serving(&market, dir.path()).await;
    serving.slots = 4;
    let started = CUT_STARTS.load(Ordering::SeqCst);
    let stop = CancellationToken::new();
    let loops = tokio::spawn(serving.run(stop.clone()));
    wait_until(Duration::from_secs(10), || {
        CUT_STARTS.load(Ordering::SeqCst) == started + 2
    })
    .await;
    stop.cancel();
    loops.await.unwrap();
    admit.abort();
    for slot in 0..2 {
        let row = market
            .rows_of(&format!("slot-{slot}"))
            .await
            .unwrap()
            .remove(0);
        assert_eq!(row.state, "RETURNED", "{row:?}");
        assert_eq!(row.return_reason.as_deref(), Some("stopped"), "{row:?}");
    }
}
