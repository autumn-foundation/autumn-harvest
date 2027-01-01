//! The workflow task budget of a decision claim in the market.
//!
//! The decider bounds the body of a claimed decision with the budget of
//! the driver. A decider whose thread blocks cannot post a cut verdict. So
//! the serving process beats each decision claim, in the task that polls
//! the decision. The driver cuts a claim whose beat stops for twice the
//! budget, on its own clock. A late verdict of that claim changes nothing.

// The `#[workflow]` macro needs an `async fn` and reads an unused input.
#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use std::sync::atomic::{AtomicI64, Ordering};

use autumn_harvest::prelude::*;
use autumn_harvest_sqlite::StartOptions;

use super::*;

/// The file of the rows of this suite.
const KEY: &str = "slot-0";

/// Never ends its first decision.
#[workflow]
async fn hung_flow(_ctx: &WorkflowContext, _input: Value) -> Result<Value, String> {
    std::future::pending::<()>().await;
    Ok(Value::Null)
}

/// A market on a fresh control database in `dir` that serves `remote`,
/// with its table.
async fn ready_market(dir: &std::path::Path) -> Market {
    let market = bare_market(dir);
    market.ready().await.unwrap();
    market
}

/// A market on a fresh control database in `dir` that serves `remote`.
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

/// A driver in memory that publishes the decisions of the `remote` queue,
/// with a clock that the test moves.
fn driver() -> (SqliteRuntime, Arc<AtomicI64>) {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&hung_flow_info());
    rt.set_served_queues(Some(vec!["default".to_owned()]));
    rt.set_decision_market(true);
    let clock = Arc::new(AtomicI64::new(now_ms()));
    let read = Arc::clone(&clock);
    rt.set_clock(move || jiff::Timestamp::from_millisecond(read.load(Ordering::SeqCst)).unwrap());
    (rt, clock)
}

/// A decider in memory that registers [`hung_flow`].
fn decider() -> SqliteRuntime {
    let mut rt = SqliteRuntime::open_in_memory().unwrap();
    rt.register_workflow(&hung_flow_info());
    rt.set_worker_id("w-1");
    rt
}

/// Start a run of [`hung_flow`] on `remote`, and take its decision.
async fn publish(rt: &mut SqliteRuntime) -> RemoteDecision {
    let exec = rt
        .start_workflow_with_options(
            "hung_flow",
            Value::Null,
            StartOptions::new().queue("remote"),
        )
        .unwrap()
        .exec_id;
    rt.run_until_blocked(exec).await.unwrap();
    let mut decisions = rt.take_remote_decisions();
    assert_eq!(decisions.len(), 1, "{decisions:?}");
    decisions.remove(0)
}

/// The one row of [`KEY`], if any.
async fn row(market: &Market) -> Option<Row> {
    market.rows_of(KEY).await.unwrap().pop()
}

/// Claim the one decision of `market` for `w-1`.
async fn claim(market: &Market) -> DecisionClaim {
    market
        .claim_decision(&["hung_flow".to_owned()], "w-1")
        .await
        .unwrap()
        .expect("a pending decision")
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
                    let _ =
                        reply.send(super::super::driver::apply_decision(&mut rt, verdict).await);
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

/// The serving loops of the worker `w-1` on `market`, with `decider`.
async fn serving(market: &Arc<Market>, dir: &std::path::Path, decider: SqliteRuntime) -> Serving {
    let workers = Workers::open(None, dir.join("control.db"), &[], None, "w-1".to_owned())
        .await
        .unwrap();
    Serving {
        market: Arc::clone(market),
        workers: Arc::new(workers),
        handlers: HashMap::new(),
        state: autumn_harvest::context::empty_shared_state(),
        codecs: PayloadCodecs::default(),
        worker_id: "w-1".to_owned(),
        fleet: Arc::new(OnceLock::new()),
        decider: Mutex::new(Some(decider)),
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

/// A serving process beats the claim of the decision that it decides. The
/// beat runs in the task that polls the decision, so a body that blocks
/// its thread stops the beat too.
#[tokio::test]
async fn a_serving_decider_beats_its_decision_claim() {
    let dir = tempfile::tempdir().unwrap();
    let mut bare = ready_market(dir.path()).await;
    bare.decision_beat = Duration::from_millis(40);
    let market = Arc::new(bare);
    let (mut rt, _clock) = driver();
    let decision = publish(&mut rt).await;
    market.publish_decision(KEY, &decision).await.unwrap();
    let stop = CancellationToken::new();
    let serving = serving(&market, dir.path(), decider()).await;
    let run = tokio::spawn(serving.run(stop.clone()));

    let start = Instant::now();
    let first = loop {
        if let Some(row) = row(&market).await
            && row.state == "RUNNING"
        {
            break row.updated_at;
        }
        assert!(start.elapsed() < Duration::from_secs(5), "no claim");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let later = row(&market).await.expect("the claim stays");

    assert_eq!(later.state, "RUNNING");
    assert!(later.updated_at > first, "{} <= {first}", later.updated_at);
    stop.cancel();
    run.await.unwrap();
}

/// A stop while a beat write waits for the database lets the write end.
/// The serving loop then exits cleanly, also on a current-thread runtime.
/// The loop never drops a database call in flight, so the claim goes back.
#[tokio::test]
async fn a_stop_during_a_decision_beat_write_exits_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let mut bare = ready_market(dir.path()).await;
    bare.decision_beat = Duration::from_millis(40);
    let market = Arc::new(bare);
    let (mut rt, _clock) = driver();
    let decision = publish(&mut rt).await;
    market.publish_decision(KEY, &decision).await.unwrap();
    let stop = CancellationToken::new();
    let serving = serving(&market, dir.path(), decider()).await;
    let run = tokio::spawn(serving.run(stop.clone()));
    let start = Instant::now();
    while row(&market).await.is_none_or(|row| row.state != "RUNNING") {
        assert!(start.elapsed() < Duration::from_secs(5), "no claim");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // The lock holds each write of the market, so the next beat waits.
    let lock = rusqlite::Connection::open(dir.path().join("control.db")).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    stop.cancel();
    tokio::time::sleep(Duration::from_millis(100)).await;
    lock.execute_batch("COMMIT").unwrap();

    let exit = tokio::time::timeout(Duration::from_secs(10), run).await;
    exit.expect("the serving loop exits")
        .expect("the serving loop exits with no panic");
    let back = row(&market).await.expect("the row stays");
    assert_ne!(back.state, "RUNNING", "the stopped claim goes back");
}

/// A beat moves only a current claim.
#[tokio::test]
async fn a_decision_beat_moves_only_a_current_claim() {
    let dir = tempfile::tempdir().unwrap();
    let market = ready_market(dir.path()).await;
    let (mut rt, _clock) = driver();
    market
        .publish_decision(KEY, &publish(&mut rt).await)
        .await
        .unwrap();
    let claim = claim(&market).await;
    let claimed = row(&market).await.unwrap().updated_at;
    tokio::time::sleep(Duration::from_millis(5)).await;

    assert!(market.beat_decision(&claim).await.unwrap());
    assert!(row(&market).await.unwrap().updated_at > claimed);

    assert!(market.give_back(&claim.fence(), None).await.unwrap());
    assert!(!market.beat_decision(&claim).await.unwrap(), "a lost claim");
}

/// The withdraw of a stalled claim holds only while the claim shows the
/// beat that the driver saw. A claim that beat since then stays.
#[tokio::test]
async fn a_stalled_claim_is_withdrawn_only_at_the_beat_that_the_driver_saw() {
    let dir = tempfile::tempdir().unwrap();
    let market = ready_market(dir.path()).await;
    let (mut rt, _clock) = driver();
    market
        .publish_decision(KEY, &publish(&mut rt).await)
        .await
        .unwrap();
    let claim = claim(&market).await;
    let seen = row(&market).await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(market.beat_decision(&claim).await.unwrap());

    assert!(!market.withdraw_stalled(&seen).await.unwrap(), "it beat");
    assert!(row(&market).await.is_some());

    let current = row(&market).await.unwrap();
    assert!(market.withdraw_stalled(&current).await.unwrap());
    assert!(row(&market).await.is_none());
    assert!(!market.withdraw_stalled(&current).await.unwrap(), "once");
}

/// A sync cuts a claim with no beat for twice the budget, on the clock of
/// the driver. The row goes, the run keeps its history, and a late verdict
/// of the claim finds no claim.
#[tokio::test]
async fn a_sync_cuts_a_stalled_decision_claim() {
    let dir = tempfile::tempdir().unwrap();
    let market = ready_market(dir.path()).await;
    let (mut rt, clock) = driver();
    let decision = publish(&mut rt).await;
    let exec = decision.exec_id;
    market.publish_decision(KEY, &decision).await.unwrap();
    let claim = claim(&market).await;
    let sender = drive(rt);
    let own = sender.downgrade();
    let none = Fresh {
        tasks: &[],
        decisions: &[],
    };

    let running = on_driver(&sender, |rt| rt.remote_decisions_running().unwrap()).await;
    market.sync(KEY, none, &running, &own).await.unwrap();
    clock.fetch_add(120_000, Ordering::SeqCst);
    market.sync(KEY, none, &running, &own).await.unwrap();
    assert_eq!(
        row(&market).await.unwrap().state,
        "RUNNING",
        "at the window"
    );

    clock.fetch_add(1, Ordering::SeqCst);
    market.sync(KEY, none, &running, &own).await.unwrap();

    assert!(row(&market).await.is_none(), "the stalled claim goes");
    let verdict = RemoteVerdict {
        decision_id: decision.decision_id.clone(),
        exec_id: exec,
        tail_seq: decision.tail_seq,
        worker_id: "w-1".to_owned(),
        cycle: autumn_harvest_sqlite::remote_decision::WireCycle::task_failed("late".to_owned()),
        revision: autumn_harvest_sqlite::DECIDER_REVISION,
        build: String::new(),
    };
    assert!(!market.post_verdict(&claim, &verdict).await.unwrap());
    let (state, waiting, fresh) = on_driver(&sender, move |rt| {
        let waiting = rt.remote_decisions_running().unwrap().len();
        let state = rt.describe(exec).unwrap().summary.state.value().cloned();
        (state, waiting, rt.take_remote_decisions().len())
    })
    .await;
    assert_eq!(state.as_deref(), Some("RUNNING"));
    assert_eq!((waiting, fresh), (0, 0), "the cut drops the decision");
}

/// Work that needs `steps` polls of 100 ms each. A step starts only when
/// its task polls the work, as a decision body or a local attempt does.
async fn polled_work(steps: u32) {
    for _ in 0..steps {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A slow beat write does not pause the work beside it. So time in the
/// market never counts against the budget of the work.
#[tokio::test(start_paused = true)]
async fn a_slow_beat_write_does_not_pause_the_work() {
    let beats = Arc::new(AtomicI64::new(0));
    let counted = Arc::clone(&beats);
    let work = beat_beside(
        polled_work(100),
        std::future::pending(),
        Duration::from_secs(1),
        move || {
            let counted = Arc::clone(&counted);
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(900)).await;
                true
            }
        },
    );

    let out = tokio::time::timeout(Duration::from_secs(11), work)
        .await
        .map(|ended| ended.out);

    assert_eq!(out, Ok(Some(())), "the work ends within its own time");
    assert!(
        beats.load(Ordering::SeqCst) >= 9,
        "the beats ran beside the work"
    );
}

/// A beat write that never answers does not stop the work beside it.
#[tokio::test(start_paused = true)]
async fn a_hung_beat_write_does_not_stop_the_work() {
    let work = beat_beside(
        polled_work(30),
        std::future::pending(),
        Duration::from_secs(1),
        std::future::pending::<bool>,
    );

    let out = tokio::time::timeout(Duration::from_secs(4), work)
        .await
        .map(|ended| ended.out);

    assert_eq!(out, Ok(Some(())));
}

/// A beat that finds its claim gone ends the work with no output.
#[tokio::test(start_paused = true)]
async fn a_lost_beat_ends_the_work() {
    let work = beat_beside(
        std::future::pending::<()>(),
        std::future::pending(),
        Duration::from_secs(1),
        || async { false },
    );

    let out = tokio::time::timeout(Duration::from_secs(2), work)
        .await
        .map(|ended| ended.out);

    assert_eq!(out, Ok(None));
}

/// A halt while a beat write runs ends the work at once. The write still
/// runs to its end in its own task, so no database call drops in flight.
#[tokio::test(start_paused = true)]
async fn a_halt_during_a_beat_write_lets_the_write_end() {
    let ended = Arc::new(AtomicI64::new(0));
    let mark = Arc::clone(&ended);
    let halt = tokio::time::sleep(Duration::from_millis(1_500));
    let work = beat_beside(
        std::future::pending::<()>(),
        halt,
        Duration::from_secs(1),
        move || {
            let mark = Arc::clone(&mark);
            async move {
                tokio::time::sleep(Duration::from_secs(2)).await;
                mark.fetch_add(1, Ordering::SeqCst);
                true
            }
        },
    );

    let out = tokio::time::timeout(Duration::from_secs(2), work)
        .await
        .expect("the halt ends the work");
    assert_eq!(out.out, None);
    let write = out.writing.expect("the write is still in flight");
    assert_eq!(ended.load(Ordering::SeqCst), 0, "the write has not ended");
    assert!(write.await.unwrap(), "the write runs to its end");
    assert_eq!(ended.load(Ordering::SeqCst), 1);
}
