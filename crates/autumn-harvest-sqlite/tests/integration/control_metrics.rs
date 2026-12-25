//! The pause, schedule, throttle and rate-limit metrics that the `SQLite`
//! runtime records.
//!
//! Postgres records `harvest.workflow.paused` when a pause changes the run,
//! and `harvest.workflow.pause_duration` when a resume changes it. Its
//! manual trigger route records `harvest.schedule.manual_trigger` with the
//! outcome of the call. Its tick records `harvest.schedule.fire_attempts`
//! for each due slot that it claims. Each start that a throttle holds
//! records `harvest.workflow.start_throttled`. Each activity task that waits
//! for a rate token records `harvest.rate_limit.throttled`. This runtime
//! records the same calls on the recorder of `set_metrics`, with the same
//! labels.

// The `#[workflow]` macro references its input param through expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` or `#[activity]` must be `async`, even with no `.await`.
#![allow(clippy::unused_async)]

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autumn_harvest::policy::{OverlapPolicy, Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::telemetry::MetricsRecorder;
use autumn_harvest_sqlite::{Admission, ScheduleTrigger, SqliteRuntime, StartOptions};
use jiff::Timestamp;
use serde_json::{Value, json};

/// 2026-01-01T00:00:00Z in epoch milliseconds.
const T0: i64 = 1_767_225_600_000;
const MINUTE: i64 = 60_000;

/// Waits for `go`.
#[workflow]
async fn cm_waiter(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go").await.map_err(|e| e.to_string())?;
    Ok(n)
}

/// Completes at once. Its throttle allows one start an hour.
#[workflow(throttle(rate = "1/h", burst = 1))]
async fn cm_paced(_ctx: &WorkflowContext, n: Value) -> Result<Value, String> {
    Ok(n)
}

#[activity(rate_limit_rps = 1.0)]
async fn cm_send(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// A rate-limited activity whose bucket key is not its name. So a throttle
/// test can tell a label of the activity name from one of the bucket key.
#[activity(rate_limit_rps = 1.0, rate_limit_key = "cm_relay_bucket")]
async fn cm_relay(_ctx: &ActivityContext, n: i64) -> Result<i64, String> {
    Ok(n)
}

/// Runs `cm_relay` once.
#[workflow]
async fn cm_relayer(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&cm_relay_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// Runs `cm_send` once.
#[workflow]
async fn cm_mailer(ctx: &WorkflowContext, n: i64) -> Result<i64, String> {
    ctx.execute_activity(&cm_send_info(), n)
        .await
        .map_err(|e| e.to_string())
}

/// One recorded call, in a form that a test compares.
#[derive(Debug, Clone, PartialEq)]
enum Call {
    Paused(String, String),
    PauseDuration(String, String, f64),
    ManualTrigger(String, String),
    FireAttempt(String, String),
    StartThrottled(String),
    RateThrottled(String),
    Tokens(String, f64),
    Refill(String, f64),
}

/// Records each call of this slice.
#[derive(Default)]
struct Spy(Mutex<Vec<Call>>);

impl Spy {
    fn push(&self, call: Call) {
        self.0.lock().unwrap().push(call);
    }

    fn calls(&self) -> Vec<Call> {
        self.0.lock().unwrap().clone()
    }

    fn clear(&self) {
        self.0.lock().unwrap().clear();
    }

    fn select(&self, keep: impl Fn(&Call) -> bool) -> Vec<Call> {
        self.calls().into_iter().filter(|c| keep(c)).collect()
    }
}

impl MetricsRecorder for Spy {
    fn record_workflow_paused(&self, workflow_name: &str, queue: &str) {
        self.push(Call::Paused(workflow_name.to_owned(), queue.to_owned()));
    }

    fn record_workflow_pause_duration(&self, workflow_name: &str, queue: &str, duration_secs: f64) {
        self.push(Call::PauseDuration(
            workflow_name.to_owned(),
            queue.to_owned(),
            duration_secs,
        ));
    }

    fn record_schedule_manual_trigger(&self, schedule_name: &str, outcome: &str) {
        self.push(Call::ManualTrigger(
            schedule_name.to_owned(),
            outcome.to_owned(),
        ));
    }

    fn record_schedule_fire_attempt(&self, schedule_name: &str, outcome: &str) {
        self.push(Call::FireAttempt(
            schedule_name.to_owned(),
            outcome.to_owned(),
        ));
    }

    fn record_start_throttled(&self, workflow_name: &str) {
        self.push(Call::StartThrottled(workflow_name.to_owned()));
    }

    fn record_rate_limit_throttled(&self, activity: &str) {
        self.push(Call::RateThrottled(activity.to_owned()));
    }

    fn record_rate_limit_tokens_available(&self, key: &str, tokens: f64) {
        self.push(Call::Tokens(key.to_owned(), tokens));
    }

    fn record_rate_limit_refill_rate(&self, key: &str, refill_rate: f64) {
        self.push(Call::Refill(key.to_owned(), refill_rate));
    }
}

/// A runtime on a file, with its clock in epoch milliseconds.
struct Fixture {
    dir: tempfile::TempDir,
    clock: Arc<AtomicI64>,
    spy: Arc<Spy>,
    rt: SqliteRuntime,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut rt = SqliteRuntime::open(dir.path().join("cm.db")).unwrap();
        rt.register_workflow(&cm_waiter_info());
        rt.register_workflow(&cm_paced_info());
        rt.register_workflow(&cm_mailer_info());
        rt.register_workflow(&cm_relayer_info());
        rt.register_activity(&cm_send_info());
        rt.register_activity(&cm_relay_info());
        let clock = Arc::new(AtomicI64::new(T0));
        let ticks = clock.clone();
        rt.set_clock(move || Timestamp::from_millisecond(ticks.load(Ordering::SeqCst)).unwrap());
        let spy = Arc::new(Spy::default());
        rt.set_metrics(spy.clone());
        Self {
            dir,
            clock,
            spy,
            rt,
        }
    }

    fn now(&self) -> Timestamp {
        Timestamp::from_millisecond(self.clock.load(Ordering::SeqCst)).unwrap()
    }

    fn advance(&self, ms: i64) {
        self.clock.fetch_add(ms, Ordering::SeqCst);
    }

    fn triggers(&self) -> Vec<Call> {
        self.spy
            .select(|c| matches!(c, Call::ManualTrigger(..) | Call::StartThrottled(..)))
    }
}

fn trigger(name: &str, outcome: &str) -> Call {
    Call::ManualTrigger(name.to_owned(), outcome.to_owned())
}

fn every_minute(workflow: &str) -> WorkflowSchedule {
    WorkflowSchedule::new(workflow, Schedule::Interval(Duration::from_secs(60)))
        .with_input(json!(5))
}

/// A pause records `harvest.workflow.paused` once, as Postgres gates it on
/// `newly_paused`. A resume records the time that the run spent paused,
/// once, as Postgres gates it on `newly_resumed`.
#[tokio::test]
async fn a_pause_and_a_resume_record_their_metrics_once() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("cm_waiter", json!(1)).unwrap();
    f.rt.run_until_blocked(exec).await.unwrap();

    f.rt.pause_workflow(exec, Some("incident"), "ops").unwrap();
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    assert_eq!(
        f.spy.calls(),
        vec![Call::Paused("cm_waiter".into(), "default".into())],
        "a repeat pause changes nothing, so it records nothing"
    );

    f.spy.clear();
    f.advance(5_000);
    f.rt.resume_workflow(exec, "ops").unwrap();
    f.rt.resume_workflow(exec, "ops").unwrap();
    assert_eq!(
        f.spy.calls(),
        vec![Call::PauseDuration(
            "cm_waiter".into(),
            "default".into(),
            5.0
        )],
        "a no-op resume records no sample"
    );
}

/// The pause ceiling resumes the run. That resume records its duration, as
/// the Postgres auto-resume scanner does through the resume.
#[tokio::test]
async fn an_auto_resume_records_the_pause_duration() {
    let mut f = Fixture::new();
    f.rt.set_max_workflow_pause_duration(Duration::from_secs(60));
    let exec = f.rt.start_workflow("cm_waiter", json!(1)).unwrap();
    f.rt.run_until_blocked(exec).await.unwrap();
    f.rt.pause_workflow(exec, None, "ops").unwrap();
    f.spy.clear();

    f.advance(61_000);
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    assert_eq!(
        f.spy
            .select(|c| matches!(c, Call::PauseDuration(..) | Call::Paused(..))),
        vec![Call::PauseDuration(
            "cm_waiter".into(),
            "default".into(),
            61.0
        )]
    );
}

/// Each manual trigger records one `harvest.schedule.manual_trigger` with
/// its outcome and the workflow name, as the Postgres route does.
#[tokio::test]
async fn a_manual_trigger_records_its_outcome() {
    let mut f = Fixture::new();
    f.rt.upsert_schedule(&every_minute("cm_waiter").with_overlap_policy(OverlapPolicy::Skip))
        .unwrap();

    let fired = f.rt.trigger_schedule("cm_waiter", false, None).unwrap();
    assert!(matches!(fired, ScheduleTrigger::Fired { .. }), "{fired:?}");
    let skipped = f.rt.trigger_schedule("cm_waiter", false, None).unwrap();
    assert!(
        matches!(skipped, ScheduleTrigger::SkippedOverlap { .. }),
        "{skipped:?}"
    );
    f.rt.pause_schedule("cm_waiter").unwrap();
    let paused = f.rt.trigger_schedule("cm_waiter", false, None).unwrap();
    assert!(matches!(paused, ScheduleTrigger::Paused), "{paused:?}");

    assert_eq!(
        f.triggers(),
        vec![
            trigger("cm_waiter", "fired"),
            trigger("cm_waiter", "skipped_overlap"),
            trigger("cm_waiter", "rejected_paused"),
        ]
    );
}

/// A trigger at `max_runs` records `rejected_exhausted`. A trigger that the
/// start throttle holds records `harvest.workflow.start_throttled` and then
/// `deferred`, in the order of the Postgres route.
#[tokio::test]
async fn a_held_and_an_exhausted_trigger_record_their_outcomes() {
    let mut f = Fixture::new();
    f.rt.upsert_schedule(
        &every_minute("cm_paced")
            .with_overlap_policy(OverlapPolicy::AllowAll)
            .with_max_runs(2),
    )
    .unwrap();

    let first = f.rt.trigger_schedule("cm_paced", false, None).unwrap();
    assert!(matches!(first, ScheduleTrigger::Fired { .. }), "{first:?}");
    let held = f.rt.trigger_schedule("cm_paced", false, None).unwrap();
    assert!(matches!(held, ScheduleTrigger::Deferred { .. }), "{held:?}");
    let spent = f.rt.trigger_schedule("cm_paced", false, None).unwrap();
    assert!(matches!(spent, ScheduleTrigger::Exhausted), "{spent:?}");

    assert_eq!(
        f.triggers(),
        vec![
            trigger("cm_paced", "fired"),
            Call::StartThrottled("cm_paced".into()),
            trigger("cm_paced", "deferred"),
            trigger("cm_paced", "rejected_exhausted"),
        ]
    );
}

/// Each due slot that the tick takes records one `claimed` fire attempt,
/// with the workflow name, as the Postgres claim does. One writer owns the
/// file, so no tick loses a race.
#[tokio::test]
async fn a_due_slot_records_one_claimed_fire_attempt() {
    let mut f = Fixture::new();
    f.rt.upsert_schedule(&every_minute("cm_waiter")).unwrap();
    f.advance(MINUTE + 1_000);
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    f.rt.poll_once_as_of(f.now()).await.unwrap();

    assert_eq!(
        f.spy.select(|c| matches!(c, Call::FireAttempt(..))),
        vec![Call::FireAttempt("cm_waiter".into(), "claimed".into())]
    );
}

/// A slot that the start throttle holds records
/// `harvest.workflow.start_throttled`, as the Postgres tick does.
#[tokio::test]
async fn a_held_slot_records_a_throttled_start() {
    let mut f = Fixture::new();
    f.rt.upsert_schedule(&every_minute("cm_paced").with_overlap_policy(OverlapPolicy::AllowAll))
        .unwrap();
    f.advance(MINUTE + 1_000);
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::StartThrottled(..))),
        Vec::<Call>::new(),
        "the first slot takes the one token"
    );

    f.advance(MINUTE);
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::StartThrottled(..))),
        vec![Call::StartThrottled("cm_paced".into())]
    );
}

/// Each start that the throttle holds records
/// `harvest.workflow.start_throttled{workflow}`. A retry that attaches to
/// the held row counts again, as each Postgres `Deferred` does.
#[tokio::test]
async fn a_held_start_records_a_throttled_start() {
    let mut f = Fixture::new();
    let start = |rt: &mut SqliteRuntime, id: &str| {
        rt.admit_start("cm_paced", json!(1), StartOptions::new().workflow_id(id))
            .unwrap()
    };
    let first = start(&mut f.rt, "a");
    assert!(matches!(first, Admission::Started(_)), "{first:?}");
    let held = start(&mut f.rt, "b");
    assert!(matches!(held, Admission::Throttled(_)), "{held:?}");
    let retry = start(&mut f.rt, "b");
    assert!(matches!(retry, Admission::Throttled(_)), "{retry:?}");

    assert_eq!(
        f.spy.select(|c| matches!(c, Call::StartThrottled(..))),
        vec![
            Call::StartThrottled("cm_paced".into()),
            Call::StartThrottled("cm_paced".into()),
        ]
    );
}

/// A task that waits for a rate token records
/// `harvest.rate_limit.throttled{activity}` with the activity name, never
/// the bucket key, as the Postgres worker does.
#[tokio::test]
async fn a_task_with_no_rate_token_records_a_throttle() {
    let mut f = Fixture::new();
    let first = f.rt.start_workflow("cm_relayer", json!(1)).unwrap();
    f.rt.run_until_blocked(first).await.unwrap();
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::RateThrottled(..))),
        Vec::<Call>::new(),
        "the first task takes the token"
    );

    let second = f.rt.start_workflow("cm_relayer", json!(2)).unwrap();
    f.rt.run_until_blocked(second).await.unwrap();
    f.rt.run_until_blocked(second).await.unwrap();
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::RateThrottled(..))),
        vec![Call::RateThrottled("cm_relay".into())],
        "a deferred task is not due again before its token"
    );
}

/// The gauge calls of `spy`.
fn gauges(spy: &Spy) -> Vec<Call> {
    spy.select(|c| matches!(c, Call::Tokens(..) | Call::Refill(..)))
}

/// A pass samples `harvest.rate_limit.tokens_available{key}` and
/// `harvest.rate_limit.refill_rate{key}` at most once per gauge interval.
/// The balance is the refill at the clock of the pass, capped at the
/// burst. A dynamic per-key bucket is no label, as on Postgres. Postgres
/// twin: `gauge_election_db_tests::a_fleet_reads_each_shard_once_per_interval_and_emits_unchanged_values`.
#[tokio::test]
async fn a_pass_samples_the_rate_limit_gauges_once_per_interval() {
    let mut f = Fixture::new();
    let exec = f.rt.start_workflow("cm_mailer", json!(1)).unwrap();
    f.rt.run_until_blocked(exec).await.unwrap();
    let raw = rusqlite::Connection::open(f.dir.path().join("cm.db")).unwrap();
    raw.execute(
        "INSERT INTO harvest_rate_limit_buckets \
         (bucket_key, tokens, refill_rate, burst, last_refilled_at) \
         VALUES ('dyn-rate:tenant:acme', 3.0, 2.0, 3.0, ?1)",
        [T0],
    )
    .unwrap();
    f.spy.clear();

    // The first task took the one token at T0. Half a second refills half.
    f.advance(500);
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    assert_eq!(
        gauges(&f.spy),
        vec![
            Call::Tokens("cm_send".into(), 0.5),
            Call::Refill("cm_send".into(), 1.0),
        ]
    );

    f.spy.clear();
    f.advance(1_000);
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    assert_eq!(
        gauges(&f.spy),
        Vec::<Call>::new(),
        "one sample per interval"
    );

    f.advance(15_000);
    f.rt.poll_once_as_of(f.now()).await.unwrap();
    assert_eq!(
        gauges(&f.spy),
        vec![
            Call::Tokens("cm_send".into(), 1.0),
            Call::Refill("cm_send".into(), 1.0),
        ],
        "the balance never passes the burst"
    );
}

/// An idle pass records `harvest.rate_limit.throttled{activity}` once for
/// each activity with a due task that waits for a token, as an idle
/// Postgres poll does. A task of a paused run is still due, and no claim
/// reaches it. Postgres twin:
/// `rate_limit_key_tests::throttled_keys_name_each_due_activity_with_no_token_once`.
#[tokio::test]
async fn an_idle_pass_records_a_throttle_for_each_due_task_with_no_token() {
    let mut f = Fixture::new();
    let first = f.rt.start_workflow("cm_relayer", json!(1)).unwrap();
    f.rt.run_until_blocked(first).await.unwrap();
    let second = f.rt.start_workflow("cm_relayer", json!(2)).unwrap();
    f.rt.run_until_blocked(second).await.unwrap();
    f.rt.pause_workflow(second, None, "ops").unwrap();
    f.advance(2_000);
    let raw = rusqlite::Connection::open(f.dir.path().join("cm.db")).unwrap();
    raw.execute(
        "UPDATE harvest_rate_limit_buckets SET tokens = 0.0, last_refilled_at = ?1 \
         WHERE bucket_key = 'cm_relay_bucket'",
        [T0 + 2_000],
    )
    .unwrap();
    f.spy.clear();

    let progressed = f.rt.poll_once_as_of(f.now()).await.unwrap();
    assert!(!progressed, "the pass is idle");
    assert_eq!(
        f.spy.select(|c| matches!(c, Call::RateThrottled(..))),
        vec![Call::RateThrottled("cm_relay".into())],
        "the label is the activity name, never the bucket key"
    );
}
