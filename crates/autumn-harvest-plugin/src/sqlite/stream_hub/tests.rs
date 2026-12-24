// The `#[workflow]` macro needs an `async fn`, and it reads an unused,
// underscore-named input.
#![allow(clippy::unused_async, clippy::used_underscore_binding)]

use std::time::Duration;

use autumn_harvest::prelude::*;
use autumn_harvest::types::ActivityExecId;
use autumn_harvest_sqlite::{SqliteRuntime, StartOptions};
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use super::super::driver::{Command, Driver, Registry, Retention};
use super::super::handle::{Catalog, HarvestSqlite};
use super::*;
use autumn_harvest_sqlite::change_notes::{ChangeKind, ChangeNote};

/// The longest wait for a chunk or a wake that must come.
const COMES: Duration = Duration::from_secs(10);

/// The wait that shows that nothing comes.
const NOTHING: Duration = Duration::from_millis(300);

/// Waits for `go`, publishes a live and a durable chunk, then waits for
/// `end`. The test follows the run before `go`.
#[workflow]
async fn gated(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())?;
    ctx.publish_progress(json!("live"))
        .map_err(|error| error.to_string())?;
    ctx.publish_durable_progress(json!("stored"))
        .map_err(|error| error.to_string())?;
    ctx.wait_for_signal("end")
        .await
        .map_err(|error| error.to_string())?;
    Ok(0)
}

/// Waits for `go`, then for `end`. It publishes nothing.
#[workflow]
async fn quiet(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    ctx.wait_for_signal("go")
        .await
        .map_err(|error| error.to_string())?;
    ctx.wait_for_signal("end")
        .await
        .map_err(|error| error.to_string())?;
    Ok(0)
}

/// Publishes a durable chunk, then waits for a signal.
#[workflow]
async fn durable_then_wait(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    ctx.publish_durable_progress(json!("stored"))
        .map_err(|error| error.to_string())?;
    ctx.wait_for_signal("never")
        .await
        .map_err(|error| error.to_string())?;
    Ok(0)
}

#[activity]
async fn step(_ctx: &ActivityContext, _input: Value) -> Result<Value, String> {
    Ok(Value::Null)
}

/// Publishes a durable chunk, then schedules two steps in the same cycle.
#[workflow]
async fn durable_then_steps(ctx: &WorkflowContext, _n: i64) -> Result<i64, String> {
    ctx.publish_durable_progress(json!("rolled back"))
        .map_err(|error| error.to_string())?;
    let (first, second) = futures::future::join(
        ctx.execute_activity::<Value, Value>(&step_info(), json!(1)),
        ctx.execute_activity::<Value, Value>(&step_info(), json!(2)),
    )
    .await;
    first.map_err(|error| error.to_string())?;
    second.map_err(|error| error.to_string())?;
    Ok(0)
}

fn hub() -> (Arc<StreamHub>, HubSink) {
    let hub = Arc::new(StreamHub::default());
    let sink = HubSink(Arc::clone(&hub));
    (hub, sink)
}

fn activity_chunk(exec: ExecutionId, index: u64) -> ActivityProgress {
    ActivityProgress {
        execution_id: exec,
        activity_id: ActivityExecId::new(),
        activity_type: "model_turn".to_owned(),
        attempt: 1,
        index,
        chunk: json!({"text": "tok"}),
    }
}

async fn recv_within(sub: &mut ProgressSubscription, wait: Duration) -> Option<ProgressRecv> {
    tokio::time::timeout(wait, sub.recv()).await.ok()
}

async fn woken_within(sub: &mut DurableSubscription, wait: Duration) -> Option<bool> {
    tokio::time::timeout(wait, sub.woken()).await.ok()
}

fn chunk(seq: u64, chunk: Value, activity: bool) -> ProgressRecv {
    ProgressRecv::Chunk(ProgressNotifyPayload {
        seq,
        chunk,
        activity,
    })
}

// ── The hub ──────────────────────────────────────────────────────────────────

/// A reader that follows the run before the publish gets the chunk. An
/// activity chunk carries its envelope and its flag, as on the Postgres
/// progress channel.
#[tokio::test]
async fn a_subscriber_before_the_publish_receives_the_chunk() {
    let (hub, sink) = hub();
    let exec = ExecutionId::new();
    let other = ExecutionId::new();
    let mut sub = hub.subscribe_progress(exec);
    let mut other_sub = hub.subscribe_progress(other);

    sink.publish_workflow(exec, 7, json!("a"));
    let progress = activity_chunk(exec, 0);
    sink.publish(progress.clone());

    assert_eq!(
        recv_within(&mut sub, COMES).await,
        Some(chunk(7, json!("a"), false))
    );
    assert_eq!(
        recv_within(&mut sub, COMES).await,
        Some(chunk(0, progress.wire_chunk(), true))
    );
    assert_eq!(
        recv_within(&mut other_sub, NOTHING).await,
        None,
        "a chunk reaches the readers of its own run only"
    );
}

/// A workflow chunk at a `seq` that the channel already sent drops. The
/// reader keeps the first chunk of a `seq`. Activity chunks always go.
#[tokio::test]
async fn a_repeated_workflow_seq_drops() {
    let (hub, sink) = hub();
    let exec = ExecutionId::new();
    let mut sub = hub.subscribe_progress(exec);
    sink.publish_workflow(exec, 5, json!("first"));
    sink.publish_workflow(exec, 5, json!("repeat"));
    sink.publish_workflow(exec, 4, json!("older"));
    sink.publish_workflow(exec, 6, json!("next"));
    let progress = activity_chunk(exec, 0);
    sink.publish(progress.clone());
    sink.publish(progress.clone());

    assert_eq!(
        recv_within(&mut sub, COMES).await,
        Some(chunk(5, json!("first"), false))
    );
    assert_eq!(
        recv_within(&mut sub, COMES).await,
        Some(chunk(6, json!("next"), false))
    );
    for _ in 0..2 {
        assert_eq!(
            recv_within(&mut sub, COMES).await,
            Some(chunk(0, progress.wire_chunk(), true))
        );
    }
    assert_eq!(recv_within(&mut sub, NOTHING).await, None);
}

/// A chunk with no reader drops, as a `NOTIFY` with no listener does.
#[tokio::test]
async fn a_chunk_with_no_subscriber_is_dropped() {
    let (hub, sink) = hub();
    let exec = ExecutionId::new();
    sink.publish_workflow(exec, 1, json!("early"));
    let mut sub = hub.subscribe_progress(exec);
    assert_eq!(recv_within(&mut sub, NOTHING).await, None);
}

/// A run keeps its channels while a reader follows it. The last reader
/// that goes takes them away, and a later publish makes none.
#[tokio::test]
async fn a_channel_goes_at_zero_receivers() {
    let (hub, sink) = hub();
    let exec = ExecutionId::new();
    let first = hub.subscribe_progress(exec);
    let second = hub.subscribe_progress(exec);
    let durable = hub.subscribe_durable(exec);
    assert_eq!(hub.channels(), (1, 1));

    drop(first);
    assert_eq!(hub.channels(), (1, 1), "a reader still follows the run");
    drop(second);
    drop(durable);
    assert_eq!(hub.channels(), (0, 0));

    sink.publish_workflow(exec, 1, json!("late"));
    sink.wake_durable(exec);
    assert_eq!(
        hub.channels(),
        (0, 0),
        "a publish with no reader keeps nothing"
    );
}

/// A reader that does not read loses the oldest chunks. The publish never
/// waits for it.
#[tokio::test]
async fn a_full_channel_drops_and_does_not_block() {
    let (hub, sink) = hub();
    let exec = ExecutionId::new();
    let mut sub = hub.subscribe_progress(exec);
    let total = PROGRESS_HUB_CAPACITY as u64 + 44;

    let publish = tokio::task::spawn_blocking(move || {
        for seq in 0..total {
            sink.publish_workflow(exec, seq, json!(seq));
        }
        sink
    });
    let sink = tokio::time::timeout(COMES, publish)
        .await
        .expect("the publish never blocks")
        .expect("join");

    assert_eq!(
        recv_within(&mut sub, COMES).await,
        Some(ProgressRecv::Lagged(44))
    );
    assert_eq!(
        recv_within(&mut sub, COMES).await,
        Some(chunk(44, json!(44), false))
    );
    let mut last = None;
    while let Some(ProgressRecv::Chunk(payload)) = recv_within(&mut sub, NOTHING).await {
        last = Some(payload.seq);
    }
    assert_eq!(last, Some(total - 1), "the newest chunks stay");
    drop(sink);
}

/// Wakes that come before the reader looks merge into one.
#[tokio::test]
async fn durable_wakes_merge() {
    let (hub, sink) = hub();
    let exec = ExecutionId::new();
    let mut sub = hub.subscribe_durable(exec);
    let mut other = hub.subscribe_durable(ExecutionId::new());
    for _ in 0..3 {
        sink.wake_durable(exec);
    }
    assert_eq!(woken_within(&mut sub, COMES).await, Some(true));
    assert_eq!(
        woken_within(&mut sub, NOTHING).await,
        None,
        "wakes that arrive before the reader looks must merge into one"
    );
    assert_eq!(woken_within(&mut other, NOTHING).await, None);
}

/// One appended event of `exec`.
fn events_note(exec: ExecutionId) -> ChangeNote {
    ChangeNote::new(exec, ChangeKind::Events, 1)
}

/// A change note wakes the event readers of its run only. Notes that come
/// before the reader looks merge into one wake.
#[tokio::test]
async fn a_change_note_wakes_the_event_readers_of_its_run() {
    let (hub, _sink) = hub();
    let exec = ExecutionId::new();
    let other = ExecutionId::new();
    let mut sub = hub.subscribe_events(exec);
    let mut other_sub = hub.subscribe_events(other);
    let mut durable = hub.subscribe_durable(exec);

    hub.changed(&[events_note(exec), events_note(exec)]);
    assert_eq!(woken_within(&mut sub, COMES).await, Some(true));
    assert_eq!(
        woken_within(&mut sub, NOTHING).await,
        None,
        "the wakes merge"
    );
    assert_eq!(woken_within(&mut other_sub, NOTHING).await, None);
    assert_eq!(
        woken_within(&mut durable, NOTHING).await,
        None,
        "an event note is no durable wake"
    );

    drop((sub, other_sub));
    assert_eq!(
        hub.event_channels(),
        0,
        "the last reader removes its channel"
    );
}

/// One drain counts one notification for each run that it names. Postgres
/// sends one `NOTIFY` for each run that a transaction changed, whatever the
/// kind of the change.
#[tokio::test]
async fn a_change_note_counts_one_notification_for_each_run() {
    let (hub, _sink) = hub();
    let (a, b) = (ExecutionId::new(), ExecutionId::new());
    let first = hub.subscribe_changes();
    let second = hub.subscribe_changes();
    hub.changed(&[
        ChangeNote::new(a, ChangeKind::Events, 3),
        ChangeNote::new(a, ChangeKind::Row, 1),
        ChangeNote::new(b, ChangeKind::Events, 1),
    ]);
    assert_eq!(first.signal().pending(), (2, false));
    assert_eq!(second.signal().pending(), (2, false));

    // A row change with no event is a change too.
    hub.changed(&[ChangeNote::new(b, ChangeKind::Row, 1)]);
    assert_eq!(first.signal().pending(), (3, false));

    drop((first, second));
    assert_eq!(hub.change_channels(), 0, "a dropped reader leaves the hub");
    hub.changed(&[events_note(a)]);
}

/// The drop of the runtime sink closes each change reader. A later reader
/// gets a closed signal at once.
#[tokio::test]
async fn dropping_the_sink_closes_each_change_reader() {
    let (hub, sink) = hub();
    let early = hub.subscribe_changes();
    drop(sink);
    assert_eq!(early.signal().pending(), (0, true));
    let late = hub.subscribe_changes();
    assert_eq!(late.signal().pending(), (0, true));
    assert_eq!(hub.change_channels(), 0);
}

/// Two hubs note on one shared signal. The end of a hub closes a stream
/// reader, but only detaches a fleet reader. A closed hub takes no fleet
/// reader.
#[tokio::test]
async fn a_detached_reader_shares_its_signal_and_outlives_its_hub() {
    let (control, _control_sink) = hub();
    let (slot, slot_sink) = hub();
    let signal = Arc::new(WorkflowChangeSignal::default());
    let stream = control.subscribe_changes_into(Arc::clone(&signal), ChangeEnd::Stream);
    let detached = slot.subscribe_changes_into(Arc::clone(&signal), ChangeEnd::Detach);
    let (a, b) = (ExecutionId::new(), ExecutionId::new());
    control.changed(&[events_note(a)]);
    slot.changed(&[events_note(b)]);
    assert_eq!(signal.pending(), (2, false), "both hubs note on one signal");
    assert!(detached.is_live());

    drop(slot_sink);
    assert_eq!(
        signal.pending(),
        (2, false),
        "a fleet file end ends no stream"
    );
    assert!(!detached.is_live(), "a closed hub notes no change");
    let late = slot.subscribe_changes_into(Arc::clone(&signal), ChangeEnd::Detach);
    assert!(!late.is_live());
    assert_eq!(signal.pending(), (2, false));
    assert_eq!(slot.change_channels(), 0);
    assert!(stream.is_live());
}

/// A dropped hub closes each change reader, also while no sink closed it.
#[tokio::test]
async fn a_dropped_hub_closes_each_change_reader() {
    let hub = Arc::new(StreamHub::default());
    let reader = hub.subscribe_changes();
    drop(hub);
    assert_eq!(reader.signal().pending(), (0, true));
}

/// The drop of the runtime sink closes the hub. Each reader sees the end,
/// and a later reader sees it at once.
#[tokio::test]
async fn dropping_the_sink_closes_every_receiver() {
    let (hub, sink) = hub();
    let exec = ExecutionId::new();
    let mut progress = hub.subscribe_progress(exec);
    let mut durable = hub.subscribe_durable(exec);
    drop(sink);

    assert_eq!(
        recv_within(&mut progress, COMES).await,
        Some(ProgressRecv::Closed)
    );
    assert_eq!(woken_within(&mut durable, COMES).await, Some(false));
    let mut late = hub.subscribe_progress(exec);
    assert_eq!(
        recv_within(&mut late, COMES).await,
        Some(ProgressRecv::Closed)
    );
    let mut late_durable = hub.subscribe_durable(exec);
    assert_eq!(woken_within(&mut late_durable, COMES).await, Some(false));
    assert_eq!(hub.channels(), (0, 0));
}

/// A dropped hub closes each reader, also while the sink is still alive.
#[tokio::test]
async fn a_dropped_hub_closes_every_receiver() {
    let hub = Arc::new(StreamHub::default());
    let exec = ExecutionId::new();
    let mut progress = hub.subscribe_progress(exec);
    let mut durable = hub.subscribe_durable(exec);
    drop(hub);
    assert_eq!(
        recv_within(&mut progress, COMES).await,
        Some(ProgressRecv::Closed)
    );
    assert_eq!(woken_within(&mut durable, COMES).await, Some(false));
}

// ── The hub behind a runtime ─────────────────────────────────────────────────

fn runtime_with(sink: HubSink, path: &std::path::Path) -> SqliteRuntime {
    let mut runtime = SqliteRuntime::open(path).expect("open");
    runtime.register_workflow(&durable_then_wait_info());
    runtime.register_workflow(&durable_then_steps_info());
    runtime.register_activity(&step_info());
    runtime.set_progress_sink(Some(Arc::new(sink)));
    runtime
}

/// The twin of `the_listener_wakes_on_commit_only_and_merges_wakes`. A
/// rolled-back cycle wakes no reader. A committed one does.
#[tokio::test]
async fn the_durable_wake_follows_a_commit_only() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (hub, sink) = hub();
    let mut runtime = runtime_with(sink, &dir.path().join("wake.db"));
    // Two schedules breach a cap of two events, so their cycle rolls back.
    runtime.set_history_event_hard_cap(Some(2));

    let rolled_back = runtime
        .start_workflow("durable_then_steps", json!(0))
        .expect("start");
    let mut sub = hub.subscribe_durable(rolled_back);
    let state = runtime.run_until_blocked(rolled_back).await.expect("drive");
    assert!(
        format!("{state:?}").contains("HistoryCapExceeded"),
        "{state:?}"
    );
    let history = runtime.load_history(rolled_back).expect("history");
    assert!(
        !history
            .iter()
            .any(|event| matches!(event, WorkflowEvent::ActivityScheduled { .. })),
        "the cycle rolled back: {history:?}"
    );
    assert_eq!(
        woken_within(&mut sub, NOTHING).await,
        None,
        "a rolled-back cycle must not wake a reader"
    );
    runtime.set_history_event_hard_cap(None);

    let committed = runtime
        .start_workflow("durable_then_wait", json!(0))
        .expect("start");
    let mut sub = hub.subscribe_durable(committed);
    runtime.run_until_blocked(committed).await.expect("drive");
    assert_eq!(woken_within(&mut sub, COMES).await, Some(true));
    assert_eq!(
        runtime
            .stream_chunks_after(committed, None, 10)
            .expect("read")
            .len(),
        1,
        "the reader finds the chunk when it wakes"
    );
}

/// The twin of `a_failed_wake_never_fails_the_chunk_write`. A closed hub
/// drops the wake, and the chunk write still commits.
#[tokio::test]
async fn a_failed_wake_never_fails_the_chunk_write() {
    let dir = tempfile::tempdir().expect("temp dir");
    let (hub, sink) = hub();
    let mut runtime = runtime_with(sink, &dir.path().join("closed.db"));
    hub.close();
    let exec = runtime
        .start_workflow("durable_then_wait", json!(0))
        .expect("start");
    runtime.run_until_blocked(exec).await.expect("drive");
    assert_eq!(
        runtime
            .stream_chunks_after(exec, None, 10)
            .expect("read")
            .len(),
        1
    );
}

// ── The hub behind a driver ──────────────────────────────────────────────────

fn registry() -> Registry {
    Registry {
        workflows: vec![gated_info()],
        ..Registry::empty()
    }
}

/// Start a `gated` run, follow it, then let it publish.
async fn follow_a_gated_run(
    harvest: &HarvestSqlite,
) -> (ExecutionId, ProgressSubscription, DurableSubscription) {
    let started = harvest
        .start("gated", json!(0), StartOptions::new())
        .await
        .expect("start");
    let exec = started.exec_id;
    let progress = harvest.subscribe_progress(exec);
    let durable = harvest.subscribe_durable(exec);
    harvest
        .signal(exec, "go", Value::Null, None)
        .await
        .expect("signal");
    (exec, progress, durable)
}

/// The control driver gives the progress of its runs to the hub of its
/// handle. Its shutdown closes the hub.
#[tokio::test]
async fn a_driver_sends_the_progress_of_its_runs_to_its_hub() {
    let dir = tempfile::tempdir().expect("temp dir");
    let registry = registry();
    let path = dir.path().join("driver.harvest.db");
    let runtime = Driver::open(&path, &registry).expect("open");
    let retention = Arc::new(Retention::new(&registry.retention));
    let driver = Driver::start(
        runtime,
        Duration::from_millis(20),
        Arc::clone(&retention),
        None,
    );
    let reader = autumn_harvest_sqlite::SqliteReader::open(&path).expect("reader");
    let harvest = HarvestSqlite::new(
        driver.sender.clone(),
        reader,
        path,
        Arc::new(Catalog::of(&registry)),
        retention,
        Arc::clone(&driver.hub),
    );

    let (_exec, mut progress, mut durable) = follow_a_gated_run(&harvest).await;
    assert_eq!(
        recv_within(&mut progress, COMES)
            .await
            .map(|got| match got {
                ProgressRecv::Chunk(payload) => payload.chunk,
                other => panic!("expected a chunk, got {other:?}"),
            }),
        Some(json!("live"))
    );
    assert_eq!(woken_within(&mut durable, COMES).await, Some(true));
    assert_eq!(
        recv_within(&mut progress, NOTHING).await,
        None,
        "the drive that finds the run parked again sends no repeat"
    );

    driver.shutdown().await;
    assert_eq!(
        recv_within(&mut progress, COMES).await,
        Some(ProgressRecv::Closed)
    );
    assert_eq!(woken_within(&mut durable, COMES).await, Some(false));
}

/// The driver drains the change notes of its runtime after each command
/// and each pass. A signal appends an event, so it wakes the event readers
/// of its run.
#[tokio::test]
async fn a_driver_sends_the_change_notes_of_its_runs_to_its_hub() {
    let dir = tempfile::tempdir().expect("temp dir");
    let registry = Registry {
        workflows: vec![quiet_info()],
        ..Registry::empty()
    };
    let path = dir.path().join("notes.harvest.db");
    let runtime = Driver::open(&path, &registry).expect("open");
    let retention = Arc::new(Retention::new(&registry.retention));
    let driver = Driver::start(
        runtime,
        Duration::from_millis(20),
        Arc::clone(&retention),
        None,
    );
    let reader = autumn_harvest_sqlite::SqliteReader::open(&path).expect("reader");
    let harvest = HarvestSqlite::new(
        driver.sender.clone(),
        reader,
        path,
        Arc::new(Catalog::of(&registry)),
        retention,
        Arc::clone(&driver.hub),
    );
    let exec = harvest
        .start("quiet", json!(0), StartOptions::new())
        .await
        .expect("start")
        .exec_id;
    let mut events = harvest.subscribe_events(exec);
    let mut durable = harvest.subscribe_durable(exec);
    let changes = harvest.subscribe_changes();
    harvest
        .signal(exec, "go", Value::Null, None)
        .await
        .expect("signal");
    assert_eq!(woken_within(&mut events, COMES).await, Some(true));
    assert_eq!(
        woken_within(&mut durable, NOTHING).await,
        None,
        "an appended event is no durable wake"
    );
    assert!(
        changes.signal().pending().0 >= 1,
        "the change reader counts the signal"
    );

    driver.shutdown().await;
    assert_eq!(woken_within(&mut events, COMES).await, Some(false));
    assert!(changes.signal().pending().1, "a shutdown closes the reader");
}

/// A tenant driver gives the progress of its runs to its own hub.
#[tokio::test]
async fn a_tenant_driver_sends_the_progress_of_its_runs_to_its_hub() {
    let dir = tempfile::tempdir().expect("temp dir");
    let registry = registry();
    let path = dir.path().join("tenant.harvest.db");
    let runtime = Driver::open(&path, &registry).expect("open");
    let retention = Arc::new(Retention::new(&registry.retention));
    let stop = CancellationToken::new();
    let (sender, task, hub) = Driver::spawn_tenant(
        runtime,
        Duration::from_millis(20),
        Arc::clone(&retention),
        autumn_web::fleet_layout::FleetDbKey::Slot(3),
        stop.clone(),
        Box::new(|| {}),
        None,
        None,
    );
    let reader = autumn_harvest_sqlite::SqliteReader::open(&path).expect("reader");
    let harvest = HarvestSqlite::new(
        sender.clone(),
        reader,
        path,
        Arc::new(Catalog::of(&registry)),
        retention,
        hub,
    );

    let (_exec, mut progress, mut durable) = follow_a_gated_run(&harvest).await;
    assert!(matches!(
        recv_within(&mut progress, COMES).await,
        Some(ProgressRecv::Chunk(_))
    ));
    assert_eq!(woken_within(&mut durable, COMES).await, Some(true));
    assert_eq!(recv_within(&mut progress, NOTHING).await, None);

    let (reply, stopped) = oneshot::channel();
    sender
        .send(Command::Shutdown { reply: Some(reply) })
        .await
        .expect("send");
    stopped.await.expect("stopped");
    task.await.expect("join");
    assert_eq!(
        recv_within(&mut progress, COMES).await,
        Some(ProgressRecv::Closed)
    );
}
