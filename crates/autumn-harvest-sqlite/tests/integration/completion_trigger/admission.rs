//! The admission gate of a trigger start, and the supersede counters of a
//! target start.
//!
//! These tests mirror the completion trigger tests of
//! `admission_gate_authoritative_tests.rs` and
//! `concurrency_supersede_tests.rs` of the core crate.
//!
//! Each trigger start reads the gate rows
//! of the file, and of the gate store of a fleet, in its own transaction. A
//! store that does not answer stands in for the fail-closed cache. The twins
//! check the rules of those tests. A gate that is not active never blocks.
//! A known active gate always blocks. A store that does not answer lets the
//! start proceed, unless a gate of its last good read matches.

use autumn_harvest::admission_gate::GateScope;

use super::*;

/// Create a gate on the runtime of `f`.
fn gate(f: &mut Fixture, scope: &GateScope, reason: &str) -> Uuid {
    f.rt.create_admission_gate(scope, reason, None, "ops", None)
        .unwrap()
        .id
        .0
}

/// The fires rows of `source`, as `(outcome, target_workflow_name)`.
fn fires_of(f: &Fixture, source: ExecutionId) -> Vec<(Option<String>, Option<String>)> {
    let conn = f.raw();
    let mut stmt = conn
        .prepare(
            "SELECT outcome, target_workflow_name FROM harvest_completion_trigger_fires \
             WHERE source_exec_id = ?1",
        )
        .unwrap();
    stmt.query_map([source.to_string()], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Start a `ct_source` with `input`. A gate on all types would refuse the
/// source itself, so a test starts the source before it adds the gate.
fn start_source(f: &mut Fixture, input: Value) -> ExecutionId {
    f.rt.start_workflow("ct_source", input).unwrap()
}

/// Drive `source` to its end.
async fn finish(f: &mut Fixture, source: ExecutionId) -> RunState {
    f.rt.run_until_blocked(source).await.unwrap()
}

fn blocked_fire() -> (Option<String>, Option<String>) {
    (
        Some("admission_blocked".to_string()),
        Some("ct_target".to_string()),
    )
}

/// Mirrors `completion_trigger_blocked_by_fleet_gate`. A fleet gate blocks
/// the target start. The source still ends, and one fires row records the
/// block.
#[tokio::test]
async fn a_fleet_gate_blocks_the_target_start() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let source = start_source(&mut f, json!({ "n": 1 }));
    gate(&mut f, &GateScope::Fleet, "incident-618");

    let state = finish(&mut f, source).await;
    assert!(matches!(state, RunState::Completed(_)), "{state:?}");

    assert!(f.target(trigger, source).is_none(), "no target starts");
    assert_eq!(f.runs_of("ct_target"), 0);
    assert_eq!(
        f.metrics.take_blocked(),
        vec![("fleet".to_string(), "incident-618".to_string())]
    );
    assert_eq!(fires_of(&f, source), vec![blocked_fire()]);
    assert_eq!(
        f.metrics.take_fires(),
        Vec::<(String, String)>::new(),
        "a block is no fire"
    );
    f.assert_replays(source).await;
}

/// Mirrors `completion_trigger_block_counted_via_global_recorder_on_cancel_path`.
/// A cancel fires the trigger in its own terminal transaction. A gate
/// blocks that start too, and the runtime recorder counts the block.
#[tokio::test]
async fn a_gate_blocks_the_start_of_a_cancelled_source() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        &[TerminalState::Cancelled],
        InputMapping::Passthrough,
    );
    let (source, _) = f.run("ct_source", json!({ "wait": true })).await;
    gate(&mut f, &GateScope::Fleet, "cancel-incident-618");
    f.rt.cancel(source, "stop").unwrap();
    let state = f.rt.run_until_blocked(source).await.unwrap();
    assert!(matches!(state, RunState::Cancelled(_)), "{state:?}");

    assert!(f.target(trigger, source).is_none());
    assert_eq!(
        f.metrics.take_blocked(),
        vec![("fleet".to_string(), "cancel-incident-618".to_string())]
    );
    assert_eq!(fires_of(&f, source), vec![blocked_fire()]);
    f.assert_replays(source).await;
}

/// Mirrors `completion_trigger_scoped_gate_matches_and_misses`.
#[tokio::test]
async fn a_scoped_gate_blocks_only_the_target_it_names() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let other = gate(
        &mut f,
        &GateScope::WorkflowName("some_other_wf".to_string()),
        "scoped-incident",
    );
    let (miss, _) = f.run("ct_source", json!({ "n": 1 })).await;
    assert!(
        f.target(trigger, miss).is_some(),
        "a miss starts the target"
    );
    assert_eq!(f.metrics.take_blocked(), Vec::<(String, String)>::new());
    f.rt.lift_admission_gate(other, "ops").unwrap();

    gate(
        &mut f,
        &GateScope::WorkflowName("ct_target".to_string()),
        "scoped-incident",
    );
    let (hit, _) = f.run("ct_source", json!({ "n": 2 })).await;
    assert!(f.target(trigger, hit).is_none(), "a hit blocks the target");
    assert_eq!(f.runs_of("ct_target"), 1);
    let blocked = f.metrics.take_blocked();
    assert_eq!(blocked.len(), 1);
    assert_eq!(blocked[0].0, "workflow_name");
}

/// Mirrors `completion_trigger_block_is_not_double_counted_on_reentry`.
#[tokio::test]
async fn a_block_is_counted_once_across_a_redelivery() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let source = start_source(&mut f, json!({}));
    gate(&mut f, &GateScope::Fleet, "reentry-incident");
    finish(&mut f, source).await;
    f.rt.evaluate_completion_triggers(source, TerminalState::Completed)
        .unwrap();

    assert_eq!(f.metrics.take_blocked().len(), 1, "one block");
    assert_eq!(
        f.metrics.take_fires(),
        vec![(trigger.to_string(), "deduped".to_string())]
    );
    assert_eq!(fires_of(&f, source), vec![blocked_fire()]);
    assert_eq!(f.runs_of("ct_target"), 0);
}

/// Mirrors `completion_trigger_starts_when_no_gate_cache`. With no gate
/// row, the target starts and the fires row is a fire.
#[tokio::test]
async fn with_no_gate_the_target_starts() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let (source, _) = f.run("ct_source", json!({})).await;

    assert!(f.target(trigger, source).is_some());
    assert_eq!(
        fires_of(&f, source),
        vec![(None, Some("ct_target".to_string()))]
    );
    assert_eq!(f.metrics.take_blocked(), Vec::<(String, String)>::new());
}

/// Mirrors `completion_trigger_fail_closed_no_cached_gate_proceeds`. A
/// lifted gate and an expired gate are not active. Neither drops the start.
#[tokio::test]
async fn a_lifted_or_expired_gate_does_not_block() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let lifted = gate(&mut f, &GateScope::Fleet, "lifted-incident");
    f.rt.lift_admission_gate(lifted, "ops").unwrap();
    f.rt.create_admission_gate(
        &GateScope::Fleet,
        "expired-incident",
        None,
        "ops",
        Some(Timestamp::now() - jiff::SignedDuration::from_secs(60)),
    )
    .unwrap();

    let (source, _) = f.run("ct_source", json!({})).await;
    assert!(f.target(trigger, source).is_some(), "the start proceeds");
    assert_eq!(f.metrics.take_blocked(), Vec::<(String, String)>::new());
    assert_eq!(
        fires_of(&f, source),
        vec![(None, Some("ct_target".to_string()))]
    );
}

/// Mirrors `completion_trigger_fail_closed_with_cached_gate_blocks`. A gate
/// that another connection wrote, such as the operator store of the plugin,
/// is a known active gate. So it blocks.
#[tokio::test]
async fn a_gate_of_another_connection_blocks() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let source = start_source(&mut f, json!({}));
    f.raw()
        .execute(
            "INSERT INTO harvest_admission_gates (id, scope_kind, scope_value, reason, \
               created_at, created_by) VALUES (?1, 'fleet', NULL, 'cached-incident', ?2, 'ops')",
            rusqlite::params![
                Uuid::new_v4().to_string(),
                Timestamp::now().as_microsecond()
            ],
        )
        .unwrap();

    finish(&mut f, source).await;
    assert!(f.target(trigger, source).is_none());
    assert_eq!(
        f.metrics.take_blocked(),
        vec![("fleet".to_string(), "cached-incident".to_string())]
    );
    assert_eq!(fires_of(&f, source), vec![blocked_fire()]);
}

/// Mirrors `completion_trigger_fail_closed_no_cached_gate_proceeds` for a
/// file of a fleet. A gate store that does not answer lets the target start,
/// as the Postgres sentinel does: the start continues admitted work.
#[tokio::test]
async fn an_unread_gate_store_lets_the_target_start() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let source = start_source(&mut f, json!({}));
    let missing = f.path.with_file_name("missing-control.db");
    f.rt.set_gate_store(Some(Arc::new(autumn_harvest_sqlite::FileGateStore::new(
        missing,
    ))));

    finish(&mut f, source).await;
    assert!(f.target(trigger, source).is_some(), "the start proceeds");
    assert_eq!(f.metrics.take_blocked(), Vec::<(String, String)>::new());
    assert_eq!(
        fires_of(&f, source),
        vec![(None, Some("ct_target".to_string()))]
    );
}

/// A gate of the control file of a fleet blocks the target start of another
/// file. A Postgres gate on the default shard blocks each shard the same way.
#[tokio::test]
async fn a_gate_of_the_control_file_blocks_the_target_start() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let source = start_source(&mut f, json!({}));
    let control_path = f.path.with_file_name("control.db");
    let mut control = SqliteRuntime::open(&control_path).unwrap();
    control
        .create_admission_gate(&GateScope::Fleet, "control-incident", None, "ops", None)
        .unwrap();
    f.rt.set_gate_store(Some(Arc::new(autumn_harvest_sqlite::FileGateStore::new(
        control_path,
    ))));

    finish(&mut f, source).await;
    assert!(f.target(trigger, source).is_none());
    assert_eq!(
        f.metrics.take_blocked(),
        vec![("fleet".to_string(), "control-incident".to_string())]
    );
    assert_eq!(fires_of(&f, source), vec![blocked_fire()]);
}

/// Mirrors `completion_trigger_fail_closed_with_cached_gate_blocks` for a
/// file of a fleet. A gate store that stops answering keeps the gates of its
/// last read. So a gate of the control file still blocks the target start,
/// as the cached gates of a fail-closed Postgres cache do.
#[tokio::test]
async fn an_unread_gate_store_blocks_the_target_start_with_its_last_gates() {
    let mut f = Fixture::new();
    let trigger = f.trigger(
        "ct_source",
        "ct_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let source = start_source(&mut f, json!({}));
    let control_path = f.path.with_file_name("control.db");
    let mut control = SqliteRuntime::open(&control_path).unwrap();
    control
        .create_admission_gate(&GateScope::Fleet, "control-incident", None, "ops", None)
        .unwrap();
    f.rt.set_gate_store(Some(Arc::new(autumn_harvest_sqlite::FileGateStore::new(
        &control_path,
    ))));
    // The refusal reads the store, so the store keeps the gate.
    assert!(f.rt.start_workflow("ct_other_target", json!({})).is_err());
    assert_eq!(
        f.metrics.take_blocked(),
        vec![("fleet".to_string(), "control-incident".to_string())]
    );

    break_gate_store(&control_path);
    finish(&mut f, source).await;
    assert!(f.target(trigger, source).is_none(), "the last read blocks");
    assert_eq!(
        f.metrics.take_blocked(),
        vec![("fleet".to_string(), "control-incident".to_string())]
    );
    assert_eq!(fires_of(&f, source), vec![blocked_fire()]);
}

/// A latest-wins trigger to `ct_latest` on the doc `d`.
fn latest_trigger(f: &mut Fixture) -> Uuid {
    f.trigger(
        "ct_source",
        "ct_latest",
        COMPLETED,
        InputMapping::Passthrough,
    )
}

/// Mirrors `completion_trigger_supersede_emits_the_counters`.
///
/// The target supersedes a running incumbent. The supersede counts after
/// the terminal transaction commits. The incumbent ends `CANCELLED` on its
/// next drive, and that drive counts its cancelled end once.
#[tokio::test]
async fn a_target_supersede_emits_the_counters() {
    let mut f = Fixture::new();
    let trigger = latest_trigger(&mut f);
    let (incumbent, _) = f.run("ct_latest", json!({ "doc": "d" })).await;
    f.metrics.take_superseded();
    f.metrics.take_cancelled();

    let (source, _) = f.run("ct_source", json!({ "doc": "d" })).await;
    let target = f.target(trigger, source).expect("the target started");

    assert_eq!(f.metrics.take_superseded(), vec!["ct_latest".to_string()]);
    let (_, reason) = f.row_state(incumbent);
    assert!(reason.is_some(), "the incumbent has a pending cancel");
    let state = f.rt.run_until_blocked(incumbent).await.unwrap();
    assert!(matches!(state, RunState::Cancelled(_)), "{state:?}");
    assert_eq!(f.metrics.take_cancelled(), vec!["ct_latest".to_string()]);
    assert_eq!(f.row_state(target.exec).0, "RUNNING");
    f.assert_replays(incumbent).await;
    f.assert_replays(source).await;
}

/// A paused incumbent ends at once. The supersede and its cancelled end
/// both count after the commit, as the Postgres start counts them.
#[tokio::test]
async fn a_target_supersede_of_a_paused_run_counts_its_end() {
    let mut f = Fixture::new();
    let trigger = latest_trigger(&mut f);
    let (incumbent, _) = f.run("ct_latest", json!({ "doc": "d" })).await;
    f.rt.pause_workflow(incumbent, None, "ops").unwrap();
    f.metrics.take_cancelled();

    let (source, _) = f.run("ct_source", json!({ "doc": "d" })).await;
    assert!(f.target(trigger, source).is_some());

    assert_eq!(f.row_state(incumbent).0, "CANCELLED");
    assert_eq!(f.metrics.take_superseded(), vec!["ct_latest".to_string()]);
    assert_eq!(f.metrics.take_cancelled(), vec!["ct_latest".to_string()]);
}

/// Mirrors `completion_trigger_supersede_rollback_never_emits_metrics`.
///
/// The first trigger supersedes the incumbent. The second trigger meets a
/// key of another tenant, so the whole evaluation rolls back. The supersede
/// rolls back too, and no counter moves.
#[tokio::test]
async fn a_rolled_back_supersede_emits_no_counter() {
    let mut f = Fixture::new();
    let source =
        f.rt.start_workflow_with_options(
            "ct_source",
            json!({ "doc": "d" }),
            StartOptions {
                tenant: Some("acme".to_string()),
                ..StartOptions::new()
            },
        )
        .unwrap()
        .exec_id;
    f.rt.run_until_blocked(source).await.unwrap();
    let incumbent =
        f.rt.start_workflow_with_options(
            "ct_latest",
            json!({ "doc": "d" }),
            StartOptions {
                tenant: Some("acme".to_string()),
                ..StartOptions::new()
            },
        )
        .unwrap()
        .exec_id;
    f.rt.run_until_blocked(incumbent).await.unwrap();

    let first = latest_trigger(&mut f);
    f.clock.fetch_add(1, Ordering::SeqCst);
    let second = f.trigger(
        "ct_source",
        "ct_other_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    f.rt.start_workflow_with_options(
        "ct_other_target",
        json!({}),
        StartOptions {
            tenant: Some("globex".to_string()),
            ..StartOptions::new().workflow_id(format!("completion-trigger-{second}-{source}"))
        },
    )
    .unwrap();
    f.metrics.take_superseded();
    f.metrics.take_cancelled();

    let result =
        f.rt.evaluate_completion_triggers(source, TerminalState::Completed);
    assert!(result.is_err(), "the tenant conflict aborts: {result:?}");

    assert_eq!(f.row_state(incumbent), ("RUNNING".to_string(), None));
    assert!(f.target(first, source).is_none(), "the target rolled back");
    assert_eq!(f.runs_of("ct_latest"), 1);
    assert_eq!(f.metrics.take_superseded(), Vec::<String>::new());
    assert_eq!(f.metrics.take_cancelled(), Vec::<String>::new());
    // A later commit drains nothing that the rollback undid.
    f.rt.poll_once().await.unwrap();
    assert_eq!(f.metrics.take_superseded(), Vec::<String>::new());
}

/// A queue gate matches the queue of the target run, as the Postgres
/// evaluation matches its resolved target queue. The target takes the
/// queue of its trigger, else the queue of a schedule of the target type,
/// else `default`.
#[tokio::test]
async fn a_queue_gate_matches_the_queue_of_the_target() {
    let mut f = Fixture::new();
    let mut billed = CompletionTrigger::new("ct_source", "ct_target");
    billed.queue_name = Some("billing".to_string());
    let billed = f.put(&billed);
    let scheduled = f.trigger(
        "ct_source",
        "ct_other_target",
        COMPLETED,
        InputMapping::Passthrough,
    );
    let schedule = WorkflowSchedule::new("ct_other_target", Schedule::Interval(HOUR))
        .with_queue_name("billing");
    f.rt.upsert_schedule(&schedule).unwrap();
    gate(
        &mut f,
        &GateScope::Queue("billing".to_string()),
        "billing down",
    );

    let (source, _) = f.run("ct_source", json!({ "n": 1 })).await;
    assert!(
        f.target(billed, source).is_none(),
        "the trigger queue is gated"
    );
    assert!(
        f.target(scheduled, source).is_none(),
        "the schedule queue is gated"
    );
    assert_eq!(
        f.metrics.take_blocked(),
        vec![
            ("queue".to_string(), "billing down".to_string()),
            ("queue".to_string(), "billing down".to_string()),
        ]
    );

    let mut open = CompletionTrigger::new("ct_source", "ct_target");
    open.queue_name = Some("default".to_string());
    let open = f.put(&open);
    let (later, _) = f.run("ct_source", json!({ "n": 2 })).await;
    let target = f.target(open, later).expect("the default queue starts");
    assert_eq!(f.queue_of(target.exec), "default");
    f.assert_replays(source).await;
    f.assert_replays(later).await;
}

/// Mirrors `cross_shard_gate_check_resolves_target_queue_on_target_shard`.
/// Slot mode keeps each workflow schedule in the file of the default slot.
/// A trigger with no queue in another slot file reads the schedule queue in
/// that file, as Postgres reads it on the default shard. The target runs on
/// that queue, and a gate on the queue blocks the target.
#[tokio::test]
async fn a_slot_file_reads_the_schedule_queue_of_the_default_slot() {
    let mut f = Fixture::new();
    let schedule = WorkflowSchedule::new("ct_other_target", Schedule::Interval(HOUR))
        .with_queue_name("billing");
    f.in_slot_fleet(&schedule);
    let trigger = f.trigger(
        "ct_source",
        "ct_other_target",
        COMPLETED,
        InputMapping::Passthrough,
    );

    let (open, _) = f.run("ct_source", json!({ "n": 1 })).await;
    let target = f.target(trigger, open).expect("the target starts");
    assert_eq!(f.queue_of(target.exec), "billing");

    gate(
        &mut f,
        &GateScope::Queue("billing".to_string()),
        "billing down",
    );
    let (source, _) = f.run("ct_source", json!({ "n": 2 })).await;
    assert!(
        f.target(trigger, source).is_none(),
        "the schedule queue is gated"
    );
    assert_eq!(
        fires_of(&f, source),
        vec![(
            Some("admission_blocked".to_string()),
            Some("ct_other_target".to_string())
        )]
    );
    assert_eq!(
        f.metrics.take_blocked(),
        vec![("queue".to_string(), "billing down".to_string())]
    );
    f.assert_replays(open).await;
    f.assert_replays(source).await;
}

/// A probe whose default slot another host owns, with `remote` as the
/// read of that host. It counts each call of `remote`.
fn remote_probe(
    backoff: Duration,
    remote: impl Fn() -> Result<Option<String>, String> + Send + Sync + 'static,
) -> (SlotFileOccupancy, Arc<std::sync::atomic::AtomicUsize>) {
    let dir = std::env::temp_dir();
    let slots = vec![SLOT_ZERO, SLOT_ONE];
    let router = ShardRouter::new(slots.clone(), slots, SLOT_ZERO);
    let files = vec![
        (SLOT_ZERO, dir.join("not-read-zero.db")),
        (SLOT_ONE, dir.join("not-read-one.db")),
    ];
    let probe = SlotFileOccupancy::new(router, files, |shard| shard != SLOT_ZERO)
        .with_remote_backoff(backoff);
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    probe.set_remote_schedule_queue(Box::new(move |_| {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        remote()
    }));
    (probe, calls)
}

/// An owner of the default slot that does not answer costs one bounded
/// wait on the driver thread, not one wait for each trigger. Each trigger
/// in the backoff window takes `default` at once, the answer of the failed
/// read. After the window the probe asks the owner again.
#[tokio::test]
async fn a_remote_read_with_no_answer_is_not_repeated_in_its_backoff() {
    let (probe, calls) = remote_probe(Duration::from_millis(300), || {
        Err("the owner did not answer in time".to_owned())
    });
    let calls_now = || calls.load(std::sync::atomic::Ordering::SeqCst);

    for _ in 0..5 {
        assert_eq!(probe.default_slot_schedule_queue("ct_other_target"), None);
    }
    assert_eq!(calls_now(), 1, "one read in the backoff window");

    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(probe.default_slot_schedule_queue("ct_other_target"), None);
    assert_eq!(calls_now(), 2, "a read after the window");
}

/// An owner that answers is asked at each trigger. So a trigger reads the
/// schedule as it is now, as a Postgres trigger reads the default shard.
#[tokio::test]
async fn a_remote_read_with_an_answer_is_asked_at_each_trigger() {
    let (probe, calls) = remote_probe(Duration::from_secs(3600), || Ok(Some("billing".to_owned())));
    for _ in 0..3 {
        assert_eq!(
            probe
                .default_slot_schedule_queue("ct_other_target")
                .as_deref(),
            Some("billing")
        );
    }
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 3);
}
