//! The `SQLite` liveness and the snapshot mapping of a diagnosis.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use autumn_harvest::ExecutionId;
use autumn_harvest::context::SESSION_ACQUIRE_ACTIVITY_NAME;
use autumn_harvest::stall_diagnosis::{
    ExternalHandoffFacts, NdBlockFacts, PendingChildFacts, PendingTimerFacts,
};
use autumn_harvest_sqlite::{DiagnoseFacts, DiagnoseRunRow, DiagnoseTaskRow};
use jiff::{SignedDuration, Timestamp};

use super::{MarketLiveness, SqliteLiveness, snapshot};
use crate::diagnose_core::{DiagnoseTask, DiagnoseWorkflowTask, Liveness};

const WORKER: &str = "worker-a";

fn t0() -> Timestamp {
    Timestamp::from_second(1_767_225_600).unwrap()
}

fn liveness() -> SqliteLiveness {
    SqliteLiveness {
        driver_runs: true,
        worker_id: WORKER.to_owned(),
        labels: HashMap::from([("gpu".to_owned(), "true".to_owned())]),
        breakers_live: true,
        activities: HashSet::from(["charge".to_owned(), "render".to_owned()]),
        workflow_registered: true,
        market: MarketLiveness::default(),
    }
}

fn task(state: &str) -> DiagnoseTask {
    DiagnoseTask {
        state: state.to_owned(),
        activity_name: Some("charge".to_owned()),
        queue_name: "default".to_owned(),
        attempt: 0,
        error: None,
        scheduled_at: t0(),
        rate_limit_key: None,
        concurrency_key: None,
        concurrency_cap: None,
        task_type: "activity".to_owned(),
        required_build_id: None,
        required_capabilities: None,
        session_id: None,
        sticky_worker_id: None,
        worker_id: None,
        parked: false,
        remote: false,
    }
}

fn workflow_task() -> DiagnoseWorkflowTask {
    DiagnoseWorkflowTask {
        state: "PENDING".to_owned(),
        worker_id: None,
        queue_name: "default".to_owned(),
        scheduled_at: t0(),
        required_build_id: None,
        required_capabilities: None,
        session_id: None,
        sticky_worker_id: None,
        created_at: Some(t0()),
        timer_fires_at: None,
        held_by_queue_pause: false,
    }
}

// ── Liveness ────────────────────────────────────────────────────────────────

#[test]
fn a_pending_row_of_a_running_driver_has_a_live_worker() {
    let live = liveness().activity(&task("PENDING"), false);
    assert!(live.has_live_worker);
    assert_eq!(live.claimant_is_live, None, "a pending row has no claimant");
}

#[test]
fn a_stopped_driver_leaves_no_live_worker() {
    let mut liveness = liveness();
    liveness.driver_runs = false;
    assert!(!liveness.activity(&task("PENDING"), false).has_live_worker);
    assert!(!liveness.workflow_task(&workflow_task()).has_live_worker);
}

#[test]
fn a_running_row_names_its_claimant_as_the_driver() {
    assert_eq!(
        liveness()
            .activity(&task("RUNNING"), false)
            .claimant_is_live,
        Some(true)
    );
    let mut stopped = liveness();
    stopped.driver_runs = false;
    assert_eq!(
        stopped.activity(&task("RUNNING"), false).claimant_is_live,
        Some(false),
        "a row that a stopped driver holds is an orphan"
    );
}

#[test]
fn a_parked_row_has_no_live_worker() {
    let mut row = task("PENDING");
    row.parked = true;
    assert!(!liveness().activity(&row, false).has_live_worker);
}

#[test]
fn a_row_whose_requirements_the_labels_do_not_meet_has_no_live_worker() {
    let mut row = task("PENDING");
    row.required_capabilities = Some(serde_json::Value::String("region = eu".to_owned()));
    assert!(!liveness().activity(&row, false).has_live_worker);
    row.required_capabilities = Some(serde_json::Value::String("gpu = true".to_owned()));
    assert!(liveness().activity(&row, false).has_live_worker);
}

#[test]
fn an_unregistered_activity_has_no_live_worker() {
    let mut row = task("PENDING");
    row.activity_name = Some("unknown".to_owned());
    assert!(!liveness().activity(&row, false).has_live_worker);
}

#[test]
fn a_session_member_pinned_to_another_host_has_no_live_worker() {
    let mut row = task("PENDING");
    row.session_id = Some(uuid::Uuid::new_v4());
    row.sticky_worker_id = Some("worker-b".to_owned());
    assert!(!liveness().activity(&row, false).has_live_worker);
}

#[test]
fn a_session_member_pinned_to_this_driver_has_a_live_worker() {
    let mut row = task("PENDING");
    row.session_id = Some(uuid::Uuid::new_v4());
    row.sticky_worker_id = Some(WORKER.to_owned());
    assert!(liveness().activity(&row, false).has_live_worker);
}

#[test]
fn a_session_acquire_runs_on_any_host() {
    let mut row = task("PENDING");
    row.activity_name = Some(SESSION_ACQUIRE_ACTIVITY_NAME.to_owned());
    row.session_id = Some(uuid::Uuid::new_v4());
    assert!(liveness().activity(&row, false).has_live_worker);
}

#[test]
fn the_breaker_of_the_driver_is_authoritative() {
    let live = liveness().activity(&task("PENDING"), true);
    assert!(live.local_breaker_authoritative);
}

#[test]
fn a_front_reads_no_breaker_as_authoritative() {
    let mut front = liveness();
    front.breakers_live = false;
    let live = front.activity(&task("PENDING"), false);
    assert!(live.has_live_worker);
    assert!(!live.local_breaker_authoritative);
}

#[test]
fn the_rate_gate_applies_unless_a_breaker_tracks_the_activity() {
    assert!(
        liveness()
            .activity(&task("PENDING"), false)
            .rate_limit_gate_applies
    );
    assert!(
        !liveness()
            .activity(&task("PENDING"), true)
            .rate_limit_gate_applies
    );
}

#[test]
fn an_unregistered_workflow_has_no_live_worker() {
    let mut liveness = liveness();
    assert!(liveness.workflow_task(&workflow_task()).has_live_worker);
    liveness.workflow_registered = false;
    let live = liveness.workflow_task(&workflow_task());
    assert!(!live.has_live_worker);
    assert_eq!(live.claimant_is_live, None);
}

// ── Snapshot mapping ────────────────────────────────────────────────────────

fn run_row() -> DiagnoseRunRow {
    DiagnoseRunRow {
        workflow_id: "order-1".to_owned(),
        workflow_name: "checkout".to_owned(),
        state: "RUNNING".to_owned(),
        error: None,
        closed_at: None,
        paused_at: None,
        pause_actor: None,
        start_at: None,
        local_retry_at: None,
        start_pending: false,
        started_at: Some(t0()),
        nd_block: None,
        queue: "default".to_owned(),
    }
}

fn task_row() -> DiagnoseTaskRow {
    DiagnoseTaskRow {
        state: "PENDING".to_owned(),
        activity_name: "render".to_owned(),
        queue: "gpu".to_owned(),
        attempt: 2,
        last_error: Some("boom".to_owned()),
        run_at: t0() + SignedDuration::from_secs(30),
        rate_limit_key: Some("render".to_owned()),
        concurrency_key: Some("lane".to_owned()),
        concurrency_cap: Some(3),
        required_capabilities: Some("gpu = true".to_owned()),
        session_id: None,
        session_worker_id: None,
        parked: true,
        defaults_frozen: true,
        remote: None,
    }
}

fn facts() -> DiagnoseFacts {
    DiagnoseFacts {
        run: run_row(),
        last_event_at: Some(t0()),
        tasks: vec![task_row()],
        external_handoffs: vec![ExternalHandoffFacts {
            token: "tok".to_owned(),
            activity_name: Some("bridge".to_owned()),
        }],
        children: vec![PendingChildFacts {
            child_exec_id: "child".to_owned(),
            child_state: "RUNNING".to_owned(),
        }],
        timers: vec![PendingTimerFacts { fires_at: t0() }],
        oldest_buffered_signal_at: None,
        drive_due_at: None,
        paused_queues: BTreeSet::from(["billing".to_owned()]),
        paused_activities: BTreeSet::from(["charge".to_owned()]),
        saturated_rate_limit_keys: BTreeSet::from(["render".to_owned()]),
        running_by_concurrency_key: BTreeMap::from([("lane".to_owned(), 2)]),
    }
}

#[test]
fn the_snapshot_maps_the_run_and_each_side_table() {
    let exec = ExecutionId::new();
    let mut read = facts();
    read.run.nd_block = Some(NdBlockFacts {
        blocked_at: t0(),
        reason: Some("diverged".to_owned()),
        block_count: 3,
    });
    let now = t0() + SignedDuration::from_secs(5);
    let snap = snapshot(exec, read, now, now, &HashMap::new());

    assert_eq!(snap.run.execution_id, exec.to_string());
    assert_eq!(snap.run.workflow_id, "order-1");
    assert_eq!(snap.run.workflow_name, "checkout");
    assert_eq!(snap.run.state, "RUNNING");
    assert_eq!(snap.run.nd_block.as_ref().map(|b| b.block_count), Some(3));
    assert_eq!(snap.now, now);
    assert_eq!(snap.last_event_at, Some(t0()));
    assert_eq!(snap.external_handoffs.len(), 1);
    assert_eq!(snap.children.len(), 1);
    assert_eq!(snap.timers.len(), 1);
    assert!(snap.paused_queues.contains("billing"));
    assert!(snap.paused_activities.contains("charge"));
    assert!(snap.rate_limit_gate.saturated.contains("render"));
    assert!(
        snap.rate_limit_gate.missing.is_empty(),
        "a claim builds a missing bucket again"
    );
    assert_eq!(
        snap.running_by_key
            .get(&("lane".to_owned(), "activity".to_owned())),
        Some(&2)
    );
    assert!(snap.workflow_task.is_none(), "no drive is due");
}

#[test]
fn the_snapshot_maps_a_task_row_onto_the_neutral_row() {
    let snap = snapshot(ExecutionId::new(), facts(), t0(), t0(), &HashMap::new());
    let task = &snap.tasks[0];
    assert_eq!(task.state, "PENDING");
    assert_eq!(task.activity_name.as_deref(), Some("render"));
    assert_eq!(task.queue_name, "gpu");
    assert_eq!(task.attempt, 2);
    assert_eq!(task.error.as_deref(), Some("boom"));
    assert_eq!(task.scheduled_at, t0() + SignedDuration::from_secs(30));
    assert_eq!(task.rate_limit_key.as_deref(), Some("render"));
    assert_eq!(task.concurrency_key.as_deref(), Some("lane"));
    assert_eq!(task.concurrency_cap, Some(3));
    assert_eq!(task.task_type, "activity");
    assert_eq!(
        task.required_capabilities,
        Some(serde_json::Value::String("gpu = true".to_owned()))
    );
    assert!(task.parked);
    assert_eq!(task.worker_id, None);
}

#[test]
fn the_snapshot_maps_a_session_pin() {
    let mut read = facts();
    let session = autumn_harvest::SessionId::new();
    read.tasks[0].session_id = Some(session);
    read.tasks[0].session_worker_id = Some("worker-b".to_owned());
    let snap = snapshot(ExecutionId::new(), read, t0(), t0(), &HashMap::new());
    assert_eq!(snap.tasks[0].session_id, Some(session.as_uuid()));
    assert_eq!(snap.tasks[0].sticky_worker_id.as_deref(), Some("worker-b"));
}

#[test]
fn a_run_due_for_a_drive_gets_a_pending_workflow_task() {
    let mut read = facts();
    let due = t0() + SignedDuration::from_secs(600);
    read.drive_due_at = Some(due);
    let snap = snapshot(ExecutionId::new(), read, t0(), t0(), &HashMap::new());
    let task = snap.workflow_task.expect("a due run has a workflow task");
    assert_eq!(task.state, "PENDING");
    assert_eq!(task.worker_id, None);
    assert_eq!(task.queue_name, "default");
    assert_eq!(task.scheduled_at, due);
    assert_eq!(task.timer_fires_at, None, "no timer owns a drive");
    assert!(
        task.held_by_queue_pause,
        "a queue hold holds the decision cycles of the runs of the queue"
    );
}

/// The drive of a run takes its decisions on the task queue of the run. So
/// the workflow task names that queue, not `default`.
#[test]
fn the_workflow_task_of_a_due_run_names_the_queue_of_the_run() {
    let mut read = facts();
    read.run.queue = "fast".to_owned();
    read.drive_due_at = Some(t0());
    let snap = snapshot(ExecutionId::new(), read, t0(), t0(), &HashMap::new());
    let task = snap.workflow_task.expect("a due run has a workflow task");
    assert_eq!(task.queue_name, "fast");
}

#[test]
fn a_terminal_run_maps_its_outcome() {
    let mut read = facts();
    read.run.state = "FAILED".to_owned();
    read.run.error = Some("boom".to_owned());
    read.run.closed_at = Some(t0());
    let snap = snapshot(ExecutionId::new(), read, t0(), t0(), &HashMap::new());
    assert_eq!(snap.run.state, "FAILED");
    assert_eq!(snap.run.error.as_deref(), Some("boom"));
    assert_eq!(snap.run.completed_at, Some(t0()));
}

#[test]
fn a_paused_run_maps_its_pause() {
    let mut read = facts();
    read.run.state = "PAUSED".to_owned();
    read.run.paused_at = Some(t0());
    read.run.pause_actor = Some("oncall".to_owned());
    let snap = snapshot(ExecutionId::new(), read, t0(), t0(), &HashMap::new());
    assert_eq!(snap.run.paused_at, Some(t0()));
    assert_eq!(snap.run.pause_actor.as_deref(), Some("oncall"));
}

// ── Registered requirements ─────────────────────────────────────────────────

/// The `requires` of each registered activity, by name.
fn registered() -> HashMap<String, String> {
    HashMap::from([("render".to_owned(), "gpu = true".to_owned())])
}

/// A row that the run scheduled before its activity was registered.
fn unsnapshotted_row(activity: &str) -> DiagnoseTaskRow {
    DiagnoseTaskRow {
        activity_name: activity.to_owned(),
        required_capabilities: None,
        parked: false,
        defaults_frozen: false,
        ..task_row()
    }
}

/// Twin of `unsnapshotted_task_is_gated_by_the_registered_requirements`. The
/// first claim freezes the registered `requires`, so the row takes them.
#[test]
fn an_unsnapshotted_row_takes_the_registered_requirements() {
    let mut read = facts();
    read.tasks = vec![unsnapshotted_row("render")];
    let snap = snapshot(ExecutionId::new(), read, t0(), t0(), &registered());
    assert_eq!(
        snap.tasks[0].required_capabilities,
        Some(serde_json::Value::String("gpu = true".to_owned()))
    );
    let mut cpu = liveness();
    cpu.labels = HashMap::from([("gpu".to_owned(), "false".to_owned())]);
    cpu.activities.insert("render".to_owned());
    assert!(!cpu.activity(&snap.tasks[0], false).has_live_worker);
    let mut gpu = cpu.clone();
    gpu.labels = HashMap::from([("gpu".to_owned(), "true".to_owned())]);
    assert!(gpu.activity(&snap.tasks[0], false).has_live_worker);
}

/// Twin of `unsnapshotted_task_for_an_ungated_activity_is_unaffected`.
#[test]
fn an_unsnapshotted_row_of_an_ungated_activity_has_no_requirement() {
    let mut read = facts();
    read.tasks = vec![unsnapshotted_row("charge")];
    let snap = snapshot(ExecutionId::new(), read, t0(), t0(), &registered());
    assert_eq!(snap.tasks[0].required_capabilities, None);
    assert!(liveness().activity(&snap.tasks[0], false).has_live_worker);
}

/// A frozen row keeps the value that it froze, as the claim reads it.
#[test]
fn a_frozen_row_ignores_the_registered_requirements() {
    let mut read = facts();
    read.tasks = vec![DiagnoseTaskRow {
        defaults_frozen: true,
        ..unsnapshotted_row("render")
    }];
    let snap = snapshot(ExecutionId::new(), read, t0(), t0(), &registered());
    assert_eq!(snap.tasks[0].required_capabilities, None);
}
