//! The handoff of a code schedule between two Harvest files.
//!
//! In slot mode the plugin moves each code schedule off the control file.
//! One transaction keeps the pause and the override in a handoff row and
//! deletes the schedule. One transaction on the slot file applies the state
//! and records the take. These tests drive both files directly.

// The `#[workflow]` macro reads the unused `_n` input through its expansion.
#![allow(clippy::used_underscore_binding)]
// A `#[workflow]` must be `async`, even when its body has no `.await`.
#![allow(clippy::unused_async)]

use std::path::Path;
use std::time::Duration;

use autumn_harvest::policy::{Schedule, WorkflowSchedule};
use autumn_harvest::prelude::*;
use autumn_harvest::schedule_patch::WorkflowSchedulePatch;
use autumn_harvest::types::ShardId;
use autumn_harvest_sqlite::{SqliteError, SqliteReader, SqliteRuntime};
use serde_json::json;

#[workflow]
async fn moved_flow(_ctx: &WorkflowContext, _n: i64) -> Result<(), String> {
    Ok(())
}

fn open(path: &Path) -> SqliteRuntime {
    let mut rt = SqliteRuntime::open(path).expect("open");
    rt.register_workflow(&moved_flow_info());
    rt
}

fn code() -> WorkflowSchedule {
    WorkflowSchedule::new("moved_flow", Schedule::Interval(Duration::from_secs(60)))
        .with_input(json!(0))
}

/// A paused schedule with an override, on `rt`.
fn paused_with_override(rt: &mut SqliteRuntime) {
    rt.upsert_schedule(&code()).expect("upsert");
    let patch = WorkflowSchedulePatch {
        input: Some(json!(5)),
        ..WorkflowSchedulePatch::default()
    };
    rt.set_schedule_override("moved_flow", &patch, "ops", Some("bigger"))
        .expect("override");
    rt.pause_schedule_with_reason("moved_flow", Some("incident 7"))
        .expect("pause");
}

#[test]
fn a_handoff_outlives_a_reopen_and_a_slot_takes_it_once() {
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("control.db");
    let slot = dir.path().join("slot.db");
    let targets = [ShardId::new(0), ShardId::new(256)];

    let mut rt = open(&control);
    paused_with_override(&mut rt);
    rt.hand_off_schedule("moved_flow", &targets)
        .expect("hand off");
    assert!(rt.list_schedules().unwrap().is_empty(), "the row left");
    assert!(rt.schedule_override("moved_flow").unwrap().is_none());
    drop(rt);

    // The handoff row survives a reopen of the control file.
    let rt = open(&control);
    let handoffs = rt.schedule_handoffs().expect("handoffs");
    assert_eq!(handoffs.len(), 1, "{handoffs:?}");
    let handoff = handoffs[0].clone();
    assert_eq!(handoff.workflow_name, "moved_flow");
    assert!(handoff.paused);
    assert_eq!(handoff.pause_reason.as_deref(), Some("incident 7"));
    assert_eq!(handoff.targets, targets);
    let over = handoff.over.clone().expect("the override moved");
    assert_eq!(over.fields.input, Some(json!(5)));
    assert_eq!(over.reason.as_deref(), Some("bigger"));
    assert_eq!(over.updated_by, "ops");

    let mut slot_rt = open(&slot);
    slot_rt.upsert_schedule(&code()).expect("upsert");
    assert!(slot_rt.take_schedule_handoff(&handoff).expect("take"));
    let row = slot_rt.list_schedules().unwrap().remove(0);
    assert!(row.paused);
    assert_eq!(row.pause_reason.as_deref(), Some("incident 7"));
    let stored = slot_rt
        .schedule_override("moved_flow")
        .unwrap()
        .expect("the override applied");
    assert_eq!(stored.fields.input, Some(json!(5)));
    assert_eq!(stored.reason.as_deref(), Some("bigger"));

    // An operator resume stays: the file took this handoff.
    slot_rt.resume_schedule("moved_flow").expect("resume");
    drop(slot_rt);
    let mut slot_rt = open(&slot);
    slot_rt.upsert_schedule(&code()).expect("upsert");
    assert!(!slot_rt.take_schedule_handoff(&handoff).expect("take"));
    assert!(!slot_rt.list_schedules().unwrap()[0].paused);
}

#[test]
fn a_new_move_of_the_name_is_taken_again() {
    let mut control = SqliteRuntime::open_in_memory().expect("open");
    control.register_workflow(&moved_flow_info());
    let mut slot = SqliteRuntime::open_in_memory().expect("open");
    slot.register_workflow(&moved_flow_info());
    slot.upsert_schedule(&code()).expect("upsert");

    paused_with_override(&mut control);
    control
        .hand_off_schedule("moved_flow", &[ShardId::new(0)])
        .expect("hand off");
    let first = control.schedule_handoffs().unwrap().remove(0);
    assert!(slot.take_schedule_handoff(&first).expect("take"));
    slot.resume_schedule("moved_flow").expect("resume");

    paused_with_override(&mut control);
    control
        .hand_off_schedule("moved_flow", &[ShardId::new(0)])
        .expect("hand off");
    let second = control.schedule_handoffs().unwrap().remove(0);
    assert_ne!(first.handoff_id, second.handoff_id);
    assert!(slot.take_schedule_handoff(&second).expect("take"));
    assert!(slot.list_schedules().unwrap()[0].paused);
}

#[test]
fn a_failed_handoff_or_take_writes_nothing() {
    let mut control = SqliteRuntime::open_in_memory().expect("open");
    control.register_workflow(&moved_flow_info());
    let missing = control.hand_off_schedule("moved_flow", &[ShardId::new(0)]);
    assert!(
        matches!(missing, Err(SqliteError::ScheduleNotFound(_))),
        "{missing:?}"
    );
    assert!(control.schedule_handoffs().unwrap().is_empty());

    paused_with_override(&mut control);
    control
        .hand_off_schedule("moved_flow", &[ShardId::new(0)])
        .expect("hand off");
    let handoff = control.schedule_handoffs().unwrap().remove(0);

    // A slot file with no row of the name records no take, so a later open
    // that registers the row takes the state.
    let mut slot = SqliteRuntime::open_in_memory().expect("open");
    slot.register_workflow(&moved_flow_info());
    let refused = slot.take_schedule_handoff(&handoff);
    assert!(
        matches!(refused, Err(SqliteError::ScheduleNotFound(_))),
        "{refused:?}"
    );
    slot.upsert_schedule(&code()).expect("upsert");
    assert!(slot.take_schedule_handoff(&handoff).expect("take"));
    assert!(slot.list_schedules().unwrap()[0].paused);
}

/// The moves of a boot and the mark commit together. A reader sees the
/// mark only with each move, and an empty move set still marks the file.
#[test]
fn the_mark_commits_with_the_moves() {
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("control.db");
    let mut rt = open(&control);
    paused_with_override(&mut rt);

    let before = rt_state(&control);
    assert!(!before.marked);
    assert_eq!(before.schedules, vec!["moved_flow".to_owned()]);
    assert!(before.handoffs.is_empty());

    rt.hand_off_schedules(&[("moved_flow".to_owned(), vec![ShardId::new(0)])])
        .expect("hand off");
    let after = rt_state(&control);
    assert!(after.marked);
    assert!(after.schedules.is_empty(), "{:?}", after.schedules);
    assert_eq!(after.handoffs.len(), 1);
    assert!(after.handoffs[0].paused);

    // A boot outside slot mode clears the mark. A later boot that moves
    // nothing marks the file again.
    rt.clear_schedule_handoff_mark().expect("clear");
    assert!(!rt_state(&control).marked);
    rt.hand_off_schedules(&[]).expect("an empty handoff");
    assert!(rt_state(&control).marked);
}

/// A move that fails writes no mark and moves no other schedule.
#[test]
fn a_failed_move_writes_no_mark() {
    let dir = tempfile::tempdir().unwrap();
    let control = dir.path().join("control.db");
    let mut rt = open(&control);
    paused_with_override(&mut rt);
    let refused = rt.hand_off_schedules(&[
        ("moved_flow".to_owned(), vec![ShardId::new(0)]),
        ("missing_flow".to_owned(), vec![ShardId::new(0)]),
    ]);
    assert!(
        matches!(refused, Err(SqliteError::ScheduleNotFound(_))),
        "{refused:?}"
    );
    let state = rt_state(&control);
    assert!(!state.marked);
    assert_eq!(state.schedules, vec!["moved_flow".to_owned()]);
    assert!(state.handoffs.is_empty());
}

/// The handoff state of the file at `path`, through a reader.
fn rt_state(path: &Path) -> autumn_harvest_sqlite::ScheduleHandoffState {
    SqliteReader::open(path)
        .unwrap()
        .schedule_handoff_state()
        .expect("state")
}
