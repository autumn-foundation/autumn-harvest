//! The pure steps of the SQLite preflight.

use serde_json::json;

use super::{ScheduleFacts, StoredSchedule, schedule_resolvability_of};
use crate::preflight::PreflightStatus;

fn registered(name: &str) -> bool {
    matches!(name, "nightly" | "billed")
}

fn registered_dag(name: &str) -> bool {
    name == "etl"
}

fn facts(
    code_schedules: Vec<&str>,
    stored: Vec<StoredSchedule>,
    scheduler_running: Option<bool>,
) -> ScheduleFacts<'_> {
    ScheduleFacts {
        code_schedules,
        stored,
        is_workflow: &registered,
        is_dag: &registered_dag,
        scheduler_running,
        read_error: None,
        shard: 3,
    }
}

fn row(workflow_name: &str, dag_name: Option<&str>) -> StoredSchedule {
    StoredSchedule {
        workflow_name: workflow_name.to_owned(),
        dag_name: dag_name.map(str::to_owned),
    }
}

/// No schedule needs no scheduler, as on Postgres.
#[test]
fn no_schedule_passes_with_the_scheduler_off() {
    let check = schedule_resolvability_of(&facts(Vec::new(), Vec::new(), Some(false)));
    assert_eq!(check.status, PreflightStatus::Pass);
    assert_eq!(
        check.summary,
        "no registered schedules require scheduler coverage"
    );
}

/// A registered schedule with the scheduler off fails, as the Postgres
/// test `registered_schedules_require_running_scheduler_path` does.
#[test]
fn registered_schedules_require_running_scheduler_path() {
    let check = schedule_resolvability_of(&facts(
        vec!["nightly"],
        vec![row("nightly", None)],
        Some(false),
    ));
    assert_eq!(check.status, PreflightStatus::Fail);
    assert_eq!(
        check.details["failures"],
        json!([{ "kind": "scheduler", "name": "scheduler_path", "source": "runtime" }])
    );
    // The row of the code schedule counts once, as a code schedule.
    assert_eq!(check.details["runtime_schedule_count"], 1);
    assert_eq!(check.details["database_schedule_count"], 0);
}

/// A front cannot see the scheduler of its sibling. It fails no schedule
/// for that.
#[test]
fn an_unknown_scheduler_fails_no_schedule() {
    let check = schedule_resolvability_of(&facts(vec!["nightly"], Vec::new(), None));
    assert_eq!(check.status, PreflightStatus::Pass, "{check:?}");
    assert_eq!(check.details["scheduler"], json!({ "running": null }));
}

/// A stored schedule of an unknown workflow or DAG fails, and names the
/// shard of the file. A schedule of a registered DAG passes.
#[test]
fn a_schedule_of_an_unknown_registration_fails_and_names_the_shard() {
    let check = schedule_resolvability_of(&facts(
        vec!["ghost"],
        vec![
            row("gone", None),
            row("etl", Some("etl")),
            row("lost_dag", Some("lost_dag")),
        ],
        Some(true),
    ));
    assert_eq!(check.status, PreflightStatus::Fail);
    assert_eq!(check.affected_shards, vec![3]);
    assert_eq!(
        check.details["failures"],
        json!([
            { "kind": "workflow", "name": "ghost", "source": "runtime" },
            { "kind": "workflow", "name": "gone", "source": "database", "shard_id": 3 },
            { "kind": "dag", "name": "lost_dag", "source": "database", "shard_id": 3 },
        ])
    );
    assert_eq!(check.details["database_schedule_count"], 3);
}

/// A failed read fails the check and names the shard.
#[test]
fn a_failed_schedule_read_fails_the_check() {
    let mut facts = facts(Vec::new(), Vec::new(), Some(true));
    facts.read_error = Some("schedule table is not readable");
    let check = schedule_resolvability_of(&facts);
    assert_eq!(check.status, PreflightStatus::Fail);
    assert_eq!(check.affected_shards, vec![3]);
    assert_eq!(
        check.details["read_failures"],
        json!([{ "shard_id": 3, "error": "schedule table is not readable" }])
    );
}
