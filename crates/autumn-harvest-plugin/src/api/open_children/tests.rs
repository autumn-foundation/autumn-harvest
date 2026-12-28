//! Unit tests of the merge of probed relay rows.

use super::*;

fn start(child: ExecutionId) -> PendingStart {
    PendingStart {
        child,
        parent: ExecutionId::new(),
        workflow_name: "child_wf".to_owned(),
        target_shard: 1,
        parent_close_policy: None,
        recorded_at: jiff::Timestamp::now(),
    }
}

fn run(child: ExecutionId, state: &str) -> OpenChild {
    OpenChild {
        exec_id: child.as_uuid(),
        workflow_name: "child_wf".to_owned(),
        state: state.to_owned(),
        detached: false,
    }
}

/// The relay can create a child after the open read and before the probe.
/// The probe finds the open run, and the run shows in place of its row.
/// An ended run drops its row. A row with no run stays as a pending start.
#[test]
fn the_probe_keeps_an_open_run_and_drops_an_ended_one() {
    let late = ExecutionId::new();
    let ended = ExecutionId::new();
    let waiting = ExecutionId::new();
    let existing: BTreeMap<uuid::Uuid, OpenChild> = [run(late, "RUNNING"), run(ended, "COMPLETED")]
        .into_iter()
        .map(|child| (child.exec_id, child))
        .collect();
    let mut shown = HashSet::new();
    let children = probed_children(
        vec![start(late), start(ended), start(waiting)],
        &existing,
        &mut shown,
    );
    let got: Vec<(uuid::Uuid, &str)> = children
        .iter()
        .map(|child| (child.exec_id, child.state.as_str()))
        .collect();
    assert_eq!(
        got,
        vec![
            (late.as_uuid(), "RUNNING"),
            (waiting.as_uuid(), PENDING_START),
        ]
    );
}

/// A child that the open read listed already shows once.
#[test]
fn a_listed_child_shows_once() {
    let listed = ExecutionId::new();
    let mut shown = HashSet::from([listed.as_uuid()]);
    let children = probed_children(vec![start(listed)], &BTreeMap::new(), &mut shown);
    assert_eq!(children, Vec::new());
}
