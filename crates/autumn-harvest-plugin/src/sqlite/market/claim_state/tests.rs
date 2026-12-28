//! The claim state of a market row, the counts that it settles and the
//! pollers that answer for remote work.

use std::collections::{BTreeSet, HashMap};

use autumn_harvest_sqlite::{QueueTaskCounts, RemoteKey, RemoteTaskRow};

use super::{ClaimState, ClaimStates, FileCounts, Handlers, Poller, Pollers, StateRow};
use crate::sqlite::workers::Sighting;

const KEY: &str = "slot-0";

/// A market row of the task `task_id` at attempt `0`.
fn row(task_id: &str, kind: &str, state: &str, claimant: Option<&str>, admitted: bool) -> StateRow {
    StateRow {
        target_key: KEY.to_owned(),
        task_id: task_id.to_owned(),
        attempt: 0,
        reclaims: 0,
        kind: kind.to_owned(),
        state: state.to_owned(),
        claimant: claimant.map(str::to_owned),
        admitted: i32::from(admitted),
        queue: "remote".to_owned(),
        posted_at: 1_000,
        builds: None,
    }
}

/// The claim states of `rows`. `live` and `dead` name the claimants that
/// the registry sees live and dead.
fn states(rows: Vec<StateRow>, live: &[&str], dead: &[&str]) -> ClaimStates {
    let mut sightings = HashMap::new();
    for id in live {
        sightings.insert((*id).to_owned(), Sighting::Live);
    }
    for id in dead {
        sightings.insert((*id).to_owned(), Sighting::Dead);
    }
    ClaimStates {
        rows: rows
            .into_iter()
            .map(|row| ((row.target_key.clone(), row.task_id.clone()), row))
            .collect(),
        sightings,
    }
}

fn key(task_id: &str) -> RemoteKey {
    RemoteKey {
        task_id: task_id.to_owned(),
        attempt: 0,
        reclaims: 0,
    }
}

/// Each market state maps to the claim state that the module docs give.
#[test]
fn each_market_state_maps_to_its_claim_state() {
    let read = states(
        vec![
            row("pending", "activity", "PENDING", None, false),
            row("claimed", "activity", "RUNNING", Some("w-live"), false),
            row("running", "activity", "RUNNING", Some("w-live"), true),
            row("orphan", "activity", "RUNNING", Some("w-dead"), true),
            row("unknown", "activity", "RUNNING", Some("w-gone"), true),
            row("done", "activity", "DONE", Some("w-dead"), true),
            row("returned", "activity", "RETURNED", None, false),
            row(
                "quarantined",
                "activity",
                "QUARANTINED",
                Some("w-dead"),
                true,
            ),
        ],
        &["w-live"],
        &["w-dead"],
    );
    let held = |claimant: &str, live: bool| ClaimState::Held {
        claimant: claimant.to_owned(),
        live,
    };
    assert_eq!(read.of_task(KEY, &key("pending")), ClaimState::Waiting);
    assert_eq!(read.of_task(KEY, &key("claimed")), ClaimState::Waiting);
    assert_eq!(read.of_task(KEY, &key("running")), held("w-live", true));
    assert_eq!(read.of_task(KEY, &key("orphan")), held("w-dead", false));
    assert_eq!(read.of_task(KEY, &key("unknown")), held("w-gone", false));
    assert_eq!(read.of_task(KEY, &key("done")), ClaimState::Posted);
    assert_eq!(read.of_task(KEY, &key("returned")), ClaimState::Waiting);
    assert_eq!(read.of_task(KEY, &key("quarantined")), ClaimState::Posted);
    assert_eq!(read.of_task(KEY, &key("missing")), ClaimState::Waiting);
    assert_eq!(read.of_task("slot-1", &key("running")), ClaimState::Waiting);
}

/// A row of an older attempt fences nothing, so the task waits for its new
/// publish.
#[test]
fn a_row_of_another_attempt_reads_as_waiting() {
    let read = states(
        vec![row("t", "activity", "RUNNING", Some("w"), true)],
        &["w"],
        &[],
    );
    let newer = RemoteKey {
        reclaims: 1,
        ..key("t")
    };
    assert_eq!(read.of_task(KEY, &newer), ClaimState::Waiting);
}

/// A decision needs no admission. Its claimant decides once it holds the
/// row.
#[test]
fn a_held_decision_names_its_claimant() {
    let read = states(
        vec![row("d", "decision", "RUNNING", Some("w"), false)],
        &[],
        &["w"],
    );
    let decision = read.decision().expect("the decision");
    assert_eq!(decision.queue, "remote");
    assert_eq!(
        decision.state,
        ClaimState::Held {
            claimant: "w".to_owned(),
            live: false,
        }
    );
    assert_eq!(read.claimants(), HashMap::from([("w".to_owned(), false)]));
    assert_eq!(states(Vec::new(), &[], &[]).decision(), None);
}

fn remote(task_id: &str) -> RemoteTaskRow {
    RemoteTaskRow {
        key: key(task_id),
        exec_id: "exec".to_owned(),
        name: "step".to_owned(),
        queue: "remote".to_owned(),
        run_at: jiff::Timestamp::UNIX_EPOCH,
        claimable: true,
    }
}

/// A remote task that waits is backlog, and a held one is in flight. Each
/// counts once.
#[test]
fn a_remote_task_counts_once_by_its_claim_state() {
    let read = states(
        vec![
            row("waits", "activity", "PENDING", None, false),
            row("runs", "activity", "RUNNING", Some("w"), true),
        ],
        &["w"],
        &[],
    );
    let file = FileCounts {
        key: KEY.to_owned(),
        counts: vec![QueueTaskCounts {
            queue: "local".to_owned(),
            backlog: 2,
            in_flight: 1,
            scheduled: 0,
        }],
        remote: vec![remote("waits"), remote("runs")],
    };
    assert_eq!(
        super::settle(&read, vec![file]),
        [
            QueueTaskCounts {
                queue: "local".to_owned(),
                backlog: 2,
                in_flight: 1,
                scheduled: 0,
            },
            QueueTaskCounts {
                queue: "remote".to_owned(),
                backlog: 1,
                in_flight: 1,
                scheduled: 0,
            },
        ]
    );
}

fn poller(queues: &[&str], handlers: Option<Handlers>) -> Poller {
    Poller {
        queues: queues.iter().map(|queue| (*queue).to_owned()).collect(),
        labels: HashMap::from([("gpu".to_owned(), "true".to_owned())]),
        handlers,
        build: "v1".to_owned(),
    }
}

/// A poller runs a remote activity of a queue that it lists, of a type that
/// it registers, when its labels meet the requirement. A row of an older
/// build records no handler, so it counts for each type.
#[test]
fn a_poller_runs_only_a_registered_type_of_a_listed_queue() {
    let registered = Pollers {
        rows: vec![poller(
            &["remote"],
            Some(Handlers {
                activities: BTreeSet::from(["step".to_owned()]),
                workflows: BTreeSet::from(["flow".to_owned()]),
            }),
        )],
    };
    assert!(registered.run("remote", "step", None, None));
    assert!(registered.run("remote", "step", Some("gpu = true"), None));
    assert!(!registered.run("remote", "step", Some("gpu = false"), None));
    assert!(!registered.run("remote", "other", None, None));
    assert!(!registered.run("slow", "step", None, None));
    assert!(registered.decide("remote", "flow", None));
    assert!(!registered.decide("remote", "other", None));
    let older = Pollers {
        rows: vec![poller(&["remote"], None)],
    };
    assert!(older.run("remote", "other", None, None));
    assert!(older.decide("remote", "other", None));
    assert!(!Pollers::default().decide("remote", "flow", None));
}

/// A row with builds is claimable only by a process of one of its builds.
/// A row with no builds is claimable by each build, as the claim rule reads
/// it.
#[test]
fn a_poller_claims_only_a_row_of_its_own_build() {
    let pollers = Pollers {
        rows: vec![poller(&["remote"], None)],
    };
    let own = ["v1".to_owned()];
    let compat = ["v2".to_owned(), "v1".to_owned()];
    let other = ["v2".to_owned()];
    assert!(pollers.run("remote", "step", None, Some(&own)));
    assert!(pollers.run("remote", "step", None, Some(&compat)));
    assert!(!pollers.run("remote", "step", None, Some(&other)));
    assert!(pollers.decide("remote", "flow", Some(&compat)));
    assert!(!pollers.decide("remote", "flow", Some(&other)));
    assert!(!pollers.decide("remote", "flow", Some(&[])));
}

/// The builds of a row parse from its JSON array. A value that does not
/// parse lets no build claim the row. The map keys each list by its first
/// build.
#[test]
fn the_builds_of_a_row_parse_and_key_by_the_required_build() {
    let mut pinned = row("t1", "activity", "PENDING", None, false);
    pinned.builds = Some(r#"["v2","v1"]"#.to_owned());
    assert_eq!(
        pinned.builds(),
        Some(vec!["v2".to_owned(), "v1".to_owned()])
    );
    let mut broken = row("t2", "activity", "PENDING", None, false);
    broken.builds = Some("not json".to_owned());
    assert_eq!(broken.builds(), Some(Vec::new()));
    let open = row("t3", "activity", "PENDING", None, false);
    assert_eq!(open.builds(), None);
    let read = states(vec![pinned, broken, open], &[], &[]);
    assert_eq!(
        read.allowed_builds(),
        HashMap::from([("v2".to_owned(), vec!["v2".to_owned(), "v1".to_owned()])])
    );
}

/// A held row keeps the build list of its claim, while the publisher
/// refreshes each `PENDING` row. So the list of a `PENDING` row wins for
/// its key, whatever the order of the read.
#[test]
fn a_pending_row_gives_the_build_list_of_its_key() {
    let mut held = row("t1", "activity", "RUNNING", Some("w1"), true);
    held.builds = Some(r#"["v1"]"#.to_owned());
    let mut pending = row("t2", "activity", "PENDING", None, false);
    pending.builds = Some(r#"["v1","v2"]"#.to_owned());
    let expected = HashMap::from([("v1".to_owned(), vec!["v1".to_owned(), "v2".to_owned()])]);
    let read = states(vec![held.clone(), pending.clone()], &["w1"], &[]);
    assert_eq!(read.allowed_builds(), expected);
    let read = states(vec![pending, held], &["w1"], &[]);
    assert_eq!(read.allowed_builds(), expected);
}

/// A stored handler set parses, and a value that does not parse counts as
/// no set.
#[test]
fn a_stored_handler_set_parses() {
    let parsed = Handlers::of_stored(Some(r#"{"activities":["a"],"workflows":["w"]}"#));
    assert_eq!(
        parsed,
        Some(Handlers {
            activities: BTreeSet::from(["a".to_owned()]),
            workflows: BTreeSet::from(["w".to_owned()]),
        })
    );
    assert_eq!(Handlers::of_stored(Some("not json")), None);
    assert_eq!(Handlers::of_stored(None), None);
}
