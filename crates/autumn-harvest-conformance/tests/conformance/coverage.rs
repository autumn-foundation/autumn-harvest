//! Guards that the corpus covers every primitive (issue #2030). No Docker.
//!
//! - Each command kind that `SQLite` accepts has a scenario that compares it
//!   with Postgres.
//! - Each command kind that `SQLite` rejects has a rejection scenario. So
//!   does each kind that it rejects when the last cycle does not await it.
//! - Each named rejection in the `SQLite` source has a rejection scenario, or
//!   a reason in [`UNREACHABLE_REJECTIONS`].
//! - Each rejection is a gap in [`COMMAND_GAPS`], or a rule that Postgres
//!   shares, in [`POSTGRES_RULES`].
//! - Each `#[dag]` feature has a scenario that runs on both backends.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::OnceLock;

use autumn_harvest::DagInfo;

use crate::commands::{ALL, CommandKind, REJECTED_IN_LAST_CYCLE, Support, support};
use crate::dags::{ALL_DAG_FEATURES, DagFeature, features_of};
use crate::scenario::Expect;

/// The `SQLite` runtime source. Its rejection messages name each feature.
///
/// The runtime is a directory of modules (issue #2881). The scan reads every
/// file in it, so a new module is covered without an edit here.
fn sqlite_runtime() -> &'static str {
    static SOURCE: OnceLock<String> = OnceLock::new();
    SOURCE.get_or_init(|| {
        let dir =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../autumn-harvest-sqlite/src/runtime");
        let mut paths: Vec<_> = std::fs::read_dir(&dir)
            .expect("the SQLite runtime directory exists")
            .map(|entry| entry.expect("a readable directory entry").path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "rs"))
            .collect();
        paths.sort();
        assert!(
            paths.len() > 1,
            "the scan found no runtime modules in {}",
            dir.display()
        );
        paths
            .iter()
            .map(|path| std::fs::read_to_string(path).expect("a readable runtime module"))
            .collect::<Vec<_>>()
            .join("\n")
    })
}

/// The named rejections that no `WorkflowContext` call can reach.
///
/// Each entry gives the reason. A test fails when an entry is no longer in
/// the source, so the list cannot go stale.
const UNREACHABLE_REJECTIONS: &[(&str, &str)] = &[(
    "ScheduleActivity.result_writer",
    "The context needs a PayloadStore first. Neither runtime has one here. \
         `fan_out_result_writer_needs_a_store` shows the same failure on both.",
)];

/// Each command rejection that Postgres does not share, with the issue that
/// ports it.
///
/// The key is a rejection scenario, or a feature of
/// [`UNREACHABLE_REJECTIONS`]. One token, such as `AcquireMutex`, can name a
/// shared rule and a gap, so a scenario names the shape. Remove an entry
/// when its gap closes. Never add one: `cargo xtask audit parity-gaps`
/// fails such a change.
const COMMAND_GAPS: &[(&str, u32)] = &[
    ("rejects_two_local_activities", 2944),
    ("rejects_acquire_beside_cancellable_timer", 2944),
    ("rejects_external_beside_cancellable_timer", 2944),
    ("rejects_side_effect_after_external", 2944),
    ("rejects_unawaited_activity_in_last_cycle", 2944),
    ("rejects_unawaited_timer_in_last_cycle", 2944),
    ("rejects_unawaited_signal_wait_in_last_cycle", 2944),
    ("ScheduleActivity.result_writer", 2945),
];

/// Each command rejection that Postgres makes too, with its evidence.
const POSTGRES_RULES: &[(&str, &str)] = &[
    (
        "rejects_acquire_beside_timer",
        "Postgres allows only bookkeeping beside an acquire, and `StartTimer` is not \
         bookkeeping (`worker/commands.rs`, `should_handle_mutex_acquire`).",
    ),
    (
        "rejects_local_activity_beside_timer",
        "Postgres fails a local activity beside a durable awaitable \
         (`worker/extract.rs`, `local_activity_batch_conflict`).",
    ),
    (
        "rejects_external_beside_timer",
        "Postgres records an external activity only as the one suspending command \
         of its batch (`worker/extract.rs`, `extract_single_command`).",
    ),
];

/// The feature names that `SQLite` rejects by name in its runtime source.
///
/// Each message starts with `"<Feature> — `. The feature is a command name,
/// optionally with a field.
fn named_rejections() -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for line in sqlite_runtime().lines() {
        let Some(open) = line.find('"') else { continue };
        let rest = &line[open + 1..];
        let Some(dash) = rest.find(" \u{2014}") else {
            continue;
        };
        let name = &rest[..dash];
        let valid = !name.is_empty()
            && name.chars().next().is_some_and(char::is_uppercase)
            && name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '_');
        if valid {
            out.insert(name.to_owned());
        }
    }
    out
}

fn rejected_features() -> BTreeSet<&'static str> {
    crate::scenarios()
        .into_iter()
        .filter_map(|(_, s)| match s.expect {
            Expect::Rejected { feature } => Some(feature),
            Expect::Same => None,
        })
        .collect()
}

#[test]
fn every_scenario_is_named_after_its_constructor() {
    for (constructor, scenario) in crate::scenarios() {
        assert_eq!(
            constructor, scenario.name,
            "a failure message must name the test that failed"
        );
    }
}

#[test]
fn every_accepted_command_has_a_conformance_scenario() {
    let covered: BTreeSet<CommandKind> = crate::scenarios()
        .into_iter()
        .filter(|(_, s)| matches!(s.expect, Expect::Same))
        .flat_map(|(_, s)| s.covers.iter().copied())
        .collect();
    let missing: Vec<CommandKind> = ALL
        .iter()
        .copied()
        .filter(|k| support(*k) == Support::Accepted && !covered.contains(k))
        .collect();
    assert!(
        missing.is_empty(),
        "SQLite accepts these commands, but no scenario compares them with Postgres: {missing:?}"
    );
}

#[test]
fn every_rejected_command_has_a_rejection_scenario() {
    let rejected = rejected_features();
    let missing: Vec<CommandKind> = ALL
        .iter()
        .copied()
        .filter(|k| {
            (support(*k) == Support::Rejected || REJECTED_IN_LAST_CYCLE.contains(k))
                && !rejected.contains(format!("{k:?}").as_str())
        })
        .collect();
    assert!(
        missing.is_empty(),
        "SQLite rejects these commands, but no scenario shows the rejection: {missing:?}"
    );
}

#[test]
fn every_named_rejection_has_a_scenario_or_a_reason() {
    let named = named_rejections();
    // Each unreachable rejection is in the source, so the scan must find it.
    // A miss means that the message format changed.
    let unfound: Vec<&str> = UNREACHABLE_REJECTIONS
        .iter()
        .map(|(feature, _)| *feature)
        .filter(|feature| !named.contains(*feature))
        .collect();
    assert!(
        unfound.is_empty(),
        "the scan did not find {unfound:?}, so the message format changed: {named:?}"
    );
    let rejected = rejected_features();
    let missing: Vec<&String> = named
        .iter()
        .filter(|n| {
            !rejected.contains(n.as_str()) && !UNREACHABLE_REJECTIONS.iter().any(|(u, _)| u == n)
        })
        .collect();
    assert!(
        missing.is_empty(),
        "SQLite rejects these features by name, but no scenario shows it: {missing:?}"
    );
    for (feature, _) in UNREACHABLE_REJECTIONS {
        assert!(
            named.contains(*feature),
            "`{feature}` is no longer a named rejection. Remove its entry."
        );
    }
}

/// Each rejection that the corpus knows: each rejection scenario, and each
/// feature that no scenario can reach.
fn known_rejections() -> BTreeSet<&'static str> {
    crate::scenarios()
        .into_iter()
        .filter(|(_, s)| matches!(s.expect, Expect::Rejected { .. }))
        .map(|(name, _)| name)
        .chain(UNREACHABLE_REJECTIONS.iter().map(|(feature, _)| *feature))
        .collect()
}

#[test]
fn every_command_rejection_is_a_gap_or_a_postgres_rule() {
    let gaps: BTreeSet<&str> = COMMAND_GAPS.iter().map(|(k, _)| *k).collect();
    let rules: BTreeSet<&str> = POSTGRES_RULES.iter().map(|(k, _)| *k).collect();
    assert!(
        gaps.is_disjoint(&rules),
        "a rejection is both a gap and a Postgres rule: {:?}",
        gaps.intersection(&rules).collect::<Vec<_>>()
    );
    assert_eq!(gaps.len(), COMMAND_GAPS.len(), "COMMAND_GAPS repeats a key");
    let known = known_rejections();
    let classified: BTreeSet<&str> = gaps.union(&rules).copied().collect();
    let unclassified: Vec<&&str> = known.difference(&classified).collect();
    assert!(
        unclassified.is_empty(),
        "SQLite rejects these shapes, and neither COMMAND_GAPS nor POSTGRES_RULES \
         names them. Port the shape, or show that Postgres refuses it too: {unclassified:?}"
    );
    let stale: Vec<&&str> = classified.difference(&known).collect();
    assert!(
        stale.is_empty(),
        "these entries name no rejection any more. Remove them: {stale:?}"
    );
    for (key, issue) in COMMAND_GAPS {
        assert!(*issue > 0, "{key} names no issue");
    }
}

/// What the corpus does with one field of `DagInfo`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DagField {
    /// A field of the graph or a name. [`features_of`] reads the tasks of
    /// the graph, and a scenario covers each feature.
    Graph,
    /// An option outside the graph. The file at this path, from the
    /// repository root, classifies it on `SQLite`.
    Elsewhere(&'static str),
}

/// The class of each field of `DagInfo`.
///
/// The inner function destructures `DagInfo` with no `..`. A new `#[dag]`
/// attribute therefore fails to compile here until it has a class.
fn dag_info_census() -> Vec<(&'static str, DagField)> {
    use DagField::{Elsewhere, Graph};
    #[allow(dead_code)]
    const fn exhaustive(info: &DagInfo) {
        let DagInfo {
            name: _,
            module: _,
            schedule: _,
            catchup: _,
            max_active_runs: _,
            default_queue: _,
            builder: _,
            workflow_handler: _,
            jitter: _,
            overlap_policy: _,
            buffer_all_max: _,
            owner: _,
            runbook_url: _,
            severity: _,
            mcp: _,
            execution_timeout: _,
            sla: _,
        } = info;
    }
    let schedule = "crates/autumn-harvest-sqlite/tests/integration/dag_workflows.rs";
    let shadow = "crates/autumn-harvest-sqlite/src/runtime/parity.rs";
    let plugin = "crates/autumn-harvest-plugin/tests/sqlite_plugin/dag_parity.rs";
    vec![
        ("name", Graph),
        ("module", Graph),
        ("schedule", Elsewhere(schedule)),
        ("catchup", Elsewhere(schedule)),
        ("max_active_runs", Elsewhere(schedule)),
        ("default_queue", Graph),
        ("builder", Graph),
        ("workflow_handler", Graph),
        ("jitter", Elsewhere(schedule)),
        ("overlap_policy", Elsewhere(schedule)),
        ("buffer_all_max", Elsewhere(schedule)),
        ("owner", Elsewhere(shadow)),
        ("runbook_url", Elsewhere(shadow)),
        ("severity", Elsewhere(shadow)),
        ("mcp", Elsewhere(plugin)),
        ("execution_timeout", Elsewhere(shadow)),
        ("sla", Elsewhere(shadow)),
    ]
}

#[test]
fn every_dag_info_field_has_a_home() {
    let census = dag_info_census();
    let names: BTreeSet<&str> = census.iter().map(|(name, _)| *name).collect();
    assert_eq!(names.len(), census.len(), "the census repeats a field");
    for (field, class) in census {
        if let DagField::Elsewhere(suite) = class {
            let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
            assert!(root.join(suite).is_file(), "{field}: no file {suite}");
        }
    }
}

#[test]
fn every_dag_feature_has_a_scenario_on_both_backends() {
    let covered: BTreeSet<DagFeature> = crate::scenarios()
        .into_iter()
        .filter(|(_, s)| matches!(s.expect, Expect::Same))
        .filter_map(|(_, s)| s.dag)
        .flat_map(|dag| features_of(&dag()))
        .collect();
    let missing: Vec<&DagFeature> = ALL_DAG_FEATURES
        .iter()
        .filter(|f| !covered.contains(f))
        .collect();
    assert!(
        missing.is_empty(),
        "no scenario runs these DAG features on both backends: {missing:?}"
    );
}

#[test]
fn every_dag_scenario_runs_the_shadow_of_its_dag() {
    for (name, scenario) in crate::scenarios() {
        let Some(dag) = scenario.dag else { continue };
        let dag = dag();
        assert_eq!(scenario.workflow, dag.name, "{name}");
        assert!(
            (scenario.workflows)().iter().any(|w| w.name == dag.name),
            "{name} does not register the shadow workflow of `{}`",
            dag.name
        );
    }
}

#[test]
fn every_scenario_name_is_unique() {
    let names: Vec<&str> = crate::scenarios().iter().map(|(n, _)| *n).collect();
    let unique: BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(names.len(), unique.len(), "two scenarios share a name");
}

/// The body of `persist_terminal_pending_commands` in the `SQLite` runtime.
fn terminal_drain_source() -> &'static str {
    let source = sqlite_runtime();
    let start = source
        .find("fn persist_terminal_pending_commands")
        .expect("the terminal drain exists");
    let rest = &source[start..];
    let end = rest.find("\n}\n").expect("the terminal drain ends");
    &rest[..end]
}

#[test]
fn the_last_cycle_rejection_list_matches_the_terminal_drain() {
    let body = terminal_drain_source();
    for kind in ALL
        .iter()
        .copied()
        .filter(|k| support(*k) == Support::Accepted)
    {
        let arm = format!("WorkflowCommand::{kind:?}");
        // The executor turns a continue-as-new into an outcome, so the drain
        // never sees the command.
        let outcome = kind == CommandKind::ContinueAsNew;
        let listed = REJECTED_IN_LAST_CYCLE.contains(&kind);
        assert!(
            outcome || body.contains(&arm) != listed,
            "{kind:?}: the terminal drain {} an arm for it, but REJECTED_IN_LAST_CYCLE {} it",
            if body.contains(&arm) { "has" } else { "has no" },
            if listed { "lists" } else { "does not list" },
        );
    }
}
