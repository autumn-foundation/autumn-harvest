//! Guards that the corpus covers every primitive (issue #2030). No Docker.
//!
//! - Each command kind that `SQLite` accepts has a scenario that compares it
//!   with Postgres.
//! - Each command kind that `SQLite` rejects has a rejection scenario. So
//!   does each kind that it rejects when the last cycle does not await it.
//! - Each named rejection in the `SQLite` source has a rejection scenario, or
//!   a reason in [`UNREACHABLE_REJECTIONS`].

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::OnceLock;

use crate::commands::{ALL, CommandKind, REJECTED_IN_LAST_CYCLE, Support, support};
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
const UNREACHABLE_REJECTIONS: &[(&str, &str)] = &[
    (
        "ScheduleActivity.session_id",
        "A session activity needs a granted session. The acquire is rejected first.",
    ),
    (
        "ScheduleActivity.result_writer",
        "The context needs a PayloadStore first. Neither runtime has one here. \
         `fan_out_result_writer_needs_a_store` shows the same failure on both.",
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
    assert!(
        named.len() >= 5,
        "the scan found too few rejections, so the message format changed: {named:?}"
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
