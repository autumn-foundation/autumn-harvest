//! The parity guard of the plugin options.
//!
//! A refusal is a gap to close, not a documented limit. These tests fail
//! while an option that the SQLite build refuses is not in [`OPTION_GAPS`]
//! with its issue. It also fails on a stale entry, so the list shrinks when
//! a gap closes. `cargo xtask audit parity-gaps` fails a change that adds an
//! entry.
//!
//! `build_sqlite` destructures `HarvestPlugin` with no `..`. So a new plugin
//! field is a compile error until its author classifies it there.
//!
//! `tests/sqlite_plugin/route_parity.rs` guards the routes.

use std::collections::BTreeSet;

use crate::HarvestPlugin;

/// Each plugin option that the SQLite build refuses, by its key, with the
/// issue that ports it. Remove an entry when its gap closes. Never add one.
const OPTION_GAPS: &[(&str, u32)] = &[
    ("#[webhook(queue = ..)]", 2948),
    ("SourceBinding::queue", 2948),
    ("a Starts connector binding in BrokerCoordinates mode", 2948),
    ("HarvestPlugin::with_metrics_scrape", 2946),
    ("HarvestPlugin::synthetic_canary", 2946),
    ("HarvestPlugin::agent_overlay_store", 2947),
    ("HarvestPlugin::decode_payloads_on_read", 2945),
    ("HarvestPlugin::cost_deferrable_activities", 2947),
    ("HarvestPlugin::agent with sqlite_per_tenant", 2947),
    ("RetentionConfig::tenant_overrides", 2947),
    ("RetentionConfig::summary", 2946),
    ("RetentionConfig::payload_orphan_grace_secs", 2945),
    ("WorkerConfig::with_cost_hold", 2947),
];

/// Each check of the SQLite build, by key and issue.
fn observed() -> BTreeSet<(String, u32)> {
    HarvestPlugin::new()
        .sqlite_option_checks()
        .into_iter()
        .map(|check| (check.key().to_owned(), check.issue))
        .collect()
}

#[test]
fn every_refused_plugin_option_is_in_the_allow_list() {
    let listed: BTreeSet<(String, u32)> = OPTION_GAPS
        .iter()
        .map(|(option, issue)| ((*option).to_owned(), *issue))
        .collect();
    let observed = observed();
    let unlisted: Vec<_> = observed.difference(&listed).collect();
    assert!(
        unlisted.is_empty(),
        "the SQLite build refuses these options, and OPTION_GAPS does not list them \
         with the same issue. Port the option, do not list it: {unlisted:?}"
    );
    let stale: Vec<_> = listed.difference(&observed).collect();
    assert!(
        stale.is_empty(),
        "these OPTION_GAPS entries are no longer refused. Remove them, and their rows \
         in docs/sqlite-plugin.md: {stale:?}"
    );
}

#[test]
fn a_plain_plugin_sets_no_refused_option() {
    let set: Vec<_> = HarvestPlugin::new()
        .sqlite_option_checks()
        .into_iter()
        .filter(|check| check.set)
        .collect();
    assert!(set.is_empty(), "{set:?}");
}

#[test]
fn every_option_gap_names_one_issue_once() {
    let mut seen = BTreeSet::new();
    for (option, issue) in OPTION_GAPS {
        assert!(*issue > 0, "{option} names no issue");
        assert!(seen.insert(*option), "{option} is listed twice");
    }
}

#[test]
fn each_option_check_has_its_own_key() {
    let mut seen = BTreeSet::new();
    for check in HarvestPlugin::new().sqlite_option_checks() {
        assert!(seen.insert(check.key()), "{} shares its key", check.option);
    }
}
