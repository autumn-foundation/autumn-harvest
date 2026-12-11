//! The parity guard of the runtime.
//!
//! A refusal is a gap to close, not a documented limit. These tests fail
//! while a refusal or an ignored field is not in [`RUNTIME_GAPS`] with its issue.
//! They also fail on a stale entry, so the list shrinks when a gap closes.
//! `cargo xtask audit parity-gaps` fails a change that adds an entry.
//!
//! Each census destructures an option struct with no `..`. A new field is a
//! compile error here until its author classifies it.
//!
//! The command refusals are in the conformance crate. Its `coverage.rs`
//! classifies each rejection scenario.

use std::collections::BTreeSet;

use autumn_harvest::policy::WorkflowSchedule;
use autumn_harvest::schedule_patch::WorkflowSchedulePatch;
use autumn_harvest::{ActivityInfo, WorkflowInfo};

use super::features::{ACTIVITY_REFUSALS, WORKFLOW_REFUSALS};
use crate::schedule::{OVERRIDE_REFUSALS, SCHEDULE_REFUSALS};

/// Each refused or ignored option of the runtime, with the issue that ports
/// it. Remove an entry when its gap closes. Never add one.
const RUNTIME_GAPS: &[(&str, u32)] = &[
    ("WorkflowInfo.concurrency", 2936),
    ("WorkflowInfo.debounce", 2936),
    ("WorkflowInfo.batch", 2936),
    ("WorkflowInfo.throttle", 2936),
    ("WorkflowInfo.quota", 2936),
    ("WorkflowInfo.max_input_bytes", 2936),
    ("WorkflowInfo.sla", 2946),
    ("WorkflowInfo.chain_execution_timeout", 2019),
    ("ActivityInfo.schedule_to_start", 2937),
    ("ActivityInfo.heartbeat_timeout", 2937),
    ("ActivityInfo.circuit_breaker", 2937),
    ("ActivityInfo.rate_limit", 2937),
    ("ActivityInfo.max_concurrent", 2937),
    ("ActivityInfo.requires", 2937),
    ("ActivityInfo.max_input_bytes", 2937),
    ("ActivityInfo.max_result_bytes", 2937),
    ("ActivityInfo.default_queue", 2948),
    ("WorkflowSchedule.dag_name", 2940),
    ("WorkflowSchedule.catchup_policy", 2940),
    ("WorkflowSchedule.catchup", 2940),
    ("WorkflowSchedule.overlap_policy", 2940),
    ("WorkflowSchedule.calendar", 2940),
    ("WorkflowSchedule.end_at", 2940),
    ("WorkflowSchedule.max_runs", 2940),
    ("WorkflowSchedule.consecutive_failure_limit", 2940),
    ("WorkflowSchedule.retry_policy", 2940),
    ("WorkflowSchedule.execution_timeout", 2940),
    ("WorkflowSchedule.chain_execution_timeout", 2940),
    ("WorkflowSchedule.all_writable_shards", 2949),
    ("WorkflowSchedule.queue_name", 2948),
    ("WorkflowSchedule.jitter", 2940),
    ("WorkflowSchedulePatch.input", 2940),
    ("WorkflowSchedulePatch.queue_name", 2948),
    ("WorkflowSchedulePatch.catchup", 2940),
    ("WorkflowSchedulePatch.jitter", 2940),
    ("WorkflowSchedulePatch.overlap_policy", 2940),
    ("WorkflowSchedulePatch.buffer_all_max", 2940),
    ("WorkflowSchedulePatch.calendar", 2940),
    ("WorkflowSchedulePatch.skip_policy", 2940),
    ("WorkflowSchedulePatch.consecutive_failure_limit", 2940),
    ("WorkflowSchedulePatch.end_at", 2940),
    ("WorkflowSchedulePatch.max_runs", 2940),
    ("WorkflowSchedulePatch.catchup_policy", 2940),
    ("WorkflowSchedulePatch.retry_policy", 2940),
];

/// Each refusal that Postgres makes too, with its reason. It is not a gap.
const SHARED: &[(&str, &str)] = &[(
    "ActivityInfo.schedule_to_close on a local activity",
    "Postgres refuses a total deadline on a local activity at build too.",
)];

/// What a backend does with one field of an option struct.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Field {
    /// The runtime honors the field.
    Honored,
    /// Neither backend changes a run for it, or a refused field gates it.
    Inert,
    /// The runtime refuses the field under this table feature.
    Refused(&'static str),
    /// The runtime drops the field, but Postgres honors it. It is a gap.
    Ignored,
}

use Field::{Honored, Ignored, Inert, Refused};

/// The classification of each field of `$ty`, by name.
///
/// The inner function destructures `$ty` with no `..`. A new field of
/// `$ty` therefore fails to compile until it has a class here.
macro_rules! census {
    ($ty:ident { $($field:ident => $class:expr),* $(,)? }) => {{
        #[allow(dead_code)]
        fn exhaustive(value: &$ty) {
            let $ty { $($field: _),* } = value;
        }
        vec![$((stringify!($field), $class)),*]
    }};
}

fn workflow_census() -> Vec<(&'static str, Field)> {
    census!(WorkflowInfo {
        name => Honored,
        module => Inert,
        handler => Honored,
        execution_timeout => Honored,
        chain_execution_timeout => Ignored,
        sla => Ignored,
        concurrency => Refused("concurrency"),
        debounce => Refused("debounce"),
        batch => Refused("batch"),
        throttle => Refused("throttle"),
        quota => Refused("quota"),
        max_input_bytes => Refused("max_input_bytes"),
        owner => Inert,
        runbook_url => Inert,
        severity => Inert,
        description => Inert,
        input_schema => Inert,
        output_schema => Inert,
        error_schema => Inert,
        retry_policy => Honored,
        mcp => Inert,
        declared_activities => Inert,
        declared_children => Inert,
    })
}

fn activity_census() -> Vec<(&'static str, Field)> {
    census!(ActivityInfo {
        name => Honored,
        module => Inert,
        default_retry_policy => Honored,
        default_start_to_close => Honored,
        default_heartbeat_timeout => Refused("heartbeat_timeout"),
        default_schedule_to_start => Refused("schedule_to_start"),
        default_queue => Ignored,
        max_concurrent => Refused("max_concurrent"),
        concurrency_key => Inert,
        default_schedule_to_close => Honored,
        is_local => Honored,
        max_input_bytes => Refused("max_input_bytes"),
        max_result_bytes => Refused("max_result_bytes"),
        rate_limit_rps => Refused("rate_limit"),
        rate_limit_burst => Refused("rate_limit"),
        rate_limit_key => Refused("rate_limit"),
        rate_limit_key_expr => Refused("rate_limit"),
        circuit_breaker => Refused("circuit_breaker"),
        requires => Refused("requires"),
        handler => Honored,
        input_schema => Inert,
        output_schema => Inert,
    })
}

fn schedule_census() -> Vec<(&'static str, Field)> {
    census!(WorkflowSchedule {
        workflow_name => Honored,
        dag_name => Refused("dag_name"),
        schedule => Honored,
        input => Honored,
        catchup => Refused("catchup"),
        max_active_runs => Honored,
        paused => Honored,
        queue_name => Refused("queue_name"),
        jitter => Ignored,
        overlap_policy => Refused("overlap_policy"),
        buffer_all_max => Inert,
        execution_timeout => Refused("execution_timeout"),
        chain_execution_timeout => Refused("chain_execution_timeout"),
        calendar => Refused("calendar"),
        skip_policy => Inert,
        consecutive_failure_limit => Refused("consecutive_failure_limit"),
        end_at => Refused("end_at"),
        max_runs => Refused("max_runs"),
        catchup_policy => Refused("catchup_policy"),
        retry_policy => Refused("retry_policy"),
        all_writable_shards => Refused("all_writable_shards"),
    })
}

fn override_census() -> Vec<(&'static str, Field)> {
    census!(WorkflowSchedulePatch {
        schedule => Honored,
        input => Refused("input"),
        queue_name => Refused("queue_name"),
        catchup => Refused("catchup"),
        max_active_runs => Honored,
        jitter => Refused("jitter"),
        overlap_policy => Refused("overlap_policy"),
        buffer_all_max => Refused("buffer_all_max"),
        calendar => Refused("calendar"),
        skip_policy => Refused("skip_policy"),
        consecutive_failure_limit => Refused("consecutive_failure_limit"),
        end_at => Refused("end_at"),
        max_runs => Refused("max_runs"),
        catchup_policy => Refused("catchup_policy"),
        retry_policy => Refused("retry_policy"),
    })
}

/// One option surface: its type name, its census and its refusal table.
struct Surface {
    name: &'static str,
    census: Vec<(&'static str, Field)>,
    refusals: Vec<&'static str>,
}

fn surfaces() -> Vec<Surface> {
    vec![
        Surface {
            name: "WorkflowInfo",
            census: workflow_census(),
            refusals: WORKFLOW_REFUSALS.iter().map(|r| r.feature).collect(),
        },
        Surface {
            name: "ActivityInfo",
            census: activity_census(),
            refusals: ACTIVITY_REFUSALS.iter().map(|r| r.feature).collect(),
        },
        Surface {
            name: "WorkflowSchedule",
            census: schedule_census(),
            refusals: SCHEDULE_REFUSALS.iter().map(|r| r.feature).collect(),
        },
        Surface {
            name: "WorkflowSchedulePatch",
            census: override_census(),
            refusals: OVERRIDE_REFUSALS.iter().map(|r| r.feature).collect(),
        },
    ]
}

/// Each gap token that the code shows today: each refusal that Postgres does
/// not share, and each ignored field.
fn observed_gaps() -> BTreeSet<String> {
    let shared: BTreeSet<&str> = SHARED.iter().map(|(token, _)| *token).collect();
    let mut out = BTreeSet::new();
    for surface in surfaces() {
        for feature in &surface.refusals {
            let token = format!("{}.{feature}", surface.name);
            if !shared.contains(token.as_str()) {
                out.insert(token);
            }
        }
        for (field, class) in &surface.census {
            if *class == Ignored {
                out.insert(format!("{}.{field}", surface.name));
            }
        }
    }
    out
}

#[test]
fn every_runtime_gap_is_in_the_allow_list() {
    let listed: BTreeSet<String> = RUNTIME_GAPS.iter().map(|(t, _)| (*t).to_owned()).collect();
    let observed = observed_gaps();
    let unlisted: Vec<&String> = observed.difference(&listed).collect();
    assert!(
        unlisted.is_empty(),
        "these SQLite gaps are not in RUNTIME_GAPS. Port the feature, do not list it: \
         {unlisted:?}"
    );
    let stale: Vec<&String> = listed.difference(&observed).collect();
    assert!(
        stale.is_empty(),
        "these RUNTIME_GAPS entries are no longer gaps. Remove them, and their lines in \
         docs/sqlite-backend.md: {stale:?}"
    );
}

#[test]
fn every_gap_names_one_issue_once() {
    let mut seen = BTreeSet::new();
    for (token, issue) in RUNTIME_GAPS {
        assert!(*issue > 0, "{token} names no issue");
        assert!(seen.insert(*token), "{token} is listed twice");
    }
}

#[test]
fn every_shared_refusal_is_still_a_refusal() {
    let tokens: BTreeSet<String> = surfaces()
        .iter()
        .flat_map(|s| s.refusals.iter().map(move |f| format!("{}.{f}", s.name)))
        .collect();
    for (token, reason) in SHARED {
        assert!(!reason.is_empty(), "{token} needs a reason");
        assert!(
            tokens.contains(*token),
            "{token} is no longer refused. Remove it from SHARED."
        );
    }
}

#[test]
fn each_census_matches_its_refusal_table() {
    let shared: BTreeSet<&str> = SHARED.iter().map(|(token, _)| *token).collect();
    for surface in surfaces() {
        let claimed: BTreeSet<&str> = surface
            .census
            .iter()
            .filter_map(|(_, class)| match class {
                Refused(feature) => Some(*feature),
                _ => None,
            })
            .collect();
        let table: BTreeSet<&str> = surface
            .refusals
            .iter()
            .copied()
            .filter(|f| !shared.contains(format!("{}.{f}", surface.name).as_str()))
            .collect();
        assert_eq!(
            claimed, table,
            "{}: the census and the refusal table disagree",
            surface.name
        );
    }
}
