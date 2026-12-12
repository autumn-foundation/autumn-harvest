//! The start-route half of the route walk (issue #2972).
//!
//! A route that can start a run of a named type must refuse a reserved
//! type. This module derives the routes that could start a run from the
//! route catalog. Each one must be a start that the walk exercises. Or it
//! must be an entry of [`NOT_A_START`]. That entry gives the reason that the
//! route starts no run of a type that the caller names. So a new route fails
//! the walk until someone classifies it.
//!
//! The Postgres walk lives in `reserved_signal_namespaces/route_walk.rs`.
//! The SQLite walk lives in `sqlite_plugin/reserved_parity.rs`.

// Each test binary uses a different subset of the helpers.
#![allow(dead_code)]

use std::collections::BTreeSet;

use autumn_harvest::audit::{CLASSIFIED_ROUTES, RouteClass};
use autumn_harvest_plugin::api::management_api_request_fields;

/// The request fields that name the type of a run to start.
const TYPE_FIELDS: [&str; 3] = ["workflow_name", "target_workflow_name", "items"];

/// The path words of a route that may start or restart work.
const START_WORDS: [&str; 9] = [
    "start", "trigger", "rerun", "fork", "backfill", "reset", "replay", "redrive", "retry",
];

/// The routes that start a run of a type the caller names.
///
/// The walk sends a request of the reserved type to each one. It expects
/// `403` with the error code `reserved_workflow_type`, and no run.
pub const STARTS: [&str; 10] = [
    "POST /workflows/{workflow_name}/start",
    "POST /workflows/{workflow_name}/signal-with-start",
    "POST /workflows/{workflow_name}/update-with-start",
    "POST /workflows/batch_start",
    "POST /admin/schedules/workflow",
    "PATCH /admin/schedules/{id}",
    "POST /dags/{dag_name}/trigger",
    "POST /admin/completion-triggers",
    "POST /workflows/{id}/rerun",
    "POST /workflows/{id}/fork",
];

/// The derived routes that start no run of a type the caller names.
///
/// Each entry holds the reason. The schedule trigger, the backfill and the
/// replays run stored work only. Section 1.6 of `DESIGN-2972.md` records
/// that choice.
pub const NOT_A_START: &[(&str, &str)] = &[
    (
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/cancel",
        "acts on a run that exists",
    ),
    (
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/pause",
        "acts on a run that exists",
    ),
    (
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/resume",
        "acts on a run that exists",
    ),
    (
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}",
        "signals a run that exists",
    ),
    (
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/approval/{signal_name}",
        "answers a run that exists",
    ),
    (
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/authorization/{signal_name}",
        "answers a run that exists",
    ),
    (
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/demotion/{signal_name}",
        "clears a demotion of a run that exists",
    ),
    (
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/reconcile/{signal_name}",
        "answers a pending call of a run that exists",
    ),
    (
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/undo/{signal_name}",
        "undoes a call of a run that exists",
    ),
    ("PATCH /dags/{dag_name}", "edits a DAG and starts no run"),
    (
        "POST /dags/{dag_name}/runs/{run_exec_id}/retry",
        "retries the failed tasks of a DAG run that exists",
    ),
    (
        "POST /admin/start-throttle/{workflow_name}/override",
        "sets a start limit and starts no run",
    ),
    (
        "DELETE /admin/start-throttle/{workflow_name}/override",
        "clears a start limit and starts no run",
    ),
    (
        "PATCH /admin/workflow-types/{workflow_name}/run-defaults",
        "sets run defaults and starts no run",
    ),
    (
        "POST /admin/schedules/{id}/trigger",
        "runs a stored schedule, and no API path stores a reserved one",
    ),
    (
        "POST /admin/schedules/{id}/backfill",
        "runs a stored schedule, and no API path stores a reserved one",
    ),
    (
        "POST /dead-letters/replay",
        "re-queues the work of a run that exists",
    ),
    (
        "POST /dead-letters/{id}/replay",
        "re-queues the work of a run that exists",
    ),
    (
        "POST /dead-letters/discard",
        "discards dead letters and starts no run",
    ),
    (
        "POST /dlq/redrive",
        "re-queues the work of a run that exists",
    ),
    (
        "POST /workflows/{id}/activities/{activity_exec_id}/retry-now",
        "retries an activity of a run that exists",
    ),
    (
        "POST /workflows/{id}/completion-deliveries/{delivery_id}/redrive",
        "re-sends a completion of a run that exists",
    ),
    (
        "POST /admin/audit-export/redrive",
        "re-sends audit rows and starts no run",
    ),
    (
        "POST /admin/workflows/replay-canary",
        "replays stored histories and starts no run",
    ),
    (
        "POST /workflows/{id}/reset",
        "continues a run that exists from its own history and input",
    ),
    (
        "POST /workflows/batch_reset",
        "continues runs that exist from their own history and input",
    ),
    (
        "POST /agents/{kind}/profile/policy/reset",
        "resets an agent policy and starts no run",
    ),
];

/// Whether a path segment holds one of [`START_WORDS`].
fn has_start_word(template: &str) -> bool {
    template
        .split('/')
        .filter(|segment| !segment.starts_with('{'))
        .any(|segment| START_WORDS.iter().any(|word| segment.contains(word)))
}

/// Each mutating route that could start a run of a named type.
///
/// A route counts when its template names a workflow or a DAG. It also counts
/// when a path segment holds a start word, or when its request fields name a
/// type.
pub fn start_capable_routes() -> BTreeSet<String> {
    let mut routes: BTreeSet<String> = CLASSIFIED_ROUTES
        .iter()
        .filter(|(_, class)| *class == RouteClass::Mutating)
        .map(|(route, _)| *route)
        .filter(|route| {
            route.contains("{workflow_name}")
                || route.contains("{dag_name}")
                || has_start_word(route)
        })
        .map(str::to_string)
        .collect();
    for (method, path, fields) in management_api_request_fields() {
        if fields.is_some_and(|fields| fields.iter().any(|field| TYPE_FIELDS.contains(field))) {
            routes.insert(format!("{method} {path}"));
        }
    }
    routes
}

/// Assert that each derived route is classified, and that each entry of
/// [`STARTS`] and [`NOT_A_START`] is still derived.
pub fn assert_each_start_route_is_classified() {
    let derived = start_capable_routes();
    let known: BTreeSet<String> = STARTS
        .iter()
        .copied()
        .chain(NOT_A_START.iter().map(|(route, _)| *route))
        .map(str::to_string)
        .collect();
    let unclassified: Vec<&String> = derived.difference(&known).collect();
    assert!(
        unclassified.is_empty(),
        "these routes may start a run of a named type; refuse a reserved \
         type there and add them to STARTS, or add them to NOT_A_START \
         with the reason: {unclassified:?}"
    );
    let stale: Vec<&String> = known.difference(&derived).collect();
    assert!(
        stale.is_empty(),
        "these entries match no derived route: {stale:?}"
    );
}
