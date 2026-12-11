//! The SQLite plugin serves each route of the Postgres router.
//!
//! One app boots on SQLite. Each route of `management_api_routes()` gets one
//! request. A route that answers `501`, or `405` for its method, is not
//! served. It must be in [`ROUTE_GAPS`] with the issue that ports it. A
//! stale entry fails too, so the list shrinks when a route ships.
//! `cargo xtask audit parity-gaps` fails a change that adds an entry.

use std::collections::BTreeSet;
use std::time::Duration;

use autumn_harvest_plugin::management_api_routes;
use autumn_web::test::{TestClient, TestResponse};
use serde_json::json;

/// Each Postgres route that SQLite does not serve, as `"METHOD /path"`,
/// with the issue that ports it. Remove an entry when its route ships.
/// Never add one.
const ROUTE_GAPS: &[(&str, u32)] = &[
    ("DELETE /admin/agents/{kind}/sampling-policy", 2947),
    (
        "DELETE /admin/build-routing/compat/{build_id}/{compat_with}",
        2941,
    ),
    ("DELETE /admin/build-routing/ramp/{queue_name}", 2941),
    ("DELETE /admin/gates/{id}", 2941),
    (
        "DELETE /admin/queues/{queue_name}/fairness/{fairness_key}",
        2941,
    ),
    ("DELETE /admin/rate-limits/{activity_name}/override", 2937),
    (
        "DELETE /admin/start-throttle/{workflow_name}/override",
        2936,
    ),
    ("DELETE /admin/tls/key-exchange-policy", 2941),
    ("DELETE /calendars/{name}", 2940),
    ("GET /activities", 2941),
    ("GET /activities/{activity_name}", 2941),
    ("GET /admin/activity-types/{activity_name}/defaults", 2941),
    ("GET /admin/agents/{kind}/sampling-policy", 2947),
    ("GET /admin/audit-export", 2947),
    ("GET /admin/build-routing", 2941),
    ("GET /admin/build-routing/compat", 2941),
    ("GET /admin/canary", 2946),
    ("GET /admin/circuits", 2937),
    ("GET /admin/circuits/{activity_name}", 2937),
    ("GET /admin/codec/rotation", 2945),
    ("GET /admin/completion-triggers", 2941),
    ("GET /admin/concurrency", 2936),
    ("GET /admin/config", 2941),
    ("GET /admin/debounce", 2936),
    ("GET /admin/external-handoffs", 2941),
    ("GET /admin/external-handoffs/{token}", 2941),
    ("GET /admin/gates", 2941),
    ("GET /admin/history/export-sample", 2941),
    ("GET /admin/history/exports", 2941),
    ("GET /admin/metrics", 2946),
    ("GET /admin/overrides", 2941),
    ("GET /admin/preflight", 2941),
    ("GET /admin/queue-coverage", 2941),
    ("GET /admin/queues/paused", 2938),
    ("GET /admin/queues/scaling", 2941),
    ("GET /admin/queues/{queue_name}/eligibility", 2941),
    ("GET /admin/queues/{queue_name}/fairness", 2941),
    ("GET /admin/quotas", 2936),
    ("GET /admin/rate-limits", 2937),
    ("GET /admin/schedules/decisions", 2940),
    ("GET /admin/schedules/herd", 2940),
    ("GET /admin/schedules/{id}/decisions", 2940),
    ("GET /admin/schedules/{id}/preview", 2940),
    ("GET /admin/schedules/{id}/runs", 2940),
    ("GET /admin/shards/health", 2949),
    ("GET /admin/start-throttle", 2936),
    ("GET /admin/start-throttle/{workflow_name}/override", 2936),
    ("GET /admin/status", 2941),
    ("GET /admin/tasks/{id}/eligibility", 2941),
    ("GET /admin/tls/key-exchange-policy", 2941),
    ("GET /admin/usage", 2941),
    ("GET /admin/version-gates/retirement-check", 2941),
    ("GET /admin/version-gates/usage", 2941),
    ("GET /admin/workflow-types/reachability", 2941),
    (
        "GET /admin/workflow-types/{workflow_name}/run-defaults",
        2941,
    ),
    ("GET /agents/{kind}/profile", 2947),
    ("GET /agents/{kind}/profile/diff", 2947),
    ("GET /agents/{kind}/profile/policy", 2947),
    ("GET /agents/{kind}/profile/policy/changes", 2947),
    ("GET /agents/{kind}/profile/versions", 2947),
    ("GET /agents/{kind}/profile/versions/{version}", 2947),
    ("GET /batch-operations", 2939),
    ("GET /batch-operations/{id}", 2939),
    ("GET /batches/pending", 2936),
    ("GET /calendars", 2940),
    ("GET /calendars/{name}", 2940),
    ("GET /dead-letters", 2949),
    ("GET /dead-letters/aggregate", 2949),
    ("GET /executions/{exec_id}/events/stream", 2941),
    ("GET /openapi.json", 2941),
    ("GET /workers", 2948),
    ("GET /workers/drain-preview", 2948),
    ("GET /workers/health", 2948),
    ("GET /workers/{worker_id}", 2948),
    ("GET /workers/{worker_id}/pinned", 2948),
    (
        "GET /workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}",
        2941,
    ),
    ("GET /workflows/changes/stream", 2941),
    ("GET /workflows/types/{workflow_name}/handlers", 2941),
    ("GET /workflows/{id}/archived-history", 2941),
    ("GET /workflows/{id}/completion-deliveries", 2941),
    ("GET /workflows/{id}/diagnose", 2941),
    ("GET /workflows/{id}/queries", 2941),
    ("GET /workflows/{id}/stream", 2941),
    ("GET /workflows/{id}/stream/durable", 2941),
    ("GET /workflows/{id}/update/{update_id}/result", 2941),
    ("PATCH /admin/activity-types/{activity_name}/defaults", 2941),
    (
        "PATCH /admin/workflow-types/{workflow_name}/run-defaults",
        2941,
    ),
    ("PATCH /dags/{dag_name}", 2941),
    ("PATCH /tasks/{id}", 2941),
    ("PATCH /workflows/{id}/triage", 2941),
    ("POST /activities/external/{token}/complete", 2941),
    ("POST /activities/external/{token}/fail", 2941),
    ("POST /activities/external/{token}/heartbeat", 2941),
    ("POST /activities/{activity_name}/pause", 2938),
    ("POST /activities/{activity_name}/resume", 2938),
    ("POST /admin/audit-export/decommission", 2947),
    ("POST /admin/audit-export/reactivate", 2947),
    ("POST /admin/audit-export/redrive", 2947),
    ("POST /admin/build-routing/compat", 2941),
    ("POST /admin/build-routing/policies", 2941),
    ("POST /admin/build-routing/ramp", 2941),
    ("POST /admin/build-routing/retire", 2941),
    ("POST /admin/circuits/{activity_name}/force-close", 2937),
    ("POST /admin/circuits/{activity_name}/force-open", 2937),
    ("POST /admin/completion-triggers", 2941),
    ("POST /admin/gates", 2941),
    (
        "POST /admin/queues/{queue_name}/fairness/{fairness_key}",
        2941,
    ),
    ("POST /admin/queues/{queue_name}/pause", 2938),
    ("POST /admin/queues/{queue_name}/resume", 2938),
    ("POST /admin/rate-limits/{activity_name}/override", 2937),
    ("POST /admin/rate-limits/{key}", 2937),
    ("POST /admin/schedules/preview", 2940),
    ("POST /admin/schedules/{id}/backfill", 2940),
    ("POST /admin/start-throttle/{workflow_name}/override", 2936),
    ("POST /admin/workflows/replay-canary", 2946),
    ("POST /agents/{kind}/profile/activate", 2947),
    ("POST /agents/{kind}/profile/policy/reset", 2947),
    ("POST /agents/{kind}/profile/rollback", 2947),
    ("POST /batch-operations", 2939),
    ("POST /calendars", 2940),
    ("POST /dags/{dag_name}/runs/{run_exec_id}/retry", 2939),
    ("POST /dead-letters/discard", 2949),
    ("POST /dead-letters/replay", 2949),
    ("POST /dead-letters/{id}/replay", 2949),
    ("POST /dlq/redrive", 2949),
    ("POST /workers/{worker_id}/drain", 2948),
    ("POST /workflows/batch_reset", 2939),
    ("POST /workflows/batch_start", 2939),
    (
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/cancel",
        2941,
    ),
    (
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/pause",
        2938,
    ),
    (
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}",
        2941,
    ),
    (
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/resume",
        2938,
    ),
    (
        "POST /workflows/{id}/activities/{activity_exec_id}/fail-now",
        2941,
    ),
    (
        "POST /workflows/{id}/activities/{activity_exec_id}/retry-now",
        2941,
    ),
    (
        "POST /workflows/{id}/completion-deliveries/{delivery_id}/redrive",
        2941,
    ),
    ("POST /workflows/{id}/erase-payloads", 2945),
    ("POST /workflows/{id}/fork", 2939),
    ("POST /workflows/{id}/legal-hold", 2941),
    ("POST /workflows/{id}/legal-hold/release", 2941),
    ("POST /workflows/{id}/pause", 2938),
    ("POST /workflows/{id}/replay-diagnosis", 2941),
    ("POST /workflows/{id}/rerun", 2939),
    ("POST /workflows/{id}/reset", 2939),
    ("POST /workflows/{id}/resume", 2938),
    ("POST /workflows/{workflow_name}/update-with-start", 2941),
    ("PUT /admin/agents/{kind}/sampling-policy", 2947),
    ("PUT /admin/tls/key-exchange-policy", 2941),
    ("PUT /agents/{kind}/profile/policy", 2947),
    ("PUT /calendars/{name}", 2940),
];

/// Each route whose probe never ends, because it serves a stream. A probe of
/// any other route that times out fails the test, so a hung handler does not
/// pass as served.
const STREAM_ROUTES: &[&str] = &[];

/// The time that one probe waits.
const PROBE_BUDGET: Duration = Duration::from_secs(2);

/// `path` with each `{param}` replaced by a value that parses.
///
/// An id must be a UUID, or a served route answers `400` before it looks
/// for the run. The guard needs only "not `501`", so any parse is enough.
fn concrete(path: &str) -> String {
    path.split('/')
        .map(|segment| match segment.strip_prefix('{') {
            Some(_) if segment == "{id}" || segment.ends_with("_id}") => {
                "00000000-0000-4000-8000-000000000001"
            }
            Some(_) => "probe",
            None => segment,
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// Send one request, or `None` when the body does not end in the budget.
async fn probe(client: &TestClient, method: &str, path: &str) -> Option<TestResponse> {
    let uri = format!("/harvest{}", concrete(path));
    let request = match method {
        "GET" => client.get(&uri),
        "POST" => client.post(&uri).json(&json!({})),
        "PUT" => client.put(&uri).json(&json!({})),
        "PATCH" => client.patch(&uri).json(&json!({})),
        "DELETE" => client.delete(&uri),
        other => panic!("the contract lists an unknown method {other}"),
    };
    tokio::time::timeout(PROBE_BUDGET, request.send())
        .await
        .ok()
}

/// The probes of every Postgres route on SQLite.
#[derive(Default)]
struct Probes {
    /// Each route that answers `501` or `405`.
    unserved: BTreeSet<String>,
    /// Each route whose probe did not end in the budget.
    timed_out: BTreeSet<String>,
}

/// Probe each Postgres route once.
async fn probe_all(client: &TestClient) -> Probes {
    let mut out = Probes::default();
    for (method, path) in management_api_routes() {
        let route = format!("{method} {path}");
        match probe(client, method, path).await {
            None => {
                out.timed_out.insert(route);
            }
            Some(response) if matches!(response.status.as_u16(), 501 | 405) => {
                out.unserved.insert(route);
            }
            Some(_) => {}
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn every_unserved_postgres_route_is_in_the_allow_list() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let Probes {
        unserved,
        timed_out,
    } = probe_all(&client).await;
    let streams: BTreeSet<String> = STREAM_ROUTES.iter().map(|r| (*r).to_owned()).collect();
    assert_eq!(
        timed_out, streams,
        "only the routes in STREAM_ROUTES may outlive the probe budget"
    );
    let listed: BTreeSet<String> = ROUTE_GAPS.iter().map(|(r, _)| (*r).to_owned()).collect();

    let unlisted: Vec<&String> = unserved.difference(&listed).collect();
    assert!(
        unlisted.is_empty(),
        "the SQLite plugin does not serve these Postgres routes, and ROUTE_GAPS does not \
         list them. Port the route, do not list it:\n{}",
        unlisted
            .iter()
            .map(|r| format!("    {r}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
    let stale: Vec<&String> = listed.difference(&unserved).collect();
    assert!(
        stale.is_empty(),
        "the SQLite plugin serves these routes now. Remove them from ROUTE_GAPS: {stale:?}"
    );
}

#[test]
fn every_route_gap_is_a_postgres_route_with_one_issue() {
    let routes: BTreeSet<String> = management_api_routes()
        .iter()
        .map(|(method, path)| format!("{method} {path}"))
        .collect();
    let mut seen = BTreeSet::new();
    for (route, issue) in ROUTE_GAPS {
        assert!(*issue > 0, "{route} names no issue");
        assert!(seen.insert(*route), "{route} is listed twice");
        assert!(routes.contains(*route), "{route} is not a Postgres route");
    }
}

#[test]
fn a_probe_path_fills_every_parameter() {
    assert_eq!(
        concrete("/workflows/{id}/signal/{signal_name}"),
        "/workflows/00000000-0000-4000-8000-000000000001/signal/probe"
    );
    for (_, path) in management_api_routes() {
        assert!(!concrete(path).contains('{'), "{path}");
    }
}
