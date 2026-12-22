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
    (
        "DELETE /admin/build-routing/compat/{build_id}/{compat_with}",
        2948,
    ),
    ("DELETE /admin/build-routing/ramp/{queue_name}", 2948),
    (
        "DELETE /admin/queues/{queue_name}/fairness/{fairness_key}",
        2948,
    ),
    ("GET /admin/build-routing", 2948),
    ("GET /admin/build-routing/compat", 2948),
    ("GET /admin/queue-coverage", 2948),
    ("GET /admin/queues/scaling", 2948),
    ("GET /admin/queues/{queue_name}/eligibility", 2948),
    ("GET /admin/queues/{queue_name}/fairness", 2948),
    ("GET /admin/shards/health", 2949),
    ("GET /admin/status", 2949),
    ("GET /admin/tasks/{id}/eligibility", 2948),
    ("GET /workers", 2948),
    ("GET /workers/drain-preview", 2948),
    ("GET /workers/health", 2948),
    ("GET /workers/{worker_id}", 2948),
    ("GET /workers/{worker_id}/pinned", 2948),
    ("GET /workflows/{id}/completion-deliveries", 2941),
    ("GET /workflows/{id}/diagnose", 2941),
    ("PATCH /tasks/{id}", 2948),
    ("POST /admin/build-routing/compat", 2948),
    ("POST /admin/build-routing/policies", 2948),
    ("POST /admin/build-routing/ramp", 2948),
    ("POST /admin/build-routing/retire", 2948),
    (
        "POST /admin/queues/{queue_name}/fairness/{fairness_key}",
        2948,
    ),
    ("POST /workers/{worker_id}/drain", 2948),
    (
        "POST /workflows/{id}/completion-deliveries/{delivery_id}/redrive",
        2941,
    ),
];

/// Each route whose probe never ends, because it serves a stream. A probe of
/// any other route that times out fails the test, so a hung handler does not
/// pass as served.
const STREAM_ROUTES: &[&str] = &["GET /workflows/changes/stream"];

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
    // The `DELETE` probe of the TLS policy resets the policy of the process.
    let _tls = super::tls_policy_parity::SERIAL.lock().await;
    let _restore = super::tls_policy_parity::RestorePolicy;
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

/// The probe of each trigger route reaches its handler. A list is a `200`,
/// and an empty create body fails the decode with a `400` or `422`.
#[tokio::test(flavor = "multi_thread")]
async fn the_completion_trigger_routes_answer_the_probe() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let listed = probe(&client, "GET", "/admin/completion-triggers")
        .await
        .expect("the list ends");
    assert_eq!(listed.status.as_u16(), 200);
    let created = probe(&client, "POST", "/admin/completion-triggers")
        .await
        .expect("the create ends");
    assert!(
        matches!(created.status.as_u16(), 400 | 422),
        "{}",
        created.status
    );
}

/// The probe of each completion-delivery route reaches its handler. The
/// list of an unknown run is an empty `200`, and the redrive of an unknown
/// delivery is a `404`, as on Postgres.
#[tokio::test(flavor = "multi_thread")]
async fn the_completion_delivery_routes_answer_the_probe() {
    let dir = tempfile::tempdir().unwrap();
    let client = super::app(dir.path(), "dev");
    let listed = probe(&client, "GET", "/workflows/{id}/completion-deliveries")
        .await
        .expect("the list ends");
    assert_eq!(listed.status.as_u16(), 200);
    assert_eq!(&listed.body[..], b"[]");
    let redriven = probe(
        &client,
        "POST",
        "/workflows/{id}/completion-deliveries/{delivery_id}/redrive",
    )
    .await
    .expect("the redrive ends");
    assert_eq!(redriven.status.as_u16(), 404);
}
