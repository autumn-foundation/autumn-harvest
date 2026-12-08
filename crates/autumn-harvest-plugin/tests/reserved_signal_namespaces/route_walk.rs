//! The route walk of the Postgres management API (issue #2972).
//!
//! The walk finds each route that carries a signal name. A route carries
//! one when its template has `{signal_name}`, or when its request fields in
//! `management_api_request_fields` name `signal_name`. Each generic route
//! refuses each reserved name with `403`. Each answer route takes the names
//! of its own kind only.
//!
//! A new route that carries a signal name fails the walk until it gets a
//! request builder here. The MCP, Vantage and SQLite parts of the walk live
//! beside the tests of those surfaces. The MCP part is
//! `each_mcp_tool_route_that_carries_a_signal_name_refuses_a_reserved_name`
//! in `mcp_tools_integration.rs`. The Vantage part is `vantage_walk`.

use super::*;

use std::collections::BTreeSet;

use autumn_harvest::audit::{AGENT_ANSWER_ROUTES, CLASSIFIED_ROUTES};
use autumn_harvest_plugin::api::{ANSWER_KIND_MISMATCH, management_api_request_fields};

/// Each `METHOD /template` of the management API that carries a signal name.
fn signal_carrying_routes() -> BTreeSet<String> {
    let mut routes: BTreeSet<String> = CLASSIFIED_ROUTES
        .iter()
        .map(|(route, _)| *route)
        .filter(|route| route.contains("{signal_name}"))
        .map(str::to_string)
        .collect();
    for (method, path, fields) in management_api_request_fields() {
        if fields.is_some_and(|fields| fields.contains(&"signal_name")) {
            routes.insert(format!("{method} {path}"));
        }
    }
    routes
}

/// The request of a generic `route` that names `signal_name`.
///
/// Returns `None` for a route with no builder, so the walk can fail with
/// the full list of such routes.
fn generic_request(
    route: &str,
    exec: &str,
    workflow_id: &str,
    name: &str,
) -> Option<(String, Value)> {
    let payload = json!({"verdict": "approve"});
    let request = match route {
        "POST /workflows/{id}/signal/{signal_name}" => {
            (format!("/workflows/{exec}/signal/{name}"), payload)
        }
        "POST /workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}" => (
            format!("/workflows/by-id/{SWS_WORKFLOW}/{workflow_id}/signal/{name}"),
            payload,
        ),
        "POST /workflows/{workflow_name}/signal-with-start" => (
            format!("/workflows/{SWS_WORKFLOW}/signal-with-start"),
            json!({
                "workflow_id": workflow_id,
                "signal_name": name,
                "signal_payload": payload,
            }),
        ),
        "POST /batch-operations" => (
            "/batch-operations".to_string(),
            json!({
                "action": "Signal",
                "filter": {"workflow_name": SWS_WORKFLOW},
                "signal_name": name,
                "signal_payload": payload,
            }),
        ),
        _ => return None,
    };
    Some(request)
}

/// The kind segment of an answer route template.
fn answer_kind(route: &str) -> AnswerKind {
    AnswerKind::ALL
        .into_iter()
        .find(|kind| route.contains(&format!("/agent-answers/{}/", kind.route_segment())))
        .unwrap_or_else(|| panic!("{route} names no answer kind"))
}

/// The concrete path of an answer route template.
// The braces name route placeholders, not format arguments.
#[allow(clippy::literal_string_with_formatting_args)]
fn answer_path(route: &str, exec: &str, workflow_id: &str, name: &str) -> String {
    route
        .trim_start_matches("POST ")
        .replace("{id}", exec)
        .replace("{workflow_name}", SWS_WORKFLOW)
        .replace("{workflow_id}", workflow_id)
        .replace("{signal_name}", name)
}

/// A payload that decodes as the answer type of `kind`.
fn answer_payload(kind: AnswerKind) -> Value {
    match kind {
        AnswerKind::Approval => json!({"verdict": "approve"}),
        AnswerKind::Authorization => json!({"outcome": "connected"}),
    }
}

/// Each generic route that carries a signal name refuses each reserved
/// prefix for each caller. Each answer route takes the prefixes of its own
/// kind and refuses each other reserved prefix with `400`.
#[tokio::test]
async fn each_route_that_carries_a_signal_name_refuses_a_reserved_name() {
    let fixture = Fixture::new().await;
    let workflow_id = "walk-1";
    let exec_id = fixture.seed_run(SWS_WORKFLOW, workflow_id, "RUNNING").await;
    let exec = exec_id.to_string();

    let answers: BTreeSet<String> = AGENT_ANSWER_ROUTES
        .iter()
        .map(|r| (*r).to_string())
        .collect();
    let routes = signal_carrying_routes();
    assert!(
        answers.is_subset(&routes),
        "the walk must see each answer route: {routes:?}"
    );
    let generic: Vec<&String> = routes.difference(&answers).collect();
    let unbuilt: Vec<&&String> = generic
        .iter()
        .filter(|route| generic_request(route, &exec, workflow_id, "x").is_none())
        .collect();
    assert!(
        unbuilt.is_empty(),
        "these routes carry a signal name but the walk has no request for \
         them; add one to generic_request and refuse reserved names there: \
         {unbuilt:?}"
    );
    assert!(
        generic.len() >= 4,
        "the walk lost a generic route: {generic:?}"
    );

    for route in &generic {
        for caller in &fixture.callers {
            for prefix in RESERVED_SIGNAL_PREFIXES {
                let name = format!("{prefix}0:0:c1");
                let (uri, body) =
                    generic_request(route, &exec, workflow_id, &name).expect("a builder");
                let (status, body) = fixture.send(Call::new(&uri, body, caller)).await;
                assert_eq!(status, StatusCode::FORBIDDEN, "{route} {name}: {body}");
                assert_eq!(
                    body["error_code"], RESERVED_SIGNAL_NAMESPACE,
                    "{route} {name}: {body}"
                );
            }
        }
    }
    assert_eq!(
        fixture.signal_rows(exec_id).await,
        0,
        "no generic route delivers"
    );

    let admin = &fixture.callers[1];
    let mut delivered = 0;
    for route in &answers {
        let kind = answer_kind(route);
        for (n, prefix) in RESERVED_SIGNAL_PREFIXES.into_iter().enumerate() {
            let name = format!("{prefix}{n}:0:c1");
            let uri = answer_path(route, &exec, workflow_id, &name);
            let (status, body) = fixture
                .send(Call::new(&uri, answer_payload(kind), admin))
                .await;
            if kind.accepts(&name) {
                assert_eq!(status, StatusCode::ACCEPTED, "{route} {name}: {body}");
                delivered += 1;
            } else {
                assert_eq!(status, StatusCode::BAD_REQUEST, "{route} {name}: {body}");
                assert_eq!(body["error_code"], ANSWER_KIND_MISMATCH, "{body}");
            }
        }
    }
    // Each kind accepts its own prefixes, in both forms.
    let accepted: usize = AnswerKind::ALL
        .iter()
        .map(|kind| kind.accepted_prefixes().len() * 2)
        .sum();
    assert_eq!(delivered, accepted);
    assert_eq!(
        usize::try_from(fixture.signal_rows(exec_id).await).expect("a count"),
        accepted,
        "only the answer routes deliver"
    );
}
