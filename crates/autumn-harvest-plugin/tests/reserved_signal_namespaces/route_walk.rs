//! The route walk of the Postgres management API (issue #2972).
//!
//! The walk finds each route that carries a signal name. A route carries
//! one when its template has `{signal_name}`, or when its request fields in
//! `management_api_request_fields` name `signal_name`. Each generic route
//! refuses each reserved name with `403`. Each answer route takes the names
//! of its own kind only.
//!
//! A new route that carries a signal name fails the walk until it gets a
//! request builder here. The second half walks each route that can start a
//! run of a named type. `support/start_walk.rs` derives those routes, and
//! each one refuses the reserved type. The MCP, Vantage and SQLite parts of
//! the walk live beside the tests of those surfaces. The MCP part is
//! `each_mcp_tool_route_that_carries_a_signal_name_refuses_a_reserved_name`
//! in `mcp_tools_integration.rs`. The Vantage part is `vantage_walk`.
//!
//! The phase 3 walk (issue #3052) checks criterion 4 of section 8 of the
//! phase 3 record. Of the routes that the walk finds, only the `undo`
//! answer routes and the post-terminal route accept an undo. Each one needs
//! the answer grant.

use super::*;

use std::collections::BTreeSet;

use autumn_harvest::audit::{
    ADMIN_SCOPE_ROUTES, AGENT_ANSWER_ROUTES, AGENT_COMPENSATION_ROUTE, CLASSIFIED_ROUTES,
    RouteClass,
};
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
        AnswerKind::Demotion => {
            json!({"target": {"kind": "native", "tool": "send", "violations": 1}})
        }
        AnswerKind::Reconcile => json!({"verdict": "landed"}),
        AnswerKind::Undo => json!({}),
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

/// The phase 3 route walk (issue #3052). The generic routes refuse each
/// reserved name, as the walk above proves. So of the management API
/// routes, only the `undo` answer routes and the post-terminal route accept
/// an undo. No answer route accepts the post-terminal request name. Each of
/// the routes that accept an undo is a classified mutation in
/// `ADMIN_SCOPE_ROUTES`, so it needs the answer grant.
#[test]
fn only_the_undo_answer_routes_and_the_post_terminal_route_accept_an_undo() {
    use autumn_harvest_agent::reserved::{TOOL_UNDO_PREFIX, UNDO_REQUEST_PREFIX};
    let live = format!("{TOOL_UNDO_PREFIX}0:0:c1");
    let tree = format!("{UNDO_REQUEST_PREFIX}tree");
    let routes = signal_carrying_routes();
    let mut accepting: BTreeSet<&str> = AGENT_ANSWER_ROUTES
        .iter()
        .copied()
        .filter(|route| routes.contains(*route) && answer_kind(route).accepts(&live))
        .collect();
    let undo: BTreeSet<&str> = AGENT_ANSWER_ROUTES
        .iter()
        .copied()
        .filter(|route| route.contains("/agent-answers/undo/"))
        .collect();
    assert_eq!(undo.len(), 2, "an id route and a by-id route: {undo:?}");
    assert_eq!(
        accepting, undo,
        "only the undo answer routes take a live undo"
    );
    assert!(
        AGENT_ANSWER_ROUTES
            .iter()
            .all(|route| !answer_kind(route).accepts(&tree)),
        "no answer route takes the post-terminal request"
    );
    assert_eq!(AnswerKind::for_signal(&tree), None);
    assert!(
        !routes.contains(AGENT_COMPENSATION_ROUTE),
        "the post-terminal route names no signal"
    );

    accepting.insert(AGENT_COMPENSATION_ROUTE);
    for route in accepting {
        assert!(
            ADMIN_SCOPE_ROUTES.contains(&route),
            "{route} needs the answer grant"
        );
        let class = CLASSIFIED_ROUTES
            .iter()
            .find(|(classified, _)| *classified == route)
            .map(|(_, class)| class);
        assert!(
            matches!(class, Some(RouteClass::Mutating)),
            "{route} is a classified mutation: {class:?}"
        );
    }
}

/// The request of a start `route` for a run of the reserved type.
///
/// `source` is a stored run of the reserved type, and `schedule` is a
/// stored schedule of it. Returns `None` for a route with no builder.
fn start_request(
    route: &str,
    source: &str,
    schedule: &str,
) -> Option<(&'static str, String, Value)> {
    let reserved = AGENT_COMPENSATION_WORKFLOW;
    let input = json!({"refs": ["run-1"], "requested_by": "forger"});
    let request = match route {
        "POST /workflows/{workflow_name}/start" => (
            "POST",
            format!("/workflows/{reserved}/start"),
            json!({"workflow_id": "walk-comp-start", "input": input}),
        ),
        "POST /workflows/{workflow_name}/signal-with-start" => (
            "POST",
            format!("/workflows/{reserved}/signal-with-start"),
            json!({
                "workflow_id": "walk-comp-sws",
                "signal_name": "order_event",
                "signal_payload": input,
            }),
        ),
        "POST /workflows/{workflow_name}/update-with-start" => (
            "POST",
            format!("/workflows/{reserved}/update-with-start"),
            json!({
                "workflow_id": "walk-comp-uws",
                "start_input": input,
                "update_name": "set_refs",
            }),
        ),
        "POST /workflows/batch_start" => (
            "POST",
            "/workflows/batch_start".to_string(),
            json!({
                "items": [{"workflow_name": reserved, "workflow_id": "walk-comp-batch"}],
                "atomic": false,
            }),
        ),
        "POST /admin/schedules/workflow" => (
            "POST",
            "/admin/schedules/workflow".to_string(),
            json!({"workflow_name": reserved, "schedule_expr": "@every 1h", "input": input}),
        ),
        "PATCH /admin/schedules/{id}" => (
            "PATCH",
            format!("/admin/schedules/{schedule}"),
            json!({"max_active_runs": 5, "input": input}),
        ),
        "POST /dags/{dag_name}/trigger" => (
            "POST",
            format!("/dags/{reserved}/trigger"),
            json!({"conf": input}),
        ),
        "POST /admin/completion-triggers" => (
            "POST",
            "/admin/completion-triggers".to_string(),
            json!({
                "source_workflow_name": SWS_WORKFLOW,
                "target_workflow_name": reserved,
            }),
        ),
        "POST /workflows/{id}/rerun" => (
            "POST",
            format!("/workflows/{source}/rerun"),
            json!({"input": input}),
        ),
        "POST /workflows/{id}/fork" => (
            "POST",
            format!("/workflows/{source}/fork"),
            json!({"workflow_id": "walk-comp-fork", "effects": "live"}),
        ),
        _ => return None,
    };
    Some(request)
}

/// Each route that can start a run of a named type refuses the reserved
/// type. An admin session sends each request, so no grant check refuses it
/// first. No run, schedule or completion trigger of the type is stored.
#[tokio::test]
async fn each_route_that_can_start_a_run_refuses_the_reserved_type() {
    start_walk::assert_each_start_route_is_classified();
    let unbuilt: Vec<&str> = start_walk::STARTS
        .into_iter()
        .filter(|route| start_request(route, "x", "x").is_none())
        .collect();
    assert!(
        unbuilt.is_empty(),
        "these start routes have no request in the walk: {unbuilt:?}"
    );

    let fixture = Fixture::new().await;
    let reserved = AGENT_COMPENSATION_WORKFLOW;
    let source = fixture
        .seed_run(reserved, "walk-comp-seeded", "COMPLETED")
        .await
        .to_string();
    {
        let schedule = autumn_harvest::policy::WorkflowSchedule::new(
            reserved,
            autumn_harvest::policy::Schedule::Manual,
        )
        .with_paused(true);
        let mut conn = fixture.conn().await;
        autumn_harvest::scheduler::register_workflow_schedules(&mut conn, &[schedule])
            .await
            .expect("seed schedule");
    }
    let schedules_sql =
        format!("SELECT COUNT(*) AS n FROM harvest_schedules WHERE workflow_name = '{reserved}'");
    let triggers_sql = format!(
        "SELECT COUNT(*) AS n FROM harvest_completion_triggers \
         WHERE target_workflow_name = '{reserved}'"
    );
    let schedule = {
        #[derive(diesel::QueryableByName)]
        struct Row {
            #[diesel(sql_type = diesel::sql_types::Text)]
            id: String,
        }
        let mut conn = fixture.conn().await;
        diesel::sql_query("SELECT id::text AS id FROM harvest_schedules WHERE workflow_name = $1")
            .bind::<diesel::sql_types::Text, _>(reserved)
            .get_result::<Row>(&mut conn)
            .await
            .expect("the seeded schedule")
            .id
    };
    let runs = fixture.runs_of_type(reserved).await;
    let schedules = fixture.count(&schedules_sql).await;
    let triggers = fixture.count(&triggers_sql).await;

    let admin_session = &fixture.callers[2];
    for route in start_walk::STARTS {
        let (method, uri, body) = start_request(route, &source, &schedule).expect("a builder");
        let (status, body) = fixture
            .send(Call::new(&uri, body, admin_session).method(method))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{route}: {body}");
        assert_eq!(
            body["error_code"], RESERVED_WORKFLOW_TYPE,
            "{route}: {body}"
        );
    }
    assert_eq!(fixture.runs_of_type(reserved).await, runs, "no run starts");
    assert_eq!(fixture.count(&schedules_sql).await, schedules);
    assert_eq!(fixture.count(&triggers_sql).await, triggers);
}
