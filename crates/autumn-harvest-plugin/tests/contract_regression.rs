/// Contract regression tests for the Harvest management API.
///
/// These tests enforce that `docs/api-contract.json` stays in sync with
/// the routes registered in `harvest_api_router`.  If you add, remove, rename,
/// or change the HTTP method of any management route you MUST update
/// `docs/api-contract.json` AND `CHANGELOG.md` before this test will pass.
///
/// Compatibility rules (stated in the contract):
///   - Adding response fields is non-breaking.
///   - Removing, renaming, or changing the type of a response field is breaking.
///   - New mutating routes must be classified (`read_only = false`) in the contract.
use autumn_harvest_plugin::api::{
    management_api_request_fields, management_api_response_fields, management_api_routes,
};
use std::collections::{HashMap, HashSet};

const CONTRACT_JSON: &str = include_str!("../../../docs/api-contract.json");

fn load_contract() -> serde_json::Value {
    serde_json::from_str(CONTRACT_JSON).expect("docs/api-contract.json must be valid JSON")
}

fn contract_route_set(contract: &serde_json::Value) -> HashSet<(String, String)> {
    contract["routes"]
        .as_array()
        .expect("contract.routes must be a JSON array")
        .iter()
        .map(|r| {
            let method = r["method"]
                .as_str()
                .expect("each route must have a string 'method'")
                .to_string();
            let path = r["path"]
                .as_str()
                .expect("each route must have a string 'path'")
                .to_string();
            (method, path)
        })
        .collect()
}

/// Every route registered in `harvest_api_router` must appear in the contract,
/// and every route in the contract must exist in `harvest_api_router`.
/// Drift in either direction causes this test to fail.
#[test]
fn management_routes_match_contract() {
    let contract = load_contract();
    let contract_routes = contract_route_set(&contract);

    let code_routes: HashSet<(String, String)> = management_api_routes()
        .iter()
        .map(|(m, p)| (m.to_string(), p.to_string()))
        .collect();

    let in_code_not_contract: Vec<_> = code_routes.difference(&contract_routes).collect();
    let in_contract_not_code: Vec<_> = contract_routes.difference(&code_routes).collect();

    assert!(
        in_code_not_contract.is_empty(),
        "Routes in harvest_api_router but missing from docs/api-contract.json \
         (update the contract and CHANGELOG):\n{in_code_not_contract:#?}"
    );
    assert!(
        in_contract_not_code.is_empty(),
        "Routes in docs/api-contract.json but not registered in harvest_api_router \
         (remove stale entries from the contract):\n{in_contract_not_code:#?}"
    );
}

/// `GET /workflows/count` (issue #544) must have an entry in
/// `autumn_harvest::audit::CLASSIFIED_ROUTES`.
///
/// `audit.rs`'s own exhaustiveness tests only check `CLASSIFIED_ROUTES` and
/// `ALL_MUTATION_ROUTES` against each other. That check stays green even if a
/// route is added to `harvest_api_router` and never classified at all. That
/// happened here. This test walks the live router for this one route, so that the
/// regression cannot silently come back.
///
/// A broader sweep that required every route in `harvest_api_router` to be
/// classified found 27 unrelated routes with the same gap. A fix for those is
/// out of scope here. Without a per-route review it risks wrong mutation
/// semantics. So this test covers only the route this diff adds.
#[test]
fn workflow_count_route_is_classified() {
    use autumn_harvest::audit::CLASSIFIED_ROUTES;

    let route = "GET /workflows/count";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES.iter().any(|(r, _)| *r == route),
        "{route} must have an entry in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
}

/// Business-id ("latest run") route variants (issue #805) must each be
/// registered in `management_api_routes()` AND classified with the correct
/// `RouteClass` in `autumn_harvest::audit::CLASSIFIED_ROUTES` (mirroring their
/// exec-id counterparts). The exhaustiveness tests in `audit.rs` only
/// cross-check `CLASSIFIED_ROUTES` and `ALL_MUTATION_ROUTES` against each other,
/// never against the live router. So this pins the specific routes this diff
/// adds.
#[test]
fn business_id_routes_are_classified() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, EXCLUDED_ROUTES, RouteClass,
    };

    // (by-id route, class, exec-id counterpart) — each by-id route mirrors its
    // exec-id counterpart's class AND its EXCLUDED_ROUTES membership. The
    // `excluded?` expectation is DERIVED from the counterpart's actual
    // EXCLUDED_ROUTES membership, not hardcoded. So the mirror is correct by
    // construction. For example, `GET /workflows/{id}/result` is ReadOnly but
    // NOT excluded, so its by-id variant is not excluded either.
    let expected = [
        (
            "GET /workflows/by-id/{workflow_name}/{workflow_id}",
            RouteClass::ReadOnly,
            "GET /workflows/{id}",
        ),
        (
            "GET /workflows/by-id/{workflow_name}/{workflow_id}/result",
            RouteClass::ReadOnly,
            "GET /workflows/{id}/result",
        ),
        (
            "GET /workflows/by-id/{workflow_name}/{workflow_id}/stack",
            RouteClass::ReadOnly,
            "GET /workflows/{id}/stack",
        ),
        (
            "GET /workflows/by-id/{workflow_name}/{workflow_id}/children",
            RouteClass::ReadOnly,
            "GET /workflows/{id}/children",
        ),
        (
            "GET /workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}",
            RouteClass::ReadOnly,
            "GET /workflows/{id}/query/{query_name}",
        ),
        (
            "POST /workflows/by-id/{workflow_name}/{workflow_id}/query/{query_name}",
            RouteClass::ReadOnly,
            "POST /workflows/{id}/query/{query_name}",
        ),
        (
            "POST /workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}",
            RouteClass::Mutating,
            "POST /workflows/{id}/signal/{signal_name}",
        ),
        (
            "POST /workflows/by-id/{workflow_name}/{workflow_id}/cancel",
            RouteClass::Mutating,
            "POST /workflows/{id}/cancel",
        ),
        (
            "POST /workflows/by-id/{workflow_name}/{workflow_id}/pause",
            RouteClass::Mutating,
            "POST /workflows/{id}/pause",
        ),
        (
            "POST /workflows/by-id/{workflow_name}/{workflow_id}/resume",
            RouteClass::Mutating,
            "POST /workflows/{id}/resume",
        ),
    ];

    for (route, class, exec_id_counterpart) in expected {
        assert!(
            management_api_routes()
                .iter()
                .any(|(m, p)| format!("{m} {p}") == route),
            "{route} must be registered in management_api_routes()"
        );
        assert!(
            CLASSIFIED_ROUTES
                .iter()
                .any(|(r, c)| *r == route && *c == class),
            "{route} must be classified {class:?} in CLASSIFIED_ROUTES"
        );
        assert!(
            ALL_MUTATION_ROUTES.iter().any(|(r, _)| *r == route),
            "{route} must appear in ALL_MUTATION_ROUTES"
        );
        // The by-id route's EXCLUDED membership must exactly mirror its exec-id
        // counterpart's — derived, so it can never silently diverge.
        let counterpart_excluded = EXCLUDED_ROUTES.contains(&exec_id_counterpart);
        assert_eq!(
            EXCLUDED_ROUTES.contains(&route),
            counterpart_excluded,
            "{route} EXCLUDED_ROUTES membership ({}) must mirror its exec-id \
             counterpart {exec_id_counterpart} ({counterpart_excluded})",
            EXCLUDED_ROUTES.contains(&route)
        );
    }
}

/// `GET /admin/status` (issue #679) must be registered in the live route
/// registry AND classified `ReadOnly` in
/// `autumn_harvest::audit::CLASSIFIED_ROUTES`.
///
/// Mirrors `workflow_count_route_is_classified`. The exhaustiveness tests in
/// `audit.rs` only cross-check its lists against each other, never against
/// the live router. This pin closes that gap for the new route.
#[test]
fn admin_status_route_is_classified() {
    use autumn_harvest::audit::{CLASSIFIED_ROUTES, RouteClass};

    let route = "GET /admin/status";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, c)| *r == route && *c == RouteClass::ReadOnly),
        "{route} must be classified RouteClass::ReadOnly in \
         autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
}

/// `GET /admin/usage` (issue #596) must have an entry in
/// `autumn_harvest::audit::CLASSIFIED_ROUTES`.
///
/// Mirrors `workflow_count_route_is_classified`. The
/// `usage_report_route_is_classified_read_only` test in `audit.rs` only
/// cross-checks `CLASSIFIED_ROUTES` against
/// `ALL_MUTATION_ROUTES`/`EXCLUDED_ROUTES`. It never checks the live router,
/// so it stays green even if `/admin/usage` leaves `harvest_api_router`. This
/// test closes that gap.
#[test]
fn usage_route_is_classified() {
    use autumn_harvest::audit::CLASSIFIED_ROUTES;

    let route = "GET /admin/usage";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES.iter().any(|(r, _)| *r == route),
        "{route} must have an entry in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
}

/// The completion-callback delivery list + redrive routes (issue #605) must
/// have entries in `autumn_harvest::audit::CLASSIFIED_ROUTES`.
///
/// Mirrors `workflow_count_route_is_classified`/`usage_route_is_classified`.
/// These two routes shipped in `management_api_routes()` but in no
/// classification list in `audit.rs`. This test pattern exists to catch that
/// gap. The exhaustiveness tests in `audit.rs` only cross-check its lists
/// against each other, never against the live router.
#[test]
fn completion_delivery_routes_are_classified() {
    use autumn_harvest::audit::CLASSIFIED_ROUTES;

    let list_route = "GET /workflows/{id}/completion-deliveries";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == list_route),
        "{list_route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES.iter().any(|(r, _)| *r == list_route),
        "{list_route} must have an entry in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );

    let redrive_route = "POST /workflows/{id}/completion-deliveries/{delivery_id}/redrive";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == redrive_route),
        "{redrive_route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES.iter().any(|(r, _)| *r == redrive_route),
        "{redrive_route} must have an entry in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
}

/// `PATCH /admin/schedules/{id}` (issue #771) must be registered in the
/// management route list AND classified in
/// `autumn_harvest::audit::CLASSIFIED_ROUTES`.
///
/// Mirrors `workflow_count_route_is_classified`. The audit-side mutual
/// cross-check (`CLASSIFIED_ROUTES` vs `ALL_MUTATION_ROUTES`) stays green if
/// a route is dropped from BOTH lists. So this test pins the route against
/// the live router registry.
#[test]
fn schedule_update_route_is_classified() {
    use autumn_harvest::audit::CLASSIFIED_ROUTES;

    let route = "PATCH /admin/schedules/{id}";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES.iter().any(|(r, _)| *r == route),
        "{route} must have an entry in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
}

/// The single-activity force-fail route (issue #765) must be registered in the
/// live route registry, classified Mutating, and mapped to its audit
/// operation.
///
/// Mirrors `workflow_count_route_is_classified`. The exhaustiveness tests in
/// `audit.rs` only cross-check its lists against each other, never against
/// the live router. This pin closes that gap for the new route.
#[test]
fn rerun_route_is_classified_and_audited() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, OP_WORKFLOW_RERUN, RouteClass,
    };

    let route = "POST /workflows/{id}/rerun";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == route && *class == RouteClass::Mutating),
        "{route} must be classified Mutating in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
    assert!(
        ALL_MUTATION_ROUTES
            .iter()
            .any(|(r, op)| *r == route && *op == Some(OP_WORKFLOW_RERUN)),
        "{route} must be mapped to OP_WORKFLOW_RERUN in ALL_MUTATION_ROUTES"
    );
}

#[test]
fn fail_now_route_is_classified_and_audited() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, OP_ACTIVITY_FAIL_NOW, RouteClass,
    };

    let route = "POST /workflows/{id}/activities/{activity_exec_id}/fail-now";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == route && *class == RouteClass::Mutating),
        "{route} must be classified Mutating in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
    assert!(
        ALL_MUTATION_ROUTES
            .iter()
            .any(|(r, op)| *r == route && *op == Some(OP_ACTIVITY_FAIL_NOW)),
        "{route} must be mapped to OP_ACTIVITY_FAIL_NOW in ALL_MUTATION_ROUTES"
    );
}

/// The operator-mutable triage tags route (issue #759) must be registered in
/// the live route registry, classified Mutating, and mapped to its audit
/// operation.
///
/// Mirrors `workflow_count_route_is_classified`. The exhaustiveness tests in
/// `audit.rs` only cross-check its lists against each other, never against
/// the live router. This pin closes that gap for the new route.
#[test]
fn triage_route_is_classified_and_audited() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, OP_WORKFLOW_ANNOTATE, RouteClass,
    };

    let route = "PATCH /workflows/{id}/triage";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == route && *class == RouteClass::Mutating),
        "{route} must be classified Mutating in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
    assert!(
        ALL_MUTATION_ROUTES
            .iter()
            .any(|(r, op)| *r == route && *op == Some(OP_WORKFLOW_ANNOTATE)),
        "{route} must be mapped to OP_WORKFLOW_ANNOTATE in ALL_MUTATION_ROUTES"
    );
}

/// `POST /workflows/{id}/replay-diagnosis` (issue #614) must be registered in the
/// management route list AND classified `ReadOnly` in
/// `autumn_harvest::audit::CLASSIFIED_ROUTES`. It is a POST for the replay
/// action, but it appends no events and performs no writes. It appears in the
/// route manifest with no audit operation (`None`) and in `EXCLUDED_ROUTES`.
///
/// Mirrors `timeline_route_is_classified`. The audit-side mutual cross-check
/// (`CLASSIFIED_ROUTES` vs `ALL_MUTATION_ROUTES`) stays green if a route is
/// dropped from BOTH lists. So this test pins the route against the live
/// router registry.
#[test]
fn replay_diagnosis_route_is_classified() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, EXCLUDED_ROUTES, RouteClass,
    };

    let route = "POST /workflows/{id}/replay-diagnosis";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == route && matches!(class, RouteClass::ReadOnly)),
        "{route} must be classified ReadOnly in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
    assert!(
        ALL_MUTATION_ROUTES
            .iter()
            .any(|(r, op)| *r == route && op.is_none()),
        "{route} must appear in ALL_MUTATION_ROUTES with no audit operation (None)"
    );
    assert!(
        EXCLUDED_ROUTES.contains(&route),
        "{route} is read-only and must be listed in EXCLUDED_ROUTES"
    );
}

/// `GET /workflows/{id}/tree` (issue #621) must be registered in the management
/// route list AND classified `ReadOnly` in
/// `autumn_harvest::audit::CLASSIFIED_ROUTES`. It appears in the route manifest
/// with no audit operation (`None`) and in `EXCLUDED_ROUTES`.
///
/// The audit-side mutual cross-check (`CLASSIFIED_ROUTES` vs
/// `ALL_MUTATION_ROUTES`) stays green if a route is dropped from BOTH lists. So
/// this test pins the route against the live router registry.
#[test]
fn lineage_tree_route_is_classified() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, EXCLUDED_ROUTES, RouteClass,
    };

    let route = "GET /workflows/{id}/tree";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == route && matches!(class, RouteClass::ReadOnly)),
        "{route} must be classified ReadOnly in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
    assert!(
        ALL_MUTATION_ROUTES
            .iter()
            .any(|(r, op)| *r == route && op.is_none()),
        "{route} must appear in ALL_MUTATION_ROUTES with no audit operation (None)"
    );
    assert!(
        EXCLUDED_ROUTES.contains(&route),
        "{route} must appear in EXCLUDED_ROUTES (read-only, no audit trail)"
    );
}

/// `GET /workflows/{id}/awaitables` (issue #615) must be registered in the
/// management route list AND classified `ReadOnly` in
/// `autumn_harvest::audit::CLASSIFIED_ROUTES`. It appears in the route manifest
/// with no audit operation (`None`) and in `EXCLUDED_ROUTES`. This is the
/// read-only precedent of `GET /workflows/{id}/timeline`.
///
/// Mirrors `timeline_route_is_classified`. The audit-side mutual cross-check
/// (`CLASSIFIED_ROUTES` vs `ALL_MUTATION_ROUTES`) stays green if a route is
/// dropped from BOTH lists. So this test pins the route against the live
/// router registry.
#[test]
fn awaitables_route_is_classified() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, EXCLUDED_ROUTES, RouteClass,
    };

    let route = "GET /workflows/{id}/awaitables";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == route && matches!(class, RouteClass::ReadOnly)),
        "{route} must be classified ReadOnly in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
    assert!(
        ALL_MUTATION_ROUTES
            .iter()
            .any(|(r, op)| *r == route && op.is_none()),
        "{route} must appear in ALL_MUTATION_ROUTES with no audit operation (None)"
    );
    assert!(
        EXCLUDED_ROUTES.contains(&route),
        "{route} is read-only and must be listed in EXCLUDED_ROUTES"
    );
}

/// `GET /workflows/{id}/logs` (issue #790) must be registered in the management
/// route list AND classified `ReadOnly` in
/// `autumn_harvest::audit::CLASSIFIED_ROUTES`. It appears in the route manifest
/// with no audit operation (`None`) and in `EXCLUDED_ROUTES`. This is the
/// read-only precedent of `GET /workflows/{id}/awaitables`.
///
/// Mirrors `timeline_route_is_classified`. The audit-side mutual cross-check
/// (`CLASSIFIED_ROUTES` vs `ALL_MUTATION_ROUTES`) stays green if a route is
/// dropped from BOTH lists. So this test pins the route against the live
/// router registry.
#[test]
fn workflow_logs_route_is_classified() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, EXCLUDED_ROUTES, RouteClass,
    };

    let route = "GET /workflows/{id}/logs";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == route && matches!(class, RouteClass::ReadOnly)),
        "{route} must be classified ReadOnly in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
    assert!(
        ALL_MUTATION_ROUTES
            .iter()
            .any(|(r, op)| *r == route && op.is_none()),
        "{route} must appear in ALL_MUTATION_ROUTES with no audit operation (None)"
    );
    assert!(
        EXCLUDED_ROUTES.contains(&route),
        "{route} is read-only and must be listed in EXCLUDED_ROUTES"
    );
}

/// Every field an `EraseOutcome` can actually serialize must be declared in
/// the response-field registry for `POST /workflows/{id}/erase-payloads`.
///
/// The generic `contract_response_fields_match_code_registry` check compares
/// the code registry against `docs/api-contract.json`, never against the
/// returned struct. So both can go stale together and stay green while the wire
/// response grows a field. That is exactly what happened:
/// `completion_deliveries_scrubbed` / `dead_letters_scrubbed` (#605) and then
/// `logs_deleted` (#790) were all emitted but undeclared. `logs_deleted` is the
/// only machine-readable receipt that a right-to-erasure request also removed
/// the run's author log lines, so a contract-following client needs it
/// documented.
#[test]
fn erase_outcome_serialized_fields_are_all_declared() {
    let outcome = autumn_harvest::erase::EraseOutcome {
        execution_id: "e".to_string(),
        events_scrubbed: 1,
        fields_tombstoned: 1,
        execution_row_scrubbed: true,
        // The three `skip_serializing_if` fields are populated deliberately, so
        // this asserts over the *widest* response the endpoint can produce.
        summary_scrubbed: true,
        signals_scrubbed: 1,
        logs_deleted: 1,
        stream_chunks_deleted: 1,
        ledger_rows_deleted: 1,
        entity_states_scrubbed: 1,
        completion_deliveries_scrubbed: 1,
        dead_letters_scrubbed: 1,
        trigger_outbox_rows_deleted: 1,
        children: vec![],
        skipped_children: vec![autumn_harvest::erase::SkippedChild {
            execution_id: "c".to_string(),
            state: "RUNNING".to_string(),
            // `reason` is `skip_serializing_if = "Option::is_none"`, so populate
            // it -- the point of this test is the WIDEST response shape.
            reason: Some("legal hold".to_string()),
        }],
        failures: vec![autumn_harvest::erase::EraseFailure {
            execution_id: "c".to_string(),
            reason: "boom".to_string(),
        }],
        // `trigger_targets` gets its entry below, as `children` does.
        trigger_targets: vec![],
        // Also `skip_serializing_if`. A trigger target that is still live or
        // held is reported here, with its reason.
        skipped_trigger_targets: vec![autumn_harvest::erase::SkippedTriggerTarget {
            trigger_id: "t".to_string(),
            execution_id: "c".to_string(),
            state: "RUNNING".to_string(),
            reason: Some("legal hold".to_string()),
        }],
        // Also `skip_serializing_if` -- populated for the same reason. This
        // test asserts over the widest response. A cross-residence erase
        // (#964) emits one entry per sealed source it scrubbed.
        prior_residences: vec![],
        // Also `skip_serializing_if` — a retired shard on the residence chain
        // that the erasure could not visit because its pool is gone fleet-wide.
        retired_residences: vec![9],
    };
    // `children` is skipped when empty; give it one entry so it serializes.
    let outcome = autumn_harvest::erase::EraseOutcome {
        children: vec![outcome.clone()],
        trigger_targets: vec![autumn_harvest::erase::ErasedTriggerTarget {
            trigger_id: "t".to_string(),
            outcome: outcome.clone(),
        }],
        prior_residences: vec![autumn_harvest::erase::ErasedResidence {
            shard_id: 0,
            outcome: outcome.clone(),
        }],
        ..outcome
    };

    let declared: Vec<&str> = management_api_response_fields()
        .iter()
        .find(|(m, p, _)| *m == "POST" && *p == "/workflows/{id}/erase-payloads")
        .and_then(|(_, _, fields)| *fields)
        .expect("erase-payloads must declare a response-field list")
        .to_vec();

    let serialized = serde_json::to_value(&outcome).expect("EraseOutcome must serialize");
    let emitted: Vec<String> = serialized
        .as_object()
        .expect("EraseOutcome serializes as an object")
        .keys()
        .cloned()
        .collect();

    for key in &emitted {
        assert!(
            declared.contains(&key.as_str()),
            "EraseOutcome emits `{key}` but it is not declared in \
             management_api_response_fields() for POST /workflows/{{id}}/erase-payloads \
             (declared: {declared:?})"
        );
    }
}

/// `GET /workflows/{id}/timeline` (issue #739) must be registered in the
/// management route list AND classified `ReadOnly` in
/// `autumn_harvest::audit::CLASSIFIED_ROUTES`. It appears in the route manifest
/// with no audit operation (`None`) and in `EXCLUDED_ROUTES`. This is the
/// read-only precedent of `GET /workflows/{id}/stack`.
///
/// Mirrors `workflow_count_route_is_classified`. The audit-side mutual
/// cross-check (`CLASSIFIED_ROUTES` vs `ALL_MUTATION_ROUTES`) stays green if a
/// route is dropped from BOTH lists. So this test pins the route against the
/// live router registry.
#[test]
fn timeline_route_is_classified() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, EXCLUDED_ROUTES, RouteClass,
    };

    let route = "GET /workflows/{id}/timeline";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == route && matches!(class, RouteClass::ReadOnly)),
        "{route} must be classified ReadOnly in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
    // Read-only routes are declared in the manifest with a `None` audit op and
    // listed in EXCLUDED_ROUTES (never audited as a mutation).
    assert!(
        ALL_MUTATION_ROUTES
            .iter()
            .any(|(r, op)| *r == route && op.is_none()),
        "{route} must appear in ALL_MUTATION_ROUTES with no audit operation (None)"
    );
    assert!(
        EXCLUDED_ROUTES.contains(&route),
        "{route} is read-only and must be listed in EXCLUDED_ROUTES"
    );
}

/// The stratified in-flight sample export (issue #798) must be registered in
/// the management route list AND classified `ReadOnly`. It appears in the
/// route manifest with no audit operation (`None`) and in `EXCLUDED_ROUTES`.
///
/// Mirrors `timeline_route_is_classified`. The audit-side mutual cross-check
/// (`CLASSIFIED_ROUTES` vs `ALL_MUTATION_ROUTES`) stays green if a route is
/// dropped from BOTH lists. So this test pins the route against the live
/// router registry. Read-only matters twice here. The route feeds a CI gate.
/// A `Mutating` class would hide it from the read-only operator role (issue
/// #776), which a CI token most likely holds.
#[test]
fn history_export_sample_route_is_classified() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, EXCLUDED_ROUTES, RouteClass,
    };

    let route = "GET /admin/history/export-sample";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == route && matches!(class, RouteClass::ReadOnly)),
        "{route} must be classified ReadOnly in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
    assert!(
        ALL_MUTATION_ROUTES
            .iter()
            .any(|(r, op)| *r == route && op.is_none()),
        "{route} must appear in ALL_MUTATION_ROUTES with no audit operation (None)"
    );
    assert!(
        EXCLUDED_ROUTES.contains(&route),
        "{route} is read-only and must be listed in EXCLUDED_ROUTES"
    );
}

/// The ephemeral workflow progress SSE stream (issue #791) must be registered
/// in the management route list AND classified `ReadOnly` in
/// `autumn_harvest::audit::CLASSIFIED_ROUTES`. It appears in the route manifest
/// with no audit operation (`None`) and in `EXCLUDED_ROUTES`. This is the
/// read-only precedent of `GET /workflows/{id}/timeline`.
///
/// Mirrors `timeline_route_is_classified`. The audit-side mutual cross-check
/// (`CLASSIFIED_ROUTES` vs `ALL_MUTATION_ROUTES`) stays green if a route is
/// dropped from BOTH lists. So this test pins the route against the live
/// router registry. Note the route is deliberately NOT admin-gated (AC5).
#[test]
fn progress_stream_route_is_classified() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, EXCLUDED_ROUTES, RouteClass,
    };

    let route = "GET /workflows/{id}/stream";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == route && matches!(class, RouteClass::ReadOnly)),
        "{route} must be classified ReadOnly in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
    assert!(
        ALL_MUTATION_ROUTES
            .iter()
            .any(|(r, op)| *r == route && op.is_none()),
        "{route} must appear in ALL_MUTATION_ROUTES with no audit operation (None)"
    );
    assert!(
        EXCLUDED_ROUTES.contains(&route),
        "{route} is read-only and must be listed in EXCLUDED_ROUTES"
    );
}

/// The tiered/summary retention list (issue #752) must be registered in the
/// live route registry and classified `ReadOnly`. It must be in
/// `ALL_MUTATION_ROUTES` with no audit op, and in `EXCLUDED_ROUTES`.
///
/// Mirrors `timeline_route_is_classified`. The audit-side mutual cross-check
/// stays green if a route is dropped from BOTH lists. So this pins the route
/// against the live router registry.
#[test]
fn workflow_summaries_route_is_classified() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, EXCLUDED_ROUTES, RouteClass,
    };

    let route = "GET /workflows/summaries";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == route && matches!(class, RouteClass::ReadOnly)),
        "{route} must be classified ReadOnly in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
    assert!(
        ALL_MUTATION_ROUTES
            .iter()
            .any(|(r, op)| *r == route && op.is_none()),
        "{route} must appear in ALL_MUTATION_ROUTES with no audit operation (None)"
    );
    assert!(
        EXCLUDED_ROUTES.contains(&route),
        "{route} is read-only and must be listed in EXCLUDED_ROUTES"
    );
}

/// `GET /workflows/{id}/run-chain` (issue #701) must be registered in the
/// management route list AND classified `ReadOnly` in
/// `autumn_harvest::audit::CLASSIFIED_ROUTES`. It appears in the route manifest
/// with no audit operation (`None`) and in `EXCLUDED_ROUTES`. This is the
/// read-only precedent of `GET /workflows/{id}/timeline`.
#[test]
fn run_chain_route_is_classified() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, EXCLUDED_ROUTES, RouteClass,
    };

    let route = "GET /workflows/{id}/run-chain";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == route && matches!(class, RouteClass::ReadOnly)),
        "{route} must be classified ReadOnly in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
    assert!(
        ALL_MUTATION_ROUTES
            .iter()
            .any(|(r, op)| *r == route && op.is_none()),
        "{route} must appear in ALL_MUTATION_ROUTES with no audit operation (None)"
    );
    assert!(
        EXCLUDED_ROUTES.contains(&route),
        "{route} is read-only and must be listed in EXCLUDED_ROUTES"
    );
}

/// The DAG run graph view (issue #690) must be registered in the live route
/// registry and classified `ReadOnly` in `autumn_harvest::audit::CLASSIFIED_ROUTES`.
///
/// Mirrors `workflow_count_route_is_classified`. The exhaustiveness tests in
/// `audit.rs` only cross-check `CLASSIFIED_ROUTES` and `ALL_MUTATION_ROUTES`
/// against each other. That stays green if a route is dropped from BOTH. They
/// never check the live router, and this pin closes that gap for the new route.
#[test]
fn dag_run_graph_route_is_classified() {
    use autumn_harvest::audit::{CLASSIFIED_ROUTES, RouteClass};

    let route = "GET /dags/{dag_name}/runs/{run_exec_id}";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == route && *class == RouteClass::ReadOnly),
        "{route} must be classified ReadOnly in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
}

/// The fleet-wide task-queue coverage read model (issue #774) must be
/// registered in the live route registry and classified `ReadOnly` in
/// `autumn_harvest::audit::CLASSIFIED_ROUTES`.
///
/// Mirrors `dag_run_graph_route_is_classified`. The exhaustiveness tests in
/// `audit.rs` only cross-check `CLASSIFIED_ROUTES` and `ALL_MUTATION_ROUTES`
/// against each other. That stays green if a route is dropped from BOTH. They
/// never check the live router, and this pin closes that gap for the new
/// route.
#[test]
fn queue_coverage_route_is_classified() {
    use autumn_harvest::audit::{CLASSIFIED_ROUTES, RouteClass};

    let route = "GET /admin/queue-coverage";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == route),
        "{route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == route && *class == RouteClass::ReadOnly),
        "{route} must be classified ReadOnly in autumn_harvest::audit::CLASSIFIED_ROUTES"
    );
}

/// Every route in the contract must carry all required metadata fields.
#[test]
fn contract_routes_have_required_fields() {
    let contract = load_contract();

    for (i, route) in contract["routes"]
        .as_array()
        .expect("contract.routes must be an array")
        .iter()
        .enumerate()
    {
        let path = route["path"].as_str().unwrap_or("(missing path)");
        let method = route["method"].as_str().unwrap_or("(missing method)");
        let loc = format!("route[{i}] {method} {path}");

        assert!(
            route["method"].is_string(),
            "{loc}: missing required field 'method'"
        );
        assert!(
            route["path"].is_string(),
            "{loc}: missing required field 'path'"
        );
        assert!(
            route["description"].is_string(),
            "{loc}: missing required field 'description'"
        );
        assert!(
            route["read_only"].is_boolean(),
            "{loc}: missing required boolean field 'read_only'"
        );
        assert!(
            route["category"].is_string(),
            "{loc}: missing required field 'category'"
        );
    }
}

/// The contract document must carry version and compatibility metadata.
#[test]
fn contract_has_version_and_compatibility_rules() {
    let contract = load_contract();

    assert!(
        contract["version"].is_string(),
        "contract must have a 'version' string (matches crate version)"
    );
    assert!(
        contract["contract_version"].is_string(),
        "contract must have a 'contract_version' string"
    );
    assert!(
        contract["compatibility"].is_object(),
        "contract must have a 'compatibility' object documenting breaking-change rules"
    );

    let compat = &contract["compatibility"];
    assert!(
        compat["additive_response_fields_allowed"].is_boolean(),
        "compatibility must declare 'additive_response_fields_allowed'"
    );
    assert!(
        compat["breaking_changes"].is_array(),
        "compatibility must list 'breaking_changes'"
    );
}

/// Every mutating route in the contract must have a `request_body.fields` array
/// so that the body-field coverage tests can validate CLI output against it.
#[test]
fn contract_mutating_routes_have_structured_request_body() {
    let contract = load_contract();
    let mutating_methods = ["POST", "PUT", "PATCH", "DELETE"];

    for route in contract["routes"].as_array().unwrap() {
        let method = route["method"].as_str().unwrap_or("");
        let path = route["path"].as_str().unwrap_or("");
        if !mutating_methods.contains(&method) {
            continue;
        }
        let rb = &route["request_body"];
        assert!(
            rb.is_object(),
            "{method} {path}: mutating route must have a 'request_body' object"
        );
        let free_form = rb["free_form"].as_bool().unwrap_or(false);
        if !free_form {
            assert!(
                rb["fields"].is_array(),
                "{method} {path}: request_body must have a 'fields' array \
                 (use free_form:true for routes whose body is an opaque payload)"
            );
        }
    }
}

/// The request field registry in code must match the structured field list in the contract.
/// Update `management_api_request_fields()` AND `docs/api-contract.json` together.
#[test]
fn contract_request_fields_match_code_registry() {
    let contract = load_contract();

    // Build (method, path) → field names from the contract's structured schemas.
    let mut contract_fields: HashMap<(String, String), Option<Vec<String>>> = HashMap::new();
    for route in contract["routes"].as_array().unwrap() {
        let method = route["method"].as_str().unwrap().to_string();
        let path = route["path"].as_str().unwrap().to_string();
        let rb = &route["request_body"];
        if !rb.is_object() {
            continue;
        }
        if rb["free_form"].as_bool().unwrap_or(false) {
            contract_fields.insert((method, path), None);
        } else if let Some(arr) = rb["fields"].as_array() {
            let names: Vec<String> = arr
                .iter()
                .filter_map(|f| f["name"].as_str().map(ToString::to_string))
                .collect();
            contract_fields.insert((method, path), Some(names));
        }
    }

    let registered_request_routes: HashSet<(String, String)> = management_api_request_fields()
        .iter()
        .map(|(method, path, _)| ((*method).to_string(), (*path).to_string()))
        .collect();
    for ((method, path), fields) in &contract_fields {
        if fields.is_some() {
            assert!(
                registered_request_routes.contains(&(method.clone(), path.clone())),
                "{method} {path}: contract has a structured request body but \
                 management_api_request_fields() has no entry, so field drift is unchecked"
            );
        }
    }

    for (method, path, code_fields) in management_api_request_fields() {
        let key = (method.to_string(), path.to_string());
        match (code_fields, contract_fields.get(&key)) {
            (Some(cf), Some(Some(contract_f))) => {
                let mut code_set: Vec<&str> = cf.to_vec();
                let mut contract_set: Vec<&str> = contract_f.iter().map(String::as_str).collect();
                code_set.sort_unstable();
                contract_set.sort_unstable();
                assert_eq!(
                    code_set, contract_set,
                    "Request field mismatch for {method} {path}: \
                     code registry has {code_set:?} but contract has {contract_set:?}. \
                     Update both `management_api_request_fields()` and docs/api-contract.json."
                );
            }
            (None, Some(Some(_))) => panic!(
                "{method} {path}: code registry says free-form but contract has structured fields"
            ),
            (Some(_), Some(None)) => panic!(
                "{method} {path}: code registry has structured fields but contract says free-form"
            ),
            // both free-form, or route has no body in contract — skip
            (None, Some(None)) | (_, None) => {}
        }
    }
}

/// No contract route may be both `read_only:true` and use a mutating HTTP method,
/// unless it has `post_for_body_only:true`. That flag means POST only allows a
/// structured request body, and the route never writes workflow events. An
/// example is `POST /workflows/{id}/query/{query_name}`.
#[test]
fn contract_read_only_classification_is_consistent() {
    let contract = load_contract();
    let mutating_methods = ["POST", "PUT", "PATCH", "DELETE"];

    for route in contract["routes"].as_array().unwrap() {
        let method = route["method"].as_str().unwrap_or("");
        let path = route["path"].as_str().unwrap_or("");
        let read_only = route["read_only"].as_bool().unwrap_or(false);
        let post_for_body_only = route["post_for_body_only"].as_bool().unwrap_or(false);

        if mutating_methods.contains(&method) && !post_for_body_only {
            assert!(
                !read_only,
                "route {method} {path} uses a mutating HTTP method but is marked read_only:true \
                 (set post_for_body_only:true if POST is used only for body-passing)"
            );
        }
    }
}

/// The contract's `read_only` bool is a SECOND read/mutate source of truth
/// alongside `autumn_harvest::audit::CLASSIFIED_ROUTES` (the class the #776
/// read-only enforcement layer actually keys on). The
/// `contract_read_only_classification_is_consistent` test only self-checks the
/// JSON: a mutating-verb route must not be `read_only:true` unless
/// `post_for_body_only`. It never compares the JSON flag to the class table,
/// so the two can silently drift. `POST /admin/build-routing/retire` did:
/// `ReadOnly` in the class table but `read_only:false` in the contract.
///
/// This test cross-checks them directly: for every route present in BOTH
/// sources, `contract.read_only` must equal "the class is `ReadOnly` or
/// `PublicSafe`". (Routes present in only one source are covered by the other
/// contract/classification exhaustiveness tests.)
#[test]
fn contract_read_only_flag_matches_classified_routes() {
    use autumn_harvest::audit::{CLASSIFIED_ROUTES, RouteClass};

    let contract = load_contract();
    // "METHOD path" -> is-read (ReadOnly | PublicSafe).
    let class_is_read: HashMap<String, bool> = CLASSIFIED_ROUTES
        .iter()
        .map(|(template, class)| {
            (
                (*template).to_string(),
                matches!(class, RouteClass::ReadOnly | RouteClass::PublicSafe),
            )
        })
        .collect();

    let mut mismatches = Vec::new();
    for route in contract["routes"].as_array().unwrap() {
        let method = route["method"].as_str().unwrap_or("");
        let path = route["path"].as_str().unwrap_or("");
        let key = format!("{method} {path}");
        // Only routes classified in CLASSIFIED_ROUTES (the intersection).
        let Some(&is_read) = class_is_read.get(&key) else {
            continue;
        };
        let contract_read_only = route["read_only"].as_bool().unwrap_or(false);
        if contract_read_only != is_read {
            mismatches.push(format!(
                "{key}: contract read_only={contract_read_only} but CLASSIFIED_ROUTES \
                 class-is-read={is_read}"
            ));
        }
    }

    assert!(
        mismatches.is_empty(),
        "docs/api-contract.json `read_only` must match \
         autumn_harvest::audit::CLASSIFIED_ROUTES (ReadOnly/PublicSafe => read_only:true, \
         Mutating => read_only:false):\n{mismatches:#?}"
    );
}

/// Each contract route with a structured `success_response` (a `fields` array,
/// not `free_form: true`) must list its top-level response fields in
/// `management_api_response_fields()`, and vice-versa.
///
/// Update `management_api_response_fields()` AND the `success_response.fields`
/// array in docs/api-contract.json together whenever you add, remove, or rename
/// a top-level response field on any management route.
#[test]
fn contract_response_fields_match_code_registry() {
    let contract = load_contract();

    // Build (method, path) → field names from the contract's success_response.
    let mut contract_resp: HashMap<(String, String), Option<Vec<String>>> = HashMap::new();
    for route in contract["routes"].as_array().unwrap() {
        let method = route["method"].as_str().unwrap().to_string();
        let path = route["path"].as_str().unwrap().to_string();
        let sr = &route["success_response"];
        if !sr.is_object() {
            continue;
        }
        if sr["free_form"].as_bool().unwrap_or(false) {
            contract_resp.insert((method, path), None);
        } else if let Some(arr) = sr["fields"].as_array() {
            let names: Vec<String> = arr
                .iter()
                .filter_map(|f| {
                    // fields may be plain strings or {name: ...} objects
                    f.as_str()
                        .map(ToString::to_string)
                        .or_else(|| f["name"].as_str().map(ToString::to_string))
                })
                .collect();
            contract_resp.insert((method, path), Some(names));
        }
    }

    let registered_response_routes: HashSet<(String, String)> = management_api_response_fields()
        .iter()
        .map(|(method, path, _)| ((*method).to_string(), (*path).to_string()))
        .collect();
    for ((method, path), fields) in &contract_resp {
        if fields.is_some() {
            assert!(
                registered_response_routes.contains(&(method.clone(), path.clone())),
                "{method} {path}: contract has a structured success_response but \
                 management_api_response_fields() has no entry, so field drift is unchecked"
            );
        }
    }

    for (method, path, code_fields) in management_api_response_fields() {
        let key = (method.to_string(), path.to_string());
        match (code_fields, contract_resp.get(&key)) {
            (None, Some(None)) => {}
            (Some(cf), Some(Some(contract_f))) => {
                let mut code_set: Vec<&str> = cf.to_vec();
                let mut contract_set: Vec<&str> = contract_f.iter().map(String::as_str).collect();
                code_set.sort_unstable();
                contract_set.sort_unstable();
                assert_eq!(
                    code_set, contract_set,
                    "Response field mismatch for {method} {path}: \
                     code registry has {code_set:?} but contract has {contract_set:?}. \
                     Update both management_api_response_fields() and docs/api-contract.json."
                );
            }
            (None, Some(Some(_))) => panic!(
                "{method} {path}: code registry says free-form but contract has structured fields"
            ),
            (Some(_), Some(None)) => panic!(
                "{method} {path}: code registry has structured fields but contract says free-form"
            ),
            (_, None) => panic!(
                "{method} {path}: in code response registry but missing from contract \
                 success_response (add 'fields' or 'free_form: true' to the route)"
            ),
        }
    }
}

#[test]
fn schedule_backfill_response_documents_paused_schedule_warning() {
    let contract = load_contract();
    let route = contract["routes"]
        .as_array()
        .expect("contract.routes must be a JSON array")
        .iter()
        .find(|route| {
            route["method"].as_str() == Some("POST")
                && route["path"].as_str() == Some("/admin/schedules/{id}/backfill")
        })
        .expect("POST /admin/schedules/{id}/backfill must be documented");

    let contract_fields: HashSet<&str> = route["success_response"]["fields"]
        .as_array()
        .expect("schedule backfill success_response must list structured fields")
        .iter()
        .filter_map(|field| field["name"].as_str())
        .collect();
    assert!(
        contract_fields.contains("paused_schedule_warning"),
        "schedule backfill contract must document the optional warning emitted \
         when include_paused=true backfills a paused DAG schedule"
    );

    let registry_fields = management_api_response_fields()
        .iter()
        .find(|(method, path, _)| *method == "POST" && *path == "/admin/schedules/{id}/backfill")
        .and_then(|(_, _, fields)| *fields)
        .expect("schedule backfill must have structured response registry fields");
    assert!(
        registry_fields.contains(&"paused_schedule_warning"),
        "schedule backfill response registry must include paused_schedule_warning"
    );
}

#[test]
fn schedule_list_preserves_array_response_classification() {
    let contract = load_contract();
    let route = contract["routes"]
        .as_array()
        .expect("contract.routes must be a JSON array")
        .iter()
        .find(|route| {
            route["method"].as_str() == Some("GET")
                && route["path"].as_str() == Some("/admin/schedules")
        })
        .expect("GET /admin/schedules must be documented");

    assert!(
        route["success_response"]["free_form"]
            .as_bool()
            .unwrap_or(false),
        "GET /admin/schedules returns a JSON array, so its top-level \
         success_response must stay free_form/array instead of object fields"
    );

    let registry_fields = management_api_response_fields()
        .iter()
        .find(|(method, path, _)| *method == "GET" && *path == "/admin/schedules")
        .map(|(_, _, fields)| *fields)
        .expect("GET /admin/schedules must stay in the response registry");

    assert!(
        registry_fields.is_none(),
        "GET /admin/schedules returns Json<Vec<ScheduleEntry>>, so the response \
         registry must preserve array/free-form classification"
    );
}

/// Every contract route must document an `idempotency` field so embedders
/// know which operations are safe to retry.
#[test]
fn contract_mutating_routes_have_idempotency_field() {
    let contract = load_contract();
    let mutating_methods = ["POST", "PUT", "PATCH", "DELETE"];

    for route in contract["routes"].as_array().unwrap() {
        let method = route["method"].as_str().unwrap_or("");
        let path = route["path"].as_str().unwrap_or("");
        if !mutating_methods.contains(&method) {
            continue;
        }
        assert!(
            route["idempotency"].is_string(),
            "mutating route {method} {path}: missing required 'idempotency' string field \
             (state whether the operation is idempotent and under what conditions)"
        );
    }
}

/// Every route in the contract must have a `params` array (may be empty).
#[test]
fn contract_routes_have_params_array() {
    let contract = load_contract();
    for route in contract["routes"].as_array().unwrap() {
        let method = route["method"].as_str().unwrap_or("?");
        let path = route["path"].as_str().unwrap_or("?");
        assert!(
            route["params"].is_array(),
            "route {method} {path}: missing 'params' array (use [] when the route has no parameters)"
        );
    }
}

/// Every parameter must declare `in` and `required` (issue #694).
///
/// The `OpenAPI` transform needs both on every parameter: `in` places the
/// parameter, and `required` is what a generated client enforces. The
/// transform rejects a parameter that omits either, so this test names the
/// offending route rather than letting the spec build fail.
#[test]
fn contract_params_declare_location_and_required() {
    let contract = load_contract();
    let mut offenders = Vec::new();
    for route in contract["routes"].as_array().unwrap() {
        let method = route["method"].as_str().unwrap_or("?");
        let path = route["path"].as_str().unwrap_or("?");
        for param in route["params"].as_array().into_iter().flatten() {
            let name = param["name"].as_str().unwrap_or("?");
            if !param["in"].is_string() || !param["required"].is_boolean() {
                offenders.push(format!("{method} {path}: parameter {name}"));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "every contract parameter needs a string `in` and a boolean `required`:\n{offenders:#?}"
    );
}

/// Every `{placeholder}` in a path must be a declared path parameter
/// (issue #694). No path parameter may name a segment the path omits.
///
/// A generated client builds its URL from the declared path parameters. An
/// undeclared placeholder therefore produces a client that cannot address the
/// route at all.
#[test]
fn contract_declares_every_path_parameter() {
    let contract = load_contract();
    let mut offenders = Vec::new();
    for route in contract["routes"].as_array().unwrap() {
        let method = route["method"].as_str().unwrap_or("?");
        let path = route["path"].as_str().unwrap_or("?");
        let template: HashSet<&str> = path
            .split('/')
            .filter_map(|segment| segment.strip_prefix('{')?.strip_suffix('}'))
            .collect();
        let declared: HashSet<&str> = route["params"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|param| param["in"] == "path")
            .filter_map(|param| param["name"].as_str())
            .collect();
        if template != declared {
            offenders.push(format!(
                "{method} {path}: template {template:?} but declared {declared:?}"
            ));
        }
    }
    assert!(
        offenders.is_empty(),
        "path templates and declared path parameters must agree:\n{offenders:#?}"
    );
}

/// Every route `harvest_api_router` registers must be in `management_api_routes`.
///
/// The other guards compare the canonical list against the contract, the class
/// table and the audit manifests. None of them reads the router. A route left
/// off the list was therefore invisible to all of them, and to the published
/// document. This one reads the router source. It found `PATCH /tasks/{id}`,
/// mounted and audited but absent from the list and the contract.
#[test]
fn every_registered_route_is_in_the_canonical_list() {
    let api_source = api_source();

    let canonical: HashSet<(String, String)> = management_api_routes()
        .iter()
        .map(|(method, path)| ((*method).to_owned(), (*path).to_owned()))
        .collect();

    let mut unlisted: Vec<String> = router_handlers(&api_source)
        .into_iter()
        .filter(|(method, path, _)| !canonical.contains(&(method.clone(), path.clone())))
        .map(|(method, path, handler)| format!("{method} {path} ({handler})"))
        .collect();
    unlisted.sort();
    unlisted.dedup();

    assert!(
        unlisted.is_empty(),
        "routes registered in harvest_api_router but missing from \
         management_api_routes():\n{unlisted:#?}"
    );
}

/// A handler that extracts `Json<T>` must have `request_body.required: true`.
///
/// Axum's `Json` extractor rejects a request with no body, so a client that
/// honours `required: false` is rejected before the handler runs. The reverse
/// direction is not checked. A handler taking `Bytes`, `Option<Json<T>>` or
/// `Result<Json<T>, _>` decides for itself, and several do require a body.
#[test]
fn contract_marks_a_mandatory_json_body_required() {
    let api_source = api_source();

    let contract = load_contract();
    let bodies: HashMap<(String, String), Option<bool>> = contract["routes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|route| {
            (
                (
                    route["method"].as_str().unwrap_or_default().to_owned(),
                    route["path"].as_str().unwrap_or_default().to_owned(),
                ),
                route["request_body"]["required"].as_bool(),
            )
        })
        .collect();

    let mut offenders = Vec::new();
    for (method, path, handler) in router_handlers(&api_source) {
        let Some(params) = handler_parameters(&api_source, &handler) else {
            continue;
        };
        let extracts_json = params.contains("Json(")
            && !params.contains("Option<Json<")
            && !params.contains("Result<Json<");
        if !extracts_json {
            continue;
        }
        if bodies.get(&(method.clone(), path.clone())) != Some(&Some(true)) {
            offenders.push(format!("{method} {path} ({handler})"));
        }
    }

    assert!(
        offenders.is_empty(),
        "these handlers extract `Json<T>`, so their contract entry needs \
         `request_body.required: true`:\n{offenders:#?}"
    );
}

/// Every `(METHOD, path, handler)` registered in `harvest_api_router`.
/// Every file of the `api` module, joined in path order.
///
/// The router and its handlers live in separate files of `src/api/`. A guard
/// must read all of them, so a handler that moves to a new file stays in scope.
fn api_source() -> String {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/api");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .expect("read the api module directory")
        .map(|entry| entry.expect("read an api directory entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "rs"))
        .collect();
    files.sort();
    files
        .iter()
        .map(|path| std::fs::read_to_string(path).expect("read an api source file"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn router_handlers(source: &str) -> Vec<(String, String, String)> {
    let start = source
        .find("pub fn harvest_api_router(")
        .expect("harvest_api_router must exist");
    // Stop at the next item, so a `.route(` call in a later function or test
    // is never mistaken for a mounted route.
    let end = source[start..]
        .find("\n}\n")
        .map_or(source.len(), |at| start + at);
    let body = &source[start..end];
    let mut out = Vec::new();
    let mut rest = body;
    while let Some(at) = rest.find(".route(") {
        let args = balanced(&rest[at + ".route(".len() - 1..]);
        if let Some(path) = args.split('"').nth(1) {
            for verb in ["get(", "post(", "put(", "patch(", "delete("] {
                let mut from = args;
                while let Some(at) = from.find(verb) {
                    let tail = &from[at + verb.len()..];
                    let handler: String = tail
                        .trim_start()
                        .chars()
                        .take_while(|c| c.is_alphanumeric() || *c == '_')
                        .collect();
                    if !handler.is_empty() {
                        out.push((
                            verb.trim_end_matches('(').to_uppercase(),
                            path.to_owned(),
                            handler,
                        ));
                    }
                    from = &from[at + verb.len()..];
                }
            }
        }
        rest = &rest[at + ".route(".len()..];
    }
    assert!(
        out.len() > 100,
        "the router parser found only {} routes; it has drifted from the source",
        out.len()
    );
    out
}

/// The parameter list of `async fn <name>(..)`, or `None` when it is elsewhere.
fn handler_parameters(source: &str, name: &str) -> Option<String> {
    let at = source.find(&format!("async fn {name}("))?;
    let open = source[at..].find('(')? + at;
    Some(balanced(&source[open..]).to_owned())
}

/// The balanced `(..)` group starting at the first character.
fn balanced(text: &str) -> &str {
    let mut depth = 0usize;
    for (index, c) in text.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return &text[..=index];
                }
            }
            _ => {}
        }
    }
    text
}

// ── Read-only operator role (issue #776) ──────────────────────────────────────

/// AC4 coverage sweep: EVERY route registered in `management_api_routes()` (the
/// authoritative mounted-route inventory) must resolve to a `RouteClass` entry
/// in `autumn_harvest::audit::CLASSIFIED_ROUTES`. The read-only enforcement
/// layer keys on that table. It treats a mounted route with no class entry as a
/// mutation (fail closed). This test makes that gap a hard failure, so the
/// read-only tier's grant surface stays complete.
///
/// `audit.rs`'s own exhaustiveness guards only cross-check `CLASSIFIED_ROUTES`
/// against `ALL_MUTATION_ROUTES`, never against the live router — which is
/// exactly how routes drifted unclassified before #776.
#[test]
fn every_management_route_is_classified() {
    use autumn_harvest::audit::CLASSIFIED_ROUTES;
    use std::collections::HashSet;

    let classified: HashSet<&str> = CLASSIFIED_ROUTES.iter().map(|(r, _)| *r).collect();
    let mut unclassified: Vec<String> = Vec::new();
    for (method, path) in management_api_routes() {
        let key = format!("{method} {path}");
        if !classified.contains(key.as_str()) {
            unclassified.push(key);
        }
    }
    assert!(
        unclassified.is_empty(),
        "management_api_routes() entries with no CLASSIFIED_ROUTES entry \
         (read-only enforcement source of truth, issue #776 AC4):\n{unclassified:#?}"
    );
}

/// Pin the specific mutation routes this diff classifies as `RouteClass::Mutating`
/// (privilege-escalation guard, issue #776). A wrong `Mutating`→`ReadOnly` entry
/// here would let a read-only principal force-open a circuit / create a calendar
/// / retry a DAG / start-via-update. Mirrors the `business_id_routes_are_classified`
/// per-route pinning style: the general guards only cross-check the two lists.
#[test]
fn readonly_role_new_mutations_are_classified_mutating() {
    use autumn_harvest::audit::{CLASSIFIED_ROUTES, RouteClass};

    for route in [
        "POST /workflows/{workflow_name}/update-with-start",
        "POST /dags/{dag_name}/runs/{run_exec_id}/retry",
        "POST /admin/circuits/{activity_name}/force-open",
        "POST /admin/circuits/{activity_name}/force-close",
        "POST /admin/completion-triggers",
        "POST /calendars",
        "PUT /calendars/{name}",
        "DELETE /calendars/{name}",
    ] {
        assert!(
            CLASSIFIED_ROUTES
                .iter()
                .any(|(r, c)| *r == route && *c == RouteClass::Mutating),
            "{route} must be classified RouteClass::Mutating (issue #776) — a \
             read-only principal must never reach it"
        );
    }
}

/// Pin the read routes newly classified for the read-only tier. Each must be
/// `RouteClass::ReadOnly` so a read-only principal reaches it (AC1). The three
/// router-only routes (`/handlers`, the two by-id missing-id stubs) must be in
/// `management_api_routes()` and the contract. Then the sweep above and
/// `management_routes_match_contract` cover them.
#[test]
fn readonly_role_new_reads_are_classified_read_only() {
    use autumn_harvest::audit::{CLASSIFIED_ROUTES, RouteClass};

    for route in [
        "GET /batches/pending",
        "GET /workflows/registered",
        "GET /workflows/registered/{name}/schema",
        "GET /workflows/types/{workflow_name}/handlers",
        "GET /workflows/by-id/{workflow_name}",
        "POST /workflows/by-id/{workflow_name}",
        "GET /dead-letters/aggregate",
        "GET /admin/circuits",
        "GET /admin/circuits/{activity_name}",
        "GET /admin/queues/scaling",
        "GET /admin/metrics",
        "GET /admin/completion-triggers",
        "GET /admin/schedules/{id}",
        "GET /admin/schedules/{id}/runs",
        "GET /admin/schedules/decisions",
        "GET /admin/schedules/{id}/decisions",
        "GET /admin/schedules/{id}/preview",
        "POST /admin/schedules/preview",
        "GET /calendars",
        "GET /calendars/{name}",
        "GET /workers/{worker_id}/pinned",
        "GET /admin/queues/{queue_name}/eligibility",
        "GET /admin/tasks/{id}/eligibility",
    ] {
        assert!(
            CLASSIFIED_ROUTES
                .iter()
                .any(|(r, c)| *r == route && *c == RouteClass::ReadOnly),
            "{route} must be classified RouteClass::ReadOnly (issue #776 AC1)"
        );
    }

    // The three router-only routes must be registered so the AC4 sweep and the
    // management_routes_match_contract test cover them.
    for (method, path) in [
        ("GET", "/workflows/types/{workflow_name}/handlers"),
        ("GET", "/workflows/by-id/{workflow_name}"),
        ("POST", "/workflows/by-id/{workflow_name}"),
    ] {
        assert!(
            management_api_routes()
                .iter()
                .any(|(m, p)| *m == method && *p == path),
            "{method} {path} must be registered in management_api_routes() (issue #776)"
        );
    }
}

/// The three queue pause/resume routes (issue #619) must be registered in the
/// management route list AND correctly classified in
/// `autumn_harvest::audit::CLASSIFIED_ROUTES`. The two mutating routes map to
/// their audit operations. The read-only list route maps to `None` and is in
/// `EXCLUDED_ROUTES`.
///
/// Mirrors `fail_now_route_is_classified_and_audited`. The exhaustiveness
/// tests in `audit.rs` only cross-check its lists against each other. A route
/// dropped from BOTH stays green there, so this pins them against the live
/// router.
#[test]
fn queue_pause_routes_are_classified_and_audited() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, EXCLUDED_ROUTES, OP_QUEUE_PAUSE, OP_QUEUE_RESUME,
        RouteClass,
    };

    for (route, op) in [
        ("POST /admin/queues/{queue_name}/pause", OP_QUEUE_PAUSE),
        ("POST /admin/queues/{queue_name}/resume", OP_QUEUE_RESUME),
    ] {
        assert!(
            management_api_routes()
                .iter()
                .any(|(m, p)| format!("{m} {p}") == route),
            "{route} must be registered in management_api_routes()"
        );
        assert!(
            CLASSIFIED_ROUTES
                .iter()
                .any(|(r, class)| *r == route && *class == RouteClass::Mutating),
            "{route} must be classified Mutating in autumn_harvest::audit::CLASSIFIED_ROUTES"
        );
        assert!(
            ALL_MUTATION_ROUTES
                .iter()
                .any(|(r, mapped)| *r == route && *mapped == Some(op)),
            "{route} must be mapped to {op} in ALL_MUTATION_ROUTES"
        );
    }

    let read_route = "GET /admin/queues/paused";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == read_route),
        "{read_route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == read_route && matches!(class, RouteClass::ReadOnly)),
        "{read_route} must be classified ReadOnly in CLASSIFIED_ROUTES"
    );
    assert!(
        ALL_MUTATION_ROUTES
            .iter()
            .any(|(r, op)| *r == read_route && op.is_none()),
        "{read_route} must appear in ALL_MUTATION_ROUTES with no audit operation (None)"
    );
    assert!(
        EXCLUDED_ROUTES.contains(&read_route),
        "{read_route} is read-only and must be listed in EXCLUDED_ROUTES"
    );
}

/// The three fairness key weight routes (issue #1976) must be registered and
/// classified. The two writes map to their audit operations. The read maps to
/// `None` and is in `EXCLUDED_ROUTES`.
#[test]
fn fairness_weight_routes_are_classified_and_audited() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, EXCLUDED_ROUTES, OP_FAIRNESS_WEIGHT_CLEAR,
        OP_FAIRNESS_WEIGHT_SET, RouteClass,
    };

    for (route, op) in [
        (
            "POST /admin/queues/{queue_name}/fairness/{fairness_key}",
            OP_FAIRNESS_WEIGHT_SET,
        ),
        (
            "DELETE /admin/queues/{queue_name}/fairness/{fairness_key}",
            OP_FAIRNESS_WEIGHT_CLEAR,
        ),
    ] {
        assert!(
            management_api_routes()
                .iter()
                .any(|(m, p)| format!("{m} {p}") == route),
            "{route} must be registered in management_api_routes()"
        );
        assert!(
            CLASSIFIED_ROUTES
                .iter()
                .any(|(r, class)| *r == route && *class == RouteClass::Mutating),
            "{route} must be classified Mutating in CLASSIFIED_ROUTES"
        );
        assert!(
            ALL_MUTATION_ROUTES
                .iter()
                .any(|(r, mapped)| *r == route && *mapped == Some(op)),
            "{route} must be mapped to {op} in ALL_MUTATION_ROUTES"
        );
    }

    let read_route = "GET /admin/queues/{queue_name}/fairness";
    assert!(
        management_api_routes()
            .iter()
            .any(|(m, p)| format!("{m} {p}") == read_route),
        "{read_route} must be registered in management_api_routes()"
    );
    assert!(
        CLASSIFIED_ROUTES
            .iter()
            .any(|(r, class)| *r == read_route && matches!(class, RouteClass::ReadOnly)),
        "{read_route} must be classified ReadOnly in CLASSIFIED_ROUTES"
    );
    assert!(
        ALL_MUTATION_ROUTES
            .iter()
            .any(|(r, op)| *r == read_route && op.is_none()),
        "{read_route} must appear in ALL_MUTATION_ROUTES with no audit operation"
    );
    assert!(
        EXCLUDED_ROUTES.contains(&read_route),
        "{read_route} is read-only and must be listed in EXCLUDED_ROUTES"
    );
}

/// The four per-activity-type pause/resume routes (issue #807) must be
/// registered in the management route list AND correctly classified in
/// `autumn_harvest::audit::CLASSIFIED_ROUTES`. The two mutating routes map to
/// their audit operations. The two read routes map to `None` and are in
/// `EXCLUDED_ROUTES`.
///
/// Mirrors `queue_pause_routes_are_classified_and_audited`, for the same reason.
/// The exhaustiveness tests in `audit.rs` only cross-check its lists against
/// each OTHER. A route dropped from BOTH stays green there, so this pins them
/// against the live router.
///
/// The classification is load-bearing beyond the audit trail. The read-only
/// operator role (issue #776) denies exactly the routes classified `Mutating`.
/// A pause route that silently lost its class would be reachable by a
/// read-only principal. That hands a fleet-wide dispatch kill switch to a
/// triage account.
#[test]
fn activity_pause_routes_are_classified_and_audited() {
    use autumn_harvest::audit::{
        ALL_MUTATION_ROUTES, CLASSIFIED_ROUTES, EXCLUDED_ROUTES, OP_ACTIVITY_PAUSE,
        OP_ACTIVITY_RESUME, RouteClass,
    };

    for (route, op) in [
        ("POST /activities/{activity_name}/pause", OP_ACTIVITY_PAUSE),
        (
            "POST /activities/{activity_name}/resume",
            OP_ACTIVITY_RESUME,
        ),
    ] {
        assert!(
            management_api_routes()
                .iter()
                .any(|(m, p)| format!("{m} {p}") == route),
            "{route} must be registered in management_api_routes()"
        );
        assert!(
            CLASSIFIED_ROUTES
                .iter()
                .any(|(r, class)| *r == route && *class == RouteClass::Mutating),
            "{route} must be classified Mutating in autumn_harvest::audit::CLASSIFIED_ROUTES"
        );
        assert!(
            ALL_MUTATION_ROUTES
                .iter()
                .any(|(r, mapped)| *r == route && *mapped == Some(op)),
            "{route} must be mapped to {op} in ALL_MUTATION_ROUTES"
        );
    }

    for read_route in ["GET /activities", "GET /activities/{activity_name}"] {
        assert!(
            management_api_routes()
                .iter()
                .any(|(m, p)| format!("{m} {p}") == read_route),
            "{read_route} must be registered in management_api_routes()"
        );
        assert!(
            CLASSIFIED_ROUTES
                .iter()
                .any(|(r, class)| *r == read_route && matches!(class, RouteClass::ReadOnly)),
            "{read_route} must be classified ReadOnly in CLASSIFIED_ROUTES"
        );
        assert!(
            ALL_MUTATION_ROUTES
                .iter()
                .any(|(r, op)| *r == read_route && op.is_none()),
            "{read_route} must appear in ALL_MUTATION_ROUTES with no audit operation (None)"
        );
        assert!(
            EXCLUDED_ROUTES.contains(&read_route),
            "{read_route} is read-only and must be listed in EXCLUDED_ROUTES"
        );
    }
}
