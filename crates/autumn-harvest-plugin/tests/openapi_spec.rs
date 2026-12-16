// OpenAPI and JSON-schema recur throughout this file and are legitimate
// acronyms. Silence clippy::doc_markdown here rather than wrapping every
// mention in backticks, matching `autumn_web::openapi`.
#![allow(clippy::doc_markdown)]

//! OpenAPI 3.1 contract tests for the management API (issue #694).
//!
//! The served document, the checked-in `docs/openapi.json` artifact and the
//! live router all derive from one source: `docs/api-contract.json`. These
//! tests pin that chain end to end, so a route can never appear in the router
//! without appearing in the published spec.
//!
//! No database is required. The document is a pure transform of the contract,
//! and the served endpoint reads no state. The router therefore runs against
//! `AppState::for_test()` through `tower`, as `effective_config_http_tests` does.

use std::collections::{BTreeSet, HashMap, HashSet};

use autumn_harvest_plugin::api::{HarvestApiState, harvest_api_router};
use autumn_harvest_plugin::management_api_routes;
use autumn_harvest_plugin::openapi::{openapi_document, openapi_json};
use autumn_web::reexports::axum::Router;
use autumn_web::reexports::axum::body::Body;
use autumn_web::reexports::axum::routing::get;
use autumn_web::reexports::http::{Method, Request, StatusCode};
use serde_json::Value;
use tower::ServiceExt;

/// The pretty-printed copy, resolved from this crate rather than the caller
/// working directory. The compact copy is compiled into the crate.
const PRETTY_ARTIFACT_PATH: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/openapi.json");

/// The contract the document is derived from, read for cross-checks.
const API_CONTRACT_JSON: &str = include_str!("../../../docs/api-contract.json");

/// HTTP methods the document may carry, lower-cased as OpenAPI spells them.
const OPERATION_KEYS: &[&str] = &["get", "put", "post", "delete", "patch"];

fn document() -> &'static Value {
    openapi_document()
}

/// Every `(method, path)` pair present in the document, method upper-cased.
fn document_operations(doc: &Value) -> BTreeSet<(String, String)> {
    let mut found = BTreeSet::new();
    let paths = doc["paths"].as_object().expect("paths must be an object");
    for (path, item) in paths {
        let item = item.as_object().expect("path item must be an object");
        for (key, _) in item {
            assert!(
                OPERATION_KEYS.contains(&key.as_str()),
                "path {path}: unexpected path-item key {key}"
            );
            found.insert((key.to_uppercase(), path.clone()));
        }
    }
    found
}

fn router_routes() -> BTreeSet<(String, String)> {
    management_api_routes()
        .iter()
        .map(|(method, path)| ((*method).to_owned(), (*path).to_owned()))
        .collect()
}

/// AC3: every mounted route is an operation, and the document invents none.
#[test]
fn document_covers_every_management_route_exactly() {
    let doc = document();
    let documented = document_operations(doc);
    let mounted = router_routes();

    let missing: Vec<_> = mounted.difference(&documented).collect();
    let extra: Vec<_> = documented.difference(&mounted).collect();

    assert!(
        missing.is_empty(),
        "routes in management_api_routes() with no operation in the OpenAPI document:\n{missing:#?}"
    );
    assert!(
        extra.is_empty(),
        "operations in the OpenAPI document that no mounted route serves:\n{extra:#?}"
    );
}

/// AC4: every operation declares its parameters with an explicit `required`
/// flag, and every path template placeholder is declared as a path parameter.
#[test]
fn every_operation_declares_its_parameters() {
    let doc = document();
    let paths = doc["paths"].as_object().unwrap();
    for (path, item) in paths {
        let template_params: HashSet<String> = path
            .split('/')
            .filter_map(|segment| {
                segment
                    .strip_prefix('{')
                    .and_then(|s| s.strip_suffix('}'))
                    .map(ToOwned::to_owned)
            })
            .collect();

        for (method, operation) in item.as_object().unwrap() {
            let declared: Vec<&Value> = operation["parameters"]
                .as_array()
                .map(|a| a.iter().collect())
                .unwrap_or_default();
            let mut declared_path = HashSet::new();
            for param in &declared {
                let name = param["name"].as_str().expect("parameter needs a name");
                let location = param["in"].as_str().expect("parameter needs `in`");
                assert!(
                    matches!(location, "path" | "query" | "header"),
                    "{method} {path}: parameter {name} has unsupported location {location}"
                );
                assert!(
                    param["required"].is_boolean(),
                    "{method} {path}: parameter {name} has no boolean `required` flag"
                );
                assert!(
                    param["schema"].is_object(),
                    "{method} {path}: parameter {name} has no schema"
                );
                if location == "path" {
                    assert_eq!(
                        param["required"],
                        Value::Bool(true),
                        "{method} {path}: path parameter {name} must be required"
                    );
                    declared_path.insert(name.to_owned());
                }
            }
            assert_eq!(
                declared_path, template_params,
                "{method} {path}: declared path parameters must match the path template"
            );
        }
    }
}

/// AC4: every operation declares at least one response, and that response
/// carries a JSON schema unless it is a bodiless status.
#[test]
fn every_operation_declares_a_response_with_a_schema() {
    let doc = document();
    let contract: Value = serde_json::from_str(API_CONTRACT_JSON).expect("contract must parse");
    // The success status of each route. The check then lands on the response
    // that carries the body, not on whichever response happens to have one.
    let success: HashMap<(String, String), u64> = contract["routes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|route| {
            (
                (
                    route["method"].as_str().unwrap().to_lowercase(),
                    route["path"].as_str().unwrap().to_owned(),
                ),
                route["success_response"]["status"].as_u64().unwrap(),
            )
        })
        .collect();

    for (path, item) in doc["paths"].as_object().unwrap() {
        for (method, operation) in item.as_object().unwrap() {
            let responses = operation["responses"]
                .as_object()
                .unwrap_or_else(|| panic!("{method} {path}: no responses object"));
            assert!(
                !responses.is_empty(),
                "{method} {path}: responses object is empty"
            );
            let mut schemas = 0;
            for (status, response) in responses {
                assert!(
                    status.parse::<u16>().is_ok(),
                    "{method} {path}: response key {status} is not an HTTP status"
                );
                assert!(
                    response["description"].is_string(),
                    "{method} {path}: response {status} has no description"
                );
                if let Some(content) = response["content"].as_object() {
                    for media in content.values() {
                        assert!(
                            media["schema"].is_object(),
                            "{method} {path}: response {status} content has no schema"
                        );
                    }
                    schemas += 1;
                }
            }
            let success_status = success[&(method.clone(), path.clone())];
            let success_response = &responses[&success_status.to_string()];
            if success_status == 204 {
                assert!(
                    success_response["content"].is_null(),
                    "{method} {path}: a 204 carries no body"
                );
            } else {
                assert!(
                    success_response["content"].is_object(),
                    "{method} {path}: the {success_status} response declares no body schema"
                );
                assert!(
                    schemas > 0,
                    "{method} {path}: no response declares a schema"
                );
            }
        }
    }
}

/// AC4: a mutating route publishes a request-body schema whenever the contract
/// documents a body.
///
/// A route with `free_form: false` and an empty `fields` list documents a route
/// that takes no body, such as a `DELETE`. Publishing an empty body schema for
/// one of those would tell a generated client to send `{}`, which is wrong.
#[test]
fn mutating_operations_publish_a_request_body_schema() {
    let doc = document();
    let contract: Value = serde_json::from_str(API_CONTRACT_JSON).expect("contract must parse");
    let mut offenders = Vec::new();

    for route in contract["routes"].as_array().unwrap() {
        let method = route["method"].as_str().unwrap();
        let path = route["path"].as_str().unwrap();
        let body = &route["request_body"];
        let free_form = body["free_form"].as_bool().unwrap_or(false);
        let has_fields = body["fields"]
            .as_array()
            .is_some_and(|fields| !fields.is_empty());
        let documents_a_body = free_form || has_fields;

        let operation = &doc["paths"][path][method.to_lowercase()];
        let published = operation.get("requestBody");
        match (documents_a_body, published) {
            (true, Some(published)) => {
                assert!(
                    published["content"]["application/json"]["schema"].is_object(),
                    "{method} {path}: request body has no JSON schema"
                );
                assert!(
                    published["required"].is_boolean(),
                    "{method} {path}: request body has no boolean `required` flag"
                );
            }
            (true, None) => {
                offenders.push(format!("{method} {path}: body documented, none published"));
            }
            (false, Some(_)) => {
                offenders.push(format!(
                    "{method} {path}: no body documented, one published"
                ));
            }
            (false, None) => {}
        }
    }

    assert!(
        offenders.is_empty(),
        "request bodies must follow the contract:\n{offenders:#?}"
    );
}

/// AC5: the read-only classification survives the transform, on every
/// operation, and agrees with the engine's own route classification.
#[test]
fn read_only_classification_is_published() {
    use autumn_harvest::audit::{CLASSIFIED_ROUTES, RouteClass};

    let class_is_read: HashMap<&str, bool> = CLASSIFIED_ROUTES
        .iter()
        .map(|(template, class)| {
            (
                *template,
                matches!(class, RouteClass::ReadOnly | RouteClass::PublicSafe),
            )
        })
        .collect();
    let class_name: HashMap<&str, &str> = CLASSIFIED_ROUTES
        .iter()
        .map(|(template, class)| {
            (
                *template,
                match class {
                    RouteClass::PublicSafe => "public_safe",
                    RouteClass::ReadOnly => "read_only",
                    RouteClass::Mutating => "mutating",
                },
            )
        })
        .collect();

    let doc = document();
    let mut mismatches = Vec::new();
    for (path, item) in doc["paths"].as_object().unwrap() {
        for (method, operation) in item.as_object().unwrap() {
            let read_only = operation["x-harvest-read-only"]
                .as_bool()
                .unwrap_or_else(|| panic!("{method} {path}: no x-harvest-read-only extension"));
            assert!(
                operation["tags"].as_array().is_some_and(|t| !t.is_empty()),
                "{method} {path}: operation carries no tag"
            );
            let key = format!("{} {path}", method.to_uppercase());
            if let Some(&is_read) = class_is_read.get(key.as_str())
                && is_read != read_only
            {
                mismatches.push(format!(
                    "{key}: document read-only={read_only}, CLASSIFIED_ROUTES read={is_read}"
                ));
            }
            let published_class = operation["x-harvest-route-class"].as_str().unwrap_or("");
            let expected = class_name.get(key.as_str()).copied().unwrap_or("unknown");
            if published_class != expected {
                mismatches.push(format!(
                    "{key}: document class={published_class}, CLASSIFIED_ROUTES class={expected}"
                ));
            }
            // A PublicSafe route needs no credential, and only an
            // operation-level empty list can say that (issue #174).
            let waives_auth = operation["security"].as_array().is_some_and(Vec::is_empty);
            if (expected == "public_safe") != waives_auth {
                mismatches.push(format!(
                    "{key}: class={expected} but security waiver={waives_auth}"
                ));
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "x-harvest-read-only must match autumn_harvest::audit::CLASSIFIED_ROUTES:\n{mismatches:#?}"
    );
}

/// Pin the classification of four routes by hand.
///
/// The sweep above compares the document against `CLASSIFIED_ROUTES`, which is
/// also what the transform reads. These entries are written out, so a wrong entry
/// in that table shows up as a failure here rather than as agreement.
#[test]
fn known_routes_carry_their_expected_class() {
    let doc = document();
    for (method, path, class, waives_auth) in [
        ("get", "/openapi.json", "public_safe", true),
        ("get", "/health", "public_safe", true),
        ("get", "/health/live", "public_safe", true),
        ("get", "/health/ready", "public_safe", true),
        ("get", "/workflows", "read_only", false),
        ("post", "/workflows/{id}/cancel", "mutating", false),
    ] {
        let operation = &doc["paths"][path][method];
        assert_eq!(
            operation["x-harvest-route-class"], class,
            "{method} {path} must be classified {class}"
        );
        assert_eq!(
            operation["security"].as_array().is_some_and(Vec::is_empty),
            waives_auth,
            "{method} {path}: unexpected security waiver"
        );
        assert_eq!(
            operation["x-harvest-read-only"],
            Value::Bool(class != "mutating"),
            "{method} {path}: read-only flag disagrees with the class"
        );
    }
}

/// Issue #1457: resume, triage, and legal-hold never reject a paused
/// execution. Their handlers do not check pause state. A 409 stays declared
/// on these routes, reserved for a future conflict. Its text must never
/// claim a conflict that cannot happen.
#[test]
fn resume_triage_and_legal_hold_do_not_document_a_pause_conflict() {
    let contract: Value = serde_json::from_str(API_CONTRACT_JSON).expect("contract must parse");
    let routes = contract["routes"].as_array().unwrap();

    for (method, path) in [
        ("POST", "/workflows/{id}/resume"),
        ("PATCH", "/workflows/{id}/triage"),
        ("POST", "/workflows/{id}/legal-hold"),
        ("POST", "/workflows/{id}/legal-hold/release"),
    ] {
        let route = routes
            .iter()
            .find(|route| route["method"] == method && route["path"] == path)
            .unwrap_or_else(|| panic!("{method} {path} is missing from the contract"));
        let responses = route["error_responses"].as_array().unwrap();
        let pause_wording = responses.iter().find(|entry| {
            entry["status"] == 409
                && entry["description"]
                    .as_str()
                    .is_some_and(|text| text.to_lowercase().contains("paus"))
        });
        assert!(
            pause_wording.is_none(),
            "{method} {path} documents a 409 that mentions pause state, but the \
             handler never checks pause state: {pause_wording:?}"
        );

        let reserved = responses
            .iter()
            .find(|entry| entry["status"] == 409)
            .unwrap_or_else(|| {
                panic!(
                    "{method} {path} must still declare a 409 (issue #1457): \
                     `cargo xtask audit openapi-response-coverage` requires it, since \
                     the handler routes through the generic conflict_from helper"
                )
            });
        assert_eq!(
            reserved["description"],
            "Reserved for a future state conflict (issue #1457). No path in the \
             current handler returns this status.",
            "{method} {path}: the reserved 409 description drifted"
        );
    }
}

/// A documented response header reaches the document, so a generated client
/// can read it. The by-id family resolves a business id, and returns that
/// resolution in `X-Harvest-Execution-Id`.
#[test]
fn documented_response_headers_are_published() {
    let doc = document();
    let by_id = &doc["paths"]["/workflows/by-id/{workflow_name}/{workflow_id}"]["get"];
    assert_eq!(
        by_id["responses"]["200"]["headers"]["X-Harvest-Execution-Id"]["schema"]["type"], "string",
        "the resolved execution id must be readable from the response"
    );

    let result = &doc["paths"]["/workflows/{id}/result"]["get"];
    assert!(
        result["responses"]["204"].is_object(),
        "the 204 a still-running execution returns must be declared"
    );
    assert_eq!(
        result["responses"]["204"]["headers"]["Retry-After"]["schema"]["type"],
        "integer"
    );
    assert!(
        result["responses"]["204"]["content"].is_null(),
        "a 204 carries no body"
    );
}

/// A route that answers in more than one representation declares both.
///
/// `GET /admin/queues/scaling` returns Prometheus text for `format=prometheus`
/// and JSON otherwise, and `GET /admin/metrics` is Prometheus text only. A
/// generated client that assumed JSON would fail to decode either.
#[test]
fn multi_format_responses_declare_every_media_type() {
    const PROMETHEUS: &str = "text/plain; version=0.0.4; charset=utf-8";

    let doc = document();

    let metrics = &doc["paths"]["/admin/metrics"]["get"]["responses"]["200"]["content"];
    assert!(metrics[PROMETHEUS].is_object(), "{metrics}");
    assert!(
        metrics["application/json"].is_null(),
        "the metrics scrape is never JSON"
    );

    let scaling = &doc["paths"]["/admin/queues/scaling"]["get"]["responses"]["200"]["content"];
    assert!(scaling["application/json"].is_object(), "{scaling}");
    assert!(scaling[PROMETHEUS].is_object(), "{scaling}");

    // Only an event stream is unbounded, so only it carries the marker.
    assert!(doc["paths"]["/admin/metrics"]["get"]["x-harvest-stream"].is_null());
}

/// A filter the query parser accepts reaches the document as a parameter.
///
/// These routes take a `RawQuery` and parse the pairs by hand, so no struct
/// field names them. `cargo xtask audit openapi-response-coverage` gates the
/// whole set; this test pins the ones a client needs most.
#[test]
fn hand_parsed_query_filters_are_published() {
    let doc = document();

    let listing = parameter_names(&doc["paths"]["/workflows"]["get"]);
    for name in [
        "owner",
        "severity",
        "failure_cause",
        "no_progress_minutes",
        "include_sleeping",
        "min_history_events",
    ] {
        assert!(listing.contains(name), "GET /workflows omits {name}");
    }

    let exports = parameter_names(&doc["paths"]["/admin/history/exports"]["get"]);
    for name in ["state", "max_bytes"] {
        assert!(
            exports.contains(name),
            "GET /admin/history/exports omits {name}"
        );
    }
}

/// The query parameter names one operation publishes.
fn parameter_names(operation: &Value) -> BTreeSet<String> {
    operation["parameters"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|parameter| parameter["in"] == "query")
        .filter_map(|parameter| parameter["name"].as_str())
        .map(str::to_owned)
        .collect()
}

/// Issue #1411 (item 3): the with-start routes cap the serialized start
/// input (and, for signal-with-start, the signal payload) at a configured
/// byte limit. `check_sws_payload_cap` returns `PayloadTooLarge`, which
/// `map_error` turns into 413. Both routes must declare it, matching the
/// sibling `POST /workflows/{workflow_name}/start` route.
#[test]
fn with_start_routes_document_payload_too_large() {
    let contract: Value = serde_json::from_str(API_CONTRACT_JSON).expect("contract must parse");
    let routes = contract["routes"].as_array().unwrap();

    for (method, path) in [
        ("POST", "/workflows/{workflow_name}/signal-with-start"),
        ("POST", "/workflows/{workflow_name}/update-with-start"),
    ] {
        let route = routes
            .iter()
            .find(|route| route["method"] == method && route["path"] == path)
            .unwrap_or_else(|| panic!("{method} {path} is missing from the contract"));
        let responses = route["error_responses"].as_array().unwrap();
        assert!(
            responses.iter().any(|entry| entry["status"] == 413),
            "{method} {path} must declare 413 for an oversized payload"
        );
    }
}

/// Issue #1411 (item 3): the bulk DLQ routes deserialize the body themselves
/// and reject an empty one with 400, so the body is mandatory. They also
/// accept `dead_letter_id` and `task_type` (replay/discard) and `shard_id`
/// (all three) to scope a bulk operation, none of which was documented.
#[test]
fn dlq_bulk_routes_document_required_body_and_scoping_fields() {
    let contract: Value = serde_json::from_str(API_CONTRACT_JSON).expect("contract must parse");
    let routes = contract["routes"].as_array().unwrap();

    let route = |method: &str, path: &str| {
        routes
            .iter()
            .find(|route| route["method"] == method && route["path"] == path)
            .unwrap_or_else(|| panic!("{method} {path} is missing from the contract"))
    };
    let field_names = |body: &Value| -> BTreeSet<String> {
        body["fields"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|field| field["name"].as_str())
            .map(str::to_owned)
            .collect()
    };

    for (path, expected_fields) in [
        (
            "/dead-letters/replay",
            vec!["dead_letter_id", "task_type", "shard_id"],
        ),
        (
            "/dead-letters/discard",
            vec!["dead_letter_id", "task_type", "shard_id"],
        ),
        ("/dlq/redrive", vec!["shard_id"]),
    ] {
        let body = &route("POST", path)["request_body"];
        assert_eq!(
            body["required"],
            Value::Bool(true),
            "POST {path}: an empty body is rejected with 400, so the body is required"
        );
        let fields = field_names(body);
        for expected in expected_fields {
            assert!(
                fields.contains(expected),
                "POST {path}: body omits documented field {expected}"
            );
        }
    }
}

/// A rejection the handler forwards unchanged keeps its own media type.
#[test]
fn forwarded_extractor_rejections_declare_their_representation() {
    let doc = document();
    let start = &doc["paths"]["/workflows/{workflow_name}/start"]["post"];
    let content = &start["responses"]["422"]["content"];
    assert!(content["application/json"].is_object(), "{content}");
    assert_eq!(
        content["text/plain"]["schema"]["type"], "string",
        "{content}"
    );
}

/// A streaming route says so, and does not pretend to return JSON.
#[test]
fn streaming_operations_are_marked() {
    let doc = document();
    let stream = &doc["paths"]["/workflows/{id}/stream"]["get"];
    assert_eq!(stream["x-harvest-stream"], Value::Bool(true));
    assert_eq!(
        stream["responses"]["200"]["content"]["text/event-stream"]["schema"]["type"],
        "string"
    );
}

/// AC6: the issue #174 auth posture is declared as a security scheme stub.
#[test]
fn security_scheme_stub_is_declared() {
    let doc = document();
    let schemes = doc["components"]["securitySchemes"]
        .as_object()
        .expect("components.securitySchemes must be an object");
    let bearer = &schemes["HarvestBearerToken"];
    assert_eq!(bearer["type"], "http");
    assert_eq!(bearer["scheme"], "bearer");
    let session = &schemes["HarvestSessionCookie"];
    assert_eq!(session["type"], "apiKey");
    assert_eq!(session["in"], "cookie");

    let security = doc["security"].as_array().expect("top-level security list");
    assert!(
        security.iter().any(|entry| entry
            .as_object()
            .is_some_and(|requirement| requirement.contains_key("HarvestBearerToken"))),
        "the bearer scheme must appear in the top-level security list"
    );
    assert!(
        security
            .iter()
            .any(|entry| entry.as_object().is_some_and(serde_json::Map::is_empty)),
        "an empty requirement must record that enforcement is the embedder's choice (issue #174)"
    );
}

/// AC1 and AC2: the document is a structurally valid OpenAPI 3.1 object with
/// unique operation ids and resolvable references.
#[test]
fn document_is_structurally_valid_openapi_3_1() {
    let doc = document();
    assert_eq!(doc["openapi"], "3.1.0");
    assert!(doc["info"]["title"].is_string());
    assert!(doc["info"]["version"].is_string());
    assert_eq!(
        doc["servers"][0]["url"], "/api/harvest",
        "the server entry names the conventional mount point, which every doc \
         and the quickstart use"
    );
    assert_eq!(
        doc["info"]["version"],
        env!("CARGO_PKG_VERSION"),
        "the document version tracks the crate version. Update `version` in \
         docs/api-contract.json, then run `cargo xtask dev regenerate-openapi`"
    );

    let mut ids = HashSet::new();
    for (path, item) in doc["paths"].as_object().unwrap() {
        assert!(path.starts_with('/'), "path {path} must be absolute");
        for (method, operation) in item.as_object().unwrap() {
            let id = operation["operationId"]
                .as_str()
                .unwrap_or_else(|| panic!("{method} {path}: no operationId"));
            assert!(ids.insert(id.to_owned()), "duplicate operationId {id}");
            assert!(
                operation["summary"].is_string(),
                "{method} {path}: no summary"
            );
        }
    }

    let schemas = doc["components"]["schemas"].as_object();
    let mut unresolved = Vec::new();
    collect_unresolved_refs(doc, schemas, &mut unresolved);
    assert!(
        unresolved.is_empty(),
        "every $ref must resolve inside components.schemas:\n{unresolved:#?}"
    );
}

fn collect_unresolved_refs(
    value: &Value,
    schemas: Option<&serde_json::Map<String, Value>>,
    out: &mut Vec<String>,
) {
    match value {
        Value::Object(map) => {
            if let Some(Value::String(reference)) = map.get("$ref") {
                let resolved = reference
                    .strip_prefix("#/components/schemas/")
                    .is_some_and(|name| schemas.is_some_and(|s| s.contains_key(name)));
                if !resolved {
                    out.push(reference.clone());
                }
            }
            for nested in map.values() {
                collect_unresolved_refs(nested, schemas, out);
            }
        }
        Value::Array(items) => {
            for nested in items {
                collect_unresolved_refs(nested, schemas, out);
            }
        }
        _ => {}
    }
}

/// AC7: both checked-in copies are the transform's output, and nothing else.
///
/// `crates/autumn-harvest-plugin/openapi.json` is compiled in and served verbatim;
/// `docs/openapi.json` is the same document, pretty-printed for review. The
/// transform runs here against the contract, so a stale copy fails the build.
#[test]
fn checked_in_artifacts_match_the_generated_document() {
    let contract: Value = serde_json::from_str(API_CONTRACT_JSON).expect("contract must parse");
    let generated = autumn_harvest_plugin::openapi::document_from_contract(&contract)
        .expect("the contract must transform into OpenAPI 3.1");

    let served = openapi_json();
    let compiled_in: Value = serde_json::from_str(served).expect("the crate copy must be JSON");
    assert_eq!(
        compiled_in, generated,
        "crates/autumn-harvest-plugin/openapi.json is stale. Regenerate both copies with:\n  \
         cargo xtask dev regenerate-openapi"
    );
    assert_eq!(
        served,
        format!(
            "{}\n",
            serde_json::to_string(&generated).expect("must serialize")
        ),
        "the crate copy must be the compact document with a trailing newline"
    );

    let pretty = std::fs::read_to_string(PRETTY_ARTIFACT_PATH)
        .unwrap_or_else(|error| panic!("docs/openapi.json must be readable: {error}"));
    assert_eq!(
        pretty,
        format!(
            "{}\n",
            serde_json::to_string_pretty(&generated).expect("must serialize")
        ),
        "docs/openapi.json is stale. Regenerate both copies with:\n  \
         cargo xtask dev regenerate-openapi"
    );
}

/// The route is nest-relative, so an app that already serves `/openapi.json`
/// keeps it.
///
/// `HarvestPlugin` mounts `harvest_api_router` with `nest(api_path, ..)`, so
/// the document lands at `{api_path}/openapi.json`. An embedding app that
/// enables `autumn-web`'s own OpenAPI generation serves that document at the
/// root, and the two never meet.
#[tokio::test]
async fn the_route_does_not_take_the_application_root_path() {
    async fn app_document() -> &'static str {
        "{\"openapi\":\"3.1.0\",\"info\":{\"title\":\"the embedding app\"}}"
    }

    let app = Router::new()
        .route("/openapi.json", get(app_document))
        .nest("/api/harvest", harvest_api_router(HarvestApiState::new()));

    let harvest = body_of(app.clone(), "/api/harvest/openapi.json").await;
    assert_eq!(
        harvest["info"]["title"], "Harvest management API",
        "the plugin serves its document under its own mount point"
    );

    let embedder = body_of(app, "/openapi.json").await;
    assert_eq!(
        embedder["info"]["title"], "the embedding app",
        "the embedding application keeps the root path"
    );
}

/// Fetch a path and parse the body as JSON.
async fn body_of(app: Router<()>, uri: &str) -> Value {
    let request = Request::builder()
        .method(Method::GET)
        .uri(uri)
        .body(Body::empty())
        .unwrap();
    let response = app.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK, "GET {uri}");
    let body = autumn_web::reexports::axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    serde_json::from_slice(&body).expect("body must be JSON")
}

/// AC1 and AC7: the served endpoint answers 200 with exactly the artifact.
#[tokio::test]
async fn served_endpoint_returns_the_document() {
    let app = harvest_api_router(HarvestApiState::new());
    let request = Request::builder()
        .method(Method::GET)
        .uri("/openapi.json")
        .body(Body::empty())
        .unwrap();
    let response = app.oneshot(request).await.unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok()),
        Some("application/json"),
        "the spec is served as JSON so a generator can read it directly"
    );

    let body = autumn_web::reexports::axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let served: Value = serde_json::from_slice(&body).expect("served body must be JSON");
    assert_eq!(&served, document(), "the served document is the artifact");
    assert_eq!(
        String::from_utf8(body.to_vec()).unwrap(),
        openapi_json(),
        "the endpoint serves the compiled-in bytes, unchanged"
    );
}

/// The repository root, resolved from this crate.
const REPO_ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

/// Read a file below the repository root, with CRLF normalized away.
///
/// A Windows checkout writes `.yml` files with CRLF, and `openapi_spec` runs
/// on Windows too.
fn repo_file(relative: &str) -> String {
    let path = format!("{REPO_ROOT}/{relative}");
    std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {path}: {error}"))
        .replace("\r\n", "\n")
}

/// Collect each property path below `schema` that has no `type`. A field
/// marked `x-harvest-any` is open by declaration, so it counts as typed. An
/// `array` must also type its elements.
fn untyped_properties(schema: &Value, prefix: &str, out: &mut Vec<String>) {
    for (name, property) in schema["properties"].as_object().into_iter().flatten() {
        untyped_schema(property, &format!("{prefix}.{name}"), out);
    }
}

/// Check one property or element schema, then the schemas below it.
fn untyped_schema(schema: &Value, path: &str, out: &mut Vec<String>) {
    if schema["x-harvest-any"] == true {
        return;
    }
    let Some(declared) = schema.get("type") else {
        out.push(path.to_owned());
        return;
    };
    let is_array = declared == "array"
        || declared
            .as_array()
            .is_some_and(|t| t.contains(&"array".into()));
    match schema.get("items") {
        Some(items) => untyped_schema(items, &format!("{path}[]"), out),
        None if is_array => out.push(format!("{path}[]")),
        None => {}
    }
    untyped_properties(schema, path, out);
}

#[test]
fn untyped_properties_flags_open_arrays_and_missing_types() {
    let schema = serde_json::json!({
        "properties": {
            "ok": { "type": "string" },
            "open": { "x-harvest-any": true },
            "bare": {},
            "list": { "type": ["array", "null"] },
            "rows": { "type": "array", "items": { "type": "object", "properties": { "x": {} } } },
        },
    });
    let mut out = Vec::new();
    untyped_properties(&schema, "r", &mut out);
    out.sort();
    assert_eq!(out, ["r.bare", "r.list[]", "r.rows[].x"]);
}

/// Issue #1616: the published client types every success field of the core
/// routes. A field without a type would reach consumers as `unknown`.
#[test]
fn core_client_routes_type_every_response_field() {
    use autumn_harvest_plugin::openapi::CORE_CLIENT_ROUTES;

    let mut untyped = Vec::new();
    for (method, path) in CORE_CLIENT_ROUTES {
        let operation = &document()["paths"][*path][method.to_lowercase()];
        assert!(
            operation.is_object(),
            "{method} {path} is not in the document"
        );
        let responses = operation["responses"].as_object().expect("responses");
        let mut typed_success = false;
        for (status, response) in responses {
            if !status.starts_with('2') {
                continue;
            }
            let schema = &response["content"]["application/json"]["schema"];
            if schema.is_null() {
                continue;
            }
            assert!(
                schema["properties"].is_object(),
                "{method} {path} {status}: the body has no field list, so it reaches clients as `unknown`"
            );
            typed_success = true;
            untyped_properties(schema, &format!("{method} {path} {status}"), &mut untyped);
        }
        assert!(typed_success, "{method} {path} has no JSON success body");
    }
    assert!(
        untyped.is_empty(),
        "core client routes need a `type` on every field:\n{untyped:#?}"
    );
}

/// Issue #1616: the client package version is the crate version, so a
/// consumer can match a client to a server.
#[test]
fn the_client_package_version_matches_the_crate() {
    let manifest: Value = serde_json::from_str(&repo_file("clients/typescript/package.json"))
        .expect("clients/typescript/package.json is JSON");
    assert_eq!(
        manifest["version"],
        env!("CARGO_PKG_VERSION"),
        "update `version` in clients/typescript/package.json with the crate version"
    );
    assert_eq!(manifest["name"], "autumn-harvest-client");
}

/// The block of workflow `yaml` that belongs to the top-level job `job`.
///
/// A check on the block, not the file, fails when a step moves to another job.
fn job_block<'a>(yaml: &'a str, job: &str) -> &'a str {
    let header = format!("\n  {job}:\n");
    let start = yaml
        .find(&header)
        .unwrap_or_else(|| panic!("the workflow has no `{job}` job"))
        + 1;
    let body = start + header.len() - 1;
    let end = yaml[body..]
        .match_indices('\n')
        .map(|(at, _)| body + at + 1)
        .find(|&line| is_job_header(&yaml[line..]))
        .unwrap_or(yaml.len());
    &yaml[start..end]
}

/// True when the first line of `rest` opens a top-level job.
fn is_job_header(rest: &str) -> bool {
    let line = rest.lines().next().unwrap_or_default();
    line.starts_with("  ")
        && !line.starts_with("   ")
        && !line.trim_start().starts_with('#')
        && line.trim_end().ends_with(':')
}

/// `block` without its comment lines, so a comment cannot satisfy a check.
fn without_comments(block: &str) -> String {
    block
        .lines()
        .filter(|line| !line.trim_start().starts_with('#'))
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn job_block_stops_at_the_next_job() {
    let yaml = "jobs:\n  a:\n    steps:\n      - run: one\n  # note:\n  b:\n    steps:\n      - run: two\n";
    assert_eq!(
        job_block(yaml, "a"),
        "  a:\n    steps:\n      - run: one\n  # note:\n"
    );
    assert_eq!(job_block(yaml, "b"), "  b:\n    steps:\n      - run: two\n");
}

/// Issue #1616: the `client` job builds the client before the release job
/// creates the release, and the release attaches the tarball. Issue #1826
/// moved the build out of the job that holds `contents: write`.
#[test]
fn the_release_pipeline_builds_and_attaches_the_client() {
    let release = repo_file(".github/workflows/release.yml");
    let client = without_comments(job_block(&release, "client"));
    assert!(
        client.contains("cargo xtask ci release client"),
        "the client job must run `cargo xtask ci release client`"
    );
    let step = repo_file("xtask/src/ci/release.rs");
    assert!(
        step.contains(".args([\"dev\", \"build-typescript-client\"])"),
        "the release client step must run `cargo xtask dev build-typescript-client`"
    );
    assert!(
        step.contains("format!(\"autumn-harvest-client-{version}.tgz\")")
            && step.contains("base == expected"),
        "the release client step must check the tarball name against the version"
    );
    let job = without_comments(job_block(&release, "release"));
    // Read the list, so a new release gate does not break this test.
    let needs: Vec<&str> = job
        .lines()
        .find_map(|line| line.trim().strip_prefix("needs: ["))
        .and_then(|rest| rest.strip_suffix(']'))
        .expect("the release job must list its needs")
        .split(',')
        .map(str::trim)
        .collect();
    for need in ["validate", "sign", "client", "sign-client"] {
        assert!(
            needs.contains(&need),
            "the release must wait for the client build: no `{need}` in {needs:?}"
        );
    }
    let create = job
        .find("softprops/action-gh-release")
        .expect("the release job must create the GitHub release");
    assert!(
        job[create..].contains("dist/${{ needs.client.outputs.tarball }}"),
        "the release step must attach the client tarball"
    );
}

/// Issue #1616: CI builds the client with no running app, so a break shows
/// before the release.
#[test]
fn ci_builds_the_client_package() {
    let ci = repo_file(".github/workflows/ci.yml");
    let job = without_comments(job_block(&ci, "typescript-client-package"));
    assert!(job.contains("cargo xtask dev build-typescript-client"));
    assert!(
        !job.contains("services:"),
        "the client build must need no database or app"
    );
}
