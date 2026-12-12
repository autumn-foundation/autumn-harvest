//! Custom roles on a standalone mount (issue #1978).
//!
//! These tests drive `StandaloneAdminAuth::with_roles` over the real API and
//! Vantage routers. No database is needed. An allowed request reaches its
//! handler, which may answer `503` without a store. A denied request gets
//! `403` from the role layer before any handler runs.
//!
//! The checks live in `support/role_contract.rs`. The SQLite suite runs the
//! same checks on a SQLite app (issue #2469).

use std::collections::HashMap;

use autumn_harvest_plugin::api::{HarvestApiState, StandaloneAdminAuth, harvest_api_router};
use autumn_harvest_plugin::harvest_ui_router;
use autumn_harvest_plugin::roles::{RoleGrant, SESSION_ROLES_KEY};
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::Request;
use axum::middleware::Next;

#[path = "support/role_contract.rs"]
mod role_contract;

use role_contract::{MOUNT, RoleBackend, Source};

/// The API and Vantage routers behind the role layer, in the `prod` profile
/// with no auth boundary. Host middleware outside the stack sets the roles.
struct Standalone;

impl RoleBackend for Standalone {
    fn app(&self, source: Source) -> axum::Router {
        let api_state = HarvestApiState::new();
        let router =
            harvest_api_router(api_state.clone()).nest("/ui", harvest_ui_router(api_state.clone()));
        let auth = StandaloneAdminAuth::new()
            .with_deployment_profile("prod")
            .with_roles(role_contract::roles());
        let mounted = auth
            .mount(router, &api_state)
            .layer(axum::middleware::from_fn(
                move |mut request: Request, next: Next| {
                    let source = source.clone();
                    async move {
                        give_roles(&mut request, source);
                        next.run(request).await
                    }
                },
            ));
        axum::Router::new().nest(MOUNT, mounted)
    }

    fn bare(&self) -> axum::Router {
        let api_state = HarvestApiState::new();
        let router = harvest_api_router(api_state.clone());
        let mounted = StandaloneAdminAuth::new()
            .with_deployment_profile("prod")
            .mount(router, &api_state);
        axum::Router::new().nest(MOUNT, mounted)
    }

    fn serves_vantage(&self) -> bool {
        true
    }
}

/// Put the roles of `source` on `request`, as host auth does.
fn give_roles(request: &mut Request, source: Source) {
    let (session, grant) = match source {
        Source::None => (None, None),
        Source::Session(s) => (Some(s), None),
        Source::Grant(g) => (None, Some(g)),
        Source::Both { session, grant } => (Some(session), Some(grant)),
    };
    if let Some(value) = session {
        let mut data = HashMap::new();
        data.insert(SESSION_ROLES_KEY.to_string(), value.to_string());
        request
            .extensions_mut()
            .insert(Session::new_for_test("roles".to_string(), data));
    }
    if let Some(grant) = grant {
        request.extensions_mut().insert(RoleGrant::new(grant));
    }
}

#[tokio::test]
async fn viewer_reads_the_api_and_vantage() {
    role_contract::viewer_reads_the_api_and_vantage(&Standalone).await;
}

#[tokio::test]
async fn viewer_is_denied_mutations_with_a_role_403() {
    role_contract::viewer_is_denied_mutations_with_a_role_403(&Standalone).await;
}

#[tokio::test]
async fn a_custom_role_reaches_only_its_extra_route() {
    role_contract::a_custom_role_reaches_only_its_extra_route(&Standalone).await;
}

#[tokio::test]
async fn a_role_admits_an_admin_gated_read_without_a_boundary() {
    role_contract::a_role_admits_an_admin_gated_read(&Standalone).await;
}

#[tokio::test]
async fn an_operator_passes_the_mutation_gate_without_a_boundary() {
    role_contract::an_operator_passes_the_mutation_gate(&Standalone).await;
}

#[tokio::test]
async fn no_roles_and_unknown_roles_are_denied() {
    role_contract::no_roles_and_unknown_roles_are_denied(&Standalone).await;
}

#[tokio::test]
async fn public_routes_need_no_role() {
    role_contract::public_routes_need_no_role(&Standalone).await;
}

#[tokio::test]
async fn a_header_never_grants_a_role() {
    role_contract::a_header_never_grants_a_role(&Standalone).await;
}

#[tokio::test]
async fn a_role_grant_extension_admits_and_wins_over_the_session() {
    role_contract::a_role_grant_extension_admits_and_wins_over_the_session(&Standalone).await;
}

#[tokio::test]
async fn options_preflight_passes_without_a_role() {
    role_contract::options_preflight_passes_without_a_role(&Standalone).await;
}

#[tokio::test]
async fn a_mount_without_roles_is_unchanged() {
    role_contract::a_mount_without_roles_is_unchanged(&Standalone).await;
}

#[tokio::test]
async fn the_operator_is_denied_the_vantage_answer_form() {
    role_contract::the_operator_is_denied_the_vantage_answer_form(&Standalone).await;
}

#[tokio::test]
async fn the_compensation_route_needs_the_answer_grant() {
    role_contract::the_compensation_route_needs_the_answer_grant(&Standalone).await;
}

// ── The agent answer routes (issue #2972) ────────────────────────────────────

/// A run id that parses, so an admitted answer reaches the store lookup.
const RUN: &str = "00000000-0000-4000-8000-000000000001";

/// A role that relays approvals only, and one that sends ordinary signals.
fn answer_roles() -> autumn_harvest_plugin::roles::HarvestRoles {
    use autumn_harvest_plugin::roles::{HarvestRole, HarvestRoles};
    HarvestRoles::builder()
        .builtin_roles()
        .role(
            HarvestRole::new("agent-approver")
                .allow_route("POST /workflows/{id}/agent-answers/approval/{signal_name}")
                .allow_route(
                    "POST /workflows/by-id/{workflow_name}/{workflow_id}/agent-answers/approval/{signal_name}",
                ),
        )
        .role(
            HarvestRole::new("signaller")
                .allow_route("POST /workflows/{id}/signal/{signal_name}")
                .allow_route(
                    "POST /workflows/by-id/{workflow_name}/{workflow_id}/signal/{signal_name}",
                ),
        )
        .build()
        .expect("valid roles")
}

/// The API behind the answer roles, with `role` in the session.
fn answer_app(role: &'static str) -> axum::Router {
    let api_state = HarvestApiState::new();
    let mounted = StandaloneAdminAuth::new()
        .with_deployment_profile("prod")
        .with_roles(answer_roles())
        .mount(harvest_api_router(api_state.clone()), &api_state)
        .layer(axum::middleware::from_fn(
            move |mut request: Request, next: Next| async move {
                give_roles(&mut request, Source::Session(role));
                next.run(request).await
            },
        ));
    axum::Router::new().nest(MOUNT, mounted)
}

/// Post `body` to `path` under the API mount.
async fn post_json(
    app: axum::Router,
    path: &str,
    body: &serde_json::Value,
) -> (axum::http::StatusCode, String) {
    use tower::ServiceExt as _;
    let request = axum::http::Request::builder()
        .method(axum::http::Method::POST)
        .uri(format!("{MOUNT}{path}"))
        .header("host", role_contract::HOST)
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .expect("request");
    let response = app.oneshot(request).await.expect("served");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

/// The two answer routes of `kind`, as concrete paths for `name`.
fn answer_paths(kind: &str, name: &str) -> [String; 2] {
    [
        format!("/workflows/{RUN}/agent-answers/{kind}/{name}"),
        format!("/workflows/by-id/wf/biz-1/agent-answers/{kind}/{name}"),
    ]
}

/// A role that names only the approval routes answers an approval there.
/// It gets the role `403` on each authorization route and on each demotion
/// route (issue #3005). It also gets it on each reconcile route (issue
/// #3029) and on each undo route (issue #3045).
#[tokio::test]
async fn a_role_naming_the_approval_routes_answers_only_approvals() {
    let approve = serde_json::json!({"verdict": "approve"});
    for path in answer_paths("approval", "tool_approval:0:0:c1") {
        let out = post_json(answer_app("agent-approver"), &path, &approve).await;
        assert!(role_contract::admitted(&out), "{path}: {out:?}");
        // The id form fails at the delivery and the by-id form at the
        // business id lookup. Each names the missing storage pool.
        assert!(
            out.1.contains("storage pool"),
            "the answer passed its checks: {out:?}"
        );
    }
    let connected = serde_json::json!({"outcome": "connected"});
    for name in ["tool_authorization:0:0:0:c1", "undo_authorization:0:c1"] {
        for path in answer_paths("authorization", name) {
            let out = post_json(answer_app("agent-approver"), &path, &connected).await;
            assert!(role_contract::role_denied(&out), "{path}: {out:?}");
        }
    }
    let clear = serde_json::json!({"target": {"kind": "native", "tool": "send", "violations": 1}});
    for path in answer_paths("demotion", "tool_demotion:clear") {
        let out = post_json(answer_app("agent-approver"), &path, &clear).await;
        assert!(role_contract::role_denied(&out), "{path}: {out:?}");
    }
    // Issue #3029: an approval relay cannot lift a pending entry.
    let landed = serde_json::json!({"verdict": "landed"});
    for path in answer_paths("reconcile", "tool_reconcile:0:0:c1") {
        let out = post_json(answer_app("agent-approver"), &path, &landed).await;
        assert!(role_contract::role_denied(&out), "{path}: {out:?}");
    }
    // Issue #3045: an approval relay cannot undo a call.
    let undo = serde_json::json!({});
    for path in answer_paths("undo", "tool_undo:0:0:c1") {
        let out = post_json(answer_app("agent-approver"), &path, &undo).await;
        assert!(role_contract::role_denied(&out), "{path}: {out:?}");
    }
}

/// `harvest-operator` has the `mutate` scope and names no answer route. So
/// the role layer refuses it on each answer route.
#[tokio::test]
async fn the_operator_role_never_reaches_an_answer_route() {
    use autumn_harvest_plugin::roles::ROLE_OPERATOR;
    let cases = [
        (
            "approval",
            "tool_approval:0:0:c1",
            serde_json::json!({"verdict": "approve"}),
        ),
        (
            "authorization",
            "tool_authorization:0:0:0:c1",
            serde_json::json!({"outcome": "connected"}),
        ),
        (
            "demotion",
            "tool_demotion:clear",
            serde_json::json!({"target": {"kind": "native", "tool": "send", "violations": 1}}),
        ),
        (
            "reconcile",
            "tool_reconcile:0:0:c1",
            serde_json::json!({"verdict": "landed"}),
        ),
        ("undo", "tool_undo:0:0:c1", serde_json::json!({})),
    ];
    for (kind, name, payload) in cases {
        for path in answer_paths(kind, name) {
            let out = post_json(answer_app(ROLE_OPERATOR), &path, &payload).await;
            assert!(role_contract::role_denied(&out), "{path}: {out:?}");
        }
    }
}

/// A role that names the generic signal routes reaches them. A reserved
/// name there still gets `403`, from the handler, not from the role layer.
#[tokio::test]
async fn a_role_naming_the_signal_route_cannot_send_a_reserved_name() {
    use autumn_harvest_plugin::api::RESERVED_SIGNAL_NAMESPACE;
    use autumn_harvest_plugin::roles::ROLE_OPERATOR;
    let approve = serde_json::json!({"verdict": "approve"});
    for role in ["signaller", ROLE_OPERATOR] {
        for path in [
            format!("/workflows/{RUN}/signal/tool_approval:0:0:c1"),
            "/workflows/by-id/wf/biz-1/signal/tool_approval:0:0:c1".to_string(),
        ] {
            let out = post_json(answer_app(role), &path, &approve).await;
            assert_eq!(
                out.0,
                axum::http::StatusCode::FORBIDDEN,
                "{role} {path}: {out:?}"
            );
            assert!(!role_contract::role_denied(&out), "{role} {path}: {out:?}");
            assert!(out.1.contains(RESERVED_SIGNAL_NAMESPACE), "{out:?}");
        }
        // An ordinary name on the same route reaches the delivery.
        let path = format!("/workflows/{RUN}/signal/order_event");
        let out = post_json(answer_app(role), &path, &approve).await;
        assert!(role_contract::admitted(&out), "{role}: {out:?}");
    }
}
