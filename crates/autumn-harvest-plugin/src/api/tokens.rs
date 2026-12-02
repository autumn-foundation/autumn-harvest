//! API token routes.

use super::audit_list::audit_context;
use super::state::HarvestApiState;
use autumn_harvest::audit::{
    OP_TOKEN_CREATE, OP_TOKEN_REVOKE, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_TOKEN,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::NewAuditRecord;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::{Extension, Json};

// ── Scoped API tokens (issue #942) ───────────────────────────────────────────

/// Request body for `POST /admin/tokens`.
#[derive(serde::Deserialize)]
pub(super) struct CreateTokenRequest {
    name: String,
    /// `"read"`, `"mutate"` or `"admin"`: the verb-level scope drawn from the
    /// route classification. Defaults to `read` (least privilege) when omitted.
    #[serde(default = "default_token_scope")]
    scope: String,
    /// Optional expiry; an expired token is rejected 401 on the next request.
    #[serde(
        default,
        deserialize_with = "autumn_harvest::time::parse::de::optional"
    )]
    pub(super) expires_at: Option<jiff::Timestamp>,
    /// Optional tenant claim (issue #1977). A tenant-bound token reaches only
    /// the runs of its tenant, through the tenant-scoped routes. It must be 1
    /// to 128 bytes of visible ASCII, with no spaces.
    #[serde(default)]
    tenant: Option<String>,
}

fn default_token_scope() -> String {
    "read".to_string()
}

/// `POST /admin/tokens` — mint a scoped API token. The plaintext secret is
/// returned **exactly once** in this response; only its hash is stored.
pub(super) async fn create_token_handler(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    Json(body): Json<CreateTokenRequest>,
) -> axum::response::Response {
    let (actor, source, request_id) = audit_context(&headers, &api_state);

    let Some(scope) = crate::api_token::TokenScope::from_db(&body.scope) else {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": format!(
                    "unknown scope '{}' (expected 'read', 'mutate' or 'admin')",
                    body.scope
                )
            })),
        )
            .into_response();
    };
    if let Some(tenant) = body.tenant.as_deref()
        && let Err(e) = autumn_harvest::tenant::validate_tenant(tenant)
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": format!("invalid tenant: {e}") })),
        )
            .into_response();
    }

    if body.tenant.is_some() && !api_state.stores_run_tenants() {
        // Issue #2469: the binding layer would refuse every call of this
        // token, so refuse the mint.
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "error": "a tenant-bound token needs a tenant on each run; this backend keeps \
                          none (autumn-harvest#2466)"
            })),
        )
            .into_response();
    }

    let Some(store) = api_state.auth_store() else {
        return no_auth_store().into_response();
    };
    // One session, so the change and its audit row share one connection.
    let mut session = match store.session().await {
        Ok(session) => session,
        Err(e) => return store_error(e).into_response(),
    };

    match session
        .create_token(
            &body.name,
            scope,
            body.expires_at,
            &actor,
            body.tenant.as_deref(),
        )
        .await
    {
        Ok(mint) => {
            let id_str = mint.view.id.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_TOKEN_CREATE,
                target_type: TARGET_TOKEN,
                target_id: Some(id_str.as_str()),
                route_or_command: "POST /admin/tokens",
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: None,
                source: &source,
            };
            let _ = session.insert_audit(&ar).await;

            // Flatten the metadata view and attach the one-time secret.
            let mut value =
                serde_json::to_value(&mint.view).unwrap_or_else(|_| serde_json::json!({}));
            if let Some(obj) = value.as_object_mut() {
                obj.insert("secret".to_string(), serde_json::json!(mint.secret()));
            }
            (StatusCode::CREATED, Json(value)).into_response()
        }
        Err(crate::auth_store::StoreError::Unavailable(e)) => e.into_response(),
        Err(crate::auth_store::StoreError::Failed(e)) => {
            let err_str = e.to_string();
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_TOKEN_CREATE,
                target_type: TARGET_TOKEN,
                target_id: None,
                route_or_command: "POST /admin/tokens",
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(err_str.as_str()),
                shard_id: None,
                source: &source,
            };
            let _ = session.insert_audit(&ar).await;
            // Do NOT return the raw DB error text: a unique-violation `DETAIL`
            // echoes the row. The audit `error_summary` above holds the error.
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": "failed to create api token" })),
            )
                .into_response()
        }
    }
}

/// `GET /admin/tokens` — list all tokens as metadata-only views (no
/// secret/hash). Not audited (a read).
pub(super) async fn list_tokens_handler(
    Extension(api_state): Extension<HarvestApiState>,
) -> axum::response::Response {
    let Some(store) = api_state.auth_store() else {
        return no_auth_store().into_response();
    };
    // One session, so the change and its audit row share one connection.
    let mut session = match store.session().await {
        Ok(session) => session,
        Err(e) => return store_error(e).into_response(),
    };
    match session.list_tokens().await {
        Ok(views) => (StatusCode::OK, Json(views)).into_response(),
        Err(e) => store_error(e).into_response(),
    }
}

/// The answer when no token or audit store is installed yet. It is the
/// answer of the Postgres path before issue #2469.
fn no_auth_store() -> AutumnError {
    AutumnError::internal_server_error(HarvestError::Config(
        "harvest storage pool is not configured".to_string(),
    ))
}

/// The HTTP form of a failed token or audit store call.
fn store_error(error: crate::auth_store::StoreError) -> AutumnError {
    match error {
        crate::auth_store::StoreError::Unavailable(e) => e,
        crate::auth_store::StoreError::Failed(e) => AutumnError::internal_server_error(e),
    }
}

/// `DELETE /admin/tokens/{id}` — revoke a token. Idempotent; revocation is
/// effective on the next request (no grant cache).
pub(super) async fn revoke_token_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<uuid::Uuid>,
    headers: axum::http::HeaderMap,
) -> axum::response::Response {
    let (actor, source, request_id) = audit_context(&headers, &api_state);

    let Some(store) = api_state.auth_store() else {
        return no_auth_store().into_response();
    };
    // One session, so the change and its audit row share one connection.
    let mut session = match store.session().await {
        Ok(session) => session,
        Err(e) => return store_error(e).into_response(),
    };

    let id_str = id.to_string();
    match session.revoke_token(id).await {
        Ok(revoked) => {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_TOKEN_REVOKE,
                target_type: TARGET_TOKEN,
                target_id: Some(id_str.as_str()),
                route_or_command: "DELETE /admin/tokens/{id}",
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_SUCCEEDED,
                error_summary: None,
                shard_id: None,
                source: &source,
            };
            let _ = session.insert_audit(&ar).await;
            (
                StatusCode::OK,
                Json(serde_json::json!({ "revoked": revoked })),
            )
                .into_response()
        }
        Err(e) => store_error(e).into_response(),
    }
}
