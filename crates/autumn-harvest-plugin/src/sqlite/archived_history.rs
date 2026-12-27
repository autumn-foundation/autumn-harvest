//! `GET /workflows/{id}/archived-history` on the SQLite backend.
//!
//! The route reads the archive that retention shipped for a run. It reads
//! the history archiver only, so it does not need the run in the file. It
//! keeps the Postgres path, status codes and body, and both backends call
//! [`crate::archived_history::fetch_archived`]. The route is admin only, as
//! on Postgres.
//!
//! A read is scoped by tenant. A tenant-bound caller reads only the
//! archives of its tenant. A tenant route reads only the archives of the
//! tenant of its file. An admin with no tenant scope reads every archive.

use autumn_harvest::ExecutionId;
use autumn_harvest::history_export::HistoryExportDocument;
use autumn_harvest::payload_codec::PayloadCodecs;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use autumn_web::session::Session;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Router, middleware};
use serde::Deserialize;

use super::api::{ApiState, parse_exec};
use crate::api::HarvestApiState;
use crate::tenant::VerifiedTenant;

/// The route template of the API route, as on Postgres.
const ROUTE: &str = "GET /workflows/{id}/archived-history";

/// The archived-history route, behind the admin gate.
pub(super) fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new().route(
        "/workflows/{id}/archived-history",
        get(archived_history).route_layer(admin),
    )
}

#[derive(Deserialize)]
struct IdParams {
    id: String,
}

/// The tenant that scopes a read: the verified tenant of the caller, else
/// the tenant of a per-tenant file.
///
/// A slot file holds runs of many tenants, so its key names no tenant.
pub(super) fn read_scope(
    state: &ApiState,
    verified: Option<axum::Extension<VerifiedTenant>>,
) -> Option<String> {
    verified
        .map(|axum::Extension(tenant)| tenant.as_str().to_owned())
        .or_else(|| {
            state.handle().ok().and_then(|handle| {
                handle
                    .tenant()
                    .and_then(|key| key.tenant().map(ToString::to_string))
            })
        })
}

/// Read the archive of `exec`, and audit a decoded read.
///
/// The API route and the Vantage page share it. `source` overrides the
/// audit source, such as `ui` for the page.
///
/// # Errors
///
/// As [`crate::archived_history::fetch_archived`], and `503` before the
/// backend starts.
pub(super) async fn fetch(
    state: &ApiState,
    headers: &HeaderMap,
    exec: ExecutionId,
    scope: Option<&str>,
    decoder: Option<PayloadCodecs>,
    route: &'static str,
    source: Option<&'static str>,
) -> Result<HistoryExportDocument, AutumnError> {
    let (archiver, timeout) = state.handle()?.retention().archiver();
    let (doc, outcome) =
        crate::archived_history::fetch_archived(archiver, timeout, exec, scope, decoder.as_ref())
            .await?;
    super::decode::audit_decoded_from(state, headers, exec, route, outcome, source).await;
    Ok(doc)
}

/// `GET /workflows/{id}/archived-history`.
async fn archived_history(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    session: Option<axum::Extension<Session>>,
    verified: Option<axum::Extension<VerifiedTenant>>,
) -> Response {
    let exec = match parse_exec(&id) {
        Ok(exec) => exec,
        Err(error) => return error.into_response(),
    };
    let decoder = super::decode::decoder(&state, session).await;
    let scope = read_scope(&state, verified);
    let read = fetch(
        &state,
        &headers,
        exec,
        scope.as_deref(),
        decoder,
        ROUTE,
        None,
    )
    .await;
    crate::archived_history::answer(read)
}
