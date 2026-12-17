//! `GET`, `PUT` and `DELETE /admin/tls/key-exchange-policy` (issue #2920).
//!
//! The routes read, store and reset the TLS key exchange policy of the
//! fleet. The row lives in `harvest_tls_policy` on the default shard. A
//! stored policy beats `[harvest.tls] key_exchange` of each process.
//!
//! `PUT` and `DELETE` are `Mutating` routes. So a read-only principal gets
//! 403 before the handler runs, and nothing changes. Each `PUT` and `DELETE`
//! that reaches the handler also writes one `harvest_audit_log` row, a
//! refused request included.
//!
//! A change and its success audit row commit in one transaction. So a
//! change never lands without its audit row. The process applies the new
//! policy only after the commit, through the revision fence of the app. A
//! change that applies late never undoes a newer one.
//!
//! The process that serves a change applies it at once. Each other process
//! reads the row within one
//! [`REFRESH_TTL`](autumn_harvest::pq_tls::store::REFRESH_TTL), with no
//! restart.

use autumn_harvest::audit::{
    self, OP_TLS_KEY_EXCHANGE_POLICY_RESET, OP_TLS_KEY_EXCHANGE_POLICY_SET, STATUS_FAILED,
    STATUS_SUCCEEDED, TARGET_TLS_POLICY,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::pq_tls::store::{self, KxPolicyChange, RevisionFence, StoredKxPolicy};
use autumn_harvest::pq_tls::{self, KxPolicy, KxStats};
use autumn_web::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Extension, Json};
use serde::{Deserialize, Serialize};

use crate::api::{HarvestApiState, acquire_conn, audit_context, map_error};

/// The `route_or_command` of the audit row of a `PUT`.
pub const ROUTE_PUT: &str = "PUT /admin/tls/key-exchange-policy";
/// The `route_or_command` of the audit row of a `DELETE`.
pub const ROUTE_DELETE: &str = "DELETE /admin/tls/key-exchange-policy";

/// The TLS state of this process.
///
/// `GET /admin/tls/key-exchange-policy` returns it, and the `tls` key of
/// `GET /admin/config` holds it.
#[derive(Debug, Clone, Serialize)]
pub struct TlsPolicyView {
    /// The policy that this process applies now.
    pub key_exchange: KxPolicy,
    /// The policy of the config of this process.
    pub config: KxPolicy,
    /// The stored row. `null` when no operator ever stored a policy.
    pub stored: Option<StoredKxPolicy>,
    /// The key exchange counters of this process.
    pub stats: KxStats,
}

impl TlsPolicyView {
    /// The view of this process, with the stored row `stored`.
    #[must_use]
    pub fn current(stored: Option<StoredKxPolicy>) -> Self {
        Self {
            key_exchange: pq_tls::policy(),
            config: pq_tls::config_policy(),
            stored,
            stats: pq_tls::kx_stats(),
        }
    }
}

/// The body of a `PUT` or a `DELETE`.
#[derive(Debug, Clone, Serialize)]
pub struct TlsPolicyChangeView {
    /// The stored policy before the change. `null` when none was stored.
    pub old: Option<KxPolicy>,
    /// The stored policy after the change. `null` after a reset.
    pub new: Option<KxPolicy>,
    /// The revision after the change.
    pub revision: u64,
    /// The policy that this process applies after the change.
    pub key_exchange: KxPolicy,
}

/// The body of `PUT /admin/tls/key-exchange-policy`. An unknown key or
/// policy fails the decode.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsPolicyPutRequest {
    key_exchange: KxPolicy,
}

impl TlsPolicyPutRequest {
    /// The policy to store.
    #[must_use]
    pub const fn key_exchange(&self) -> KxPolicy {
        self.key_exchange
    }
}

/// The `error_summary` of a body that does not decode. Both backends audit
/// it.
pub fn invalid_body_summary(rejection: &axum::extract::rejection::JsonRejection) -> String {
    format!("invalid request body: {}", rejection.body_text())
}

impl TlsPolicyChangeView {
    /// The body of `change`, which this process applies now.
    pub(crate) fn applied(change: &KxPolicyChange) -> Self {
        Self {
            old: change.old,
            new: change.new,
            revision: change.revision,
            key_exchange: change.new.unwrap_or_else(pq_tls::config_policy),
        }
    }
}

/// Apply a committed change to this process, and return its body.
///
/// Both backends apply through the fence of the app. Two handlers, or a
/// handler and the refresh, can apply out of commit order. The fence then
/// refuses the older revision. The body names the policy that the process
/// applies now, so a refused change reports the newer policy.
pub fn apply_change(fence: &RevisionFence, change: &KxPolicyChange) -> TlsPolicyChangeView {
    let mut view = TlsPolicyChangeView::applied(change);
    if !fence.apply_change(change, pq_tls::config_policy(), pq_tls::set_policy) {
        view.key_exchange = pq_tls::policy();
    }
    view
}

/// Read the stored row on the default shard.
pub async fn read_stored(
    api_state: &HarvestApiState,
) -> Result<Option<StoredKxPolicy>, AutumnError> {
    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut conn = acquire_conn(pool.default_pool()).await?;
    store::read(&mut conn).await.map_err(map_error)
}

/// `GET /admin/tls/key-exchange-policy`.
pub async fn get_tls_policy(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<TlsPolicyView>, AutumnError> {
    let stored = read_stored(&api_state).await?;
    Ok(Json(TlsPolicyView::current(stored)))
}

/// The audit fields of one request.
struct AuditCall<'a> {
    actor: &'a str,
    source: &'a str,
    request_id: Option<&'a str>,
    operation: &'static str,
    route: &'static str,
}

impl<'a> AuditCall<'a> {
    fn new(
        context: &'a (String, String, Option<String>),
        operation: &'static str,
        route: &'static str,
    ) -> Self {
        Self {
            actor: &context.0,
            source: &context.1,
            request_id: context.2.as_deref(),
            operation,
            route,
        }
    }
}

impl AuditCall<'_> {
    /// The audit row of this request with `status` and `summary`.
    const fn record<'a>(&'a self, status: &'a str, summary: &'a str) -> NewAuditRecord<'a> {
        NewAuditRecord {
            actor: self.actor,
            operation: self.operation,
            target_type: TARGET_TLS_POLICY,
            target_id: None,
            route_or_command: self.route,
            request_id: self.request_id,
            idempotency_key: None,
            status,
            error_summary: Some(summary),
            shard_id: None,
            source: self.source,
        }
    }
}

/// Insert the audit row of a refused request.
///
/// The request keeps its own error. An audit error is logged only.
async fn audit_refusal(api_state: &HarvestApiState, call: &AuditCall<'_>, summary: &str) {
    let record = call.record(STATUS_FAILED, summary);
    let inserted = async {
        let pool = api_state.storage_pool().map_err(map_error)?;
        let mut conn = acquire_conn(pool.default_pool()).await?;
        audit::insert_audit(&mut conn, &record)
            .await
            .map_err(map_error)
    }
    .await;
    if let Err(error) = inserted {
        tracing::warn!(
            error = %error,
            "audit insert failed for a TLS key exchange policy change"
        );
    }
}

/// Store `policy` and insert its success audit row in one transaction.
///
/// So a change never lands without its audit row. A failed audit insert
/// rolls the change back.
async fn commit_change(
    api_state: &HarvestApiState,
    call: &AuditCall<'_>,
    policy: Option<KxPolicy>,
) -> Result<KxPolicyChange, AutumnError> {
    use diesel_async::AsyncConnection;

    let pool = api_state.storage_pool().map_err(map_error)?;
    let mut conn = acquire_conn(pool.default_pool()).await?;
    Box::pin(conn.transaction(async |conn| {
        let change = store::store(conn, policy, call.actor).await?;
        let summary = change.audit_summary();
        audit::insert_audit(conn, &call.record(STATUS_SUCCEEDED, &summary)).await?;
        Ok::<_, HarvestError>(change)
    }))
    .await
    .map_err(map_error)
}

/// Store `policy`, audit the outcome, and apply the change to this process.
async fn change(
    api_state: &HarvestApiState,
    call: &AuditCall<'_>,
    policy: Option<KxPolicy>,
) -> Result<Json<TlsPolicyChangeView>, AutumnError> {
    match commit_change(api_state, call, policy).await {
        Ok(change) => Ok(Json(apply_change(&api_state.tls_policy_fence(), &change))),
        Err(error) => {
            audit_refusal(api_state, call, &error.to_string()).await;
            Err(error)
        }
    }
}

/// `PUT /admin/tls/key-exchange-policy`.
pub async fn put_tls_policy(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
    request: Result<Json<TlsPolicyPutRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<TlsPolicyChangeView>, AutumnError> {
    let context = audit_context(&headers, &api_state);
    let call = AuditCall::new(&context, OP_TLS_KEY_EXCHANGE_POLICY_SET, ROUTE_PUT);
    // The handler takes the rejection itself. So a bad body is an audited
    // 400 of this route, not the plain-text 422 of axum.
    let request = match request {
        Ok(Json(request)) => request,
        Err(rejection) => {
            let summary = invalid_body_summary(&rejection);
            audit_refusal(&api_state, &call, &summary).await;
            return Err(map_error(HarvestError::Config(summary)));
        }
    };
    change(&api_state, &call, Some(request.key_exchange())).await
}

/// `DELETE /admin/tls/key-exchange-policy`.
pub async fn delete_tls_policy(
    Extension(api_state): Extension<HarvestApiState>,
    headers: axum::http::HeaderMap,
) -> Result<Json<TlsPolicyChangeView>, AutumnError> {
    let context = audit_context(&headers, &api_state);
    let call = AuditCall::new(&context, OP_TLS_KEY_EXCHANGE_POLICY_RESET, ROUTE_DELETE);
    change(&api_state, &call, None).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_put_body_takes_a_policy_and_refuses_anything_else() {
        let request: TlsPolicyPutRequest =
            serde_json::from_str(r#"{"key_exchange": "require-pq"}"#).expect("decodes");
        assert_eq!(request.key_exchange, KxPolicy::RequirePq);
        let error = serde_json::from_str::<TlsPolicyPutRequest>(r#"{"key_exchange": "classical"}"#)
            .expect_err("an unknown policy fails");
        assert!(error.to_string().contains("classical"), "{error}");
        let error = serde_json::from_str::<TlsPolicyPutRequest>(
            r#"{"key_exchange": "require-pq", "reason": "x"}"#,
        )
        .expect_err("an unknown key fails");
        assert!(error.to_string().contains("reason"), "{error}");
    }
}
