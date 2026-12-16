//! `GET`, `PUT` and `DELETE /admin/tls/key-exchange-policy` on SQLite.
//!
//! The routes keep the Postgres paths, bodies, status codes and audit rows
//! of `tls_policy_api.rs`. The row lives in `harvest_tls_policy` of the
//! control file, as it lives on the default shard of Postgres. So only the
//! control router serves the routes, as it serves the token routes.
//!
//! Each change and its success audit row commit in one writer turn of the
//! token and audit store. A failed audit insert rolls the change back. The
//! process applies the new policy only after the commit. A refused request
//! writes one failed audit row, best effort, as on Postgres.
//!
//! [`start_refresh`] reads the row every
//! [`REFRESH_TTL`](autumn_harvest::pq_tls::stored::REFRESH_TTL). A stored
//! policy beats the config of the process. A failed read keeps the policy
//! that the process has, so an unreadable file never turns `require-pq`
//! off.

use std::sync::Arc;

use autumn_harvest::audit::{
    OP_TLS_KEY_EXCHANGE_POLICY_RESET, OP_TLS_KEY_EXCHANGE_POLICY_SET, STATUS_FAILED,
    STATUS_SUCCEEDED, TARGET_TLS_POLICY,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::pq_tls::stored::{KxPolicyChange, REFRESH_TTL, StoredKxPolicy, effective};
use autumn_harvest::pq_tls::{self, KxPolicy};
use autumn_harvest_sqlite::tls_policy::{self, StoredTlsPolicy};
use autumn_harvest_sqlite::{NewAuditRow, SqliteAuthStore, SqliteError, insert_audit_row};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::rejection::JsonRejection;
use axum::http::HeaderMap;
use axum::routing::get;
use axum::{Extension, Json, Router, middleware};
use jiff::Timestamp;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::api::{HarvestApiState, map_error};
use crate::tls_policy_api::{
    ROUTE_DELETE, ROUTE_PUT, TlsPolicyChangeView, TlsPolicyPutRequest, TlsPolicyView,
    invalid_body_summary,
};

/// The path of the three routes.
const ROUTE: &str = "/admin/tls/key-exchange-policy";

/// The three routes. Each needs harvest admin, as on Postgres.
pub(super) fn routes(flags: &HarvestApiState) -> Router<()> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            ROUTE,
            get(get_policy)
                .put(put_policy)
                .delete(delete_policy)
                .route_layer(admin),
        )
        .layer(Extension(flags.clone()))
}

/// The store of the control file, or the Postgres `503` of a missing pool.
fn store(flags: &HarvestApiState) -> Result<Arc<SqliteAuthStore>, AutumnError> {
    flags.sqlite_auth_store().ok_or_else(|| {
        AutumnError::service_unavailable_msg("harvest storage pool is not configured")
    })
}

/// The Postgres error of a store error.
///
/// A rule refusal and a row that does not decode are `Config`, as on
/// Postgres. Each other error is a storage error.
fn harvest_error(error: SqliteError) -> HarvestError {
    match error {
        SqliteError::InvalidTlsPolicy(text) | SqliteError::Corrupt(text) => {
            HarvestError::Config(text)
        }
        other => HarvestError::Database(other.to_string()),
    }
}

/// The text of a `Config` error, with no prefix.
fn config_text(error: HarvestError) -> String {
    match error {
        HarvestError::Config(text) => text,
        other => other.to_string(),
    }
}

/// Run `f` on `store` on the blocking pool.
async fn blocking<T: Send + 'static>(
    store: &Arc<SqliteAuthStore>,
    f: impl FnOnce(&SqliteAuthStore) -> Result<T, HarvestError> + Send + 'static,
) -> Result<T, HarvestError> {
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || f(&store))
        .await
        .map_err(|error| HarvestError::Database(format!("a store task: {error}")))?
}

/// Decode a row that the store read.
fn decode(row: StoredTlsPolicy) -> Result<StoredKxPolicy, HarvestError> {
    StoredKxPolicy::decode(
        row.key_exchange.as_deref(),
        row.revision,
        row.updated_by,
        row.updated_at,
    )
}

/// Read the stored row of `store`.
fn read_row(store: &SqliteAuthStore) -> Result<Option<StoredKxPolicy>, HarvestError> {
    store
        .tls_policy()
        .map_err(harvest_error)?
        .map(decode)
        .transpose()
}

/// Read the stored row of the control file.
pub(super) async fn read_stored(
    flags: &HarvestApiState,
) -> Result<Option<StoredKxPolicy>, AutumnError> {
    let store = store(flags)?;
    blocking(&store, read_row).await.map_err(map_error)
}

/// `GET /admin/tls/key-exchange-policy`.
async fn get_policy(
    Extension(flags): Extension<HarvestApiState>,
) -> Result<Json<TlsPolicyView>, AutumnError> {
    let stored = read_stored(&flags).await?;
    Ok(Json(TlsPolicyView::current(stored)))
}

/// The audit fields of one request.
struct Caller {
    actor: String,
    source: String,
    request_id: Option<String>,
    operation: &'static str,
    route: &'static str,
}

impl Caller {
    fn of(
        headers: &HeaderMap,
        flags: &HarvestApiState,
        operation: &'static str,
        route: &'static str,
    ) -> Self {
        let (actor, source, request_id) = crate::api::audit_context(headers, flags);
        Self {
            actor,
            source,
            request_id,
            operation,
            route,
        }
    }

    /// The audit row of this request with `status` and `summary`.
    fn row<'a>(&'a self, status: &'a str, summary: &'a str) -> NewAuditRow<'a> {
        NewAuditRow {
            occurred_at: Timestamp::now(),
            actor: &self.actor,
            operation: self.operation,
            target_type: TARGET_TLS_POLICY,
            target_id: None,
            route_or_command: self.route,
            request_id: self.request_id.as_deref(),
            idempotency_key: None,
            status,
            error_summary: Some(summary),
            shard_id: None,
            source: &self.source,
        }
    }
}

/// Insert the audit row of a refused request.
///
/// The request keeps its own error. An audit error is logged only.
async fn audit_refusal(store: &Arc<SqliteAuthStore>, caller: Arc<Caller>, summary: String) {
    let inserted = blocking(store, move |store| {
        store
            .insert_audit(&caller.row(STATUS_FAILED, &summary))
            .map(|_| ())
            .map_err(harvest_error)
    })
    .await;
    if let Err(error) = inserted {
        tracing::warn!(
            error = %error,
            "audit insert failed for a TLS key exchange policy change"
        );
    }
}

/// Store `policy` and insert its success audit row in one writer turn.
fn commit_change(
    store: &SqliteAuthStore,
    caller: &Caller,
    policy: Option<KxPolicy>,
) -> Result<KxPolicyChange, HarvestError> {
    let mut decoded = None;
    store
        .write_tx(|conn| {
            let raw = tls_policy::store(conn, policy.map(KxPolicy::as_str), &caller.actor)?;
            let change =
                KxPolicyChange::decode(raw.old.as_deref(), raw.new.as_deref(), raw.revision)
                    .map_err(|error| SqliteError::Corrupt(config_text(error)))?;
            let summary = change.audit_summary();
            insert_audit_row(conn, &caller.row(STATUS_SUCCEEDED, &summary))?;
            decoded = Some(change);
            Ok(())
        })
        .map_err(harvest_error)?;
    decoded.ok_or_else(|| HarvestError::Database("the change was not stored".to_owned()))
}

/// Store `policy`, audit the outcome, and apply the change to this process.
async fn change(
    flags: &HarvestApiState,
    caller: Caller,
    policy: Option<KxPolicy>,
) -> Result<Json<TlsPolicyChangeView>, AutumnError> {
    let store = store(flags)?;
    let caller = Arc::new(caller);
    let turn = Arc::clone(&caller);
    match blocking(&store, move |store| commit_change(store, &turn, policy)).await {
        Ok(change) => {
            let view = TlsPolicyChangeView::applied(&change);
            pq_tls::set_policy(view.key_exchange);
            Ok(Json(view))
        }
        Err(error) => {
            let error = map_error(error);
            audit_refusal(&store, caller, error.to_string()).await;
            Err(error)
        }
    }
}

/// `PUT /admin/tls/key-exchange-policy`.
async fn put_policy(
    Extension(flags): Extension<HarvestApiState>,
    headers: HeaderMap,
    request: Result<Json<TlsPolicyPutRequest>, JsonRejection>,
) -> Result<Json<TlsPolicyChangeView>, AutumnError> {
    let caller = Caller::of(&headers, &flags, OP_TLS_KEY_EXCHANGE_POLICY_SET, ROUTE_PUT);
    // The handler takes the rejection itself. So a bad body is an audited
    // 400 of this route, not the plain-text 422 of axum.
    let request = match request {
        Ok(Json(request)) => request,
        Err(rejection) => {
            let summary = invalid_body_summary(&rejection);
            let store = store(&flags)?;
            audit_refusal(&store, Arc::new(caller), summary.clone()).await;
            return Err(map_error(HarvestError::Config(summary)));
        }
    };
    change(&flags, caller, Some(request.key_exchange())).await
}

/// `DELETE /admin/tls/key-exchange-policy`.
async fn delete_policy(
    Extension(flags): Extension<HarvestApiState>,
    headers: HeaderMap,
) -> Result<Json<TlsPolicyChangeView>, AutumnError> {
    let caller = Caller::of(
        &headers,
        &flags,
        OP_TLS_KEY_EXCHANGE_POLICY_RESET,
        ROUTE_DELETE,
    );
    change(&flags, caller, None).await
}

/// The refresh of the stored policy in one process.
///
/// A tick applies a row only when it differs from the last row that it
/// read. A file with no row then leaves the policy of the boot alone. Many
/// SQLite apps can share one process, as in a test suite. Each boot sets the
/// config policy. So a tick that applied an unchanged row would undo a
/// change that another app of the process just served.
#[derive(Default)]
pub(super) struct TlsPolicyRefresh {
    /// The last row that a tick read. `None` before a row exists.
    last: Option<StoredKxPolicy>,
}

impl TlsPolicyRefresh {
    /// Read the stored row. Returns the policy to apply, or `None` to keep
    /// the policy that the process has.
    pub(super) fn tick(&mut self, store: &SqliteAuthStore, config: KxPolicy) -> Option<KxPolicy> {
        let stored = match read_row(store) {
            Ok(stored) => stored,
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    "TLS key exchange policy refresh failed; keeping the last policy"
                );
                return None;
            }
        };
        if stored == self.last {
            return None;
        }
        let policy = effective(config, stored.as_ref());
        self.last = stored;
        Some(policy)
    }
}

/// Start the refresh of the stored policy of `store`, until the token
/// fires. The first tick runs at once.
pub(super) fn start_refresh(store: Arc<SqliteAuthStore>) -> (CancellationToken, JoinHandle<()>) {
    let stop = CancellationToken::new();
    let cancel = stop.clone();
    let task = tokio::spawn(async move {
        let mut refresh = TlsPolicyRefresh::default();
        loop {
            let turn = Arc::clone(&store);
            let ticked = tokio::task::spawn_blocking(move || {
                let policy = refresh.tick(&turn, pq_tls::config_policy());
                (refresh, policy)
            })
            .await;
            let Ok((next, policy)) = ticked else {
                tracing::warn!("the TLS key exchange policy refresh task failed");
                return;
            };
            refresh = next;
            if let Some(policy) = policy {
                pq_tls::set_policy(policy);
            }
            tokio::select! {
                () = cancel.cancelled() => return,
                () = tokio::time::sleep(REFRESH_TTL) => {}
            }
        }
    });
    (stop, task)
}

#[cfg(test)]
mod tests {
    use autumn_harvest::pq_tls::KxPolicy;
    use autumn_harvest_sqlite::{SqliteAuthStore, SqliteRuntime, tls_policy};

    use super::TlsPolicyRefresh;

    fn store(store: &SqliteAuthStore, policy: Option<&str>) {
        store
            .write_tx(|conn| tls_policy::store(conn, policy, "ops"))
            .expect("store");
    }

    /// A file where no operator stored a policy leaves the policy of the
    /// boot alone.
    #[test]
    fn a_fresh_file_leaves_the_boot_policy() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.harvest.db");
        let _runtime = SqliteRuntime::open(&path).unwrap();
        let auth = SqliteAuthStore::open(&path).unwrap();
        let mut refresh = TlsPolicyRefresh::default();
        assert_eq!(refresh.tick(&auth, KxPolicy::RequirePq), None);
    }

    /// Each stored change applies once. A reset gives the decision back to
    /// the config.
    #[test]
    fn a_stored_change_applies_at_the_next_tick() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.harvest.db");
        let _runtime = SqliteRuntime::open(&path).unwrap();
        let auth = SqliteAuthStore::open(&path).unwrap();
        let mut refresh = TlsPolicyRefresh::default();

        store(&auth, Some("require-pq"));
        assert_eq!(
            refresh.tick(&auth, KxPolicy::PreferHybrid),
            Some(KxPolicy::RequirePq)
        );
        assert_eq!(refresh.tick(&auth, KxPolicy::PreferHybrid), None);

        store(&auth, None);
        assert_eq!(
            refresh.tick(&auth, KxPolicy::PreferHybrid),
            Some(KxPolicy::PreferHybrid)
        );
    }

    /// An unreadable table keeps the last policy that the process read. An
    /// outage must never turn `require-pq` off.
    #[test]
    fn an_unreadable_table_keeps_the_last_policy() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.harvest.db");
        let _runtime = SqliteRuntime::open(&path).unwrap();
        let auth = SqliteAuthStore::open(&path).unwrap();
        let mut refresh = TlsPolicyRefresh::default();
        store(&auth, Some("require-pq"));
        assert_eq!(
            refresh.tick(&auth, KxPolicy::PreferHybrid),
            Some(KxPolicy::RequirePq)
        );

        let conn = autumn_harvest_sqlite::Connection::open(&path).unwrap();
        conn.execute_batch("DROP TABLE harvest_tls_policy").unwrap();
        assert_eq!(refresh.tick(&auth, KxPolicy::PreferHybrid), None);
    }
}
