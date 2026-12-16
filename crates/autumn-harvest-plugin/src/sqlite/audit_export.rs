//! The audit export of a SQLite app (issue #953).
//!
//! It is the twin of the Postgres exporter and of `api/audit_export.rs`.
//! The audit rows live in the control file, so one exporter streams them as
//! shard 0. The claim and the apply each run in one writer turn of the
//! token and audit store. The delivery runs on this task, so no writer turn
//! waits for the sink.
//!
//! The four routes keep the Postgres paths, bodies, status codes and audit
//! rows. Each mutation and its audit row commit in one writer turn, as on
//! Postgres, where both share one transaction on the target shard.

use std::sync::Arc;
use std::time::Duration;

use autumn_harvest::audit::{
    OP_AUDIT_EXPORT_DECOMMISSION, OP_AUDIT_EXPORT_REACTIVATE, OP_AUDIT_EXPORT_REDRIVE,
    STATUS_FAILED, STATUS_SUCCEEDED, TARGET_AUDIT_EXPORT,
};
use autumn_harvest::audit_export::{
    ClaimedBatch, DecommissionOutcome, ExportOutcome, ReactivateOutcome, RewindOutcome,
    RewindRequest, deliver_claim, read_global_audit_export_config,
};
use autumn_harvest_sqlite::audit_export::{
    FILE_SHARD, decommission_cursor_locked, reactivate_cursor_locked, redrive_recovery_counts,
    redrive_window_truncated, rewind_cursor_locked,
};
use autumn_harvest_sqlite::{NewAuditRow, SqliteAuthStore, SqliteResult, insert_audit_row};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router, middleware};
use jiff::Timestamp;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::api::HarvestApiState;

/// The four audit export routes. They read the store of the control file,
/// so no tenant route serves them, as the token routes.
pub(super) fn routes(flags: &HarvestApiState) -> Router<()> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/admin/audit-export",
            get(status).route_layer(admin.clone()),
        )
        .route(
            "/admin/audit-export/redrive",
            post(redrive).route_layer(admin.clone()),
        )
        .route(
            "/admin/audit-export/decommission",
            post(decommission).route_layer(admin.clone()),
        )
        .route(
            "/admin/audit-export/reactivate",
            post(reactivate).route_layer(admin),
        )
        .layer(Extension(flags.clone()))
}

/// The store of the control file, or the Postgres `503` of a missing pool.
fn store(flags: &HarvestApiState) -> Result<Arc<SqliteAuthStore>, AutumnError> {
    flags.sqlite_auth_store().ok_or_else(|| {
        AutumnError::service_unavailable_msg("harvest storage pool is not configured")
    })
}

/// Run `f` on `store` on the blocking pool.
async fn blocking<T: Send + 'static>(
    store: &Arc<SqliteAuthStore>,
    f: impl FnOnce(&SqliteAuthStore) -> SqliteResult<T> + Send + 'static,
) -> Result<T, String> {
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || f(&store))
        .await
        .map_err(|error| format!("a store task: {error}"))?
        .map_err(|error| error.to_string())
}

/// `GET /admin/audit-export`.
///
/// A file is one shard. With no cursor, the shard reports `NOT_STARTED`
/// and keeps its live backlog, as on Postgres.
async fn status(Extension(flags): Extension<HarvestApiState>) -> Result<Json<Value>, AutumnError> {
    let store = store(&flags)?;
    let now = Timestamp::now();
    let shard = blocking(&store, move |store| {
        if let Some(status) = store.audit_export_status(FILE_SHARD, now)? {
            return Ok(json!(status));
        }
        let (pending, lag) = store.audit_pending_and_lag(0, now)?;
        Ok(json!({
            "shard": FILE_SHARD,
            "cursor_seq": 0,
            "last_assigned_seq": 0,
            "pending_records": pending,
            "lag_seconds": lag,
            "delivery_state": "NOT_STARTED",
            "consecutive_failures": 0,
            "last_status": Value::Null,
            "last_error": Value::Null,
            "last_delivered_at": Value::Null,
            "next_attempt_at": Value::Null,
        }))
    })
    .await
    .map_err(AutumnError::service_unavailable_msg)?;
    Ok(Json(json!({
        "sink_configured": autumn_harvest::audit_export::is_configured(),
        "shards": [shard],
        "status": "complete",
        "unavailable_shards": [],
    })))
}

/// The body of `POST /admin/audit-export/redrive`, as on Postgres.
#[derive(Debug, Deserialize)]
struct SqliteAuditExportRedriveRequest {
    /// The shard whose cursor to rewind.
    shard: i32,
    /// Rewind to this seq: records with `seq > to_seq` export again.
    to_seq: Option<i64>,
    /// Rewind so each record at or after this instant exports again.
    #[serde(
        default,
        deserialize_with = "autumn_harvest::time::parse::de::optional"
    )]
    before: Option<Timestamp>,
}

/// The body of the decommission and reactivate routes, as on Postgres.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SqliteAuditExportShardRequest {
    /// The shard whose cursor to retire or reactivate.
    shard: i32,
}

/// Appended to the redrive audit detail and refusal when retention cut the
/// window. The Postgres route uses the same text.
const TRUNCATED_NOTE: &str = "; retention already purged records at or after the requested \
                              instant, so the window is incomplete";

/// The fields of one audit row of these routes.
#[derive(Clone, Copy)]
struct RouteRow<'a> {
    operation: &'a str,
    route: &'a str,
    target: &'a str,
    shard: i32,
}

/// The audit context of a request: actor, source and request id.
struct Caller {
    actor: String,
    source: String,
    request_id: Option<String>,
}

impl Caller {
    fn of(headers: &HeaderMap, flags: &HarvestApiState) -> Self {
        let (actor, source, request_id) = crate::api::audit_context(headers, flags);
        Self {
            actor,
            source,
            request_id,
        }
    }

    /// The audit row of `row` with `status` and `detail`.
    fn row<'a>(
        &'a self,
        row: &RouteRow<'a>,
        status: &'a str,
        detail: Option<&'a str>,
    ) -> NewAuditRow<'a> {
        NewAuditRow {
            occurred_at: Timestamp::now(),
            actor: &self.actor,
            operation: row.operation,
            target_type: TARGET_AUDIT_EXPORT,
            target_id: Some(row.target),
            route_or_command: row.route,
            request_id: self.request_id.as_deref(),
            idempotency_key: None,
            status,
            error_summary: detail,
            shard_id: Some(row.shard),
            source: &self.source,
        }
    }
}

/// Run `apply` and its audit row in one writer turn of the shard store.
///
/// `apply` returns its outcome, the status and the detail of its row. A
/// shard other than the one of the file is not configured, as a Postgres
/// shard with no pool. On an error the turn rolls back. The route then
/// records the attempt, best effort, and answers `503`, as on Postgres.
async fn audited<T: Send + 'static>(
    store: &Arc<SqliteAuthStore>,
    caller: Arc<Caller>,
    row: RouteRow<'static>,
    target: String,
    apply: impl FnOnce(
        &autumn_harvest_sqlite::Connection,
    ) -> SqliteResult<(T, &'static str, Option<String>)>
    + Send
    + 'static,
) -> Result<T, Box<Response>> {
    let shard = row.shard;
    let result = if shard == FILE_SHARD {
        let turn_caller = Arc::clone(&caller);
        let turn_target = target.clone();
        blocking(store, move |store| {
            store.write_tx(|conn| {
                let (outcome, status, detail) = apply(conn)?;
                let row = RouteRow {
                    target: &turn_target,
                    ..row
                };
                insert_audit_row(conn, &turn_caller.row(&row, status, detail.as_deref()))?;
                Ok(outcome)
            })
        })
        .await
        .map_err(|error| format!("shard {shard}: {error}"))
    } else {
        Err(format!("shard {shard} is not configured"))
    };
    let error = match result {
        Ok(value) => return Ok(value),
        Err(error) => error,
    };
    let summary = error.clone();
    let failed = blocking(store, move |store| {
        let row = RouteRow {
            target: &target,
            ..row
        };
        store
            .insert_audit(&caller.row(&row, STATUS_FAILED, Some(&summary)))
            .map(|_| ())
    })
    .await;
    if let Err(audit_err) = failed {
        tracing::error!(
            error = %audit_err,
            operation = row.operation,
            "audit insert failed for a failed audit export route"
        );
    }
    tracing::error!(error = %error, operation = row.operation, "audit export route failed");
    Err(Box::new(
        AutumnError::service_unavailable_msg(error).into_response(),
    ))
}

/// A redrive outcome and what the file can still send of it.
struct RedriveApplied {
    outcome: RewindOutcome,
    recoverable_records: i64,
    already_purged_records: i64,
    window_truncated: bool,
}

/// `POST /admin/audit-export/redrive`.
///
/// Exactly one of `to_seq` and `before` is required. A cursor moves back
/// only. The rewind, its counts and its audit row share one writer turn.
/// So a purge cannot change the counts that the response reports.
#[allow(clippy::too_many_lines)] // one mutation and its bound audit write
async fn redrive(
    headers: HeaderMap,
    Extension(flags): Extension<HarvestApiState>,
    Json(request): Json<SqliteAuditExportRedriveRequest>,
) -> Response {
    let (target, requested) = match (request.to_seq, request.before) {
        (Some(seq), None) => (RewindRequest::Seq(seq), format!("to_seq={seq}")),
        (None, Some(before)) => (
            RewindRequest::Before(before),
            format!("before={}", autumn_harvest::time::rfc3339(before)),
        ),
        (Some(_), Some(_)) => {
            return AutumnError::bad_request_msg(
                "supply exactly one of to_seq or before, not both",
            )
            .into_response();
        }
        (None, None) => {
            return AutumnError::bad_request_msg("supply exactly one of to_seq or before")
                .into_response();
        }
    };
    let store = match store(&flags) {
        Ok(store) => store,
        Err(error) => return error.into_response(),
    };
    let caller = Arc::new(Caller::of(&headers, &flags));
    let shard = request.shard;
    let row = RouteRow {
        operation: OP_AUDIT_EXPORT_REDRIVE,
        route: "POST /admin/audit-export/redrive",
        target: "",
        shard,
    };
    let applied = audited(
        &store,
        caller,
        row,
        format!("shard={shard};{requested}"),
        move |conn| {
            let outcome = rewind_cursor_locked(conn, shard, target, Timestamp::now())?;
            let (recoverable_records, already_purged_records) =
                redrive_recovery_counts(conn, outcome)?;
            let window_truncated = redrive_window_truncated(conn, target, outcome)?;
            let (status, detail) = redrive_row(outcome, already_purged_records, window_truncated);
            let applied = RedriveApplied {
                outcome,
                recoverable_records,
                already_purged_records,
                window_truncated,
            };
            Ok((applied, status, Some(detail)))
        },
    )
    .await;
    let applied = match applied {
        Ok(applied) => applied,
        Err(response) => return *response,
    };
    let note = if applied.window_truncated {
        TRUNCATED_NOTE
    } else {
        ""
    };
    match applied.outcome {
        RewindOutcome::Rewound { from, to } => Json(json!({
            "shard": shard,
            "outcome": "rewound",
            "from": from,
            "to": to,
            "recoverable_records": applied.recoverable_records,
            "already_purged_records": applied.already_purged_records,
            "window_truncated": applied.window_truncated,
        }))
        .into_response(),
        RewindOutcome::NoOp { cursor, requested } => AutumnError::bad_request_msg(format!(
            "refusing to move shard {shard}'s audit-export cursor to {requested} (it is at \
             {cursor}); a cursor may only be rewound, since advancing it would mark records \
             delivered that never were{note}"
        ))
        .into_response(),
        RewindOutcome::NotConfigured => AutumnError::not_found_msg(format!(
            "shard {shard} has no live audit-export cursor: audit export has either never run \
             there or has been retired. A retired shard cannot be redriven — its records are no \
             longer protected from retention and no exporter is running to ship them; \
             re-enable export first"
        ))
        .into_response(),
    }
}

/// The status and the detail of the audit row of a redrive, as on Postgres.
///
/// Only a rewind that moved the cursor succeeds. A refused request changed
/// nothing, so its row is `failed`.
fn redrive_row(
    outcome: RewindOutcome,
    already_purged_records: i64,
    window_truncated: bool,
) -> (&'static str, String) {
    let note = if window_truncated { TRUNCATED_NOTE } else { "" };
    match outcome {
        RewindOutcome::Rewound { from, to } => {
            let detail = if already_purged_records > 0 {
                format!(
                    "cursor rewound from {from} to {to}; {already_purged_records} of {} records \
                     in that window were already purged by retention and cannot be re-exported",
                    from - to
                )
            } else {
                format!("cursor rewound from {from} to {to}")
            };
            (STATUS_SUCCEEDED, format!("{detail}{note}"))
        }
        RewindOutcome::NoOp { cursor, requested } => (
            STATUS_FAILED,
            format!(
                "refused: cursor is at {cursor}, requested {requested}; a cursor may only be \
                 rewound{note}"
            ),
        ),
        RewindOutcome::NotConfigured => (
            STATUS_FAILED,
            "refused: shard has no audit-export cursor".to_owned(),
        ),
    }
}

/// The `404` of a shard with no cursor, as on Postgres.
fn no_cursor(shard: i32) -> Response {
    AutumnError::not_found_msg(format!(
        "shard {shard} has no audit-export cursor: audit export has never run there"
    ))
    .into_response()
}

/// The `200` body of a lifecycle move.
fn moved(shard: i32, outcome: &str) -> Response {
    Json(json!({ "shard": shard, "outcome": outcome })).into_response()
}

/// `POST /admin/audit-export/decommission`.
///
/// The retirement and its audit row share one writer turn. Retention never
/// purges that row, so it stays readable on `GET /admin/audit`. A file is
/// the default shard, so the Postgres copy on the default shard is not
/// needed.
async fn decommission(
    headers: HeaderMap,
    Extension(flags): Extension<HarvestApiState>,
    Json(request): Json<SqliteAuditExportShardRequest>,
) -> Response {
    let store = match store(&flags) {
        Ok(store) => store,
        Err(error) => return error.into_response(),
    };
    let shard = request.shard;
    let row = RouteRow {
        operation: OP_AUDIT_EXPORT_DECOMMISSION,
        route: "POST /admin/audit-export/decommission",
        target: "",
        shard,
    };
    let outcome = audited(
        &store,
        Arc::new(Caller::of(&headers, &flags)),
        row,
        format!("shard={shard}"),
        move |conn| {
            let outcome = decommission_cursor_locked(conn, shard, Timestamp::now())?;
            let (status, detail) = match outcome {
                DecommissionOutcome::Retired => (STATUS_SUCCEEDED, None),
                DecommissionOutcome::AlreadyRetired => (
                    STATUS_SUCCEEDED,
                    Some("no-op: shard was already retired".to_owned()),
                ),
                DecommissionOutcome::NotConfigured => (
                    STATUS_FAILED,
                    Some("refused: shard has no audit-export cursor".to_owned()),
                ),
            };
            Ok((outcome, status, detail))
        },
    )
    .await;
    match outcome {
        Err(response) => *response,
        Ok(DecommissionOutcome::Retired) => moved(shard, "retired"),
        Ok(DecommissionOutcome::AlreadyRetired) => moved(shard, "already_retired"),
        Ok(DecommissionOutcome::NotConfigured) => no_cursor(shard),
    }
}

/// `POST /admin/audit-export/reactivate`.
///
/// The inverse of the decommission, audited the same way. The exporter
/// never reactivates a retired cursor, so this route is the only way back.
async fn reactivate(
    headers: HeaderMap,
    Extension(flags): Extension<HarvestApiState>,
    Json(request): Json<SqliteAuditExportShardRequest>,
) -> Response {
    let store = match store(&flags) {
        Ok(store) => store,
        Err(error) => return error.into_response(),
    };
    let shard = request.shard;
    let row = RouteRow {
        operation: OP_AUDIT_EXPORT_REACTIVATE,
        route: "POST /admin/audit-export/reactivate",
        target: "",
        shard,
    };
    let outcome = audited(
        &store,
        Arc::new(Caller::of(&headers, &flags)),
        row,
        format!("shard={shard}"),
        move |conn| {
            let outcome = reactivate_cursor_locked(conn, shard, Timestamp::now())?;
            let (status, detail) = match outcome {
                ReactivateOutcome::Reactivated => (STATUS_SUCCEEDED, None),
                ReactivateOutcome::AlreadyActive => (
                    STATUS_SUCCEEDED,
                    Some("no-op: shard was already active".to_owned()),
                ),
                ReactivateOutcome::NotConfigured => (
                    STATUS_FAILED,
                    Some("refused: shard has no audit-export cursor".to_owned()),
                ),
            };
            Ok((outcome, status, detail))
        },
    )
    .await;
    match outcome {
        Err(response) => *response,
        Ok(ReactivateOutcome::Reactivated) => moved(shard, "reactivated"),
        Ok(ReactivateOutcome::AlreadyActive) => moved(shard, "already_active"),
        Ok(ReactivateOutcome::NotConfigured) => no_cursor(shard),
    }
}

/// What one turn of the exporter did.
#[derive(Debug, PartialEq, Eq)]
enum Turn {
    /// The sink acknowledged a batch.
    Sent,
    /// Nothing was due, or the turn failed. The exporter waits one interval.
    Idle,
    /// The stop token fired.
    Stopped,
}

/// Start the exporter of `store`, until the token fires.
///
/// It claims every `every`, and again at once after a sent batch.
pub(super) fn start(
    store: Arc<SqliteAuthStore>,
    every: Duration,
) -> (CancellationToken, JoinHandle<()>) {
    let stop = CancellationToken::new();
    let task = tokio::spawn(pump(store, every, stop.clone()));
    (stop, task)
}

/// Run turns until the stop token fires.
async fn pump(store: Arc<SqliteAuthStore>, every: Duration, stop: CancellationToken) {
    loop {
        match turn(&store, &stop).await {
            Turn::Stopped => return,
            // A batch went out, so more rows can be due. Claim again now.
            Turn::Sent => {
                tokio::task::yield_now().await;
                continue;
            }
            Turn::Idle => {}
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(every) => {}
        }
    }
}

/// Claim, deliver and apply one batch.
///
/// Each turn reads the process config, as the Postgres scanner does on each
/// tick. So a replaced sink gets the backlog, and a cleared config sends
/// nothing. The claim and the delivery use the one config of the turn.
async fn turn(store: &Arc<SqliteAuthStore>, stop: &CancellationToken) -> Turn {
    let config = read_global_audit_export_config();
    store.set_audit_export_configured(config.is_some());
    let Some(config) = config else {
        return Turn::Idle;
    };
    let claim_config = Arc::clone(&config);
    let claim = blocking(store, move |store| {
        store.claim_audit_export(FILE_SHARD, &claim_config, Timestamp::now())
    })
    .await;
    let claim = match claim {
        Err(error) => {
            tracing::warn!(%error, "the audit export claim failed; the exporter waits one interval");
            return Turn::Idle;
        }
        Ok(None) => return Turn::Idle,
        Ok(Some(claim)) => claim,
    };
    // The scanner of Postgres bounds the delivery by the lease itself. The
    // apply is guarded by the epoch, so a late apply moves nothing.
    let outcome = tokio::select! {
        () = stop.cancelled() => None,
        outcome = deliver_claim(&config, &claim, Duration::ZERO) => Some(outcome),
    };
    let Some(outcome) = outcome else {
        release(store, claim).await;
        return Turn::Stopped;
    };
    apply(store, claim, outcome).await
}

/// Release `claim`, so the next start sends the same rows at once.
async fn release(store: &Arc<SqliteAuthStore>, claim: ClaimedBatch) {
    if let Err(error) = blocking(store, move |store| {
        store.release_audit_export(&claim, Timestamp::now())
    })
    .await
    {
        tracing::warn!(%error, "the audit export claim was not released");
    }
}

/// Apply `outcome` to the cursor of `claim`.
async fn apply(store: &Arc<SqliteAuthStore>, claim: ClaimedBatch, outcome: ExportOutcome) -> Turn {
    let sent = matches!(outcome, ExportOutcome::Advance { .. });
    match blocking(store, move |store| {
        store.apply_audit_export(&claim, &outcome, Timestamp::now())
    })
    .await
    {
        Ok(true) if sent => Turn::Sent,
        Ok(_) => Turn::Idle,
        Err(error) => {
            tracing::warn!(%error, "the audit export apply failed; the batch goes again");
            Turn::Idle
        }
    }
}
