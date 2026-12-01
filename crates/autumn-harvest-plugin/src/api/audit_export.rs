//! Audit export routes.

use super::audit_list::audit_context;
use super::db_access::acquire_conn;
use super::list_query::observe_shards;
use super::state::HarvestApiState;
use crate::shard_fanout;
use autumn_harvest::audit::{
    self, OP_AUDIT_EXPORT_DECOMMISSION, OP_AUDIT_EXPORT_REACTIVATE, OP_AUDIT_EXPORT_REDRIVE,
    STATUS_FAILED, STATUS_SUCCEEDED, TARGET_AUDIT_EXPORT,
};
use autumn_harvest::models::NewAuditRecord;
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::response::IntoResponse;
use axum::{Extension, Json};
use serde::Deserialize;
use serde_json::Value;

// ── Audit export to an external sink (issue #953) ────────────────────────────
//
// Two routes: a read-only status view and an admin-gated, audited redrive.
// Both are shard-aware because the export cursor is per-shard, living in that
// shard's own database alongside the audit rows it tracks.

/// `GET /admin/audit-export` — per-shard audit-export cursor position, lag,
/// delivery state, and last error (issue #953 AC7).
///
/// Cross-shard and `shard_fanout`-based like every other admin read. An
/// unreachable shard degrades the response to `partial` and is named in
/// `unavailable_shards`. The whole read does not fail, so one bad shard never
/// hides the compliance posture of the other shards.
///
/// A shard with no cursor row yet reports `delivery_state: "NOT_STARTED"`. It
/// deliberately keeps its live `pending_records`/`lag_seconds`. "The exporter
/// has never run here and 40k records are waiting" is precisely the state an
/// operator needs to see. Omitting the shard would hide it.
///
/// Admin-gated and read-only: the response carries `actor`-adjacent
/// compliance posture but no audit record contents.
pub(super) async fn audit_export_status_handler(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Value>, AutumnError> {
    let observations = observe_shards(&api_state, |shard_id, mut conn| async move {
        let now = jiff::Timestamp::now();
        match ::autumn_harvest::audit_export::export_status(&mut conn, shard_id, now).await {
            Ok(Some(status)) => Ok(vec![serde_json::json!(status)]),
            Ok(None) => {
                // No cursor row: the exporter has never claimed this shard.
                // Still report the backlog it would face.
                let (pending, lag) =
                    ::autumn_harvest::audit_export::pending_and_lag(&mut conn, 0, now)
                        .await
                        .map_err(|e| e.to_string())?;
                Ok(vec![serde_json::json!({
                    "shard": shard_id,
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
                })])
            }
            Err(e) => Err(e.to_string()),
        }
    })
    .await?;

    let mut collected = shard_fanout::collect_fanout_rows(observations);
    collected
        .rows
        .sort_by_key(|row| row["shard"].as_i64().unwrap_or(0));

    Ok(Json(serde_json::json!({
        // Whether THIS process has an audit sink installed. A `false` here
        // with a growing `pending_records` signals that export was configured
        // on the web app but not on the worker fleet. Nothing else shows that.
        "sink_configured": ::autumn_harvest::audit_export::is_configured(),
        "shards": collected.rows,
        "status": collected.status,
        "unavailable_shards": collected.unavailable_shards,
    })))
}

#[derive(Debug, Deserialize)]
pub(super) struct AuditExportRedriveRequest {
    /// Shard whose cursor to rewind.
    shard: i32,
    /// Rewind to this exact sequence: records with `seq > to_seq` re-export.
    to_seq: Option<i64>,
    /// Rewind so every record at or after this instant re-exports.
    #[serde(
        default,
        deserialize_with = "autumn_harvest::time::parse::de::optional"
    )]
    before: Option<jiff::Timestamp>,
}

/// Appended to the redrive audit detail and refusal when retention cut the window.
const TRUNCATED_NOTE: &str = "; retention already purged records at or after the requested \
                              instant, so the window is incomplete";

/// What `rewind_cursor_locked` decided, plus how much of it the database can
/// actually deliver (issue #1267).
///
/// `recoverable_records` and `already_purged_records` are `0` unless
/// `outcome` is [`RewindOutcome::Rewound`][rw]; a refused rewind moved
/// nothing, so there is no window to measure.
///
/// [rw]: ::autumn_harvest::audit_export::RewindOutcome::Rewound
struct RedriveApplied {
    outcome: ::autumn_harvest::audit_export::RewindOutcome,
    recoverable_records: i64,
    already_purged_records: i64,
    /// Retention purged records a `before` request named (issue #1508).
    window_truncated: bool,
}

/// `POST /admin/audit-export/redrive` — rewind one shard's export cursor so
/// already-delivered audit records are re-exported after sink-side data loss
/// (issue #953 AC6).
///
/// Exactly one of `to_seq` or `before` must be supplied. Re-exported records
/// are **byte-identical**. The export sequence is never re-stamped. So a record
/// carries the same `(shard, seq)` and the same JSON on every delivery, and the
/// receiver dedupes.
///
/// A cursor may only ever move **backwards**. A request that would move it
/// forward, or leave it in place, is refused with `400`. Advancing it would
/// mark records as delivered that never were. That is the exact gap this
/// feature exists to make impossible.
///
/// **The rewind and its audit record are one transaction on one connection**
/// (issue #953). The audit row goes through the connection that holds the
/// cursor lock, into the `harvest_audit_log` of the *target shard*. Every
/// other audited route here writes to the default shard instead. This route
/// deliberately does not, for two reasons:
///
/// 1. **Atomicity is real, not approximate.** A second connection's insert
///    commits independently, so the two could disagree in either direction. A
///    committed `SUCCEEDED` row could claim a rewind that then failed to
///    commit. Or a rewind could have no trail. Same connection, same
///    transaction, one outcome.
/// 2. **It cannot self-deadlock.** `acquire_conn` is an unbounded `pool.get()`.
///    A redrive of the *default* shard already holds one connection from the
///    default pool. Asking that pool for a second one parks forever on a small
///    pool, while it holds the cursor lock.
///
/// The audit row is shard-local anyway. It describes a shard-scoped mutation
/// and carries that shard's id. That shard's own exporter picks it up, so it
/// reaches the SIEM like every other audit record.
///
/// **The response reports what it can actually deliver, not the full window
/// asked for** (issue #1267). Retention does not take the cursor row's lock.
/// A sweep can read the pre-rewind cursor and purge part of the window this
/// redrive is about to promise back. `recoverable_records` counts, inside
/// this same transaction, the `(to, from]` rows that still exist.
/// `already_purged_records` is the rest of the window. Those records are
/// gone before this redrive could reach them.
#[allow(clippy::too_many_lines)] // one mutation + its bound audit write
pub(super) async fn audit_export_redrive_handler(
    headers: axum::http::HeaderMap,
    Extension(api_state): Extension<HarvestApiState>,
    Json(request): Json<AuditExportRedriveRequest>,
) -> impl axum::response::IntoResponse {
    let (target, requested) = match (request.to_seq, request.before) {
        (Some(seq), None) => (
            ::autumn_harvest::audit_export::RewindRequest::Seq(seq),
            format!("to_seq={seq}"),
        ),
        (None, Some(before)) => (
            ::autumn_harvest::audit_export::RewindRequest::Before(before),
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

    // Mirrors `observe_shards`: a missing storage pool is a 503, not a 400. The
    // two audit-export routes must agree on what "storage is not configured"
    // looks like.
    let Ok(pool) = api_state.storage_pool() else {
        return AutumnError::service_unavailable_msg("harvest storage pool is not configured")
            .into_response();
    };
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /admin/audit-export/redrive";

    // The audit row's target names BOTH the shard and the position asked for.
    // A redrive is the one operation here that can trigger a mass re-export.
    // "alice redrove shard 5" without the position is no use to an auditor.
    let target_label = format!("shard={};{requested}", request.shard);

    let shard_pool = pool.exact_pool_for(::autumn_harvest::types::ShardId::new(request.shard));

    let applied: Result<RedriveApplied, String> = match shard_pool {
        Some(shard_pool) => match acquire_conn(shard_pool).await {
            Ok(mut conn) => {
                let actor = actor.clone();
                let source = source.clone();
                let request_id = request_id.clone();
                let target_label = target_label.clone();
                // Pinned to READ COMMITTED, not inherited (issue #1267,
                // matching `queue::claim_task`, `activity_pause`,
                // `queue_pause`, the timeout enforcer, and the scheduler).
                // The recoverable-records count below depends on seeing a
                // retention purge that commits after this transaction's
                // first statement. Under READ COMMITTED each statement gets
                // a fresh snapshot, so that holds. Under REPEATABLE READ (or
                // SERIALIZABLE), every statement shares one snapshot instead,
                // taken at the cursor's `FOR UPDATE`. A purge committed after
                // that point would stay invisible to the count. It would
                // silently report full recovery of records already gone.
                // Pinning the level on `BEGIN` keeps the guarantee
                // independent of an operator's
                // `default_transaction_isolation` setting.
                let mut tx = conn.build_transaction().read_committed();
                Box::pin(tx.run::<
                    RedriveApplied,
                    ::autumn_harvest::error::HarvestError,
                    _,
                >(async |conn| {
                    let outcome = ::autumn_harvest::audit_export::rewind_cursor_locked(
                        conn,
                        request.shard,
                        target,
                        jiff::Timestamp::now(),
                    )
                    .await?;

                    // A rewind that moved the cursor promises to redeliver
                    // `(to, from]`. Retention does not take the cursor row's
                    // lock. Part of that window can already be gone (issue
                    // #1267). Count what survives, in this same transaction,
                    // before the response claims anything.
                    let (recoverable_records, already_purged_records) =
                        ::autumn_harvest::audit_export::redrive_recovery_counts(conn, outcome)
                            .await?;

                    // A `before` window comes from surviving rows, so the
                    // counts above cannot see a purged prefix (issue #1508).
                    let window_truncated = ::autumn_harvest::audit_export::redrive_window_truncated(
                        conn, target, outcome,
                    )
                    .await?;

                    // Only a rewind that actually moved the cursor is a
                    // SUCCEEDED privileged action. A refused request changed
                    // nothing and must not read as one in the trail.
                    let (status, detail) = match &outcome {
                        ::autumn_harvest::audit_export::RewindOutcome::Rewound { from, to } => {
                            let mut detail = if already_purged_records > 0 {
                                format!(
                                    "cursor rewound from {from} to {to}; {already_purged_records} \
                                     of {} records in that window were already purged by \
                                     retention and cannot be re-exported",
                                    from - to
                                )
                            } else {
                                format!("cursor rewound from {from} to {to}")
                            };
                            if window_truncated {
                                detail.push_str(TRUNCATED_NOTE);
                            }
                            (STATUS_SUCCEEDED, Some(detail))
                        }
                        ::autumn_harvest::audit_export::RewindOutcome::NoOp {
                            cursor,
                            requested,
                        } => (
                            STATUS_FAILED,
                            Some(format!(
                                "refused: cursor is at {cursor}, requested {requested}; a \
                                 cursor may only be rewound{}",
                                if window_truncated { TRUNCATED_NOTE } else { "" }
                            )),
                        ),
                        ::autumn_harvest::audit_export::RewindOutcome::NotConfigured => (
                            STATUS_FAILED,
                            Some("refused: shard has no audit-export cursor".to_string()),
                        ),
                    };
                    let ar = NewAuditRecord {
                        actor: &actor,
                        operation: OP_AUDIT_EXPORT_REDRIVE,
                        target_type: TARGET_AUDIT_EXPORT,
                        target_id: Some(target_label.as_str()),
                        route_or_command: route,
                        request_id: request_id.as_deref(),
                        idempotency_key: None,
                        status,
                        error_summary: detail.as_deref(),
                        shard_id: Some(request.shard),
                        source: &source,
                    };
                    // Same `conn`, same transaction as the rewind above.
                    audit::insert_audit(conn, &ar).await?;
                    Ok(RedriveApplied {
                        outcome,
                        recoverable_records,
                        already_purged_records,
                        window_truncated,
                    })
                }))
                .await
                .map_err(|e: ::autumn_harvest::error::HarvestError| e.to_string())
            }
            Err(e) => Err(format!("shard {}: {e}", request.shard)),
        },
        None => Err(format!("shard {} is not configured", request.shard)),
    };

    let applied = match applied {
        Ok(applied) => applied,
        Err(error) => {
            // The transaction rolled back (or never opened), so nothing was
            // applied and there is no mutation to leave unrecorded. Record the
            // *attempt* on the default shard, best effort — this is the one
            // path where the target shard may be exactly what is unreachable.
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_AUDIT_EXPORT_REDRIVE,
                target_type: TARGET_AUDIT_EXPORT,
                target_id: Some(target_label.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(error.as_str()),
                shard_id: Some(request.shard),
                source: &source,
            };
            if let Ok(mut conn) = acquire_conn(pool.default_pool()).await
                && let Err(audit_err) = audit::insert_audit(&mut conn, &ar).await
            {
                tracing::error!(
                    error = %audit_err,
                    "audit insert failed for a failed audit_export.redrive"
                );
            }
            tracing::error!(error = %error, "audit_export.redrive failed");
            return AutumnError::service_unavailable_msg(error).into_response();
        }
    };

    match applied.outcome {
        ::autumn_harvest::audit_export::RewindOutcome::Rewound { from, to } => (
            axum::http::StatusCode::OK,
            axum::Json(serde_json::json!({
                "shard": request.shard,
                "outcome": "rewound",
                "from": from,
                "to": to,
                "recoverable_records": applied.recoverable_records,
                "already_purged_records": applied.already_purged_records,
                "window_truncated": applied.window_truncated,
            })),
        )
            .into_response(),
        ::autumn_harvest::audit_export::RewindOutcome::NoOp { cursor, requested } => {
            AutumnError::bad_request_msg(format!(
                "refusing to move shard {}'s audit-export cursor to {requested} (it is at \
                 {cursor}); a cursor may only be rewound, since advancing it would mark \
                 records delivered that never were{}",
                request.shard,
                if applied.window_truncated {
                    TRUNCATED_NOTE
                } else {
                    ""
                }
            ))
            .into_response()
        }
        ::autumn_harvest::audit_export::RewindOutcome::NotConfigured => {
            AutumnError::not_found_msg(format!(
                "shard {} has no live audit-export cursor: audit export has either never \
                 run there or has been retired. A retired shard cannot be redriven — its \
                 records are no longer protected from retention and no exporter is \
                 running to ship them; re-enable export first",
                request.shard
            ))
            .into_response()
        }
    }
}

/// Body of `POST /admin/audit-export/decommission` and
/// `POST /admin/audit-export/reactivate` (issue #1273).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AuditExportShardRequest {
    /// Shard whose export cursor to retire or reactivate.
    shard: i32,
}

/// `POST /admin/audit-export/decommission` — retire one shard's audit-export
/// cursor, permitting retention to purge its aged records (issue #953, issue
/// #1273).
///
/// This is the audited front door for what `audit_export::decommission_cursor`
/// used to be a bare library call for. Retirement discards the compliance
/// guarantee over any record the shard has not yet shipped. An auditor must
/// be able to name who authorised that. This route makes the action
/// admin-gated and audited, exactly like [`audit_export_redrive_handler`].
///
/// **The retirement and its audit record are one transaction on one
/// connection**, on the *target shard's* connection. Same reasons as the
/// redrive route: a second connection's insert would commit independently
/// (breaking atomicity). Also, a second connection from the default pool,
/// while holding one from the target's, can self-deadlock when the target
/// IS the default shard.
///
/// A shard already retired, or never configured, changes nothing but is
/// still audited. An auditor needs the record of the request, not only of
/// requests that had an effect.
///
/// **The atomic record above lands on the shard whose own exporter this
/// call just stopped** (issue #1273). So it can never reach the SIEM. In a
/// single-shard deployment that shard is also the only one there is, so there
/// is no other exportable destination to fall back to.
///
/// What makes this route's guarantee true anyway is
/// [`crate::audit::purge_old_audit_records`]: it never purges an
/// `audit_export.decommission` or `.reactivate` row, on any shard, live or
/// retired. So the atomic record survives forever and stays readable via
/// `GET /audit` on the target shard, even though it may never leave that
/// shard's own database.
///
/// **A genuine retirement also writes a second, best-effort audit record on
/// the default shard**, when that differs from the target. The default
/// shard keeps exporting, so its copy has a real chance of reaching the
/// SIEM. This is an opportunistic improvement, not the correctness
/// guarantee: a failure here is logged and does not fail the request. The
/// atomic record's permanence, above, already makes this action's
/// compliance trail durable on its own. Skipped when the target already IS
/// the default shard, where a second copy would be redundant with the
/// first.
#[allow(clippy::too_many_lines)] // one mutation + its bound audit write
pub(super) async fn audit_export_decommission_handler(
    headers: axum::http::HeaderMap,
    Extension(api_state): Extension<HarvestApiState>,
    Json(request): Json<AuditExportShardRequest>,
) -> impl axum::response::IntoResponse {
    let Ok(pool) = api_state.storage_pool() else {
        return AutumnError::service_unavailable_msg("harvest storage pool is not configured")
            .into_response();
    };
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /admin/audit-export/decommission";
    let target_label = format!("shard={}", request.shard);

    let shard_pool = pool.exact_pool_for(::autumn_harvest::types::ShardId::new(request.shard));

    let outcome: Result<::autumn_harvest::audit_export::DecommissionOutcome, String> =
        match shard_pool {
            Some(shard_pool) => match acquire_conn(shard_pool).await {
                Ok(mut conn) => {
                    use diesel_async::AsyncConnection as _;
                    let actor = actor.clone();
                    let source = source.clone();
                    let request_id = request_id.clone();
                    let target_label = target_label.clone();
                    Box::pin(conn.transaction::<
                        ::autumn_harvest::audit_export::DecommissionOutcome,
                        ::autumn_harvest::error::HarvestError,
                        _,
                    >(async |conn| {
                        let outcome = ::autumn_harvest::audit_export::decommission_cursor_locked(
                            conn,
                            request.shard,
                            jiff::Timestamp::now(),
                        )
                        .await?;

                        // Only a genuine retirement is a novel privileged action; an
                        // already-retired or never-configured shard changed nothing.
                        // Both are still recorded, exactly as a refused redrive is.
                        let (status, detail) = match &outcome {
                            ::autumn_harvest::audit_export::DecommissionOutcome::Retired => {
                                (STATUS_SUCCEEDED, None)
                            }
                            ::autumn_harvest::audit_export::DecommissionOutcome::AlreadyRetired => {
                                (
                                    STATUS_SUCCEEDED,
                                    Some("no-op: shard was already retired".to_string()),
                                )
                            }
                            ::autumn_harvest::audit_export::DecommissionOutcome::NotConfigured => {
                                (
                                    STATUS_FAILED,
                                    Some("refused: shard has no audit-export cursor".to_string()),
                                )
                            }
                        };
                        let ar = NewAuditRecord {
                            actor: &actor,
                            operation: OP_AUDIT_EXPORT_DECOMMISSION,
                            target_type: TARGET_AUDIT_EXPORT,
                            target_id: Some(target_label.as_str()),
                            route_or_command: route,
                            request_id: request_id.as_deref(),
                            idempotency_key: None,
                            status,
                            error_summary: detail.as_deref(),
                            shard_id: Some(request.shard),
                            source: &source,
                        };
                        // Same `conn`, same transaction as the retirement above.
                        audit::insert_audit(conn, &ar).await?;
                        Ok(outcome)
                    }))
                    .await
                    .map_err(|e: ::autumn_harvest::error::HarvestError| e.to_string())
                }
                Err(e) => Err(format!("shard {}: {e}", request.shard)),
            },
            None => Err(format!("shard {} is not configured", request.shard)),
        };

    let outcome = match outcome {
        Ok(outcome) => outcome,
        Err(error) => {
            // The transaction rolled back (or never opened), so nothing was
            // applied. Record the *attempt* on the default shard, best effort.
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_AUDIT_EXPORT_DECOMMISSION,
                target_type: TARGET_AUDIT_EXPORT,
                target_id: Some(target_label.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(error.as_str()),
                shard_id: Some(request.shard),
                source: &source,
            };
            if let Ok(mut conn) = acquire_conn(pool.default_pool()).await
                && let Err(audit_err) = audit::insert_audit(&mut conn, &ar).await
            {
                tracing::error!(
                    error = %audit_err,
                    "audit insert failed for a failed audit_export.decommission"
                );
            }
            tracing::error!(error = %error, "audit_export.decommission failed");
            return AutumnError::service_unavailable_msg(error).into_response();
        }
    };

    // A genuine retirement stops the TARGET shard's own exporter. So the
    // atomic record above can never reach the SIEM from there (issue #1273).
    // `purge_old_audit_records` never purges this operation, on any shard, so
    // that record is permanent regardless. This is a durability guarantee, not
    // an export one. In a single-shard deployment the target IS the only shard,
    // so permanence is all this route can ever promise there.
    //
    // Where a DIFFERENT shard still exports, attempt a second, best-effort
    // copy there for an actual shot at reaching the SIEM. A failure here is
    // logged, not fatal: the atomic record's permanence already satisfies
    // this route's compliance contract on its own. Skipped when the target
    // IS the default shard, where a second copy would be redundant.
    if outcome == ::autumn_harvest::audit_export::DecommissionOutcome::Retired
        && ::autumn_harvest::types::ShardId::new(request.shard) != pool.default_shard()
    {
        let ar = NewAuditRecord {
            actor: &actor,
            operation: OP_AUDIT_EXPORT_DECOMMISSION,
            target_type: TARGET_AUDIT_EXPORT,
            target_id: Some(target_label.as_str()),
            route_or_command: route,
            request_id: request_id.as_deref(),
            idempotency_key: None,
            status: STATUS_SUCCEEDED,
            error_summary: Some(
                "opportunistic copy: the target shard's own exporter is now retired",
            ),
            shard_id: Some(request.shard),
            source: &source,
        };
        match acquire_conn(pool.default_pool()).await {
            Ok(mut conn) => {
                if let Err(e) = audit::insert_audit(&mut conn, &ar).await {
                    tracing::error!(
                        error = %e,
                        "failed to write the opportunistic copy of audit_export.decommission \
                         on the default shard; the retirement is still permanently recorded \
                         on the target shard, just not exported"
                    );
                }
            }
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "could not reach the default shard to write the opportunistic copy of \
                     audit_export.decommission; the retirement is still permanently \
                     recorded on the target shard, just not exported"
                );
            }
        }
    }

    match outcome {
        ::autumn_harvest::audit_export::DecommissionOutcome::Retired => (
            axum::http::StatusCode::OK,
            axum::Json(serde_json::json!({
                "shard": request.shard,
                "outcome": "retired",
            })),
        )
            .into_response(),
        ::autumn_harvest::audit_export::DecommissionOutcome::AlreadyRetired => (
            axum::http::StatusCode::OK,
            axum::Json(serde_json::json!({
                "shard": request.shard,
                "outcome": "already_retired",
            })),
        )
            .into_response(),
        ::autumn_harvest::audit_export::DecommissionOutcome::NotConfigured => {
            AutumnError::not_found_msg(format!(
                "shard {} has no audit-export cursor: audit export has never run there",
                request.shard
            ))
            .into_response()
        }
    }
}

/// `POST /admin/audit-export/reactivate` — reactivate one shard's retired
/// audit-export cursor, resuming from the preserved sequence high-water mark
/// (issue #1273).
///
/// The inverse of [`audit_export_decommission_handler`], audited the same
/// way. Resuming export used to be an implicit side effect of the
/// exporter's next scanner tick. That raced a concurrent decommission
/// (issue #1273 finding 1) and left no record of who decided to resume it
/// (finding 2). This route replaces both: `ensure_cursor_row` no longer
/// reactivates a retired cursor under any circumstance. So this is now the
/// only path back from `RETIRED` to live.
#[allow(clippy::too_many_lines)] // one mutation + its bound audit write
pub(super) async fn audit_export_reactivate_handler(
    headers: axum::http::HeaderMap,
    Extension(api_state): Extension<HarvestApiState>,
    Json(request): Json<AuditExportShardRequest>,
) -> impl axum::response::IntoResponse {
    let Ok(pool) = api_state.storage_pool() else {
        return AutumnError::service_unavailable_msg("harvest storage pool is not configured")
            .into_response();
    };
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /admin/audit-export/reactivate";
    let target_label = format!("shard={}", request.shard);

    let shard_pool = pool.exact_pool_for(::autumn_harvest::types::ShardId::new(request.shard));

    let outcome: Result<::autumn_harvest::audit_export::ReactivateOutcome, String> =
        match shard_pool {
            Some(shard_pool) => match acquire_conn(shard_pool).await {
                Ok(mut conn) => {
                    use diesel_async::AsyncConnection as _;
                    let actor = actor.clone();
                    let source = source.clone();
                    let request_id = request_id.clone();
                    let target_label = target_label.clone();
                    Box::pin(conn.transaction::<
                        ::autumn_harvest::audit_export::ReactivateOutcome,
                        ::autumn_harvest::error::HarvestError,
                        _,
                    >(async |conn| {
                        let outcome = ::autumn_harvest::audit_export::reactivate_cursor_locked(
                            conn,
                            request.shard,
                            jiff::Timestamp::now(),
                        )
                        .await?;

                        let (status, detail) = match &outcome {
                            ::autumn_harvest::audit_export::ReactivateOutcome::Reactivated => {
                                (STATUS_SUCCEEDED, None)
                            }
                            ::autumn_harvest::audit_export::ReactivateOutcome::AlreadyActive => {
                                (
                                    STATUS_SUCCEEDED,
                                    Some("no-op: shard was already active".to_string()),
                                )
                            }
                            ::autumn_harvest::audit_export::ReactivateOutcome::NotConfigured => {
                                (
                                    STATUS_FAILED,
                                    Some("refused: shard has no audit-export cursor".to_string()),
                                )
                            }
                        };
                        let ar = NewAuditRecord {
                            actor: &actor,
                            operation: OP_AUDIT_EXPORT_REACTIVATE,
                            target_type: TARGET_AUDIT_EXPORT,
                            target_id: Some(target_label.as_str()),
                            route_or_command: route,
                            request_id: request_id.as_deref(),
                            idempotency_key: None,
                            status,
                            error_summary: detail.as_deref(),
                            shard_id: Some(request.shard),
                            source: &source,
                        };
                        // Same `conn`, same transaction as the reactivation above.
                        audit::insert_audit(conn, &ar).await?;
                        Ok(outcome)
                    }))
                    .await
                    .map_err(|e: ::autumn_harvest::error::HarvestError| e.to_string())
                }
                Err(e) => Err(format!("shard {}: {e}", request.shard)),
            },
            None => Err(format!("shard {} is not configured", request.shard)),
        };

    let outcome = match outcome {
        Ok(outcome) => outcome,
        Err(error) => {
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_AUDIT_EXPORT_REACTIVATE,
                target_type: TARGET_AUDIT_EXPORT,
                target_id: Some(target_label.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(error.as_str()),
                shard_id: Some(request.shard),
                source: &source,
            };
            if let Ok(mut conn) = acquire_conn(pool.default_pool()).await
                && let Err(audit_err) = audit::insert_audit(&mut conn, &ar).await
            {
                tracing::error!(
                    error = %audit_err,
                    "audit insert failed for a failed audit_export.reactivate"
                );
            }
            tracing::error!(error = %error, "audit_export.reactivate failed");
            return AutumnError::service_unavailable_msg(error).into_response();
        }
    };

    match outcome {
        ::autumn_harvest::audit_export::ReactivateOutcome::Reactivated => (
            axum::http::StatusCode::OK,
            axum::Json(serde_json::json!({
                "shard": request.shard,
                "outcome": "reactivated",
            })),
        )
            .into_response(),
        ::autumn_harvest::audit_export::ReactivateOutcome::AlreadyActive => (
            axum::http::StatusCode::OK,
            axum::Json(serde_json::json!({
                "shard": request.shard,
                "outcome": "already_active",
            })),
        )
            .into_response(),
        ::autumn_harvest::audit_export::ReactivateOutcome::NotConfigured => {
            AutumnError::not_found_msg(format!(
                "shard {} has no audit-export cursor: audit export has never run there",
                request.shard
            ))
            .into_response()
        }
    }
}
