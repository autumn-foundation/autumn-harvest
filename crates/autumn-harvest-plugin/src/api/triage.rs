//! Triage annotation, payload erasure and legal hold routes.

use super::audit_list::audit_context;
use super::db_access::{db_conn_for_execution, db_conn_for_execution_exact};
use super::errors::map_error;
use super::lifecycle::conflict_from;
use super::parsing::{parse_execution_id, truncate_operator_reason};
use super::schedule_bodies::deserialize_tristate;
use super::state::HarvestApiState;
use autumn_harvest::audit::{
    self, OP_LEGAL_HOLD_RELEASE, OP_LEGAL_HOLD_SET, OP_WORKFLOW_ANNOTATE,
    OP_WORKFLOW_ERASE_PAYLOADS, STATUS_FAILED, STATUS_SUCCEEDED, TARGET_WORKFLOW,
};
use autumn_harvest::error::HarvestError;
use autumn_harvest::models::NewAuditRecord;
use autumn_harvest::{TriageFieldChange, TriageOutcome, TriagePatch, annotate_workflow_execution};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::Path;
use axum::extract::rejection::JsonRejection;
use axum::{Extension, Json};
use serde::{Deserialize, Serialize};

// ── Operator-mutable triage tags (issue #759) ─────────────────────────────────

/// Request body for `PATCH /workflows/{id}/triage` (issue #759).
///
/// Each field is optional and tri-state, like the
/// `UpdateWorkflowScheduleRequest` (issue #771) PATCH contract. Absent means
/// unchanged, JSON `null` means clear, and a value means set.
///
/// `deny_unknown_fields`: a misspelt field name (`"onwer"`) otherwise
/// deserializes to an all-`None` body and returns 200 with no change. The
/// rejection is a structured 400 instead (see [`annotate_workflow_handler`]).
///
/// The `From<TriageWorkflowRequest> for TriagePatch` boundary truncates a set
/// value to [`OPERATOR_REASON_MAX_CHARS`]. These fields are runtime strings
/// from the HTTP caller, unlike the `&'static str` defaults from issue #372.
/// They persist durably and go into the audit log. So they get the same cap
/// as every other free-text operator field on this router.
///
/// `owner`/`severity` are also trimmed and, if empty after
/// trimming, folded into an explicit clear -- see [`normalize_triage_label`].
/// `note` is not trimmed. It has no filter (issue #759 scope), so no
/// read-side trim contract applies to it.
#[allow(clippy::option_option)]
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct TriageWorkflowRequest {
    #[serde(default, deserialize_with = "deserialize_tristate")]
    owner: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    severity: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_tristate")]
    note: Option<Option<String>>,
}

/// Trim and length-cap a triage `owner`/`severity` label before it is
/// persisted (issue #759 review).
///
/// `GET /workflows?owner=...&severity=...` (`parse_workflow_filters`) trims
/// the query value and treats an all-whitespace value as "no filter". So the
/// list filter can never match an untrimmed or all-whitespace stored label.
/// Trimming here keeps the write and read sides symmetric. A whitespace-only
/// `Set` folds into an explicit `Clear` (`Some(None)`). An explicit `Clear`
/// or an absent field (`None`) passes through unchanged.
///
/// `Option<Option<String>>` is the tri-state PATCH shape of
/// `TriageWorkflowRequest`. This helper stands alone so that tests exercise
/// it directly:
/// `whitespace_padded_owner_and_severity_are_trimmed_and_filterable` and
/// `all_whitespace_owner_set_is_folded_into_a_clear` in
/// `triage_integration.rs`.
#[allow(clippy::option_option, clippy::single_option_map)]
fn normalize_triage_label(value: Option<Option<String>>) -> Option<Option<String>> {
    value.map(|inner| {
        inner.and_then(|s| {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(truncate_operator_reason(trimmed))
            }
        })
    })
}

impl From<TriageWorkflowRequest> for TriagePatch {
    fn from(request: TriageWorkflowRequest) -> Self {
        // Bound each set value before it becomes an unbounded Postgres TEXT
        // column and an audit-log old->new summary. Every other free-text
        // operator field on this router has the same cap (pause, legal-hold
        // and queue-pause `reason`). A tri-state "clear" (`Some(None)`) is
        // unaffected. `normalize_triage_label` also trims `owner`/`severity`.
        // `note` keeps the plain length-only cap.
        Self {
            owner: normalize_triage_label(request.owner),
            severity: normalize_triage_label(request.severity),
            note: request
                .note
                .map(|v| v.map(|s| truncate_operator_reason(&s))),
        }
    }
}

/// Response body for `PATCH /workflows/{id}/triage` (issue #759) — the
/// execution's current triage view after applying the patch (AC4/AC7).
#[derive(Debug, Serialize)]
pub(super) struct TriageWorkflowResponse {
    execution_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    owner: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    severity: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
    /// Field names this call changed (issue #759 AC4).
    ///
    /// Empty on an idempotent repeat, such as an identical value or an empty
    /// patch.
    changed_fields: Vec<&'static str>,
}

impl From<TriageOutcome> for TriageWorkflowResponse {
    fn from(outcome: TriageOutcome) -> Self {
        Self {
            execution_id: outcome.execution_id,
            owner: outcome.owner,
            severity: outcome.severity,
            note: outcome.triage_note,
            changed_fields: outcome.changed_fields.iter().map(|c| c.field).collect(),
        }
    }
}

/// Render one triage field's old/new value for the audit diff summary
/// (issue #759 review).
///
/// Every real value is double-quoted with `"` and `\` escaped; the unset
/// sentinel renders as the bare, unquoted `(none)`. This closes two
/// ambiguities. First, a free-text value that contains `"; field: a -> b"`
/// cannot pass for a second field-change entry. Second, the literal string
/// `"(none)"` renders quoted, distinct from the unquoted `(none)` sentinel.
fn escape_triage_audit_value(value: Option<&str>) -> String {
    value.map_or_else(
        || "(none)".to_string(),
        |s| {
            let escaped = s.replace('\\', "\\\\").replace('"', "\\\"");
            format!("\"{escaped}\"")
        },
    )
}

/// Build a compact `old -> new` diff summary for the triage audit row (issue
/// #759, AC5). `None` when the call changed nothing (an idempotent repeat),
/// matching the pause/resume "no `error_summary` on a no-op success" style.
fn triage_diff_summary(changed: &[TriageFieldChange]) -> Option<String> {
    if changed.is_empty() {
        return None;
    }
    Some(
        changed
            .iter()
            .map(|c| {
                format!(
                    "{}: {} -> {}",
                    c.field,
                    escape_triage_audit_value(c.old.as_deref()),
                    escape_triage_audit_value(c.new.as_deref())
                )
            })
            .collect::<Vec<_>>()
            .join("; "),
    )
}

/// `PATCH /workflows/{id}/triage` — set, update, or clear an execution's
/// operator-mutable triage tags: `owner`, `severity`, and a free-text `note`
/// (issue #759).
///
/// A plain metadata update on `harvest_workflow_executions` — appends no
/// `WorkflowEvent`, never read by the workflow function, zero
/// replay-determinism impact (AC2). Works on any non-purged execution
/// regardless of lifecycle state — RUNNING, PAUSED, FAILED, COMPLETED, … are
/// all annotated identically (AC6). Admin-guarded, shard-routed via
/// `exec_id.shard()`, idempotent (AC4). Returns 404 only for an unknown
/// execution id (AC6); 400 for a malformed execution id or an unparseable /
/// unknown-field request body.
pub(super) async fn annotate_workflow_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    request: Result<Json<TriageWorkflowRequest>, JsonRejection>,
) -> Result<Json<TriageWorkflowResponse>, AutumnError> {
    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "PATCH /workflows/{id}/triage";

    let exec_id = parse_execution_id(&id)?;
    // This uses the exact shard resolver, not the lenient
    // `db_conn_for_execution` (issue #759 review), because this route mutates.
    // The lenient resolver falls back to the default shard when the owning
    // shard has no pool on this node, as during a shard add. For a write,
    // that fallback is worse than a false 404 on a read. It can report a
    // false 404 for a real execution on the unreachable shard. Or, if the
    // default shard holds an unrelated row with the same UUID, it mutates
    // the wrong database. This mirrors `GET /workflows/{id}/tree` (see
    // `db_conn_for_execution_exact`). `Err` maps to `503` when the owning
    // shard is known but unreachable. `Ok(None)` means that no known shard
    // can host the id. There is then no shard to audit against, so this
    // returns `404` directly, not through the audited-failure path.
    let Some(mut conn) = db_conn_for_execution_exact(&api_state, exec_id).await? else {
        return Err(AutumnError::not_found_msg(format!(
            "workflow execution {exec_id} not found"
        )));
    };
    let exec_id_str = exec_id.to_string();

    // The handler unwraps the body itself, not through a bare `Json`
    // extractor. So a rejected body becomes this route's structured 400 with
    // a failed audit row, not axum's plain-text 422. The key case is an
    // unknown field: every real field is optional, so a misspelt name would
    // otherwise silently do nothing. This mirrors `update_schedule_handler`
    // (issue #771).
    let request = match request {
        Ok(Json(request)) => request,
        Err(rejection) => {
            let err_summary = format!("invalid request body: {}", rejection.body_text());
            let ar = NewAuditRecord {
                actor: &actor,
                operation: OP_WORKFLOW_ANNOTATE,
                target_type: TARGET_WORKFLOW,
                target_id: Some(exec_id_str.as_str()),
                route_or_command: route,
                request_id: request_id.as_deref(),
                idempotency_key: None,
                status: STATUS_FAILED,
                error_summary: Some(&err_summary),
                shard_id: None,
                source: &source,
            };
            let _ = audit::insert_audit(&mut conn, &ar).await;
            return Err(AutumnError::bad_request_msg(err_summary));
        }
    };

    let patch: TriagePatch = request.into();
    let result = annotate_workflow_execution(&mut conn, exec_id, patch).await;

    let (status, error_summary) = match &result {
        Ok(outcome) => (
            STATUS_SUCCEEDED,
            triage_diff_summary(&outcome.changed_fields),
        ),
        Err(e) => (STATUS_FAILED, Some(e.to_string())),
    };
    let ar = NewAuditRecord {
        actor: &actor,
        operation: OP_WORKFLOW_ANNOTATE,
        target_type: TARGET_WORKFLOW,
        target_id: Some(exec_id_str.as_str()),
        route_or_command: route,
        request_id: request_id.as_deref(),
        idempotency_key: None,
        status,
        error_summary: error_summary.as_deref(),
        shard_id: None,
        source: &source,
    };
    let _ = audit::insert_audit(&mut conn, &ar).await;

    match result {
        Ok(outcome) => Ok(Json(outcome.into())),
        // `conflict_from`, not the bare `map_error`, matches every sibling
        // audited-mutation handler. `annotate_workflow_execution` returns only
        // `NotFound`/`Database` today, and both pass through unchanged. A
        // future `Config` error ("execution is purged") then maps to 409.
        Err(e) => Err(conflict_from(e)),
    }
}

// ── PII Erasure (issue #495) ──────────────────────────────────────────────────

#[derive(Debug, serde::Deserialize, Default)]
pub(super) struct EraseWorkflowPayloadsRequest {
    /// Optional operator-supplied reason for the erasure (e.g. "GDPR Art. 17
    /// right-to-erasure request for subject ID 12345"). Included in the audit
    /// trail. Truncated to 500 characters at the API boundary.
    reason: Option<String>,
}

/// `POST /workflows/{id}/erase-payloads` — tombstone all payload-bearing
/// fields for a completed workflow execution (and its terminal children on the
/// same shard). Admin-guarded. Returns 409 if the execution is not terminal,
/// 404 if not found, 200 on success (including idempotent re-runs).
pub(super) async fn erase_workflow_payloads_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    request: Option<Json<EraseWorkflowPayloadsRequest>>,
) -> Result<
    (
        axum::http::StatusCode,
        Json<autumn_harvest::erase::EraseOutcome>,
    ),
    AutumnError,
> {
    use autumn_harvest::models::NewAuditRecord;

    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /workflows/{id}/erase-payloads";
    let request = request.map(|Json(b)| b).unwrap_or_default();

    // Truncate reason at the API boundary so the core never sees an
    // arbitrarily long string.
    let reason = request
        .reason
        .as_deref()
        .map(truncate_operator_reason)
        .unwrap_or_default();

    let exec_id = parse_execution_id(&id)?;
    let exec_id_str = exec_id.to_string();

    // Cross-residence (issue #964): a rebalanced execution's payloads exist on
    // the sealed source shard and on the live target. An erasure of only the
    // routed shard leaves a readable copy of the data on another database.
    //
    // No connection is held around this call. The helper checks out its own
    // connection for each residence, the live one first. With a live pool of
    // the minimum size of one, a held audit connection makes the request wait
    // on its own slot. That wedges every erasure until checkout times out. So
    // the audit connection is acquired after the erase returns. The
    // cross-shard cancel path keeps the same one-connection rule (issue #688).
    let result = match api_state.storage_pool() {
        Ok(pool) => {
            autumn_harvest::erase::erase_workflow_payloads_all_residences(
                pool.sharded_pool(),
                exec_id,
                &reason,
            )
            .await
        }
        Err(e) => Err(e),
    };
    let mut conn = db_conn_for_execution(&api_state, exec_id).await?;

    let (status, error_summary) = match &result {
        Ok(_) => (STATUS_SUCCEEDED, None),
        Err(e) => (STATUS_FAILED, Some(e.to_string())),
    };
    let ar = NewAuditRecord {
        actor: &actor,
        operation: OP_WORKFLOW_ERASE_PAYLOADS,
        target_type: TARGET_WORKFLOW,
        target_id: Some(exec_id_str.as_str()),
        route_or_command: route,
        request_id: request_id.as_deref(),
        idempotency_key: None,
        status,
        error_summary: error_summary.as_deref(),
        shard_id: None,
        source: &source,
    };
    let _ = audit::insert_audit(&mut conn, &ar).await;

    match result {
        Ok(outcome) => Ok((axum::http::StatusCode::OK, Json(outcome))),
        Err(e) => Err(conflict_from(e)),
    }
}

// ── Legal hold (issue #747) ───────────────────────────────────────────────────

#[derive(Debug, serde::Deserialize, Default)]
pub(super) struct SetLegalHoldRequest {
    /// Operator-supplied justification for the hold (e.g. "litigation hold —
    /// case 2026-CV-1234"). Recorded in `legal_hold_reason` and the audit
    /// trail. Truncated to 500 characters at the API boundary.
    reason: Option<String>,
    /// Optional RFC3339 auto-expiry. `None` = indefinite hold (released only by
    /// an explicit release call).
    hold_until: Option<String>,
}

/// `POST /workflows/{id}/legal-hold` — place (or refresh) a per-execution legal
/// hold (issue #747). Admin-guarded. Exempts the execution's history from
/// retention deletion and PII erasure until released or auto-expired. Idempotent:
/// re-holding an actively-held execution returns the existing hold unchanged
/// (`newly_held: false`) without overwriting provenance. Returns 200 on success,
/// 404 if the execution is not found, 400 on a malformed `hold_until`.
pub(super) async fn set_legal_hold_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
    request: Option<Json<SetLegalHoldRequest>>,
) -> Result<
    (
        axum::http::StatusCode,
        Json<autumn_harvest::LegalHoldOutcome>,
    ),
    AutumnError,
> {
    use autumn_harvest::models::NewAuditRecord;

    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /workflows/{id}/legal-hold";
    let request = request.map(|Json(b)| b).unwrap_or_default();

    let reason = request
        .reason
        .as_deref()
        .map(truncate_operator_reason)
        .unwrap_or_default();

    let now = jiff::Timestamp::now();
    let hold_until = match request.hold_until.as_deref() {
        None => None,
        Some(raw) => Some(autumn_harvest::time::parse::rfc3339(raw).map_err(|e| {
            AutumnError::bad_request_msg(format!("invalid hold_until (RFC3339): {e}"))
        })?),
    };

    // Reject a `hold_until` already in the past (issue #747). For a compliance
    // primitive, the worst failure is `held: true` for a hold that is already
    // inactive, so open to deletion or erasure. A clear 400 returns before any
    // DB round-trip.
    if let Some(until) = hold_until
        && until <= now
    {
        return Err(AutumnError::bad_request_msg("hold_until is in the past"));
    }

    let exec_id = parse_execution_id(&id)?;
    let exec_id_str = exec_id.to_string();
    let pool = api_state.storage_pool().map_err(map_error)?;

    // Issue #1405: `set_legal_hold` refuses a row a concurrent cutover sealed
    // out from under it, rather than writing the hold onto the sealed
    // tombstone. The `_forwarded` sibling follows the pointer and retries,
    // and reports the shard it landed on.
    let result = ::autumn_harvest::shard_rebalance::set_legal_hold_forwarded(
        pool.sharded_pool(),
        exec_id,
        &reason,
        hold_until,
        &actor,
        now,
    )
    .await;

    let (status, error_summary) = match &result {
        Ok(_) => (STATUS_SUCCEEDED, None),
        Err(e) => (STATUS_FAILED, Some(e.to_string())),
    };
    let ar = NewAuditRecord {
        actor: &actor,
        operation: OP_LEGAL_HOLD_SET,
        target_type: TARGET_WORKFLOW,
        target_id: Some(exec_id_str.as_str()),
        route_or_command: route,
        request_id: request_id.as_deref(),
        idempotency_key: None,
        status,
        error_summary: error_summary.as_deref(),
        shard_id: None,
        source: &source,
    };
    // Best-effort, on its own connection: an audit-log failure here must not
    // mask the write's outcome from the caller (issue #1405 review). On
    // success the write already reports the shard it landed on, so this
    // reuses that instead of re-walking the forwarding pointer from
    // scratch. `ShardUnavailable` means the write itself could not resolve
    // a working shard. Retrying that same resolution here
    // would cost the caller a second pool-checkout wait on an
    // already-unavailable shard. This skips the audit write in that one
    // case. Every other error is cheap to retry a checkout for and still
    // worth auditing (e.g. `NotFound`).
    let audit_conn = match &result {
        Ok((_, shard)) => {
            ::autumn_harvest::shard_rebalance::conn_for_shard(pool.sharded_pool(), *shard)
                .await
                .ok()
        }
        Err(HarvestError::ShardUnavailable { .. }) => None,
        Err(_) => db_conn_for_execution(&api_state, exec_id).await.ok(),
    };
    if let Some(mut conn) = audit_conn {
        let _ = audit::insert_audit(&mut conn, &ar).await;
    }

    match result {
        Ok((outcome, _)) => Ok((axum::http::StatusCode::OK, Json(outcome))),
        Err(e) => Err(conflict_from(e)),
    }
}

/// `POST /workflows/{id}/legal-hold/release` — release a per-execution legal
/// hold (issue #747). Admin-guarded. Idempotent: releasing an execution with no
/// active hold returns `released: false` (200 no-op). Returns 200 on success,
/// 404 if the execution is not found.
pub(super) async fn release_legal_hold_handler(
    Extension(api_state): Extension<HarvestApiState>,
    Path(id): Path<String>,
    headers: axum::http::HeaderMap,
) -> Result<
    (
        axum::http::StatusCode,
        Json<autumn_harvest::LegalHoldOutcome>,
    ),
    AutumnError,
> {
    use autumn_harvest::models::NewAuditRecord;

    let (actor, source, request_id) = audit_context(&headers, &api_state);
    let route = "POST /workflows/{id}/legal-hold/release";

    let exec_id = parse_execution_id(&id)?;
    let exec_id_str = exec_id.to_string();
    let pool = api_state.storage_pool().map_err(map_error)?;

    // Issue #1405: see the same-shaped comment in set_legal_hold_handler.
    let result = ::autumn_harvest::shard_rebalance::release_legal_hold_forwarded(
        pool.sharded_pool(),
        exec_id,
        jiff::Timestamp::now(),
    )
    .await;

    let (status, error_summary) = match &result {
        Ok(_) => (STATUS_SUCCEEDED, None),
        Err(e) => (STATUS_FAILED, Some(e.to_string())),
    };
    let ar = NewAuditRecord {
        actor: &actor,
        operation: OP_LEGAL_HOLD_RELEASE,
        target_type: TARGET_WORKFLOW,
        target_id: Some(exec_id_str.as_str()),
        route_or_command: route,
        request_id: request_id.as_deref(),
        idempotency_key: None,
        status,
        error_summary: error_summary.as_deref(),
        shard_id: None,
        source: &source,
    };
    // Best-effort, on its own connection. See the same-shaped comment in
    // set_legal_hold_handler.
    let audit_conn = match &result {
        Ok((_, shard)) => {
            ::autumn_harvest::shard_rebalance::conn_for_shard(pool.sharded_pool(), *shard)
                .await
                .ok()
        }
        Err(HarvestError::ShardUnavailable { .. }) => None,
        Err(_) => db_conn_for_execution(&api_state, exec_id).await.ok(),
    };
    if let Some(mut conn) = audit_conn {
        let _ = audit::insert_audit(&mut conn, &ar).await;
    }

    match result {
        Ok((outcome, _)) => Ok((axum::http::StatusCode::OK, Json(outcome))),
        Err(e) => Err(conflict_from(e)),
    }
}
