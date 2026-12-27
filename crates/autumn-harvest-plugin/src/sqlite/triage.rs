//! The triage and legal hold routes on SQLite (issues #759 and #747).
//!
//! Each route keeps its Postgres path, status codes, body and audit row:
//!
//! - `PATCH /workflows/{id}/triage` sets, changes or clears the triage tags
//!   of a run. It appends no event.
//! - `POST /workflows/{id}/legal-hold` places a hold on a run. Retention
//!   keeps a run under an active hold.
//! - `POST /workflows/{id}/legal-hold/release` releases the hold.
//! - `POST /workflows/{id}/erase-payloads` tombstones the payloads of a
//!   terminal run, of its terminal children and of each terminal trigger
//!   target that it started. A legal hold refuses it. A target in another
//!   slot file is erased in that file after the source file commits. The
//!   await outcomes of each erased run on the control database go last.
//!
//! Each route needs harvest admin, as on Postgres. The request and answer
//! types are those of the Postgres routes, so the two backends cannot drift
//! on a field.

// An audit route label such as `PATCH /workflows/{id}/triage` names an axum
// path parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use autumn_harvest::audit::{
    OP_LEGAL_HOLD_RELEASE, OP_LEGAL_HOLD_SET, OP_WORKFLOW_ANNOTATE, OP_WORKFLOW_ERASE_PAYLOADS,
    STATUS_FAILED, STATUS_SUCCEEDED, TARGET_WORKFLOW,
};
use autumn_harvest::erase::EraseOutcome;
use autumn_harvest::{
    ExecutionId, LegalHoldOutcome, TriageFieldChange, TriageOutcome, TriagePatch,
};
use autumn_harvest_sqlite::{EraseElsewhere, SqliteError};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::Json;
use axum::Router;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::middleware;
use axum::routing::{patch, post};
use serde::{Deserialize, Serialize};

use super::api::{ApiState, map_error, parse_exec};
use super::forwarded::{Refused, ReleaseLegalHold, Rendered, SetLegalHold, Tri};
use super::front::Forward;
use super::ops::{Audit, audit_row};
use super::{HarvestSqlite, HarvestSqliteError};
use crate::api::{
    EraseWorkflowPayloadsRequest, HarvestApiState, SetLegalHoldRequest, TriageWorkflowRequest,
    TriageWorkflowResponse, triage_diff_summary, truncate_operator_reason,
};

const TRIAGE_ROUTE: &str = "PATCH /workflows/{id}/triage";
const HOLD_ROUTE: &str = "POST /workflows/{id}/legal-hold";
const RELEASE_ROUTE: &str = "POST /workflows/{id}/legal-hold/release";
const ERASE_ROUTE: &str = "POST /workflows/{id}/erase-payloads";

/// The triage, legal hold and erase routes. Each needs harvest admin, as
/// on Postgres.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/workflows/{id}/triage",
            patch(annotate).route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/legal-hold",
            post(set_hold).route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/legal-hold/release",
            post(release_hold).route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/erase-payloads",
            post(erase_payloads).route_layer(admin),
        )
}

/// `{id}`, by name, so a tenant route can add `{tenant}`.
#[derive(Deserialize)]
struct IdParams {
    id: String,
}

/// Write one audit row on the run `exec`.
async fn audit_exec(
    state: &ApiState,
    headers: &HeaderMap,
    (operation, route): (&str, &str),
    exec: ExecutionId,
    summary: (&str, Option<&str>),
) {
    let target = exec.to_string();
    let row = Audit {
        operation,
        target_type: TARGET_WORKFLOW,
        target_id: Some(&target),
        route,
    };
    audit_row(state, headers, &row, summary.0, summary.1, None).await;
}

/// The audit summary and the answer of a refused runtime call. The answer
/// is the one that `conflict_from` gives on Postgres. An unknown run is a
/// `404`.
fn refusal(error: SqliteError) -> Refused {
    let summary = error.to_string();
    let answer = map_error(HarvestSqliteError::from(error));
    Refused {
        summary,
        answer: Rendered::of_error(&answer),
    }
}

/// `PATCH /workflows/{id}/triage`.
///
/// A malformed id is a `400` with no audit row. A body that does not parse
/// is a `400` with a failed audit row, as on Postgres. Every other outcome
/// writes one audit row. A success names each change in its summary.
async fn annotate(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    request: Result<Json<TriageWorkflowRequest>, JsonRejection>,
) -> Result<Json<TriageWorkflowResponse>, AutumnError> {
    let exec = parse_exec(&id)?;
    let handle = state.handle()?;
    let labels = (OP_WORKFLOW_ANNOTATE, TRIAGE_ROUTE);
    let request = match request {
        Ok(Json(request)) => request,
        Err(rejection) => {
            let summary = format!("invalid request body: {}", rejection.body_text());
            audit_exec(
                &state,
                &headers,
                labels,
                exec,
                (STATUS_FAILED, Some(&summary)),
            )
            .await;
            return Err(AutumnError::bad_request_msg(summary));
        }
    };
    let write = AnnotateWorkflow {
        exec,
        patch: WireTriage::of(request.into()),
    };
    match handle.forward(write).await.map_err(map_error)? {
        Ok(Annotated {
            mut outcome,
            changed,
            summary,
        }) => {
            outcome.changed_fields = changed
                .iter()
                .filter_map(|field| change_of(field))
                .collect();
            let status = (STATUS_SUCCEEDED, summary.as_deref());
            audit_exec(&state, &headers, labels, exec, status).await;
            Ok(Json(outcome.into()))
        }
        Err(refused) => {
            let status = (STATUS_FAILED, Some(refused.summary.as_str()));
            audit_exec(&state, &headers, labels, exec, status).await;
            Err(refused.answer.into_error())
        }
    }
}

/// `POST /workflows/{id}/legal-hold`.
///
/// The checks of the body come first, as on Postgres. A `hold_until` that
/// does not parse, or that is not in the future, is a `400` with no audit
/// row. Every call that reaches the runtime writes one audit row.
async fn set_hold(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    request: Option<Json<SetLegalHoldRequest>>,
) -> Result<Json<LegalHoldOutcome>, AutumnError> {
    let request = request.map(|Json(body)| body).unwrap_or_default();
    let reason = request
        .reason
        .as_deref()
        .map(truncate_operator_reason)
        .unwrap_or_default();
    let now = jiff::Timestamp::now();
    let hold_until = match request.hold_until.as_deref() {
        None => None,
        Some(raw) => Some(autumn_harvest::time::parse::rfc3339(raw).map_err(|error| {
            AutumnError::bad_request_msg(format!("invalid hold_until (RFC3339): {error}"))
        })?),
    };
    if hold_until.is_some_and(|until| until <= now) {
        return Err(AutumnError::bad_request_msg("hold_until is in the past"));
    }
    let exec = parse_exec(&id)?;
    let handle = state.handle()?;
    let (actor, _, _) = crate::api::audit_context(&headers, &state.flags);
    let write = SetLegalHold {
        exec,
        reason,
        hold_until,
        actor,
    };
    let result = handle.forward(write).await;
    hold_reply(
        &state,
        &headers,
        (OP_LEGAL_HOLD_SET, HOLD_ROUTE),
        exec,
        result,
    )
    .await
}

/// `POST /workflows/{id}/legal-hold/release`. A run with no hold answers
/// `200` with `released: false`.
async fn release_hold(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
) -> Result<Json<LegalHoldOutcome>, AutumnError> {
    let exec = parse_exec(&id)?;
    let handle = state.handle()?;
    let result = handle.forward(ReleaseLegalHold { exec }).await;
    let labels = (OP_LEGAL_HOLD_RELEASE, RELEASE_ROUTE);
    hold_reply(&state, &headers, labels, exec, result).await
}

/// Write the audit row of a hold call and answer its outcome.
async fn hold_reply(
    state: &ApiState,
    headers: &HeaderMap,
    labels: (&str, &str),
    exec: ExecutionId,
    result: Result<LegalHoldOutcome, HarvestSqliteError>,
) -> Result<Json<LegalHoldOutcome>, AutumnError> {
    match result {
        Ok(outcome) => {
            audit_exec(state, headers, labels, exec, (STATUS_SUCCEEDED, None)).await;
            Ok(Json(outcome))
        }
        Err(error) => {
            let summary = error.to_string();
            let status = (STATUS_FAILED, Some(summary.as_str()));
            audit_exec(state, headers, labels, exec, status).await;
            Err(map_error(error))
        }
    }
}

/// `POST /workflows/{id}/erase-payloads`.
///
/// A body that does not parse reads as no body, as on Postgres. A malformed
/// id is a `400` with no audit row. Every call that reaches the runtime
/// writes one audit row. A run that is not terminal, or that is under an
/// active legal hold, is a `409`. An unknown run is a `404`.
///
/// The erasure reaches each trigger target that the run started, and each
/// child. A target or a child that another slot file holds is erased
/// there, by [`erase_fleet::reach`](super::erase_fleet::reach).
async fn erase_payloads(
    State(state): State<ApiState>,
    Path(IdParams { id }): Path<IdParams>,
    headers: HeaderMap,
    request: Option<Json<EraseWorkflowPayloadsRequest>>,
) -> Result<Json<EraseOutcome>, AutumnError> {
    let request = request.map(|Json(body)| body).unwrap_or_default();
    let reason = request
        .reason
        .as_deref()
        .map(truncate_operator_reason)
        .unwrap_or_default();
    let exec = parse_exec(&id)?;
    let handle = state.handle()?;
    let result = handle
        .forward(EraseWorkflow { exec, reason })
        .await
        .map_err(map_error)?;
    let labels = (OP_WORKFLOW_ERASE_PAYLOADS, ERASE_ROUTE);
    match result {
        Ok((mut outcome, elsewhere)) => {
            super::erase_fleet::reach(&state, &mut outcome, elsewhere).await;
            super::erase_fleet::erase_inbox_outcomes(&state, &mut outcome).await;
            audit_exec(&state, &headers, labels, exec, (STATUS_SUCCEEDED, None)).await;
            Ok(Json(outcome))
        }
        Err(refused) => {
            let status = (STATUS_FAILED, Some(refused.summary.as_str()));
            audit_exec(&state, &headers, labels, exec, status).await;
            Err(refused.answer.into_error())
        }
    }
}

// ── Forwarded writes ─────────────────────────────────────────────────────────

/// A triage patch on the wire.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireTriage {
    owner: Tri<String>,
    severity: Tri<String>,
    note: Tri<String>,
}

impl WireTriage {
    /// The wire form of `patch`.
    fn of(patch: TriagePatch) -> Self {
        Self {
            owner: Tri::of(patch.owner),
            severity: Tri::of(patch.severity),
            note: Tri::of(patch.note),
        }
    }

    /// The patch of this wire form.
    fn into_patch(self) -> TriagePatch {
        TriagePatch {
            owner: self.owner.into_field(),
            severity: self.severity.into_field(),
            note: self.note.into_field(),
        }
    }
}

/// The triage fields of a run, as `annotate_workflow` names them.
const TRIAGE_FIELDS: [&str; 3] = ["owner", "severity", "note"];

/// The change of the triage field `field`, as the response lists it. The
/// response names the field only.
fn change_of(field: &str) -> Option<TriageFieldChange> {
    let field = TRIAGE_FIELDS.into_iter().find(|known| *known == field)?;
    Some(TriageFieldChange {
        field,
        old: None,
        new: None,
    })
}

/// A triage patch that the driver applied. The outcome keeps its changes
/// off the wire. So the answer names each changed field and holds the
/// audit summary of the changes.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Annotated {
    pub outcome: TriageOutcome,
    pub changed: Vec<String>,
    pub summary: Option<String>,
}

/// The triage fields of a run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AnnotateWorkflow {
    pub exec: ExecutionId,
    pub patch: WireTriage,
}

impl Forward for AnnotateWorkflow {
    type Output = Result<Annotated, Refused>;

    fn exec(&self) -> Option<ExecutionId> {
        Some(self.exec)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { exec, patch } = self;
        let patch = patch.into_patch();
        let result = file
            .run(move |runtime| runtime.annotate_workflow(exec, patch))
            .await?;
        Ok(result
            .map(|outcome| Annotated {
                summary: triage_diff_summary(&outcome.changed_fields),
                changed: outcome
                    .changed_fields
                    .iter()
                    .map(|change| change.field.to_owned())
                    .collect(),
                outcome,
            })
            .map_err(refusal))
    }
}

/// The erasure of the payloads of a run, in its file. The answer lists
/// each trigger target and each child that another slot file holds.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EraseWorkflow {
    pub exec: ExecutionId,
    pub reason: String,
}

impl Forward for EraseWorkflow {
    type Output = Result<(EraseOutcome, EraseElsewhere), Refused>;

    fn exec(&self) -> Option<ExecutionId> {
        Some(self.exec)
    }

    async fn apply(self, file: &HarvestSqlite) -> Result<Self::Output, HarvestSqliteError> {
        let Self { exec, reason } = self;
        let result = file
            .run(move |runtime| runtime.erase_workflow_payloads_in_fleet(exec, &reason))
            .await?;
        Ok(result.map_err(refusal))
    }
}
