//! The completion-callback delivery pump of a SQLite app, and the routes
//! of its delivery rows.
//!
//! The pump is the twin of the Postgres scanner that the timeout checker
//! runs. The claim and the apply are writes, so each one runs on the driver
//! task, in turn with every other write. The posts run on this task. The
//! driver then stays free while a target answers.
//!
//! The control file and each open fleet tenant file run their own pump. A
//! closed tenant runs none: its wake sends the due deliveries before the
//! fleet closes it again.
//!
//! The routes keep the Postgres paths, status codes, bodies and audit rows.
//! Both backends build each body and each audit row with the same helpers:
//!
//! - `GET /workflows/{id}/completion-deliveries` lists the rows of a run.
//!   An unknown run is an empty `200`.
//! - `POST /workflows/{id}/completion-deliveries/{delivery_id}/redrive`
//!   resets one `FAILED` row and deletes its dead letter.
//!
//! Both routes need harvest admin, as on Postgres. Neither route needs a
//! callback config.

// An audit route label such as `POST /workflows/{id}/x` names an axum path
// parameter, not a format argument.
#![allow(clippy::literal_string_with_formatting_args)]

use std::time::Duration;

use autumn_harvest::audit::{OP_CALLBACK_REDRIVE, STATUS_FAILED, TARGET_CALLBACK_DELIVERY};
use autumn_harvest::completion_callback::DeliveryRedriveOutcome;
use autumn_harvest_sqlite::{COMPLETION_DELIVERY_BATCH, DeliveryReport};
use autumn_web::error::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router, middleware};
use serde::Deserialize;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::api::{ApiState, map_error, parse_exec};
use super::front::RedriveCompletionDelivery;
use super::handle::HarvestSqlite;
use super::ops::{Audit, audit_row};
use crate::api::{CompletionDeliveryResponse, HarvestApiState, RedriveCompletionDeliveryResponse};

/// What one turn of the pump did.
#[derive(Debug, PartialEq, Eq)]
enum Turn {
    /// The pass resolved this many rows.
    Resolved(usize),
    /// Nothing was due, or the turn failed. The pump waits one interval.
    Idle,
    /// The stop token fired, or the driver is gone.
    Stopped,
}

/// Start the pump of the control file, if it has a completion-callback
/// config.
///
/// Returns `None` with no config: no task runs and no query is sent.
pub(super) async fn start(
    harvest: &HarvestSqlite,
    every: Duration,
) -> Option<(CancellationToken, JoinHandle<()>)> {
    if !configured(harvest).await {
        return None;
    }
    let stop = CancellationToken::new();
    let task = spawn(harvest.clone(), every, stop.clone());
    Some((stop, task))
}

/// Spawn the pump of `harvest` until `stop` fires.
pub(super) fn spawn(
    harvest: HarvestSqlite,
    every: Duration,
    stop: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(pump(harvest, every, stop))
}

/// Send every due delivery of `harvest` now, then return.
///
/// A fleet wake calls it after the driver settles and before the fleet
/// closes the tenant. A closed file runs no pump, so a due delivery would
/// otherwise wait for the next open. It returns at once with no config.
/// The wake budget bounds it, so a target that hangs cannot hold the
/// tenant open.
pub(super) async fn drain(harvest: &HarvestSqlite) {
    if !configured(harvest).await {
        return;
    }
    let stop = CancellationToken::new();
    while let Turn::Resolved(resolved) = turn(harvest, &stop).await {
        if resolved < COMPLETION_DELIVERY_BATCH {
            return;
        }
    }
}

/// Whether the runtime of `harvest` has a completion-callback config.
async fn configured(harvest: &HarvestSqlite) -> bool {
    harvest
        .run(|runtime| runtime.completion_callback_config().is_some())
        .await
        .unwrap_or(false)
}

/// Run turns until the stop token fires or the driver stops.
async fn pump(harvest: HarvestSqlite, every: Duration, stop: CancellationToken) {
    loop {
        match turn(&harvest, &stop).await {
            Turn::Stopped => return,
            // A full batch can leave more rows due. Claim again now.
            Turn::Resolved(resolved) if resolved >= COMPLETION_DELIVERY_BATCH => {
                tokio::task::yield_now().await;
                continue;
            }
            Turn::Resolved(_) | Turn::Idle => {}
        }
        tokio::select! {
            () = stop.cancelled() => return,
            () = tokio::time::sleep(every) => {}
        }
    }
}

/// Claim, send and apply one batch.
///
/// A stop during the posts drops the claim. Its rows stay `INFLIGHT` until
/// their lease ends, and the next claim sends them again. A crash of the
/// Postgres scanner has the same result.
async fn turn(harvest: &HarvestSqlite, stop: &CancellationToken) -> Turn {
    let claim = match harvest
        .run(|runtime| runtime.claim_completion_deliveries())
        .await
    {
        Err(_) => return Turn::Stopped,
        Ok(Err(error)) => {
            tracing::warn!(%error, "the completion-callback claim failed; the pump waits one interval");
            return Turn::Idle;
        }
        Ok(Ok(None)) => return Turn::Idle,
        Ok(Ok(Some(claim))) => claim,
    };
    let report = tokio::select! {
        () = stop.cancelled() => return Turn::Stopped,
        report = claim.deliver() => report,
    };
    apply(harvest, report).await
}

/// Apply `report` on the driver. Each write is guarded on the attempt of
/// the claim, so a late apply changes nothing.
async fn apply(harvest: &HarvestSqlite, report: DeliveryReport) -> Turn {
    match harvest
        .run(move |runtime| runtime.apply_completion_deliveries(report))
        .await
    {
        Err(_) => Turn::Stopped,
        Ok(Ok(resolved)) => Turn::Resolved(resolved),
        Ok(Err(error)) => {
            tracing::warn!(%error, "the completion-callback apply failed; the rows go again after their lease");
            Turn::Idle
        }
    }
}

/// The delivery routes, behind the admin gate.
pub(super) fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new()
        .route(
            "/workflows/{id}/completion-deliveries",
            get(list_deliveries).route_layer(admin.clone()),
        )
        .route(
            "/workflows/{id}/completion-deliveries/{delivery_id}/redrive",
            post(redrive_delivery).route_layer(admin),
        )
}

/// The `{id}` segment. A tenant route adds the tenant to the path, so a
/// bare `Path<String>` would refuse it.
#[derive(Deserialize)]
struct SqliteDeliveryRunParams {
    id: String,
}

/// The `{id}` and `{delivery_id}` segments.
#[derive(Deserialize)]
struct SqliteDeliveryParams {
    id: String,
    delivery_id: String,
}

/// `GET /workflows/{id}/completion-deliveries`.
///
/// It reads on the read connection and writes no audit row, as on
/// Postgres. A bad id is a `400`.
async fn list_deliveries(
    State(state): State<ApiState>,
    Path(SqliteDeliveryRunParams { id }): Path<SqliteDeliveryRunParams>,
) -> Result<Json<Vec<CompletionDeliveryResponse>>, AutumnError> {
    let exec = parse_exec(&id)?;
    let views = state
        .handle()?
        .read(move |reader| reader.completion_deliveries(exec))
        .await
        .map_err(map_error)?;
    Ok(Json(crate::api::delivery_rows(views)))
}

/// `POST /workflows/{id}/completion-deliveries/{delivery_id}/redrive`.
///
/// A delivery id that does not parse is a `404` with no audit row, as on
/// Postgres. Each other answer writes one audit row with its real outcome.
async fn redrive_delivery(
    State(state): State<ApiState>,
    Path(SqliteDeliveryParams { id, delivery_id }): Path<SqliteDeliveryParams>,
    headers: HeaderMap,
) -> Result<(StatusCode, Json<RedriveCompletionDeliveryResponse>), AutumnError> {
    let exec = parse_exec(&id)?;
    let Ok(delivery) = uuid::Uuid::parse_str(&delivery_id) else {
        return Err(crate::api::unknown_delivery(&delivery_id));
    };
    // A front sends the redrive to the driver of the file.
    let result = state
        .handle()?
        .forward(RedriveCompletionDelivery { exec, delivery })
        .await
        .map(DeliveryRedriveOutcome::from)
        .map_err(map_error);
    let (status, summary) = match &result {
        Ok(outcome) => crate::api::redrive_audit(outcome, &delivery_id),
        Err(error) => (STATUS_FAILED, Some(error.to_string())),
    };
    let row = Audit {
        operation: OP_CALLBACK_REDRIVE,
        target_type: TARGET_CALLBACK_DELIVERY,
        target_id: Some(&delivery_id),
        route: crate::api::REDRIVE_DELIVERY_ROUTE,
    };
    audit_row(&state, &headers, &row, status, summary.as_deref(), None).await;
    crate::api::redrive_answer(result?, exec.to_string(), delivery_id)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::driver::{Driver, Registry, Retention};
    use super::super::handle::Catalog;
    use super::*;

    /// With no completion-callback config, no pump starts, so no query
    /// runs for the deliveries.
    #[tokio::test]
    async fn no_config_starts_no_pump() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let registry = Registry::empty();
        let path = dir.path().join("callbacks.harvest.db");
        let runtime = Driver::open(&path, &registry).expect("open");
        let retention = Arc::new(Retention::new(&registry.retention));
        let driver = Driver::start(
            runtime,
            Duration::from_millis(20),
            Arc::clone(&retention),
            None,
        );
        let reader = autumn_harvest_sqlite::SqliteReader::open(&path).expect("a reader");
        let harvest = HarvestSqlite::new(
            driver.sender.clone(),
            reader,
            path,
            Arc::new(Catalog::of(&registry)),
            retention,
            Arc::clone(&driver.hub),
        );
        assert!(start(&harvest, Duration::from_millis(10)).await.is_none());
        drain(&harvest).await;
        driver.shutdown().await;
    }
}
