//! The completion trigger routes on SQLite.
//!
//! Each route keeps its Postgres path, status codes and body. The list is
//! open to each caller, as on Postgres. A create needs harvest admin.
//! Neither route writes an audit row, as on Postgres. The core decode
//! refuses a request with the Postgres reason, in the Postgres order. The
//! triggers live in each Harvest file, and the terminal transaction of each
//! source run reads the triggers of its own file.
//!
//! A Postgres create writes the row to every shard. A shard that fails
//! restores each shard that took the row. A create here keeps that rule
//! over the files:
//!
//! ```text
//! tenant or slot route ──► the file of the route
//! control route ─────────► each slot file, then the control file
//!                          ├─ each tenant file that a process drives
//!                          └─ a file that fails ──► restore each file that
//!                                                   took the row, then fail
//! open of a slot file or a tenant file ──► copy the route triggers of the
//!                                          control file
//! ```
//!
//! The list reads the control file, which holds each route trigger once.
//! No route deletes a trigger, on either backend.

use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use autumn_harvest::completion_trigger::{
    CompletionTrigger, CompletionTriggerRequest, CompletionTriggerView, TriggerRequestError,
};
use autumn_harvest_sqlite::{SqliteError, SqliteReader, SqliteRuntime};
use autumn_web::db::fleet::FleetError;
use autumn_web::error::AutumnError;
use autumn_web::fleet_layout::FleetDbKey;
use autumn_web::reexports::axum;
use axum::extract::State;
use axum::http::StatusCode;
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::api::{ApiState, map_error};
use super::fanout::{self, ShardFile};
use super::front::{
    PutCompletionTrigger, ReplaceCompletionTrigger, ReplacedTrigger, RestoreCompletionTrigger,
};
use super::{HarvestSqlite, HarvestSqliteError};
use crate::api::{CreateCompletionTriggerRequest, HarvestApiState, ReservedWorkflowType};

/// The completion trigger routes.
pub fn routes(flags: &HarvestApiState) -> Router<ApiState> {
    let admin = middleware::from_fn_with_state(flags.clone(), crate::api::require_harvest_admin);
    Router::new().route(
        "/admin/completion-triggers",
        get(list).merge(post(create).route_layer(admin)),
    )
}

/// `GET /admin/completion-triggers`: each trigger of the file, the oldest
/// first. The reader serves it, so a front process lists the triggers that
/// the driver of the file stores.
async fn list(
    State(state): State<ApiState>,
) -> Result<Json<Vec<CompletionTriggerView>>, AutumnError> {
    let triggers = state
        .handle()?
        .read(autumn_harvest_sqlite::SqliteReader::completion_triggers)
        .await
        .map_err(map_error)?;
    Ok(Json(triggers))
}

/// `POST /admin/completion-triggers`: create or replace a trigger.
///
/// A reserved target is a `403` before any other check. An unknown source
/// or target is a `404`, and a guard that does not decode is a `400`. The
/// id of a static trigger is a `409`. A new or replaced row is a `201`.
async fn create(
    State(state): State<ApiState>,
    Json(request): Json<CreateCompletionTriggerRequest>,
) -> Result<Response, AutumnError> {
    if let Some(refusal) = ReservedWorkflowType::check(&request.target_workflow_name) {
        return Ok(refusal.response());
    }
    let handle = state.handle()?;
    let registration = match CompletionTriggerRequest::from(request).decode(
        |name| ReservedWorkflowType::check(name).is_some(),
        |name| handle.workflow_info(name).is_some(),
    ) {
        Ok(registration) => registration,
        Err(TriggerRequestError::ReservedTarget(workflow_name)) => {
            return Ok(ReservedWorkflowType { workflow_name }.response());
        }
        Err(
            error @ (TriggerRequestError::SourceNotRegistered(_)
            | TriggerRequestError::TargetNotRegistered(_)),
        ) => return Err(AutumnError::not_found_msg(error.to_string())),
        Err(error @ TriggerRequestError::InvalidCondition(_)) => {
            return Err(AutumnError::bad_request_msg(error.to_string()));
        }
        Err(error @ TriggerRequestError::StaticTrigger(_)) => {
            return Err(AutumnError::conflict_msg(error.to_string()));
        }
    };
    registration
        .columns()
        .map_err(|(column, e)| AutumnError::bad_request_msg(format!("invalid {column}: {e}")))?;
    let trigger = CompletionTrigger::from(registration);
    if super::api::request_file().is_some() {
        // A front sends the trigger to the driver of the file.
        let stored = handle.forward(PutCompletionTrigger { trigger }).await;
        return match stored {
            Ok(view) => Ok((StatusCode::CREATED, Json(view)).into_response()),
            Err(error) => Err(refusal(error)),
        };
    }
    let view = create_everywhere(&state, trigger).await?;
    Ok((StatusCode::CREATED, Json(view)).into_response())
}

/// The answer of a failed write: the Postgres `409` of a static trigger id,
/// else the mapped error.
fn refusal(error: HarvestSqliteError) -> AutumnError {
    match error {
        HarvestSqliteError::Sqlite(SqliteError::StaticCompletionTrigger(id)) => {
            AutumnError::conflict_msg(TriggerRequestError::StaticTrigger(id).to_string())
        }
        error => map_error(error),
    }
}

/// One file of a trigger fan-out.
#[derive(Debug, Clone)]
enum Target {
    /// A slot file, or the control file, by its shard.
    Shard(i32),
    /// A tenant file.
    Tenant(FleetDbKey),
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Shard(shard) => write!(f, "{shard}"),
            Self::Tenant(key) => write!(f, "{}", key.name()),
        }
    }
}

impl Target {
    /// The kind of the file, for an error line.
    const fn kind(&self) -> &'static str {
        match self {
            Self::Shard(_) => "shard",
            Self::Tenant(_) => "tenant",
        }
    }

    /// The file of this target. A tenant file that is gone is `None`.
    async fn open(&self, state: &ApiState) -> Result<Option<HarvestSqlite>, HarvestSqliteError> {
        match self {
            Self::Shard(shard) => {
                let mut files = fanout::write_targets(state, Some(*shard))
                    .map_err(|error| HarvestSqliteError::Tenant(error.to_string()))?;
                match files.next().await {
                    Some(ShardFile { file, .. }) => file,
                    None => Ok(None),
                }
            }
            Self::Tenant(key) => {
                let Some(fleet) = state.fleet.get() else {
                    return Ok(None);
                };
                match fleet.open_existing(key).await {
                    Ok(handle) => Ok(Some(handle)),
                    Err(HarvestSqliteError::Fleet(FleetError::NotFound { .. })) => Ok(None),
                    Err(error) => Err(error),
                }
            }
        }
    }
}

/// The tenant files that some process drives now, in tenant mode.
///
/// The list reads each tenant database on disk. It keeps each file that
/// this process drives or starts, and each file whose lock a sibling holds.
/// A front drives no file, so only the lock counts there. A file with no
/// driver copies the trigger from the control file at its next open. The
/// caller lists after the control write, so no such open misses the row.
///
/// # Errors
///
/// Returns the refusal of a tenant root that cannot be read.
async fn driven_tenants(state: &ApiState) -> Result<Vec<FleetDbKey>, HarvestSqliteError> {
    let Some(fleet) = state
        .fleet
        .get()
        .filter(|fleet| fleet.slot_placement().is_none())
    else {
        return Ok(Vec::new());
    };
    let keys = fleet
        .database_fleet()
        .list()
        .await
        .map_err(HarvestSqliteError::Fleet)?;
    Ok(keys
        .into_iter()
        .filter(|key| fleet.driven_anywhere(key))
        .collect())
}

/// The rows that a fan-out wrote: each file, and the row that the write
/// replaced there.
struct Taken {
    files: Vec<(Target, Option<CompletionTriggerView>)>,
    /// The stored row of the control file, which the route answers.
    answer: Option<CompletionTriggerView>,
}

impl Taken {
    /// Record the write on `target`. A write that committed but did not
    /// reach the replica is recorded too, so a rollback undoes it. Its
    /// refusal comes back.
    fn push(
        &mut self,
        target: Target,
        replaced: ReplacedTrigger,
        control: bool,
    ) -> Result<(), HarvestSqliteError> {
        let ReplacedTrigger {
            stored,
            prior,
            not_durable,
        } = replaced;
        let refusal = not_durable.map(|reason| HarvestSqliteError::NotDurable {
            key: target.to_string(),
            reason,
        });
        if control || self.answer.is_none() {
            self.answer = Some(stored);
        }
        self.files.push((target, prior));
        refusal.map_or(Ok(()), Err)
    }
}

/// Write `trigger` to every file, as the Postgres route writes every shard.
///
/// The fan-out writes each slot file in ascending shard order, then the
/// control file, then each tenant file that a process drives now. Each slot
/// of another host and each tenant file of another process gets the write
/// through the inbox. The first file that fails stops the fan-out. Each
/// file that took the row then gets its old row back, and the route fails
/// with the error of that file.
///
/// # Errors
///
/// Returns the `409` of a static trigger id, or the error of the failed
/// file. The error names each file whose restore failed, as on Postgres.
async fn create_everywhere(
    state: &ApiState,
    trigger: CompletionTrigger,
) -> Result<CompletionTriggerView, AutumnError> {
    let id = trigger.id;
    let write = ReplaceCompletionTrigger { trigger };
    let control = fanout::request_shard(state);
    let mut taken = Taken {
        files: Vec::new(),
        answer: None,
    };
    let mut files = fanout::files(state, true);
    while let Some(ShardFile { shard_id, file }) = files.next().await {
        let target = Target::Shard(shard_id);
        let outcome = match file {
            Ok(None) => continue,
            Ok(Some(handle)) => handle.forward(write.clone()).await,
            Err(error) => Err(error),
        };
        let outcome =
            outcome.and_then(|replaced| taken.push(target.clone(), replaced, shard_id == control));
        if let Err(error) = outcome {
            return Err(rolled_back(state, &taken, id, &target, error).await);
        }
    }
    drop(files);
    let tenants = match driven_tenants(state).await {
        Ok(tenants) => tenants,
        Err(error) => {
            let target = Target::Shard(control);
            return Err(rolled_back(state, &taken, id, &target, error).await);
        }
    };
    for key in tenants {
        let target = Target::Tenant(key);
        let outcome = match target.open(state).await {
            Ok(None) => continue,
            Ok(Some(handle)) => handle.forward(write.clone()).await,
            Err(error) => Err(error),
        };
        let outcome = outcome.and_then(|replaced| taken.push(target.clone(), replaced, false));
        if let Err(error) = outcome {
            return Err(rolled_back(state, &taken, id, &target, error).await);
        }
    }
    let answer = taken.answer.clone().ok_or_else(|| {
        AutumnError::internal_server_error_msg("no Harvest file took the trigger")
    })?;
    if let Err(error) = share(state, &answer).await {
        let target = Target::Shard(control);
        return Err(rolled_back(state, &taken, id, &target, error).await);
    }
    Ok(answer)
}

/// Copy `view` to the shared store of a fleet with ownership on.
///
/// Each host keeps its own control file, and the fan-out writes only the
/// control file of this host. The sync loop of each other host copies the
/// row from the shared store into its control file. Without a shared store
/// this does nothing.
async fn share(state: &ApiState, view: &CompletionTriggerView) -> Result<(), HarvestSqliteError> {
    let Some(store) = state
        .handle
        .get()
        .and_then(|handle| handle.catalog().fleet_store.clone())
    else {
        return Ok(());
    };
    let view = view.clone();
    tokio::task::spawn_blocking(move || {
        autumn_harvest_sqlite::completion_trigger::put_fleet_trigger(&store, &view)
    })
    .await
    .map_err(|error| HarvestSqliteError::Read(error.to_string()))?
    .map_err(HarvestSqliteError::Sqlite)
}

/// Copy the shared route triggers into the control file of `control`, each
/// `every` until `stop`.
///
/// A create on another host writes its row to the shared store at `store`.
/// Each pass reads the rows after the last pass and seeds them, so an older
/// row of the control file takes the newer row. A failed pass logs and
/// reads the same rows again at the next pass.
pub(super) fn spawn_sync(
    control: HarvestSqlite,
    store: PathBuf,
    every: Duration,
    stop: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut seen = 0;
        loop {
            match sync_once(&control, &store, seen).await {
                Ok(last) => seen = last,
                Err(error) => {
                    tracing::warn!(%error, "cannot copy the shared completion triggers");
                }
            }
            tokio::select! {
                () = stop.cancelled() => break,
                () = tokio::time::sleep(every) => {}
            }
        }
    })
}

/// Seed the shared rows after `seen` into `control`. Returns the last `seq`.
async fn sync_once(
    control: &HarvestSqlite,
    store: &Path,
    seen: i64,
) -> Result<i64, HarvestSqliteError> {
    let path = store.to_path_buf();
    let (rows, last) = tokio::task::spawn_blocking(move || {
        autumn_harvest_sqlite::completion_trigger::fleet_triggers_since(&path, seen)
    })
    .await
    .map_err(|error| HarvestSqliteError::Read(error.to_string()))?
    .map_err(HarvestSqliteError::Sqlite)?;
    if rows.is_empty() {
        return Ok(last);
    }
    control
        .run(move |runtime| runtime.seed_completion_triggers(&rows))
        .await?
        .map_err(HarvestSqliteError::Sqlite)?;
    Ok(last)
}

/// Restore each file of `taken`, and return the error of the failed file
/// `target`. The error names each file whose restore failed.
async fn rolled_back(
    state: &ApiState,
    taken: &Taken,
    id: uuid::Uuid,
    target: &Target,
    error: HarvestSqliteError,
) -> AutumnError {
    let error = refusal(error);
    let error = AutumnError::internal_server_error_msg(format!(
        "{} {target}: {}",
        target.kind(),
        error.message()
    ))
    .with_status(error.status());
    let mut unrestored = Vec::new();
    for (file, prior) in &taken.files {
        let restore = RestoreCompletionTrigger {
            id,
            prior: prior.clone(),
        };
        let outcome = match file.open(state).await {
            Ok(Some(handle)) => handle.forward(restore).await,
            Ok(None) => Ok(()),
            Err(error) => Err(error),
        };
        if let Err(error) = outcome {
            tracing::error!(
                trigger_id = %id,
                file = %file,
                %error,
                "completion trigger restore failed; the file keeps the new row"
            );
            unrestored.push(file.clone());
        }
    }
    crate::api::with_unrestored(error, id, &unrestored)
}

/// Copy the route triggers of the control file into the slot file or the
/// tenant file of `runtime`, at its open.
///
/// A create writes each slot file and each tenant file with a Harvest. The
/// seed covers a tenant file that opens later and a slot file that a create
/// missed. Each file then holds each route trigger, as each Postgres shard
/// holds it. A missing control file holds no trigger. A failed read fails
/// the open, as a failed sync of the static triggers does.
///
/// # Errors
///
/// Returns a message for a control file that cannot be read, or a seed
/// that the file refuses.
pub(super) fn seed_from_control(
    runtime: &mut SqliteRuntime,
    control: Option<&Path>,
) -> Result<(), String> {
    let Some(path) = control.filter(|path| path.exists()) else {
        return Ok(());
    };
    let rows = SqliteReader::open(path)
        .and_then(|reader| reader.completion_triggers())
        .map_err(|error| {
            format!(
                "cannot read the completion triggers of {}: {error}",
                path.display()
            )
        })?;
    runtime
        .seed_completion_triggers(&rows)
        .map(drop)
        .map_err(|error| format!("cannot copy the completion triggers: {error}"))
}
