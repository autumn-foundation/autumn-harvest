//! The stored DAG routes (issue #3269).
//!
//! The routes check, publish, read and activate stored DAG versions with no
//! compile and no restart. The `harvest dag` CLI and Vantage call them.
//!
//! - `GET /stored-dags` lists the active version of each name.
//! - `POST /stored-dags/check` checks a document and writes nothing.
//! - `POST /stored-dags` publishes a document, and activates it on request.
//! - `GET /stored-dags/{name}` lists the versions of a name.
//! - `GET /stored-dags/{name}/versions/{hash}` gives one version.
//! - `GET /stored-dags/{name}/activations` gives the activation log.
//! - `POST /stored-dags/{name}/activate` moves the active pointer.
//! - `POST /stored-dags/{name}/rollback` activates the version before the
//!   last move.
//!
//! A document can hold a `schedule`. A publish, an activation or a rollback
//! can make its version active. Then the route sends the settings to the
//! schedule create path of the backend. So the schedule of
//! `harvest_stored_dag@<name>` follows the active version. A version with no
//! `schedule` leaves the schedule of the name as it is.
//!
//! A version can run SQL and HTTP steps. So the three writes are in
//! `ADMIN_SCOPE_ROUTES`, and only an `admin` token reaches them. Each write
//! that reaches its handler writes one audit row, a refused one included.
//! The write and its audit run in a task of their own, so a dropped client
//! cannot stop the audit.
//!
//! The store is the control Harvest file of a `SQLite` app, else the default
//! shard. An upload may use each activity that this process registers.
//! Without the `stored-dags` feature, each route answers 404.

use autumn_web::AutumnError;
use autumn_web::reexports::axum;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Extension, Json, Path};
use axum::http::HeaderMap;
use axum::response::Response;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::api::HarvestApiState;

/// The create path of `POST /admin/schedules/workflow` on one backend.
///
/// It takes the request headers and the JSON body, and gives the response
/// of the route. The stored DAG writes and the Vantage schedule form call it.
pub type ScheduleCreate = std::sync::Arc<
    dyn Fn(HeaderMap, Value) -> std::pin::Pin<Box<dyn Future<Output = Response> + Send>>
        + Send
        + Sync,
>;

/// The message of each route when the plugin is built without the
/// `stored-dags` feature.
pub const NO_STORED_DAGS: &str =
    "stored DAGs are off: build autumn-harvest-plugin with the stored-dags feature";

/// The body of `POST /stored-dags`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishRequest {
    /// The stored DAG document.
    pub document: Value,
    /// Also move the active pointer to the published version.
    #[serde(default)]
    pub activate: bool,
    /// The active hash that the caller read, or `null` for none. An
    /// activation needs it. Leave it out to skip the activation check.
    #[serde(default, deserialize_with = "crate::api::deserialize_tristate")]
    pub expected_active: Option<Option<String>>,
}

/// The body of `POST /stored-dags/{name}/activate`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivateRequest {
    /// The version to activate.
    pub hash: String,
    /// The active hash that the caller read, or `null` for none.
    #[serde(default, deserialize_with = "crate::api::deserialize_tristate")]
    pub expected_active: Option<Option<String>>,
}

/// The body of `POST /stored-dags/{name}/rollback`. It takes no field.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RollbackRequest {}

/// One stored version, with no document.
#[derive(Debug, Clone, Serialize)]
pub struct VersionSummary {
    /// The DAG name.
    pub name: String,
    /// The content hash.
    pub hash: String,
    /// The schema version of the document.
    pub schema_version: u32,
    /// Who published the version.
    pub published_by: String,
    /// When the store first got the version.
    pub published_at: jiff::Timestamp,
    /// Whether the version is the active one.
    pub active: bool,
}

/// The routes of a plugin with the `stored-dags` feature.
#[cfg(feature = "stored-dags")]
pub(crate) mod enabled {
    use std::future::Future;
    use std::sync::Arc;

    use autumn_harvest::audit::{
        OP_STORED_DAG_ACTIVATE, OP_STORED_DAG_PUBLISH, OP_STORED_DAG_ROLLBACK, STATUS_FAILED,
        STATUS_SUCCEEDED, TARGET_STORED_DAG,
    };
    use autumn_harvest::models::NewAuditRecord;
    use autumn_harvest::stored_dag::store::{ActivateOutcome, PublishOutcome, StoredDagRow};
    use autumn_harvest::stored_dag::{
        DagVersionStore, ExpectedActive, StoredDagDocument, StoredDagError, check_document,
        rollback_target, stored_dag_workflow_type,
    };
    use autumn_web::AutumnError;
    use autumn_web::reexports::axum;
    use axum::extract::Json;
    use axum::extract::rejection::JsonRejection;
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::{IntoResponse, Response};
    use serde_json::{Value, json};

    use super::{ActivateRequest, PublishRequest, RollbackRequest, ScheduleCreate, VersionSummary};
    use crate::api::{HarvestApiState, audit_context, map_error};
    use crate::authz::{MAX_AUDITED_SUMMARY_LEN, truncate};

    /// The store of the routes, read at each run by name. Startup installs
    /// the store after the build, so the source reads it at call time.
    pub(super) struct ApiDagSource(pub(super) HarvestApiState);

    impl autumn_harvest::stored_dag::ActiveDagSource for ApiDagSource {
        fn active<'a>(&'a self, name: &'a str) -> autumn_harvest::stored_dag::ActiveFuture<'a> {
            Box::pin(async move {
                let store = self.0.dag_version_store().map_err(|e| e.to_string())?;
                store.active(name).await
            })
        }
    }

    /// The largest answer of the schedule create path that a write reads.
    const MAX_SCHEDULE_BODY: usize = 1 << 20;

    const PUBLISH_ROUTE: &str = "POST /stored-dags";
    const ACTIVATE_ROUTE: &str = "POST /stored-dags/{name}/activate";
    const ROLLBACK_ROUTE: &str = "POST /stored-dags/{name}/rollback";
    /// The most schedule writes that one request adds after its own, when
    /// other activations keep moving the pointer.
    const MAX_SCHEDULE_SETTLE: usize = 4;

    /// The route prefix of a Vantage form. Its audit row has the source
    /// `ui`.
    const UI_ROUTE_PREFIX: &str = "POST /ui/";

    /// The route of each write, as its audit row names it.
    #[derive(Debug, Clone, Copy)]
    pub struct Routes {
        pub publish: &'static str,
        pub activate: &'static str,
        pub rollback: &'static str,
    }

    /// The routes of the management API.
    pub const API_ROUTES: Routes = Routes {
        publish: PUBLISH_ROUTE,
        activate: ACTIVATE_ROUTE,
        rollback: ROLLBACK_ROUTE,
    };

    /// The routes of the Vantage forms.
    pub const UI_ROUTES: Routes = Routes {
        publish: "POST /ui/stored-dags/publish",
        activate: "POST /ui/stored-dags/dag/{name}/activate",
        rollback: "POST /ui/stored-dags/dag/{name}/rollback",
    };

    /// The installed store.
    fn store(api_state: &HarvestApiState) -> Result<Arc<dyn DagVersionStore>, AutumnError> {
        api_state.dag_version_store().map_err(map_error)
    }

    /// A failed store call. The store is out of reach, as `map_error`
    /// gives for a database error.
    fn store_error(error: &str) -> AutumnError {
        AutumnError::service_unavailable_msg(format!("the stored DAG store failed: {error}"))
    }

    /// A document that the check refuses.
    fn check_error(error: &StoredDagError) -> AutumnError {
        AutumnError::bad_request_msg(error.to_string())
            .with_status(StatusCode::UNPROCESSABLE_ENTITY)
    }

    fn bad_body(rejection: &JsonRejection) -> AutumnError {
        AutumnError::bad_request_msg(format!(
            "invalid request body: {}",
            truncate(&rejection.body_text(), MAX_AUDITED_SUMMARY_LEN)
        ))
    }

    fn summary(row: &StoredDagRow, active: Option<&str>) -> VersionSummary {
        VersionSummary {
            name: row.name.clone(),
            hash: row.hash.clone(),
            schema_version: row.schema_version,
            published_by: row.published_by.clone(),
            published_at: row.published_at,
            active: active == Some(row.hash.as_str()),
        }
    }

    /// The document of a stored row as JSON. A damaged row gives its text.
    fn document_value(row: &StoredDagRow) -> Value {
        serde_json::from_str(&row.document).unwrap_or_else(|_| Value::String(row.document.clone()))
    }

    /// The JSON text of a document from a request body.
    fn document_text(document: &Value) -> Result<String, AutumnError> {
        if !document.is_object() {
            return Err(AutumnError::bad_request_msg(
                "document must be a JSON object: a stored DAG document",
            ));
        }
        serde_json::to_string(document)
            .map_err(|error| AutumnError::bad_request_msg(error.to_string()))
    }

    fn warnings(checked: &autumn_harvest::stored_dag::CheckedDag) -> Vec<Value> {
        checked
            .warnings()
            .iter()
            .map(|warning| json!({"rule": warning.rule_name, "message": warning.message}))
            .collect()
    }

    pub async fn list_active(api_state: &HarvestApiState) -> Result<Value, AutumnError> {
        let rows = store(api_state)?
            .active_all()
            .await
            .map_err(|error| store_error(&error))?;
        let dags: Vec<VersionSummary> = rows
            .iter()
            .map(|row| summary(row, Some(&row.hash)))
            .collect();
        Ok(json!({ "dags": dags }))
    }

    pub fn check(api_state: &HarvestApiState, document: &Value) -> Result<Value, AutumnError> {
        let text = document_text(document)?;
        let checked =
            check_document(&text, &api_state.stored_dag_catalog()).map_err(|e| check_error(&e))?;
        let canonical: Value =
            serde_json::from_str(checked.canonical_json()).unwrap_or(Value::Null);
        Ok(json!({
            "name": checked.document().name,
            "hash": checked.hash(),
            "warnings": warnings(&checked),
            "document": canonical,
        }))
    }

    pub async fn versions(api_state: &HarvestApiState, name: &str) -> Result<Value, AutumnError> {
        let store = store(api_state)?;
        let rows = store
            .list(name)
            .await
            .map_err(|error| store_error(&error))?;
        if rows.is_empty() {
            return Err(AutumnError::not_found_msg(format!(
                "stored DAG '{}' has no version",
                truncate(name, MAX_AUDITED_SUMMARY_LEN)
            )));
        }
        let active = store
            .active(name)
            .await
            .map_err(|error| store_error(&error))?
            .map(|row| row.hash);
        let versions: Vec<VersionSummary> = rows
            .iter()
            .map(|row| summary(row, active.as_deref()))
            .collect();
        Ok(json!({ "name": name, "active": active, "versions": versions }))
    }

    pub async fn version(
        api_state: &HarvestApiState,
        name: &str,
        hash: &str,
    ) -> Result<Value, AutumnError> {
        let store = store(api_state)?;
        let row = store
            .get(name, hash)
            .await
            .map_err(|error| store_error(&error))?
            .ok_or_else(|| AutumnError::not_found_msg("the stored DAG has no such version"))?;
        let active = store
            .active(name)
            .await
            .map_err(|error| store_error(&error))?
            .map(|row| row.hash);
        let mut body = serde_json::to_value(summary(&row, active.as_deref())).unwrap_or_default();
        if let Some(object) = body.as_object_mut() {
            object.insert("document".to_owned(), document_value(&row));
        }
        Ok(body)
    }

    pub async fn activations(
        api_state: &HarvestApiState,
        name: &str,
    ) -> Result<Value, AutumnError> {
        let log = store(api_state)?
            .activations(name)
            .await
            .map_err(|error| store_error(&error))?;
        let moves: Vec<Value> = log
            .iter()
            .map(|row| {
                json!({
                    "seq": row.seq,
                    "from": row.from_hash,
                    "to": row.to_hash,
                    "actor": row.actor,
                    "activated_at": row.activated_at,
                })
            })
            .collect();
        Ok(json!({ "name": name, "activations": moves }))
    }

    /// One write request: its audit fields and its store.
    pub(super) struct Write {
        api_state: HarvestApiState,
        name: String,
        actor: String,
        source: String,
        request_id: Option<String>,
        operation: &'static str,
        route: &'static str,
        /// The request headers, with the audit source of the write. The
        /// schedule create path reads them.
        headers: HeaderMap,
        schedule: ScheduleCreate,
    }

    /// A committed write: its body and its audit summary.
    struct Committed {
        body: Value,
        summary: String,
        /// The document of the version that is active after the write,
        /// when the write moved or kept the pointer.
        active: Option<Active>,
    }

    /// The version that is active after a write.
    enum Active {
        /// Its document.
        Document(Box<StoredDagDocument>),
        /// The store did not give its document.
        Unread(String),
    }

    /// The schedule step after a committed write.
    enum Scheduled {
        /// The active version has no `schedule`.
        None,
        /// The schedule of the name now has these settings.
        Applied(Value),
        /// The schedule create path refused or failed.
        Failed(String),
    }

    impl Write {
        fn new(
            api_state: HarvestApiState,
            headers: &HeaderMap,
            name: String,
            operation: &'static str,
            route: &'static str,
            schedule: ScheduleCreate,
        ) -> Self {
            let (actor, source, request_id) = audit_context(headers, &api_state);
            let source = if route.starts_with(UI_ROUTE_PREFIX) {
                autumn_harvest::audit::SOURCE_UI.to_owned()
            } else {
                source
            };
            let mut headers = headers.clone();
            if let Ok(value) = axum::http::HeaderValue::from_str(&source) {
                headers.insert(autumn_harvest::audit::HEADER_SOURCE, value);
            }
            Self {
                api_state,
                name,
                actor,
                source,
                request_id,
                operation,
                route,
                headers,
                schedule,
            }
        }

        /// Send the `schedule` of the active version to the schedule create
        /// path. The create path checks the settings and writes its own
        /// audit row.
        async fn apply_schedule(&self, active: Option<Active>) -> Scheduled {
            let document = match active {
                None => return Scheduled::None,
                Some(Active::Unread(error)) => {
                    return Scheduled::Failed(format!(
                        "the active version could not be read for its schedule: {error}"
                    ));
                }
                Some(Active::Document(document)) => document,
            };
            let Some(schedule) = &document.schedule else {
                return Scheduled::None;
            };
            let body = json!({
                "workflow_name": stored_dag_workflow_type(&document.name),
                "schedule_expr": schedule.cron,
                "timezone": schedule.timezone(),
                "input": schedule.input(),
            });
            let response = (self.schedule)(self.headers.clone(), body).await;
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), MAX_SCHEDULE_BODY)
                .await
                .unwrap_or_default();
            let answer: Value = serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
            if status.is_success() {
                Scheduled::Applied(answer)
            } else {
                let text = ["error", "detail", "message"]
                    .iter()
                    .find_map(|key| answer.get(key).and_then(Value::as_str))
                    .map_or_else(|| answer.to_string(), str::to_owned);
                Scheduled::Failed(format!("{status}: {text}"))
            }
        }

        /// Apply the schedule of the active version, then read the pointer
        /// again.
        ///
        /// Another activation can move the pointer after this move and
        /// before this schedule write. Then this write sets the schedule of
        /// the newer active version. Each schedule write is followed by a
        /// check. So the last writer leaves the settings of the version that
        /// is active, on any number of servers.
        async fn settle_schedule(&self, active: Option<Active>) -> Scheduled {
            let mut applied = match &active {
                Some(Active::Document(document)) => document
                    .content_hash()
                    .ok()
                    .map(|hash| (document.name.clone(), hash)),
                _ => None,
            };
            let mut outcome = self.apply_schedule(active).await;
            for _ in 0..MAX_SCHEDULE_SETTLE {
                if !matches!(outcome, Scheduled::Applied(_)) {
                    break;
                }
                let Some((name, hash)) = applied.take() else {
                    break;
                };
                let row = match store(&self.api_state) {
                    Ok(store) => store.active(&name).await,
                    Err(error) => Err(error.to_string()),
                };
                let row = match row {
                    Ok(Some(row)) if row.hash != hash => row,
                    Ok(_) => break,
                    Err(error) => {
                        return Scheduled::Failed(format!(
                            "the schedule is set, but the active version could not be \
                             read again: {error}"
                        ));
                    }
                };
                let current = match StoredDagDocument::from_json(&row.document) {
                    Ok(document) => document,
                    Err(error) => {
                        return Scheduled::Failed(format!(
                            "the active version {} could not be read for its schedule: {error}",
                            row.hash
                        ));
                    }
                };
                if current.schedule.is_none() {
                    // A version without a schedule leaves the schedule alone.
                    break;
                }
                applied = Some((name, row.hash));
                outcome = self
                    .apply_schedule(Some(Active::Document(Box::new(current))))
                    .await;
            }
            outcome
        }

        /// Insert one audit row. Both texts are cut to
        /// [`MAX_AUDITED_SUMMARY_LEN`] bytes.
        async fn audit(&self, outcome: Result<&str, &str>) -> Result<(), AutumnError> {
            let (status, text) = match outcome {
                Ok(text) => (STATUS_SUCCEEDED, text),
                Err(text) => (STATUS_FAILED, text),
            };
            let record = NewAuditRecord {
                actor: &self.actor,
                operation: self.operation,
                target_type: TARGET_STORED_DAG,
                target_id: Some(truncate(&self.name, MAX_AUDITED_SUMMARY_LEN)),
                route_or_command: self.route,
                request_id: self.request_id.as_deref(),
                idempotency_key: None,
                status,
                error_summary: Some(truncate(text, MAX_AUDITED_SUMMARY_LEN)),
                shard_id: None,
                source: &self.source,
            };
            crate::auth_store::insert_audit_row(&self.api_state, &record).await
        }

        /// Audit the outcome, then answer it.
        ///
        /// A refused request logs its audit error and keeps its own error.
        /// A committed write whose audit row fails answers `500` with
        /// `committed: true`, so an operator does not send it again.
        async fn finish(self, outcome: Result<Committed, AutumnError>) -> Response {
            match outcome {
                Ok(mut committed) => {
                    let scheduled = self.settle_schedule(committed.active.take()).await;
                    let failure = match scheduled {
                        Scheduled::None => None,
                        Scheduled::Applied(entry) => {
                            committed.summary.push_str("; schedule set");
                            committed.body["schedule"] = entry;
                            None
                        }
                        Scheduled::Failed(error) => {
                            committed.summary.push_str("; schedule failed: ");
                            committed.summary.push_str(&error);
                            Some(error)
                        }
                    };
                    if let Err(error) = self.audit(Ok(&committed.summary)).await {
                        tracing::error!(
                            error = %error,
                            summary = committed.summary,
                            "a stored DAG write committed, but its audit row failed"
                        );
                        let body = json!({
                            "error": format!(
                                "the change {} committed, but its audit row failed. \
                                 Do not send the request again.",
                                committed.summary
                            ),
                            "committed": true,
                            "name": self.name,
                        });
                        return (StatusCode::INTERNAL_SERVER_ERROR, Json(body)).into_response();
                    }
                    if let Some(error) = failure {
                        // The pointer moved, so the write is not a refusal.
                        // The caller sets the schedule again by hand.
                        let body = json!({
                            "error": format!(
                                "the change {} committed, but the schedule of the DAG \
                                 failed: {error}. Set it with the schedule routes.",
                                committed.summary
                            ),
                            "committed": true,
                            "name": self.name,
                            "result": committed.body,
                        });
                        return (StatusCode::BAD_GATEWAY, Json(body)).into_response();
                    }
                    Json(committed.body).into_response()
                }
                Err(error) => {
                    if let Err(audit_error) = self.audit(Err(&error.to_string())).await {
                        tracing::warn!(
                            error = %audit_error,
                            "audit insert failed for a refused stored DAG write"
                        );
                    }
                    error.into_response()
                }
            }
        }
    }

    /// Run `body` and its audit in a task of its own, with the log context
    /// and the shard fence of the request.
    async fn detached<F>(body: F) -> Response
    where
        F: Future<Output = Response> + Send + 'static,
    {
        let task = autumn_web::log::context::in_current_context(
            autumn_harvest::shard_fence::scoped(autumn_harvest::shard_fence::current(), body),
        );
        match tokio::spawn(task).await {
            Ok(response) => response,
            Err(error) => AutumnError::internal_server_error_msg(format!(
                "the stored DAG write task failed: {error}"
            ))
            .into_response(),
        }
    }

    /// The expectation of a request. An activation needs one, so a caller
    /// never moves a pointer that it did not read.
    #[expect(
        clippy::option_option,
        reason = "absent, null and a hash are three different requests"
    )]
    fn expectation(expected: Option<Option<String>>) -> Result<ExpectedActive, AutumnError> {
        expected.map(ExpectedActive::read).ok_or_else(|| {
            AutumnError::bad_request_msg(
                "expected_active is required: send the active hash that you read, or null",
            )
        })
    }

    /// Move the pointer of `name`. A conflict and an unknown version are
    /// refusals, so nothing moved.
    async fn move_pointer(
        store: &dyn DagVersionStore,
        name: &str,
        hash: &str,
        expected: &ExpectedActive,
        actor: &str,
    ) -> Result<(Value, String), AutumnError> {
        let outcome = store
            .activate(name, hash, expected, actor)
            .await
            .map_err(|error| store_error(&error))?;
        match outcome {
            ActivateOutcome::Activated { from, epoch } => {
                let text = format!("from {} to {hash}", from.as_deref().unwrap_or("none"));
                let body = json!({
                    "name": name, "from": from, "to": hash, "epoch": epoch,
                    "changed": true, "actor": actor,
                });
                Ok((body, text))
            }
            ActivateOutcome::Unchanged => {
                let body = json!({
                    "name": name, "from": hash, "to": hash, "epoch": Value::Null,
                    "changed": false, "actor": actor,
                });
                Ok((body, format!("{hash} was already active")))
            }
            ActivateOutcome::Conflict { actual } => Err(AutumnError::bad_request_msg(format!(
                "the active version is {}, not the one that the request expects",
                actual.as_deref().unwrap_or("none")
            ))
            .with_status(StatusCode::CONFLICT)),
            ActivateOutcome::UnknownVersion => Err(AutumnError::not_found_msg(format!(
                "the stored DAG has no version {}",
                truncate(hash, MAX_AUDITED_SUMMARY_LEN)
            ))),
        }
    }

    async fn publish_write(
        api_state: &HarvestApiState,
        request: Result<Json<PublishRequest>, JsonRejection>,
        actor: &str,
    ) -> Result<Committed, AutumnError> {
        let Json(request) = request.map_err(|rejection| bad_body(&rejection))?;
        let expected = if request.activate {
            Some(expectation(request.expected_active)?)
        } else {
            None
        };
        let text = document_text(&request.document)?;
        let checked =
            check_document(&text, &api_state.stored_dag_catalog()).map_err(|e| check_error(&e))?;
        let store = store(api_state)?;
        let stored = store
            .publish(&checked, actor)
            .await
            .map_err(|error| store_error(&error))?;
        let name = checked.document().name.clone();
        let hash = checked.hash().to_owned();
        let mut summary = format!(
            "{hash} {}",
            match stored {
                PublishOutcome::Stored => "stored",
                PublishOutcome::AlreadyStored => "was already stored",
            }
        );
        let activation = match expected {
            Some(expected) => {
                let (body, text) = move_pointer(&*store, &name, &hash, &expected, actor)
                    .await
                    .map_err(|error| {
                        // The version is stored even when the move fails.
                        AutumnError::bad_request_msg(format!(
                            "{hash} is stored, but not active: {error}"
                        ))
                        .with_status(error.status())
                    })?;
                summary.push_str("; activated ");
                summary.push_str(&text);
                body
            }
            None => Value::Null,
        };
        let active = request
            .activate
            .then(|| Active::Document(Box::new(checked.document().clone())));
        Ok(Committed {
            body: json!({
                "name": name,
                "hash": hash,
                "stored": stored == PublishOutcome::Stored,
                "warnings": warnings(&checked),
                "activation": activation,
            }),
            summary,
            active,
        })
    }

    async fn activate_write(
        api_state: &HarvestApiState,
        name: &str,
        request: Result<Json<ActivateRequest>, JsonRejection>,
        actor: &str,
    ) -> Result<Committed, AutumnError> {
        let Json(request) = request.map_err(|rejection| bad_body(&rejection))?;
        let expected = expectation(request.expected_active)?;
        let store = store(api_state)?;
        let (body, summary) = move_pointer(&*store, name, &request.hash, &expected, actor).await?;
        let active = Some(read_active(&*store, name, &request.hash).await);
        Ok(Committed {
            body,
            summary,
            active,
        })
    }

    /// The document of version `hash` of `name`.
    async fn read_active(store: &dyn DagVersionStore, name: &str, hash: &str) -> Active {
        match store.get(name, hash).await {
            Ok(Some(row)) => match StoredDagDocument::from_json(&row.document) {
                Ok(document) => Active::Document(Box::new(document)),
                Err(error) => Active::Unread(error.to_string()),
            },
            Ok(None) => Active::Unread(format!("the store has no version {hash}")),
            Err(error) => Active::Unread(error),
        }
    }

    async fn rollback_write(
        api_state: &HarvestApiState,
        name: &str,
        request: Result<Json<RollbackRequest>, JsonRejection>,
        actor: &str,
    ) -> Result<Committed, AutumnError> {
        match request {
            Ok(Json(RollbackRequest {})) | Err(JsonRejection::MissingJsonContentType(_)) => {}
            Err(rejection) => return Err(bad_body(&rejection)),
        }
        let store = store(api_state)?;
        let log = store
            .activations(name)
            .await
            .map_err(|error| store_error(&error))?;
        let current = log.last().map(|row| row.to_hash.clone());
        let Some(target) = rollback_target(&log).map(str::to_owned) else {
            return Err(AutumnError::bad_request_msg(
                "the stored DAG has no earlier active version to roll back to",
            )
            .with_status(StatusCode::CONFLICT));
        };
        let expected = ExpectedActive::read(current);
        let (body, summary) = move_pointer(&*store, name, &target, &expected, actor).await?;
        let active = Some(read_active(&*store, name, &target).await);
        Ok(Committed {
            body,
            summary,
            active,
        })
    }

    pub async fn publish(
        api_state: HarvestApiState,
        headers: &HeaderMap,
        request: Result<Json<PublishRequest>, JsonRejection>,
        routes: Routes,
        schedule: ScheduleCreate,
    ) -> Response {
        // The audit row names the DAG of the document. A body that does not
        // decode names no DAG.
        let name = request
            .as_ref()
            .ok()
            .and_then(|Json(body)| body.document.get("name"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let write = Write::new(
            api_state,
            headers,
            name,
            OP_STORED_DAG_PUBLISH,
            routes.publish,
            schedule,
        );
        detached(async move {
            let outcome = publish_write(&write.api_state, request, &write.actor).await;
            write.finish(outcome).await
        })
        .await
    }

    pub async fn activate(
        api_state: HarvestApiState,
        headers: &HeaderMap,
        name: String,
        request: Result<Json<ActivateRequest>, JsonRejection>,
        routes: Routes,
        schedule: ScheduleCreate,
    ) -> Response {
        let write = Write::new(
            api_state,
            headers,
            name,
            OP_STORED_DAG_ACTIVATE,
            routes.activate,
            schedule,
        );
        detached(async move {
            let outcome =
                activate_write(&write.api_state, &write.name, request, &write.actor).await;
            write.finish(outcome).await
        })
        .await
    }

    pub async fn rollback(
        api_state: HarvestApiState,
        headers: &HeaderMap,
        name: String,
        request: Result<Json<RollbackRequest>, JsonRejection>,
        routes: Routes,
        schedule: ScheduleCreate,
    ) -> Response {
        let write = Write::new(
            api_state,
            headers,
            name,
            OP_STORED_DAG_ROLLBACK,
            routes.rollback,
            schedule,
        );
        detached(async move {
            let outcome =
                rollback_write(&write.api_state, &write.name, request, &write.actor).await;
            write.finish(outcome).await
        })
        .await
    }

    #[cfg(test)]
    mod schedule_tests {
        use super::*;

        fn write(schedule: ScheduleCreate) -> Write {
            let mut headers = HeaderMap::new();
            headers.insert(
                autumn_harvest::audit::HEADER_SOURCE,
                axum::http::HeaderValue::from_static("cli"),
            );
            Write::new(
                HarvestApiState::new(),
                &headers,
                "sweep".to_owned(),
                OP_STORED_DAG_ACTIVATE,
                "POST /ui/stored-dags/dag/{name}/activate",
                schedule,
            )
        }

        fn answering(status: StatusCode, body: Value) -> ScheduleCreate {
            Arc::new(move |headers, request| {
                let body = body.clone();
                Box::pin(async move {
                    let source = headers
                        .get(autumn_harvest::audit::HEADER_SOURCE)
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or_default()
                        .to_owned();
                    let answer = json!({ "echo": request, "source": source, "body": body });
                    (status, Json(answer)).into_response()
                })
            })
        }

        fn document(schedule: Option<Value>) -> Option<Active> {
            let mut value = json!({
                "harvest_dag": 1,
                "name": "sweep",
                "tasks": [{"activity": "purge"}],
            });
            if let Some(schedule) = schedule {
                value["schedule"] = schedule;
            }
            let document = StoredDagDocument::from_json(&value.to_string()).ok()?;
            Some(Active::Document(Box::new(document)))
        }

        #[tokio::test]
        async fn a_version_with_a_schedule_sends_it_to_the_create_path() {
            let write = write(answering(StatusCode::OK, json!({"id": 7})));
            let outcome = write
                .apply_schedule(document(Some(
                    json!({"cron": "0 3 * * *", "timezone": "Europe/Berlin", "input": {"days": 30}}),
                )))
                .await;
            let Scheduled::Applied(answer) = outcome else {
                panic!("the schedule should apply");
            };
            assert_eq!(answer["echo"]["workflow_name"], "harvest_stored_dag@sweep");
            assert_eq!(answer["echo"]["schedule_expr"], "0 3 * * *");
            assert_eq!(answer["echo"]["timezone"], "Europe/Berlin");
            assert_eq!(answer["echo"]["input"], json!({"days": 30}));
            // A Vantage write sends the source of its own audit row.
            assert_eq!(answer["source"], "ui");
        }

        #[tokio::test]
        async fn the_defaults_fill_a_bare_schedule() {
            let write = write(answering(StatusCode::OK, json!({})));
            let Scheduled::Applied(answer) = write
                .apply_schedule(document(Some(json!({"cron": "interval:60"}))))
                .await
            else {
                panic!("the schedule should apply");
            };
            assert_eq!(answer["echo"]["timezone"], "UTC");
            assert_eq!(answer["echo"]["input"], json!({}));
        }

        #[tokio::test]
        async fn a_version_without_a_schedule_sends_nothing() {
            let write = write(Arc::new(|_, _| {
                Box::pin(async { panic!("no schedule call is expected") })
            }));
            assert!(matches!(
                write.apply_schedule(document(None)).await,
                Scheduled::None
            ));
            assert!(matches!(write.apply_schedule(None).await, Scheduled::None));
        }

        #[tokio::test]
        async fn a_refused_schedule_is_a_failure_with_its_reason() {
            let write = write(answering(StatusCode::BAD_REQUEST, json!("unused")));
            let write = Write {
                schedule: Arc::new(|_, _| {
                    Box::pin(async {
                        (
                            StatusCode::BAD_REQUEST,
                            Json(json!({"error": "invalid cron"})),
                        )
                            .into_response()
                    })
                }),
                ..write
            };
            let Scheduled::Failed(text) = write
                .apply_schedule(document(Some(json!({"cron": "0 3 * * *"}))))
                .await
            else {
                panic!("the schedule should fail");
            };
            assert!(text.contains("400"), "{text}");
            assert!(text.contains("invalid cron"), "{text}");
        }

        /// Another activation moves the pointer while this write sets its
        /// schedule. The write then sets the schedule of the newer version.
        #[cfg(feature = "sqlite")]
        #[tokio::test]
        async fn a_later_activation_keeps_its_schedule() {
            use autumn_harvest::stored_dag::store::Expected;
            use autumn_harvest::stored_dag::{ActivityCatalog, check_document};

            let sqlite =
                Arc::new(autumn_harvest_sqlite::SqliteDagStore::open_in_memory().expect("store"));
            let catalog = ActivityCatalog::from_names(["purge"]);
            let version = |cron: &str| {
                let text = json!({
                    "harvest_dag": 1,
                    "name": "sweep",
                    "tasks": [{"activity": "purge"}],
                    "schedule": {"cron": cron},
                })
                .to_string();
                check_document(&text, &catalog).expect("the version checks")
            };
            let (v1, v2) = (version("0 3 * * *"), version("0 4 * * *"));
            for checked in [&v1, &v2] {
                sqlite.publish(checked, "test").expect("publish");
            }
            sqlite
                .activate("sweep", v1.hash(), Expected::Any, "test")
                .expect("activate v1");

            let sent = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
            let racer = (Arc::clone(&sqlite), v2.hash().to_owned(), Arc::clone(&sent));
            let schedule: ScheduleCreate = Arc::new(move |_, request| {
                let (sqlite, v2_hash, sent) = racer.clone();
                Box::pin(async move {
                    let cron = request["schedule_expr"]
                        .as_str()
                        .unwrap_or_default()
                        .to_owned();
                    let first = {
                        let mut sent = sent.lock().expect("lock");
                        sent.push(cron);
                        sent.len() == 1
                    };
                    if first {
                        // The other request moves the pointer and sets its
                        // schedule before this first write lands.
                        sqlite
                            .activate("sweep", &v2_hash, Expected::Any, "racer")
                            .expect("activate v2");
                    }
                    (StatusCode::OK, Json(json!({}))).into_response()
                })
            });
            let write = write(schedule);
            write
                .api_state
                .install_sqlite_dag_store(Arc::clone(&sqlite));

            let outcome = write
                .settle_schedule(Some(Active::Document(Box::new(v1.document().clone()))))
                .await;
            assert!(matches!(outcome, Scheduled::Applied(_)));
            let sent = sent.lock().expect("lock").clone();
            assert_eq!(sent, vec!["0 3 * * *".to_owned(), "0 4 * * *".to_owned()]);
        }

        #[tokio::test]
        async fn an_unread_version_is_a_failure() {
            let write = write(answering(StatusCode::OK, json!({})));
            let Scheduled::Failed(text) = write
                .apply_schedule(Some(Active::Unread("store down".to_owned())))
                .await
            else {
                panic!("an unread version should fail");
            };
            assert!(text.contains("store down"), "{text}");
        }
    }
}

/// Register stored DAGs on `builder`, when the `stored-dags` feature is on.
///
/// The build registers the trampoline workflow and the resolve activity.
/// It puts a [`StoredDagSource`](autumn_harvest::stored_dag::StoredDagSource)
/// in the shared state, so a run of `harvest_stored_dag@<name>` reads the
/// store of `api_state`. Then it records the activity names that an upload
/// may use. Call it after the last activity registration of the app.
#[must_use]
#[cfg_attr(
    not(feature = "stored-dags"),
    expect(
        clippy::missing_const_for_fn,
        reason = "the stored-dags build changes the builder"
    )
)]
pub fn wire(
    builder: autumn_harvest::HarvestBuilder,
    api_state: &HarvestApiState,
) -> autumn_harvest::HarvestBuilder {
    #[cfg(feature = "stored-dags")]
    {
        use autumn_harvest::stored_dag::{
            ActivityCatalog, StoredDagSource, resolve_activity_info, workflow_info,
        };
        let has_trampoline = builder
            .workflow_infos()
            .iter()
            .any(|info| info.name == autumn_harvest::stored_dag::STORED_DAG_WORKFLOW);
        let has_resolve = builder
            .activity_infos()
            .iter()
            .any(|info| info.name == autumn_harvest::stored_dag::RESOLVE_ACTIVITY);
        let mut builder = builder;
        if !has_trampoline {
            builder = builder.workflows(vec![workflow_info()]);
        }
        if !has_resolve {
            builder = builder.activities(vec![resolve_activity_info()]);
        }
        if !builder.has_state::<StoredDagSource>() {
            builder = builder.state(StoredDagSource::new(enabled::ApiDagSource(
                api_state.clone(),
            )));
        }
        api_state.set_stored_dag_catalog(ActivityCatalog::from_activity_infos(
            builder.activity_infos(),
        ));
        builder
    }
    #[cfg(not(feature = "stored-dags"))]
    {
        let _ = api_state;
        builder
    }
}

/// The `404` of a plugin built without the `stored-dags` feature.
#[cfg(not(feature = "stored-dags"))]
fn off() -> AutumnError {
    AutumnError::not_found_msg(NO_STORED_DAGS)
}

/// `GET /stored-dags`.
///
/// # Errors
///
/// A 404 without the `stored-dags` feature. A 503 when the store fails.
pub async fn list_active(
    Extension(api_state): Extension<HarvestApiState>,
) -> Result<Json<Value>, AutumnError> {
    #[cfg(feature = "stored-dags")]
    return enabled::list_active(&api_state).await.map(Json);
    #[cfg(not(feature = "stored-dags"))]
    {
        let _ = api_state;
        Err(off())
    }
}

/// `POST /stored-dags/check`.
///
/// # Errors
///
/// A 404 without the `stored-dags` feature. A 422 for a document that fails
/// the check.
pub async fn check(
    Extension(api_state): Extension<HarvestApiState>,
    request: Result<Json<Value>, JsonRejection>,
) -> Result<Json<Value>, AutumnError> {
    let Json(document) = request.map_err(|rejection| {
        AutumnError::bad_request_msg(format!("invalid request body: {}", rejection.body_text()))
    })?;
    #[cfg(feature = "stored-dags")]
    return enabled::check(&api_state, &document).map(Json);
    #[cfg(not(feature = "stored-dags"))]
    {
        let _ = (api_state, document);
        Err(off())
    }
}

/// `POST /stored-dags`.
pub async fn publish(
    Extension(api_state): Extension<HarvestApiState>,
    Extension(schedule): Extension<ScheduleCreate>,
    headers: HeaderMap,
    request: Result<Json<PublishRequest>, JsonRejection>,
) -> Response {
    #[cfg(feature = "stored-dags")]
    return enabled::publish(api_state, &headers, request, enabled::API_ROUTES, schedule).await;
    #[cfg(not(feature = "stored-dags"))]
    {
        use axum::response::IntoResponse as _;
        let _ = (api_state, schedule, headers, request);
        off().into_response()
    }
}

/// `GET /stored-dags/{name}`.
///
/// # Errors
///
/// A 404 without the `stored-dags` feature. A 503 when the store fails.
pub async fn versions(
    Extension(api_state): Extension<HarvestApiState>,
    Path(name): Path<String>,
) -> Result<Json<Value>, AutumnError> {
    #[cfg(feature = "stored-dags")]
    return enabled::versions(&api_state, &name).await.map(Json);
    #[cfg(not(feature = "stored-dags"))]
    {
        let _ = (api_state, name);
        Err(off())
    }
}

/// `GET /stored-dags/{name}/versions/{hash}`.
///
/// # Errors
///
/// A 404 without the `stored-dags` feature. A 503 when the store fails.
pub async fn version(
    Extension(api_state): Extension<HarvestApiState>,
    Path((name, hash)): Path<(String, String)>,
) -> Result<Json<Value>, AutumnError> {
    #[cfg(feature = "stored-dags")]
    return enabled::version(&api_state, &name, &hash).await.map(Json);
    #[cfg(not(feature = "stored-dags"))]
    {
        let _ = (api_state, name, hash);
        Err(off())
    }
}

/// `GET /stored-dags/{name}/activations`.
///
/// # Errors
///
/// A 404 without the `stored-dags` feature. A 503 when the store fails.
pub async fn activations(
    Extension(api_state): Extension<HarvestApiState>,
    Path(name): Path<String>,
) -> Result<Json<Value>, AutumnError> {
    #[cfg(feature = "stored-dags")]
    return enabled::activations(&api_state, &name).await.map(Json);
    #[cfg(not(feature = "stored-dags"))]
    {
        let _ = (api_state, name);
        Err(off())
    }
}

/// `POST /stored-dags/{name}/activate`.
pub async fn activate(
    Extension(api_state): Extension<HarvestApiState>,
    Extension(schedule): Extension<ScheduleCreate>,
    Path(name): Path<String>,
    headers: HeaderMap,
    request: Result<Json<ActivateRequest>, JsonRejection>,
) -> Response {
    #[cfg(feature = "stored-dags")]
    return enabled::activate(
        api_state,
        &headers,
        name,
        request,
        enabled::API_ROUTES,
        schedule,
    )
    .await;
    #[cfg(not(feature = "stored-dags"))]
    {
        use axum::response::IntoResponse as _;
        let _ = (api_state, schedule, name, headers, request);
        off().into_response()
    }
}

/// `POST /stored-dags/{name}/rollback`.
pub async fn rollback(
    Extension(api_state): Extension<HarvestApiState>,
    Extension(schedule): Extension<ScheduleCreate>,
    Path(name): Path<String>,
    headers: HeaderMap,
    request: Result<Json<RollbackRequest>, JsonRejection>,
) -> Response {
    #[cfg(feature = "stored-dags")]
    return enabled::rollback(
        api_state,
        &headers,
        name,
        request,
        enabled::API_ROUTES,
        schedule,
    )
    .await;
    #[cfg(not(feature = "stored-dags"))]
    {
        use axum::response::IntoResponse as _;
        let _ = (api_state, schedule, name, headers, request);
        off().into_response()
    }
}
